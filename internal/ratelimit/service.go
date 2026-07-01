package ratelimit

import (
	"context"
	"strings"
	"time"

	"github.com/dinesh-reddys/distributed-api-rate-limiter-gateway/internal/audit"
	"github.com/dinesh-reddys/distributed-api-rate-limiter-gateway/internal/config"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Service struct {
	store    Store
	audit    audit.Recorder
	policies map[string]config.TenantPolicy

	decisions *prometheus.CounterVec
	latency   *prometheus.HistogramVec
}

func NewService(store Store, recorder audit.Recorder, policies map[string]config.TenantPolicy, registry *prometheus.Registry) *Service {
	if recorder == nil {
		recorder = audit.NoopRecorder{}
	}
	decisions := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ratelimiter_decisions_total",
		Help: "Rate limit decisions by tenant, algorithm, route, and result.",
	}, []string{"tenant", "algorithm", "route", "allowed"})
	latency := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "ratelimiter_decision_seconds",
		Help:    "Latency of Redis-backed rate limit decisions.",
		Buckets: prometheus.ExponentialBuckets(0.00025, 2, 12),
	}, []string{"algorithm"})
	registry.MustRegister(decisions, latency)

	return &Service{
		store:     store,
		audit:     recorder,
		policies:  policies,
		decisions: decisions,
		latency:   latency,
	}
}

func (s *Service) Allow(ctx context.Context, request *AllowRequest) (*AllowResponse, error) {
	start := time.Now()
	normalizeRequest(request)
	policy := s.policyForTenant(request.TenantID)

	response, err := s.store.Allow(ctx, policy, request)
	if err != nil {
		s.decisions.WithLabelValues(request.TenantID, policy.Algorithm, request.Route, "error").Inc()
		return nil, status.Errorf(codes.Unavailable, "rate limit store unavailable: %v", err)
	}
	s.latency.WithLabelValues(policy.Algorithm).Observe(time.Since(start).Seconds())
	s.decisions.WithLabelValues(request.TenantID, policy.Algorithm, request.Route, boolLabel(response.Allowed)).Inc()

	s.audit.Record(ctx, audit.Event{
		ObservedAt:   time.Now().UTC(),
		RequestID:    response.RequestID,
		TenantID:     request.TenantID,
		Route:        request.Route,
		Method:       request.Method,
		Algorithm:    policy.Algorithm,
		Allowed:      response.Allowed,
		Cost:         normalizedCost(request.Cost),
		Limit:        response.Limit,
		Remaining:    response.Remaining,
		RetryAfterMS: response.RetryAfterMS,
		Reason:       response.Reason,
		Source:       "ratelimiter-grpc",
	})

	return response, nil
}

func (s *Service) policyForTenant(tenantID string) config.TenantPolicy {
	if policy, ok := s.policies[tenantID]; ok {
		return policy
	}
	return s.policies["public"]
}

func normalizeRequest(request *AllowRequest) {
	request.RequestID = strings.TrimSpace(request.RequestID)
	request.TenantID = strings.TrimSpace(request.TenantID)
	request.Route = strings.TrimSpace(request.Route)
	request.Method = strings.TrimSpace(request.Method)
	if request.RequestID == "" {
		request.RequestID = requestID(request)
	}
	if request.TenantID == "" {
		request.TenantID = "public"
	}
	if request.Route == "" {
		request.Route = "/"
	}
	if request.Method == "" {
		request.Method = "GET"
	}
	if request.Cost <= 0 {
		request.Cost = 1
	}
}

func boolLabel(value bool) string {
	if value {
		return "true"
	}
	return "false"
}
