package gateway

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/dinesh-reddys/distributed-api-rate-limiter-gateway/internal/ratelimit"
	"github.com/prometheus/client_golang/prometheus"
)

type Server struct {
	limiter *ratelimit.ResilientClient
	proxy   *httputil.ReverseProxy

	requests *prometheus.CounterVec
	latency  *prometheus.HistogramVec

	requestSeq atomic.Uint64
}

type Options struct {
	UpstreamURL         string
	MaxIdleConns        int
	MaxIdleConnsPerHost int
}

func New(options Options, limiter *ratelimit.ResilientClient, registry *prometheus.Registry) (*Server, error) {
	upstream, err := url.Parse(options.UpstreamURL)
	if err != nil {
		return nil, fmt.Errorf("parse upstream URL: %w", err)
	}
	if options.MaxIdleConns <= 0 {
		options.MaxIdleConns = 4096
	}
	if options.MaxIdleConnsPerHost <= 0 {
		options.MaxIdleConnsPerHost = 1024
	}

	proxy := httputil.NewSingleHostReverseProxy(upstream)
	proxy.Transport = &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 100 * time.Millisecond, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          options.MaxIdleConns,
		MaxIdleConnsPerHost:   options.MaxIdleConnsPerHost,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   250 * time.Millisecond,
		ExpectContinueTimeout: time.Second,
		ForceAttemptHTTP2:     true,
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		http.Error(w, "upstream unavailable", http.StatusBadGateway)
	}

	requests := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_requests_total",
		Help: "Gateway requests by tenant, route, method, status, and rate-limit result.",
	}, []string{"tenant", "route", "method", "status", "rate_limited"})
	latency := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "gateway_request_seconds",
		Help:    "End-to-end gateway latency.",
		Buckets: prometheus.ExponentialBuckets(0.0005, 2, 16),
	}, []string{"route", "method"})
	registry.MustRegister(requests, latency)

	return &Server{
		limiter:  limiter,
		proxy:    proxy,
		requests: requests,
		latency:  latency,
	}, nil
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	tenantID := tenantFromRequest(r)
	route := routeKey(r.URL.Path)
	requestID := requestIDFromRequest(r, s.requestSeq.Add(1))
	cost := costFromRequest(r)

	decision, err := s.limiter.Allow(r.Context(), &ratelimit.AllowRequest{
		RequestID: requestID,
		TenantID:  tenantID,
		Route:     route,
		Method:    r.Method,
		Cost:      cost,
	})
	if err != nil {
		s.record(tenantID, route, r.Method, http.StatusServiceUnavailable, true, start)
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"error":      "rate limiter unavailable",
			"request_id": requestID,
		})
		return
	}

	setRateLimitHeaders(w, decision)
	if !decision.Allowed {
		s.record(tenantID, route, r.Method, http.StatusTooManyRequests, true, start)
		writeJSON(w, http.StatusTooManyRequests, map[string]any{
			"error":          "rate limit exceeded",
			"request_id":     decision.RequestID,
			"retry_after_ms": decision.RetryAfterMS,
		})
		return
	}

	r.Header.Set("X-Request-ID", requestID)
	r.Header.Set("X-Tenant-ID", tenantID)
	r.Header.Set("X-RateLimit-Reason", decision.Reason)

	sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
	s.proxy.ServeHTTP(sw, r)
	s.record(tenantID, route, r.Method, sw.status, false, start)
}

func (s *Server) record(tenant, route, method string, status int, rateLimited bool, start time.Time) {
	s.requests.WithLabelValues(tenant, route, method, strconv.Itoa(status), strconv.FormatBool(rateLimited)).Inc()
	s.latency.WithLabelValues(route, method).Observe(time.Since(start).Seconds())
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func tenantFromRequest(r *http.Request) string {
	tenantID := strings.TrimSpace(r.Header.Get("X-Tenant-ID"))
	if tenantID == "" {
		return "public"
	}
	return tenantID
}

func routeKey(path string) string {
	clean := strings.Trim(path, "/")
	if clean == "" {
		return "/"
	}
	parts := strings.Split(clean, "/")
	if len(parts) == 1 {
		return "/" + parts[0]
	}
	return "/" + parts[0] + "/" + parts[1]
}

func requestIDFromRequest(r *http.Request, sequence uint64) string {
	if requestID := strings.TrimSpace(r.Header.Get("X-Request-ID")); requestID != "" {
		return requestID
	}
	return fmt.Sprintf("%d-%d", time.Now().UnixNano(), sequence)
}

func costFromRequest(r *http.Request) int64 {
	raw := strings.TrimSpace(r.Header.Get("X-RateLimit-Cost"))
	if raw == "" {
		return 1
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value <= 0 {
		return 1
	}
	return value
}

func setRateLimitHeaders(w http.ResponseWriter, decision *ratelimit.AllowResponse) {
	w.Header().Set("X-RateLimit-Limit", strconv.FormatInt(decision.Limit, 10))
	w.Header().Set("X-RateLimit-Remaining", strconv.FormatInt(decision.Remaining, 10))
	w.Header().Set("X-RateLimit-Algorithm", decision.Algorithm)
	if decision.RetryAfterMS > 0 {
		w.Header().Set("Retry-After", strconv.FormatInt((decision.RetryAfterMS+999)/1000, 10))
	}
}

func writeJSON(w http.ResponseWriter, status int, payload map[string]any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
