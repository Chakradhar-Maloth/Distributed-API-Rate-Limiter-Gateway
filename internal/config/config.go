package config

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	AlgorithmSlidingWindow = "sliding_window"
	AlgorithmTokenBucket   = "token_bucket"
)

type TenantPolicy struct {
	TenantID        string
	Algorithm       string
	Limit           int64
	Burst           int64
	Window          time.Duration
	RefillPerSecond float64
}

type GatewayConfig struct {
	HTTPAddr            string
	UpstreamURL         string
	LimiterEndpoints    []string
	LimiterTimeout      time.Duration
	LimiterHedgeDelay   time.Duration
	LimiterRetries      int
	LimiterFailOpen     bool
	MaxIdleConns        int
	MaxIdleConnsPerHost int
}

type LimiterConfig struct {
	GRPCAddr       string
	MetricsAddr    string
	RedisAddr      string
	PostgresDSN    string
	AuditQueue     int
	TenantPolicies map[string]TenantPolicy
}

type tenantPolicyJSON struct {
	TenantID        string  `json:"tenant_id"`
	Algorithm       string  `json:"algorithm"`
	Limit           int64   `json:"limit"`
	Burst           int64   `json:"burst"`
	Window          string  `json:"window"`
	RefillPerSecond float64 `json:"refill_per_second"`
}

func LoadGateway() (GatewayConfig, error) {
	cfg := GatewayConfig{
		HTTPAddr:            getenv("GATEWAY_HTTP_ADDR", ":8080"),
		UpstreamURL:         getenv("UPSTREAM_URL", "http://localhost:8081"),
		LimiterEndpoints:    splitCSV(getenv("RATE_LIMITER_GRPC_ADDR", "localhost:50051")),
		LimiterTimeout:      durationEnv("RATE_LIMITER_TIMEOUT", 35*time.Millisecond),
		LimiterHedgeDelay:   durationEnv("RATE_LIMITER_HEDGE_DELAY", 4*time.Millisecond),
		LimiterRetries:      intEnv("RATE_LIMITER_RETRIES", 1),
		LimiterFailOpen:     boolEnv("RATE_LIMITER_FAIL_OPEN", true),
		MaxIdleConns:        intEnv("GATEWAY_MAX_IDLE_CONNS", 4096),
		MaxIdleConnsPerHost: intEnv("GATEWAY_MAX_IDLE_CONNS_PER_HOST", 1024),
	}
	if len(cfg.LimiterEndpoints) == 0 {
		return cfg, fmt.Errorf("RATE_LIMITER_GRPC_ADDR must include at least one endpoint")
	}
	return cfg, nil
}

func LoadLimiter() (LimiterConfig, error) {
	policies, err := LoadTenantPolicies()
	if err != nil {
		return LimiterConfig{}, err
	}

	return LimiterConfig{
		GRPCAddr:       getenv("RATE_LIMITER_GRPC_ADDR", ":50051"),
		MetricsAddr:    getenv("RATE_LIMITER_METRICS_ADDR", ":9091"),
		RedisAddr:      getenv("REDIS_ADDR", "redis://localhost:6379/0"),
		PostgresDSN:    getenv("POSTGRES_DSN", ""),
		AuditQueue:     intEnv("AUDIT_QUEUE_SIZE", 8192),
		TenantPolicies: policies,
	}, nil
}

func LoadTenantPolicies() (map[string]TenantPolicy, error) {
	raw := strings.TrimSpace(os.Getenv("TENANT_POLICIES_JSON"))
	if raw == "" {
		return defaultTenantPolicies(), nil
	}

	var values []tenantPolicyJSON
	if err := json.Unmarshal([]byte(raw), &values); err != nil {
		return nil, fmt.Errorf("parse TENANT_POLICIES_JSON: %w", err)
	}

	policies := make(map[string]TenantPolicy, len(values))
	for _, value := range values {
		policy, err := normalizePolicy(value)
		if err != nil {
			return nil, err
		}
		policies[policy.TenantID] = policy
	}
	if _, ok := policies["public"]; !ok {
		policies["public"] = defaultTenantPolicies()["public"]
	}
	return policies, nil
}

func normalizePolicy(value tenantPolicyJSON) (TenantPolicy, error) {
	policy := TenantPolicy{
		TenantID:        strings.TrimSpace(value.TenantID),
		Algorithm:       strings.TrimSpace(value.Algorithm),
		Limit:           value.Limit,
		Burst:           value.Burst,
		RefillPerSecond: value.RefillPerSecond,
	}
	if policy.TenantID == "" {
		return policy, fmt.Errorf("tenant policy is missing tenant_id")
	}
	if policy.Algorithm == "" {
		policy.Algorithm = AlgorithmSlidingWindow
	}
	if policy.Algorithm != AlgorithmSlidingWindow && policy.Algorithm != AlgorithmTokenBucket {
		return policy, fmt.Errorf("tenant %q uses unsupported algorithm %q", policy.TenantID, policy.Algorithm)
	}
	if policy.Limit <= 0 {
		return policy, fmt.Errorf("tenant %q must set a positive limit", policy.TenantID)
	}
	if value.Window == "" {
		value.Window = "1m"
	}
	window, err := time.ParseDuration(value.Window)
	if err != nil {
		return policy, fmt.Errorf("tenant %q has invalid window %q: %w", policy.TenantID, value.Window, err)
	}
	if window <= 0 {
		return policy, fmt.Errorf("tenant %q must set a positive window", policy.TenantID)
	}
	policy.Window = window
	if policy.Burst <= 0 {
		policy.Burst = policy.Limit
	}
	if policy.RefillPerSecond <= 0 {
		policy.RefillPerSecond = float64(policy.Limit) / window.Seconds()
	}
	return policy, nil
}

func defaultTenantPolicies() map[string]TenantPolicy {
	return map[string]TenantPolicy{
		"public": {
			TenantID:        "public",
			Algorithm:       AlgorithmSlidingWindow,
			Limit:           120,
			Burst:           120,
			Window:          time.Minute,
			RefillPerSecond: 2,
		},
		"pro": {
			TenantID:        "pro",
			Algorithm:       AlgorithmTokenBucket,
			Limit:           1000,
			Burst:           1000,
			Window:          time.Second,
			RefillPerSecond: 1000,
		},
	}
}

func getenv(key, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	return value
}

func splitCSV(value string) []string {
	parts := strings.Split(value, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		item := strings.TrimSpace(part)
		if item != "" {
			out = append(out, item)
		}
	}
	return out
}

func durationEnv(key string, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	value, err := time.ParseDuration(raw)
	if err != nil || value <= 0 {
		return fallback
	}
	return value
}

func intEnv(key string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	return value
}

func boolEnv(key string, fallback bool) bool {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		return fallback
	}
	return value
}
