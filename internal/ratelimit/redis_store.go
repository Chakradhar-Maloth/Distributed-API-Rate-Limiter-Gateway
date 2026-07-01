package ratelimit

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/dinesh-reddys/distributed-api-rate-limiter-gateway/internal/config"
	"github.com/redis/go-redis/v9"
)

const tokenBucketScript = `
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_per_second = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])
local ttl_ms = tonumber(ARGV[5])

local tokens = tonumber(redis.call("HGET", key, "tokens"))
local last_ms = tonumber(redis.call("HGET", key, "last_ms"))
if tokens == nil then
	tokens = capacity
	last_ms = now_ms
end

local elapsed = math.max(0, now_ms - last_ms) / 1000.0
tokens = math.min(capacity, tokens + (elapsed * refill_per_second))

local allowed = 0
local retry_after_ms = 0
if tokens >= cost then
	allowed = 1
	tokens = tokens - cost
else
	if refill_per_second > 0 then
		retry_after_ms = math.ceil(((cost - tokens) / refill_per_second) * 1000)
	else
		retry_after_ms = ttl_ms
	end
end

redis.call("HSET", key, "tokens", tokens, "last_ms", now_ms)
redis.call("PEXPIRE", key, ttl_ms)
return {allowed, math.floor(tokens), retry_after_ms, capacity}
`

const slidingWindowScript = `
local key = KEYS[1]
local limit = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])
local request_id = ARGV[5]

redis.call("ZREMRANGEBYSCORE", key, 0, now_ms - window_ms)
local current = redis.call("ZCARD", key)

if current + cost <= limit then
	for i = 1, cost do
		redis.call("ZADD", key, now_ms, request_id .. ":" .. i)
	end
	redis.call("PEXPIRE", key, window_ms + 1000)
	return {1, limit - current - cost, 0, limit}
end

local oldest = redis.call("ZRANGE", key, 0, 0, "WITHSCORES")
local retry_after_ms = window_ms
if oldest[2] ~= nil then
	retry_after_ms = math.max(1, tonumber(oldest[2]) + window_ms - now_ms)
end
return {0, math.max(0, limit - current), retry_after_ms, limit}
`

type Store interface {
	Allow(context.Context, config.TenantPolicy, *AllowRequest) (*AllowResponse, error)
	Ping(context.Context) error
	Close() error
}

type RedisStore struct {
	client        *redis.Client
	tokenBucket   *redis.Script
	slidingWindow *redis.Script
}

func NewRedisStore(ctx context.Context, addr string) (*RedisStore, error) {
	options, err := redisOptions(addr)
	if err != nil {
		return nil, err
	}
	client := redis.NewClient(options)
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, err
	}
	return &RedisStore{
		client:        client,
		tokenBucket:   redis.NewScript(tokenBucketScript),
		slidingWindow: redis.NewScript(slidingWindowScript),
	}, nil
}

func (s *RedisStore) Allow(ctx context.Context, policy config.TenantPolicy, request *AllowRequest) (*AllowResponse, error) {
	now := time.Now().UnixMilli()
	key := redisKey(policy, request)

	switch policy.Algorithm {
	case config.AlgorithmTokenBucket:
		values, err := s.tokenBucket.Run(ctx, s.client, []string{key},
			policy.Burst,
			strconv.FormatFloat(policy.RefillPerSecond, 'f', 6, 64),
			now,
			normalizedCost(request.Cost),
			int64(policy.Window/time.Millisecond)*2,
		).Slice()
		if err != nil {
			return nil, err
		}
		return responseFromRedis(request, policy.Algorithm, values)
	default:
		values, err := s.slidingWindow.Run(ctx, s.client, []string{key},
			policy.Limit,
			int64(policy.Window/time.Millisecond),
			now,
			normalizedCost(request.Cost),
			requestID(request),
		).Slice()
		if err != nil {
			return nil, err
		}
		return responseFromRedis(request, policy.Algorithm, values)
	}
}

func (s *RedisStore) Ping(ctx context.Context) error {
	return s.client.Ping(ctx).Err()
}

func (s *RedisStore) Close() error {
	return s.client.Close()
}

func redisOptions(addr string) (*redis.Options, error) {
	if strings.Contains(addr, "://") {
		return redis.ParseURL(addr)
	}
	return &redis.Options{Addr: addr}, nil
}

func redisKey(policy config.TenantPolicy, request *AllowRequest) string {
	tenant := sanitizeKeyPart(request.TenantID)
	route := sanitizeKeyPart(request.Route)
	return fmt.Sprintf("rl:{%s}:%s:%s", tenant, policy.Algorithm, route)
}

func sanitizeKeyPart(value string) string {
	value = strings.TrimSpace(value)
	value = strings.ReplaceAll(value, " ", "_")
	if value == "" {
		return "unknown"
	}
	return value
}

func responseFromRedis(request *AllowRequest, algorithm string, values []any) (*AllowResponse, error) {
	if len(values) != 4 {
		return nil, fmt.Errorf("unexpected Redis script response length %d", len(values))
	}
	allowed := int64Value(values[0]) == 1
	reason := "allowed"
	if !allowed {
		reason = "quota_exceeded"
	}
	return &AllowResponse{
		RequestID:    requestID(request),
		Allowed:      allowed,
		Remaining:    int64Value(values[1]),
		RetryAfterMS: int64Value(values[2]),
		Limit:        int64Value(values[3]),
		Reason:       reason,
		Algorithm:    algorithm,
	}, nil
}

func int64Value(value any) int64 {
	switch v := value.(type) {
	case int64:
		return v
	case int:
		return int64(v)
	case float64:
		return int64(v)
	case string:
		parsed, _ := strconv.ParseInt(v, 10, 64)
		return parsed
	case []byte:
		parsed, _ := strconv.ParseInt(string(v), 10, 64)
		return parsed
	default:
		return 0
	}
}

func normalizedCost(cost int64) int64 {
	if cost <= 0 {
		return 1
	}
	return cost
}

func requestID(request *AllowRequest) string {
	if request.RequestID != "" {
		return request.RequestID
	}
	return strconv.FormatInt(time.Now().UnixNano(), 36)
}
