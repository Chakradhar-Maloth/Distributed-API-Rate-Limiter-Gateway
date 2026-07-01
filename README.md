# Distributed API Rate Limiter & Gateway

Production-style Go API gateway with Redis-backed distributed rate limiting, gRPC service boundaries, PostgreSQL audit trails, Docker Compose, Prometheus, and Grafana.

This repository is built to support the resume project:

> Distributed API Rate Limiter & Gateway | Go, Redis, gRPC, PostgreSQL, Docker, Prometheus, Grafana

## Architecture

```text
client
  |
  v
gateway :8080
  |  gRPC Allow(request_id, tenant, route, cost)
  v
ratelimiter :50051
  |-- Redis Lua scripts for atomic token-bucket / sliding-window quotas
  |-- PostgreSQL audit trail for every decision
  v
upstream echo service :8081

Prometheus scrapes gateway + ratelimiter, Grafana provisions a dashboard.
```

## What is implemented

- Go HTTP gateway with pooled upstream connections, graceful shutdown, bounded route metrics, tenant headers, and rate-limit response headers.
- gRPC rate-limiter service with retries, hedging, fail-open mode, and a small circuit breaker in the gateway client.
- Redis Lua scripts for atomic multi-instance quota enforcement:
  - sliding-window counters for strict per-window limits;
  - token-bucket quotas for bursty high-throughput tenants.
- PostgreSQL audit records for tenant, route, method, algorithm, decision, remaining quota, retry time, and request id.
- Docker Compose stack for Redis, PostgreSQL, gateway, gRPC limiter, echo upstream, Prometheus, and Grafana.
- Built-in load generator to exercise the `1000 req/s` profile locally.

## Run locally

```bash
make up
make smoke
```

Services:

- Gateway: http://localhost:8080
- Upstream echo service: http://localhost:8081
- Rate limiter metrics: http://localhost:9091/metrics
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000 (`admin` / `admin`)

Example request:

```bash
curl -i -H 'X-Tenant-ID: pro' http://localhost:8080/v1/orders
```

## Load profile

Run the included Go load generator through the already-running gateway container:

```bash
make load
```

Override the profile:

```bash
RPS=1000 DURATION=30s CONCURRENCY=256 make load
```

The load generator prints sent/allowed/limited/failed counts and p50/p95/p99/max latency. Grafana shows request rate, p99 gateway latency, limiter decisions, and Redis decision latency.

## Tenant policies

Tenant quotas are configured with `TENANT_POLICIES_JSON`:

```json
[
  {"tenant_id":"public","algorithm":"sliding_window","limit":120,"window":"1m"},
  {"tenant_id":"pro","algorithm":"token_bucket","limit":1000,"burst":1000,"window":"1s","refill_per_second":1000}
]
```

The gateway reads `X-Tenant-ID`; missing tenants fall back to `public`. Routes are normalized to the first two path segments to keep metrics and Redis keys bounded.

## Important environment variables

| Variable | Default | Description |
| --- | --- | --- |
| `GATEWAY_HTTP_ADDR` | `:8080` | HTTP listener for the gateway |
| `UPSTREAM_URL` | `http://localhost:8081` | Target service proxied by the gateway |
| `RATE_LIMITER_GRPC_ADDR` | `localhost:50051` | Comma-separated limiter endpoints |
| `RATE_LIMITER_TIMEOUT` | `35ms` | Per-attempt gRPC timeout |
| `RATE_LIMITER_HEDGE_DELAY` | `4ms` | Delay before starting a hedged limiter call |
| `RATE_LIMITER_FAIL_OPEN` | `true` | Allows traffic if limiter is unavailable |
| `REDIS_ADDR` | `redis://localhost:6379/0` | Redis URL |
| `POSTGRES_DSN` | empty | PostgreSQL audit DSN |

## Developer commands

The host machine does not need Go installed; the Makefile uses a Go Docker image.

```bash
make fmt
make tidy
make test
make build
make down
```

## Repository layout

```text
cmd/gateway       HTTP API gateway
cmd/ratelimiter   gRPC rate-limiter service
cmd/echo          local upstream service for demos
cmd/loadgen       built-in load generator
internal/audit    PostgreSQL audit writer
internal/config   environment and tenant policy parsing
internal/gateway  gateway middleware/proxy implementation
internal/ratelimit Redis Lua scripts, gRPC contract, service, client
internal/resilience circuit breaker
configs/          Prometheus and Grafana provisioning
migrations/       PostgreSQL schema
proto/            public service contract
```
