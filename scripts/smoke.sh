#!/usr/bin/env bash
set -euo pipefail

curl -fsS http://localhost:8080/healthz >/dev/null
curl -fsS http://localhost:9091/healthz >/dev/null

echo "Gateway response:"
curl -fsS -H 'X-Tenant-ID: public' http://localhost:8080/v1/orders | jq . || true

echo
echo "Audit row count:"
docker compose exec -T postgres psql -U gateway -d gateway -c "SELECT COUNT(*) FROM rate_limit_audit;"
