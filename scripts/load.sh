#!/usr/bin/env bash
set -euo pipefail

docker compose exec -T gateway /app/loadgen \
  -url http://localhost:8080/v1/orders \
  -tenant pro \
  -rps "${RPS:-1000}" \
  -duration "${DURATION:-20s}" \
  -concurrency "${CONCURRENCY:-256}"
