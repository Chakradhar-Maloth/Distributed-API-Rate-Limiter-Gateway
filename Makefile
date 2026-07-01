.PHONY: build up down logs smoke load test fmt tidy clean

build:
	docker compose build

up:
	docker compose up -d --build

down:
	docker compose down --remove-orphans

logs:
	docker compose logs -f gateway ratelimiter

smoke:
	bash scripts/smoke.sh

load:
	bash scripts/load.sh

test:
	docker run --rm -v "$(PWD):/src" -w /src golang:1.23-bookworm sh -c "go mod download && go test ./..."

fmt:
	docker run --rm -v "$(PWD):/src" -w /src golang:1.23-bookworm sh -c 'gofmt -w $$(find cmd internal -name "*.go")'

tidy:
	docker run --rm -v "$(PWD):/src" -w /src golang:1.23-bookworm sh -c "go mod tidy"

clean:
	rm -rf bin tmp coverage.out
