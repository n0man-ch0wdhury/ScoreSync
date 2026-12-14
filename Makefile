.DEFAULT_GOAL := help
GO      ?= go
BIN     := bin/scoresync
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMPOSE := docker compose
GOLANGCI_LINT_VERSION ?= v2.16.0

.PHONY: help up down logs build docker-build run-api run-worker test test-unit test-race benchmark vet fmt lint \
        migrate-up migrate-down migrate-status seed create-admin rebuild cover backup restore

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  %-16s %s\n",$$1,$$2}'

up: ## Build and start the full stack (needs .env)
	$(COMPOSE) up -d --build

down: ## Stop the stack (volumes are kept)
	$(COMPOSE) down

logs: ## Follow api + worker logs
	$(COMPOSE) logs -f api worker

build: ## Build the binary into ./bin
	CGO_ENABLED=0 $(GO) build -trimpath -ldflags="-s -w -X main.version=$(VERSION)" -o $(BIN) ./cmd/scoresync

docker-build: ## Build the container image
	docker build --build-arg VERSION=$(VERSION) -t scoresync:$(VERSION) .

run-api: build ## Run the API locally (env from the shell)
	$(BIN) api

run-worker: build ## Run the worker locally
	$(BIN) worker

test: ## All tests (integration tests need Docker)
	$(GO) test ./...

test-unit: ## Unit tests only
	SKIP_INTEGRATION=1 $(GO) test ./...

test-race: ## All tests with the race detector
	$(GO) test -race ./...

benchmark: ## Benchmarks (unit + against real containers)
	$(GO) test -run='^$$' -bench=. -benchmem ./...

cover: ## Coverage report
	$(GO) test -coverpkg=./internal/... -coverprofile=coverage.out ./... && $(GO) tool cover -func=coverage.out | tail -1

vet: ## go vet
	$(GO) vet ./...

fmt: ## gofmt
	gofmt -w cmd internal tests api migrations

lint: vet ## golangci-lint (pinned, via Docker) + vet
	docker run --rm -v $(CURDIR):/app -w /app golangci/golangci-lint:$(GOLANGCI_LINT_VERSION) golangci-lint run ./...

migrate-up: ## Apply migrations (compose)
	$(COMPOSE) run --rm migrate migrate up

migrate-down: ## Roll back the latest migration (compose)
	$(COMPOSE) run --rm migrate migrate down 1

migrate-status: ## Show migration status (compose)
	$(COMPOSE) run --rm migrate migrate status

seed: ## Load demo data (compose)
	$(COMPOSE) run --rm migrate seed

create-admin: ## Create an admin: make create-admin EMAIL=you@example.com
	$(COMPOSE) run --rm -e ADMIN_PASSWORD migrate create-admin -email $(EMAIL)

rebuild: ## Rebuild all Redis leaderboards from PostgreSQL (compose)
	$(COMPOSE) run --rm migrate rebuild -scope all

backup: ## Back up PostgreSQL to ./backups (compose stack must be running)
	scripts/backup.sh

restore: ## Restore a backup and rebuild Redis: make restore FILE=backups/x.dump
	scripts/restore.sh $(FILE)
