# ScoreSync

A production-oriented real-time leaderboard platform in **Go 1.26**. **PostgreSQL** is
the source of truth, and **Redis Sorted Sets** serve the rankings. A
**transactional outbox** ties the two together without any distributed transaction.

* Global, per-game, daily, weekly, monthly and all-time leaderboards; rank, percentile,
  around-me, pagination; live updates over Server-Sent Events
* Deterministic tie-breaks (earliest achiever wins) encoded in the sorted-set member
  and mirrored exactly in SQL
* Idempotent submissions (`Idempotency-Key`), atomic Lua updates, outbox retries with
  dead-lettering, automatic drift detection and rebuild of Redis
* JWT access and refresh tokens with rotation and reuse detection, Argon2id, RBAC,
  GCRA rate limiting, brute-force lockout
* Historical archive, top-player reports with rank changes, CSV export
* slog JSON logs, Prometheus metrics, OpenTelemetry tracing, Docker Compose stack with
  NGINX, Prometheus and Grafana

## Documentation

| Doc | Contents |
|---|---|
| [docs/architecture.md](docs/architecture.md) | System and ER diagrams, Redis key design, algorithms, write/read paths, failure analysis |
| [docs/architecture-decisions.md](docs/architecture-decisions.md) | Answers to the ten design questions, technology ADRs, explicit assumptions |
| [api/openapi.yaml](api/openapi.yaml) | OpenAPI 3.1 spec (also served at `GET /openapi.yaml`) |

## Quick start (Docker)

```bash
cp .env.example .env          # replace every "change-me" (openssl rand -hex 32)
make up                       # postgres, redis, migrate, api×2, worker, nginx, prometheus, grafana
make seed                     # demo games, 60 players, scores (prints generated passwords)
curl localhost:8080/api/v1/leaderboards/global
```

## Example requests

```bash
API=localhost:8080/api/v1
TOKEN=$(curl -s $API/auth/login -H 'Content-Type: application/json' \
  -d '{"email":"player01@scoresync.local","password":"<printed by seed>"}' | jq -r .access_token)
GAME=$(curl -s $API/games | jq -r '.items[0].id')
curl -s $API/games/$GAME/scores -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -H "Idempotency-Key: $(uuidgen)" -d '{"score": 4200}'
curl -s "$API/leaderboards/games/$GAME?period=daily&limit=10"
curl -s "$API/leaderboards/games/$GAME/around-me?radius=3" -H "Authorization: Bearer $TOKEN"
curl -N $API/leaderboards/games/$GAME/stream          # live SSE updates
```

## Development

```bash
make test        # unit + integration (Testcontainers: PostgreSQL 18, Redis 8; needs Docker)
make test-race   # same, with -race
make test-unit   # no Docker required
make benchmark
make help
```

## Verified results (2026-12-14, AMD Ryzen 7 250, local Docker)

* `go vet ./...` is clean.
* `go test -race ./...` passes: unit tests plus 24 integration tests. The integration
  tests cover auth, refresh reuse, lockout, RBAC, input hardening, idempotency,
  concurrency, outbox retry and dead-letter, rebuild under concurrent writes,
  reconciliation after Redis loss, suspension, archive, reports, CSV and SSE.

Benchmarks on a 100k-player board (concurrent rows use `RunParallel`, so ns/op is
aggregate):

| Benchmark | ns/op | ≈ ops/s |
|---|---:|---:|
| Redis apply (game + global, sequential) | 69,793 | 14k |
| Redis apply (concurrent) | 19,220 | 52k |
| Top 100 | 77,435 | 13k |
| Deep page (rank 90,000) | 59,787 | 17k |
| Rank lookup (sequential / concurrent) | 55,964 / 17,570 | 18k / 57k |
| Around-me (radius 5) | 67,215 | 15k |
| Full submission (PG tx + outbox + 8 Lua updates, concurrent) | 262,479 | 3.8k |
| HTTP leaderboard page (concurrent) | 105,044 | 9.5k |
| Argon2id hash (production params) | 16.6 ms | — |

These are laptop and loopback numbers, not production capacity claims.

## Remaining work

Still to do: the Grafana dashboard JSON, `docs/operations.md` (deployment, backup and
restore, runbook), a `docker compose up` end-to-end smoke run, and a golangci-lint pass.
