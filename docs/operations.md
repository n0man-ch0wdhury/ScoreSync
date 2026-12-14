# Operations Guide

This guide covers how to deploy, configure, monitor, back up and troubleshoot ScoreSync.
Alert annotations in `deployments/prometheus/alerts.yml` link to the sections below.

## Deployment

### Single host (Docker Compose)

```bash
cp .env.example .env
# Replace every "change-me" with output of: openssl rand -hex 32
# (hex keeps passwords URL-safe inside DATABASE_URL)
make up            # build image, start the stack, run migrations
make create-admin EMAIL=you@example.com   # password from ADMIN_PASSWORD or prompt
```

Startup order is enforced with health checks: `postgres` and `redis` must be healthy,
then `migrate` must finish successfully, then `api` and `worker` start. `nginx` starts
only after `api` reports ready.

| Service | Exposed | Notes |
|---|---|---|
| nginx | `${HTTP_PORT:-8080}` | Only public entry point. Blocks `/metrics`, unbuffered SSE |
| api ×2 | internal :8080, metrics :9090 | Stateless. Scale with `docker compose up -d --scale api=N` |
| worker | internal metrics :9091 | Safe to run several replicas |
| prometheus | `127.0.0.1:${PROMETHEUS_PORT:-9090}` | 15-day retention, alert rules loaded |
| grafana | `127.0.0.1:${GRAFANA_PORT:-3000}` | "ScoreSync Overview" dashboard is provisioned |
| jaeger | `127.0.0.1:16686` | Only with `--profile tracing` |

If the default compose subnet `172.31.240.0/24` overlaps an existing network, change
`BACKEND_SUBNET` in `.env`. The API trusts `X-Forwarded-For` only from that range.

### Production checklist

* **TLS:** terminate at NGINX (add a `listen 443 ssl` server with your certificates
  and redirect port 80), or at a cloud load balancer. `APP_ENV=production` already
  sends HSTS.
* **Secrets:** use `*_FILE` variables (`JWT_SECRET_FILE`, `DATABASE_URL_FILE`,
  `REDIS_PASSWORD_FILE`) pointing at Docker or Kubernetes secrets instead of plain
  environment values.
* **CORS:** set `CORS_ALLOWED_ORIGINS` to your web origins. The app refuses `*` in
  production.
* **Timezone:** `LEADERBOARD_TIMEZONE` is fixed at go-live. Changing it later splits
  periods.
* **Containers:** the containers are already read-only, non-root, with every
  capability dropped and `no-new-privileges`. Keep it that way.
* **Managed services:** prefer managed PostgreSQL (PITR enabled) and Redis (AOF on,
  `maxmemory-policy noeviction`). Point `DATABASE_URL` / `REDIS_ADDR` at them and drop
  the bundled services.
* **Pool sizing:** total connections = `DB_MAX_CONNS` × (api replicas + worker
  replicas + 1 for migrations). Keep that below PostgreSQL's `max_connections`, or put
  PgBouncer in transaction mode in front.

### Zero-downtime rolling deploys

1. Run `migrate up` first. Migrations must be backward compatible with the running
   version (expand, then contract).
2. Replace API replicas one at a time. On SIGTERM a replica:
   1. switches `/ready` to `503` ("draining") for `SHUTDOWN_DRAIN_DELAY` (3 s), so
      the load balancer stops sending it traffic;
   2. stops accepting connections and lets in-flight requests finish within
      `SHUTDOWN_TIMEOUT` (25 s);
   3. closes SSE streams. Clients reconnect to another replica automatically
      (`retry: 3000`).

   Verified on the compose stack: a replica stops cleanly about 3 s after SIGTERM.
3. Replace workers. A worker finishes its current outbox batch. Anything it had
   claimed but not acknowledged is picked up by another worker once the lease expires.

## Configuration

All configuration comes from environment variables, validated at startup. The process
exits with every problem listed if something is wrong. `.env.example` documents the
common variables, and `internal/config/config.go` is the full reference. These are the
ones that matter most operationally:

| Variable | Default | Purpose |
|---|---|---|
| `HTTP_MAX_IN_FLIGHT` | 2000 | Load-shedding threshold per replica (503 + `Retry-After`) |
| `HTTP_REQUEST_TIMEOUT` | 10s | Context deadline for every non-stream request |
| `DB_STATEMENT_TIMEOUT` | 10s | Server-side statement timeout (reports use 30 s) |
| `LEADERBOARD_SYNC_APPLY` | true | Apply to Redis right after commit. The worker remains the guarantee |
| `OUTBOX_MAX_ATTEMPTS` | 10 | Retries before an event is dead-lettered |
| `RECONCILE_INTERVAL` | 15m | Drift detection and automatic rebuild |
| `ARCHIVE_TOP_N` | 10000 | Rows frozen per board when a period closes |
| `SSE_MAX_CLIENTS` | 5000 | SSE capacity per replica |
| `RETENTION_COMPETITION` | 720h | How long an ended competition stays live in Redis before reads fall back to PostgreSQL |
| `DOCS_ENABLED` | true | Serve Swagger UI at `/docs`. Its CSP allows only the pinned, SRI-checked swagger-ui assets from jsDelivr. Set `false` to hide it |

## Metrics

Every series is prefixed `scoresync_`. API replicas serve metrics on `:9090/metrics`
and the worker on `:9091/metrics`.

| Area | Series |
|---|---|
| HTTP | `http_requests_total{method,route,status}`, `http_request_duration_seconds`, `http_in_flight_requests`, `http_load_shed_total` |
| Scores | `score_submissions_total{result}` (accepted / replayed / rejected / error) |
| Leaderboards | `leaderboard_updates_total{source,result}`, `leaderboard_reads_total{kind,source}`, `leaderboard_rebuilds_total`, `leaderboard_reconcile_drift_total` |
| Outbox | `outbox_backlog`, `outbox_oldest_pending_age_seconds`, `outbox_dead_events`, `outbox_processing_lag_seconds`, `outbox_events_total{event_type,result}` |
| Workers | `worker_jobs_total{job,result}`, `worker_failures_total`, `worker_job_duration_seconds` |
| Dependencies | `redis_operation_duration_seconds{command}` (scripts appear as `script:<name>`), `redis_errors_total`, `db_operation_duration_seconds{query}`, `db_errors_total`, `db_pool_*`, `redis_pool_*` |
| Security | `rate_limited_total{policy}`, `login_failures_total`, `fail_open_total{check}`, `password_hash_queue_seconds` |
| Real time | `sse_active_connections`, `sse_dropped_clients_total` |

### Alerts (summary)

| Alert | Meaning | First response |
|---|---|---|
| `ScoreSyncOutboxLagging` | Leaderboards are behind PostgreSQL | [Outbox backlog](#outbox-backlog) |
| `ScoreSyncOutboxDeadLetters` | Events gave up retrying | [Dead letters](#dead-letters) |
| `ScoreSyncSecurityChecksFailingOpen` | Redis is unreachable, so rate limiting, lockout and the denylist are skipped | Restore Redis first, then check that `/ready` is green |
| `ScoreSyncLeaderboardDrift` | The reconciler had to rebuild boards | [Leaderboard drift](#leaderboard-drift) |
| `ScoreSyncDBPoolSaturated` | Requests are waiting for connections | Scale PostgreSQL, add PgBouncer, or lower API replicas × `DB_MAX_CONNS` |
| `ScoreSyncLoadShedding` | Replicas are at `HTTP_MAX_IN_FLIGHT` | Scale out the API, then check for a slow dependency |
| `ScoreSyncLoginAttack` | Elevated login failures | Review the edge limits. Lockouts are already automatic |

## Runbook

### Outbox backlog

Symptom: `outbox_oldest_pending_age_seconds` is climbing. Scores are saved, but the
leaderboards are stale.

1. Check that the worker is up: `docker compose ps worker`, then
   `docker compose logs --tail=100 worker`.
2. Check Redis: `docker compose exec redis redis-cli ping` and `INFO memory`. If it's
   out of memory, `noeviction` refuses writes by design, so add memory.
3. Check queue health with the admin API: `GET /api/v1/admin/outbox/stats`.
4. Throughput: scale the worker (`docker compose up -d --scale worker=3`). Claims
   use `SKIP LOCKED`, so replicas never double-process an event.

No data is lost during a backlog. The events will be applied once the cause is fixed.

### Dead letters

1. List them: `GET /api/v1/admin/outbox?status=dead`. Each one carries `last_error`
   and `attempts`.
2. Fix the cause. It's usually Redis availability. A malformed payload is permanent
   and goes straight to dead.
3. Re-queue each one with `POST /api/v1/admin/outbox/{id}/retry`. Alternatively,
   rebuild with `make rebuild`, which regenerates every board from PostgreSQL and so
   covers all dead events at once.

### Leaderboard drift

The reconciler compares each live board's size and exact top-K between Redis and
PostgreSQL, waits `RECONCILE_SETTLE` to let in-flight events land, and rebuilds the
boards that still differ. One-off drift after a Redis restart is expected. Repeated
drift points to a bug or to manual Redis edits. Rebuild on demand:

```bash
make rebuild                                                  # all live boards
docker compose run --rm migrate rebuild -scope game -game-id <uuid>
docker compose run --rm migrate rebuild -scope competition -competition-id <uuid>
# or via the API as an admin: POST /api/v1/admin/leaderboards/rebuild {"scope":"global"}
```

A rebuild builds into temporary keys from one PostgreSQL snapshot, swaps them in
atomically, then replays events processed during the build. It is safe to run while
traffic is live.

### Redis lost or flushed

Nothing permanent is lost. The worker's reconciler rebuilds every live board on its
next run (at startup, then every `RECONCILE_INTERVAL`). To fix it immediately, run
`make rebuild`. Sessions revoked in the last 15 minutes rely on the Redis denylist; if
that matters, rotate `JWT_SECRET` to invalidate every access token. Refresh tokens are
enforced in PostgreSQL and are unaffected.

### Suspected cheating

1. Inspect the user's submissions:
   `GET /api/v1/games/{id}/scores/history?user_id=<uuid>` (admin).
2. Suspend the user: `PATCH /api/v1/admin/users/{id}` with `{"status":"suspended"}`.
   This revokes every session immediately and removes them from all live boards. Later
   rebuilds, archives and reports exclude them too.
3. Every admin action is recorded in `admin_audit_log`.

## Backup and recovery

PostgreSQL is the only state that needs backing up. Redis holds derived data and is
rebuilt from PostgreSQL.

```bash
make backup                                     # -> backups/scoresync-<UTC>.dump + .sha256
make restore FILE=backups/scoresync-<UTC>.dump  # destructive; asks for confirmation
```

* **Backup:** `pg_dump` in custom format, compressed. The archive is checked with
  `pg_restore --list` before it is kept, and the file is written with owner-only
  permissions (dumps contain emails and password hashes).
* **Restore:**
  1. verifies the checksum;
  2. stops `api`, `worker` and `nginx`;
  3. restores in a single transaction;
  4. applies any newer migrations;
  5. flushes Redis and rebuilds every board;
  6. restarts the services.
* **Tested round trip:** take a backup, write new data, restore. Users, submissions
  and the global leaderboard all return exactly to their backed-up values.
* **Production:** use continuous archiving / point-in-time recovery (managed PostgreSQL
  PITR, or pgBackRest/WAL-G). Copy `pg_dump` files off-host daily, encrypt them at
  rest, and test a restore at least quarterly.
* **Recovery objectives (bundled stack):** RPO is the time since the last backup
  (seconds with PITR). RTO is the restore time plus a rebuild, which took 39 ms for
  the demo data and grows linearly with players.

## Capacity notes

Measured numbers are in the README. Scaling levers, in order:

1. API replicas (stateless).
2. Worker replicas.
3. Redis Cluster. Keys are already hash-tagged per board.
4. PostgreSQL read replicas for reports.
5. Monthly partitioning of `score_submissions`.

See section A10 of [architecture-decisions.md](architecture-decisions.md).
