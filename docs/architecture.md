# ScoreSync — Architecture

ScoreSync is a real-time leaderboard platform. PostgreSQL is the **source of truth**;
Redis Sorted Sets are the **ranking and retrieval layer**. A transactional outbox
connects the two, so the system never needs a distributed transaction.

This document describes *what* the system is. The reasoning behind each major
choice lives in [`architecture-decisions.md`](architecture-decisions.md).

---

## 1. System overview

```mermaid
flowchart LR
    client([Clients / game servers]) --> nginx[NGINX<br/>TLS, buffering, edge limits]
    nginx --> api1[API instance]
    nginx --> api2[API instance]
    subgraph app[ScoreSync binary]
      api1
      api2
      worker[Worker<br/>outbox relay · archiver · reconciler · maintenance]
    end
    api1 & api2 -->|tx: submission + stats + outbox| pg[(PostgreSQL<br/>source of truth)]
    api1 & api2 -->|read rankings, fast-path apply,<br/>rate limits, token denylist| redis[(Redis<br/>Sorted Sets)]
    pg -->|LISTEN/NOTIFY wakeup + SKIP LOCKED claim| worker
    worker -->|idempotent Lua upserts| redis
    worker -->|PUBLISH leaderboard:updates| redis
    redis -->|SUBSCRIBE| api1 & api2
    api1 & api2 -->|SSE| client
    prom[Prometheus] -->|scrape| api1 & api2 & worker
    grafana[Grafana] --> prom
    api1 & worker -.->|OTLP traces optional| otel[(OTel collector / Jaeger)]
```

One Go binary (`scoresync`) has several subcommands:

| Subcommand | Role |
|---|---|
| `scoresync api` | Stateless HTTP API. Scale it horizontally. |
| `scoresync worker` | Background processing. Safe to run several replicas; every job is either lease-based or guarded by an advisory lock. |
| `scoresync migrate up\|down\|status` | Embedded SQL migrations, serialised with a PostgreSQL advisory lock. |
| `scoresync seed` | Loads demo data. |
| `scoresync create-admin` | Bootstraps an administrator account. |
| `scoresync rebuild` | Rebuilds Redis leaderboards from PostgreSQL on demand. |

## 2. Layering (Clean / Hexagonal)

```
cmd/scoresync            composition root: config → infra → services → delivery
internal/domain          entities, value objects, pure rules (no I/O, no frameworks)
internal/application     use cases (services) + ports (interfaces they need)
internal/infrastructure  adapters: postgres, redis, security (argon2id/JWT)
internal/observability   cross-cutting: slog setup, Prometheus registry, OTel setup
internal/delivery/http   chi router, handlers, DTOs, error mapping, SSE hub
internal/delivery/http/middleware   cross-cutting HTTP concerns
internal/worker          outbox relay, archiver, reconciler, maintenance, runner
migrations               embedded, versioned SQL
```

Dependencies point inward. `domain` imports only the standard library (plus
`google/uuid` as a value type).
`application` imports `domain` and declares the **ports** it needs (`UserRepository`,
`LeaderboardStore`, `TxManager`, ...). Infrastructure implements those ports.
Handlers call services and never touch SQL or Redis directly.

Interfaces exist only at real boundaries: storage, the clock, and token and password
primitives. Services are concrete structs built through explicit constructors. There
is no DI container and no global state.

## 3. Data model (PostgreSQL)

```mermaid
erDiagram
    users ||--o{ refresh_tokens : "has sessions"
    users ||--o{ score_submissions : submits
    users ||--o{ user_game_stats : "aggregated into"
    games ||--o{ score_submissions : receives
    games ||--o{ user_game_stats : "aggregated into"
    users ||--o{ leaderboard_snapshots : "ranked in"
    games |o--o{ leaderboard_snapshots : "scoped to (null = global)"

    users {
        uuid id PK "UUIDv7"
        citext email UK
        citext username UK
        text display_name
        text password_hash "argon2id PHC string"
        text role "USER | ADMIN"
        text status "active | suspended"
        timestamptz password_changed_at
        timestamptz created_at
        timestamptz updated_at
    }
    refresh_tokens {
        uuid id PK
        uuid user_id FK
        uuid family_id "session id (sid claim)"
        bytea token_hash UK "sha256(opaque token)"
        timestamptz expires_at
        timestamptz revoked_at
        text revoked_reason "rotated | logout | reuse_detected | password_change | suspended"
        uuid replaced_by
    }
    games {
        uuid id PK
        citext slug UK
        text name
        text scoring_strategy "best | cumulative (immutable)"
        bigint max_score "per-submission upper bound (immutable)"
        int global_weight "0..1000, 0 = excluded from global"
        text status "active | inactive"
    }
    score_submissions {
        uuid id PK
        uuid user_id FK
        uuid game_id FK
        bigint score
        text idempotency_key "UNIQUE (user_id, idempotency_key)"
        bytea request_hash
        timestamptz submitted_at "server clock, ms precision"
    }
    user_game_stats {
        uuid game_id PK
        text period_type PK "all | daily | weekly | monthly"
        date period_start PK
        uuid user_id PK
        bigint best_score
        timestamptz best_achieved_at
        bigint total_score
        timestamptz total_achieved_at
        int submission_count
    }
    outbox_events {
        bigint id PK
        text event_type
        jsonb payload
        text status "pending | processed | dead"
        int attempts
        timestamptz next_attempt_at
        timestamptz locked_until "lease"
        text last_error
    }
    leaderboard_snapshots {
        bigint id PK
        text scope "global | game"
        uuid game_id FK "nullable"
        text period_type
        date period_start
        date as_of
        uuid user_id FK
        int rank
        bigint score
    }
```

`user_game_stats` is the key table. Every submission upserts **four rows** in one
statement: `all` (period_start `1970-01-01`), plus the `daily`, `weekly` and `monthly`
rows for the submission's period. Each row holds *absolute* aggregates
(best/total plus the time each was reached). That gives us three things:

* the outbox event can carry absolute state instead of deltas, so applying it is idempotent;
* Redis can be rebuilt with a single indexed query per board;
* reports and archival never depend on Redis.

## 4. Redis key design

All keys belonging to one board share a **hash tag** (`{...}`), so the multi-key Lua
scripts stay valid under Redis Cluster.

| Key | Type | Purpose |
|---|---|---|
| `{leaderboard:global}` | ZSET | All-time global points (game boards store the *rank value*, see §5) |
| `{leaderboard:game:<game_id>}` | ZSET | All-time game board |
| `{leaderboard:daily:2026-12-14}` | ZSET | Global daily |
| `{leaderboard:weekly:2026-W51}` | ZSET | Global weekly (ISO week) |
| `{leaderboard:monthly:2026-12}` | ZSET | Global monthly |
| `{leaderboard:game:<id>:daily:2026-12-14}` | ZSET | Game daily (also `:weekly:`, `:monthly:`) |
| `{leaderboard:game:<id>:competition:<cid>}` | ZSET | Ad-hoc competition (see §6a); expires `ends_at` + `RETENTION_COMPETITION` |
| `<board>:m` | HASH | `user_id → current member` (member lookup for rank queries) |
| `<board>:c` | HASH | global boards only: `user_id:game_id → "value:contribution"` |
| `ratelimit:<policy>:<identity>` | STRING | GCRA theoretical arrival time |
| `auth:login_fail:<kind>:<id>` | STRING | brute-force counters |
| `auth:revoked_sid:<sid>` | STRING | access-token denylist (TTL = access token TTL) |
| channel `leaderboard:updates` | PUB/SUB | change notifications for SSE fan-out |

### Member encoding and deterministic tie-breaking

The ZSET **score is the exact integer value**. Redis stores scores as float64, and our
validation caps every value at 2^53−1, so the stored value is always exact. Ties are
broken through the **member** string:

```
member = printf("%013d|%s", 9999999999999 - achieved_at_unix_ms, user_id)
```

When scores are equal, `ZREVRANGE` orders members in reverse lexicographic order. A
smaller `achieved_at` gives a larger inverted prefix, so **the player who reached the
score first ranks higher**. If two players share the same millisecond, the higher
`user_id` (UUID byte order) wins. PostgreSQL reproduces exactly this ordering with
`ORDER BY value DESC, achieved_at ASC, user_id DESC`. Rebuilds, archives and reports
therefore agree with the live board.

Because the member changes whenever the tie-break timestamp changes, every board has
the `:m` hash that maps `user_id → member`. Rank lookups are a single read-only Lua
script: `HGET → ZREVRANK → ZSCORE → ZCARD [→ ZRANGE ... REV]`. That is O(log N), with
no scan.

## 5. Scoring and ranking algorithms

**Per-game value.** The strategy is chosen at game creation and is immutable.

* `best` (default): the leaderboard value is the highest single score. `achieved_at` is
  the first time that maximum was reached.
* `cumulative`: the value is the sum of all submissions. `achieved_at` is the time of the
  last submission that increased the total (a score of 0 does not move it).

**Validation.** A score is an integer `0 ≤ score ≤ game.max_score`. Games may set
`max_score ≤ 10^12`. Cumulative totals saturate at 2^53−1, the exact-float limit.
Games that need decimals use scaled integer units (for example milliseconds or
centi-points).

**Sort order (lower-is-better games).** Each game has an immutable `sort_order`.
`desc` (the default) means higher values rank first. `asc` means lower values rank
first, for times, strokes or moves. `asc` requires the `best` strategy, because a
cumulative total where lower is better has no meaning; both the API and a database
`CHECK` constraint enforce this. The implementation keeps one rule everywhere,
"higher rank value ranks first", through a single mapping:

```
rank_value = value          (desc)
rank_value = −value         (asc)
```

* **Redis** stores the rank value as the sorted-set score. The atomic scripts are
  unchanged: "only apply a strictly greater value" now means "only apply a strictly
  faster time", so a slower run never overwrites a personal best. The tie-break member
  works as before (the first to reach the time ranks higher). Readers negate scores
  back, using the direction carried on `domain.Board`.
* **PostgreSQL** keeps the minimum as `best_score` (`LEAST`), and every SQL ranking
  orders by the same `rank_value`. Rebuilds, reconciliation, the archive and reports
  therefore match Redis rank for rank.
* **API values** are always the real game values (e.g. `80000` ms), never negated.

**Global aggregation.** Each game normalises its value to points and contributes them
to the global board:

```
contribution(user, game) = floor(value × global_weight × 100 / max_score)
global_points(user)      = Σ contribution over games with global_weight > 0
```

With the default `global_weight = 100`, a perfect `best` score is worth **10,000
points**. This keeps a game scored 0–100 comparable with one scored 0–1,000,000.
For lower-is-better games, the distance below the bound earns the points:
`floor((max_score − value) × global_weight × 100 / max_score)`. A perfect 0 is worth
the full 10,000 points, and a value of `max_score` is worth 0.
Weight `0` excludes a game from global rankings. For cumulative games the contribution
grows without bound (10,000 points per max-score-equivalent), which is intentional and
documented. Users without any submission in a weighted game do not appear. The global
tie-break timestamp is the latest `achieved_at` across the user's contributing games,
i.e. "who reached their current total first".

**Incremental update (Lua, atomic).** The global contrib hash stores `value:contribution`
for each `(user, game)`. When an event arrives with a higher value for that game, the
script computes `delta = new_contribution − old_contribution`, rewrites the member, and
adds the delta. An equal or lower value is a no-op. Together with the absolute event
payload, this makes the update **idempotent and order-insensitive**.

**Percentile.** `percentile = 100 × (N − rank + 1) / N` is the share of players you are
at or above. Rank 1 of N gives 100. `rank` is 1-based.

## 6. Periods and time

* All period boundaries use one deployment-wide IANA zone, `LEADERBOARD_TIMEZONE`
  (default `UTC`). Changing it after go-live would split periods, so treat it as fixed.
* daily = `[00:00, 24:00)`, key `YYYY-MM-DD`; weekly = ISO-8601 week starting Monday,
  key `YYYY-Www` (ISO week-year, so `2027-W53`/`2026-W01` edge cases are correct);
  monthly = calendar month, key `YYYY-MM`.
* The period is decided by the **server receive time** (`submitted_at`, truncated to ms).
  Client timestamps are never trusted.
* Redis period keys get `PEXPIREAT` = period end + retention (daily 7 d, weekly 28 d,
  monthly 90 d). Expiry is used only for memory hygiene. History lives in PostgreSQL.
* The **archiver** waits until a period has been closed for a grace window (default
  5 min, long enough for in-flight outbox events). It then writes the final standings,
  computed *from PostgreSQL*, into `leaderboard_snapshots`. At each day close it also
  snapshots the all-time boards (global and per game) for rank history. Leaderboard
  endpoints fall back to the archive once a live key has expired.

## 6a. Ad-hoc competitions

A competition ranks **one game** over a custom window `[starts_at, ends_at)`, from
1 minute to 366 days, using exact RFC 3339 instants rather than calendar periods. Every
submission to the game whose server receive time falls inside the window counts
automatically, with no registration. The game's scoring strategy and sort order apply.

* **Storage:** `competition_entries` holds absolute per-player aggregates with the same
  columns and semantics as `user_game_stats`, so the shared ranking SQL applies
  unchanged. Final standings are permanent in PostgreSQL.
* **Write path:**
  1. Inside the submission transaction, take a **shared** per-game advisory lock.
  2. Read the live competitions of the game.
  3. Upsert their entries.
  4. Add each competition's absolute value to the `ScoreRecorded` event.

  The competition board is then an ordinary game board in Redis (period type
  `competition`), updated by the same Lua scripts with the same tie-breaks.
* **Create or re-window:**
  1. Take the game's **exclusive** lock. This waits for in-flight submissions, and later
     submissions see the new window.
  2. Recompute all entries from `score_submissions` in the window (backfill), so
     retroactive competitions work.
  3. Enqueue a `rebuild_requested{scope: competition}` event in the same transaction.

  An integration test races creation against concurrent submissions and checks that
  entries equal the aggregate over history.
* **Stale events:** an event records the competitions it belonged to *at submission
  time*. Before applying, workers (and rebuild replay) re-check membership against the
  competition's *current* window in one batched query. Values for deleted competitions,
  or windows that no longer contain the submission, are dropped, so an edit can never
  be undone by a late event.
* **Reads:** live from Redis until `ends_at + RETENTION_COMPETITION` (default 30 days),
  then from `competition_entries` (`source: "archive"`), for both pages and standings.
  The reconciler covers started, unexpired competition boards like any other board.
* **Suspension:** suspended users are removed from competition boards and restored on
  reactivation, exactly like period boards.

## 7. Write path and consistency

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant P as PostgreSQL
    participant W as Worker
    participant R as Redis
    C->>A: POST /games/{id}/scores (Idempotency-Key)
    A->>A: auth, rate limit, validate
    A->>P: BEGIN
    A->>P: INSERT score_submissions ON CONFLICT (user, key) DO NOTHING
    alt key already used
        A->>P: SELECT existing → compare request hash
        A-->>C: 200 replay (or 409 if payload differs)
    end
    A->>P: UPSERT user_game_stats ×4 RETURNING absolute state (row locks serialise same user+game)
    A->>P: INSERT outbox_events(score.submitted, absolute state) + pg_notify
    A->>P: COMMIT
    A->>R: fast path: apply event (idempotent Lua), mark processed (best effort)
    A-->>C: 201 {submission, stats, rank?}
    P-->>W: NOTIFY / poll tick
    W->>P: claim batch (FOR UPDATE SKIP LOCKED, lease)
    W->>R: pipeline Lua upserts for 8 boards per event
    W->>P: mark processed / backoff / dead-letter
    W->>R: PUBLISH leaderboard:updates
```

Failure analysis:

| Failure | Outcome |
|---|---|
| PostgreSQL commit fails | Nothing happened anywhere. The client gets an error and retries with the same Idempotency-Key. |
| Commit OK, fast-path Redis apply fails | The event stays `pending`. The worker applies it within milliseconds of recovery, after a NOTIFY or the next poll. The client already has its 201. |
| Worker crashes after the Redis apply, before marking processed | The lease expires, another worker reclaims the event and re-applies it. The apply is idempotent, so nothing is double-counted. |
| Redis down for a long time | Events retry with exponential backoff and jitter. After `OUTBOX_MAX_ATTEMPTS` they become `dead` (alerted) and can be retried from the admin API. |
| Redis data lost | The reconciler detects drift (ZCARD vs PG counts, top-K comparison) and rebuilds from PostgreSQL. |
| Rebuild races with live events | The board is built into temp keys from a PG snapshot and swapped in with an atomic `RENAME`. Every event not processed before the snapshot began is then replayed, which is safe because apply is idempotent. |

## 8. Read path

* Top-N and pages: `ZRANGE key start stop REV WITHSCORES` plus `ZCARD`, pipelined, then
  one batched `WHERE id = ANY($1)` lookup for usernames.
* User rank, score, percentile and neighbours: one `EVALSHA_RO` script, a single round trip.
* Real time: the worker publishes the changed board ids. Each API instance keeps **one**
  subscription and coalesces updates per board (at most one Redis read per board per
  `SSE_COALESCE_INTERVAL`), then fans the result out to its SSE clients through bounded
  per-client buffers. Slow clients are disconnected rather than allowed to block.

## 9. Concurrency and backpressure

* Same-user/same-game concurrent submissions are serialised by PostgreSQL row locks in
  the stats upsert. Different users never contend.
* Redis updates are single Lua scripts, so they are atomic per board.
* API: a max-in-flight load shedder returns `503` + `Retry-After`. Argon2id hashing is
  bounded by a semaphore, because it is memory-heavy. Request bodies are capped. Every
  outbound call carries a context deadline.
* Worker: a fixed batch size and fixed goroutine count, with a lease-based claim. Polling
  backs off when idle, and LISTEN/NOTIFY wakes it immediately on new work.
* Shutdown: on SIGTERM the server stops accepting connections, drains in-flight requests
  and SSE streams within `SHUTDOWN_TIMEOUT`, workers finish their current batch, then
  pools close.

## 10. API surface

The full specification is in [`api/openapi.yaml`](../api/openapi.yaml) (also served at
`GET /openapi.yaml`), with example requests in [`api-examples.md`](api-examples.md).
Everything is versioned under `/api/v1`.

| Area | Endpoints |
|---|---|
| Auth | `POST /auth/register`, `/auth/login`, `/auth/refresh`, `/auth/logout`, `/auth/logout-all` |
| Users | `GET/PATCH /users/me`, `POST /users/me/password`, `GET /users/me/games`, `GET /users/{id}/profile` |
| Games | `POST /games` (admin), `GET /games`, `GET /games/{id}`, `PATCH /games/{id}` (admin), `DELETE /games/{id}` (admin), `GET /games/{id}/stats` |
| Scores | `POST /games/{id}/scores`, `GET /games/{id}/scores/me`, `GET /games/{id}/scores/history` |
| Competitions | `GET /competitions`, `GET /competitions/{id}`, `POST`/`PATCH`/`DELETE` (admin) |
| Leaderboards | `GET /leaderboards/competitions/{id}`, `/{id}/me`, `/{id}/around-me`, `/{id}/stream`, `GET /leaderboards/global`, `/global/around-me`, `/global/stream`, `/games/{id}`, `/games/{id}/me`, `/games/{id}/around-me`, `/games/{id}/stream`, `/daily`, `/weekly`, `/monthly`, `/me`, `/me/history` |
| Reports (admin) | `GET /reports/top-players`, `/reports/games/{id}/top-players`, `/reports/competitions/{id}/top-players`, `/reports/export/csv` (`competition_id` optional) |
| Admin | `GET /admin/users`, `PATCH /admin/users/{id}`, `POST /admin/leaderboards/rebuild`, `GET /admin/outbox`, `POST /admin/outbox/{id}/retry` |
| Ops | `GET /health`, `GET /ready`, `GET /metrics` (separate port by default), `GET /openapi.yaml`, `GET /docs` (Swagger UI) |

## 11. Observability

* **Logs:** `log/slog` JSON. Each request is logged with `request_id`, `user_id`, method,
  route pattern, status, duration and bytes. A `ReplaceAttr` hook redacts
  passwords, tokens, secrets and authorization values.
* **Metrics:** Prometheus, `scoresync_*`, see [`operations.md`](operations.md#metrics).
  PostgreSQL query timing is keyed by a `-- name:` comment on every SQL statement, and
  Redis timing by command, both collected via driver hooks.
* **Tracing:** OpenTelemetry (OTLP/HTTP), enabled when `OTEL_EXPORTER_OTLP_ENDPOINT` is
  set. HTTP server spans, service spans, DB/Redis spans; the trace context is stored in
  each outbox event, so the worker's span links back to the originating request.
