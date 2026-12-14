# Architecture Decisions

Each decision gives the context, what we chose, and the consequences, including what we
deliberately did **not** do. Part A answers the ten questions the project brief asked to
settle before implementation. Part B records the technology choices.

---

## Part A — Key questions

### A1. How are global scores calculated across games?

Each game normalises its leaderboard value into points:

```
contribution = floor(value × global_weight × 100 / max_score)
global       = Σ contributions over games with global_weight > 0
```

* `max_score` is the per-submission upper bound, so a perfect `best` score in a weight-100
  game is worth 10,000 points, however the game's raw scale is defined.
* `global_weight` (0–1000, default 100) lets operators favour flagship games, or exclude a
  game entirely with 0.
* Everything is integer arithmetic (`math/big` in Go, `numeric` in SQL), so Go, Lua and SQL
  agree bit-for-bit.
* **Extensibility:** the calculation is one pure function, `domain.Contribution`. A new
  policy (log scaling, rank-based points, per-season resets) replaces that function and the
  equivalent SQL expression, then runs a rebuild.
* **Trade-off:** in cumulative games the contribution grows without bound. That is
  intentional, since cumulative games reward grinding, and operators can tune it with
  `global_weight`.
* Changing `global_weight` enqueues a global rebuild. `max_score` and `scoring_strategy` are
  immutable after creation, because changing them would silently rewrite history.

### A2. How are ties resolved?

Higher value first. On equal values, **whoever reached the value first** ranks higher. If
the millisecond is identical too, the higher `user_id` wins, and UUIDv7 byte ordering makes
that fully deterministic.

This ordering is encoded into the Redis member (`inverted_ms|user_id`). Redis sorts equal
scores lexicographically, so no float tricks steal precision from the score itself. SQL
reproduces the same order with `ORDER BY value DESC, achieved_at ASC, user_id DESC`.
`submitted_at` is truncated to milliseconds before it is stored, so both stores compare the
same timestamps.

*Rejected:* packing score and time into one float64 (`score × 2^k + time`). With 53 bits of
mantissa, either scores are limited to about 2^21 or the time resolution becomes useless.

### A3. How are duplicate score events handled?

There are three layers of protection:

1. **The request.** `Idempotency-Key` is required on `POST /games/{id}/scores`. It is
   enforced by `UNIQUE (user_id, idempotency_key)`. A repeat with the same payload replays
   the original response (`200`, `Idempotent-Replayed: true`). A repeat with a different
   payload returns `409 idempotency_key_reused`. Concurrent duplicates serialise on the
   unique index.
2. **The event.** Outbox events carry *absolute* state, such as "best is now 9,120, reached
   at T", never "+120". The Lua scripts only apply a strictly greater value. Re-applying an
   event, or applying events out of order, is a no-op.
3. **The worker.** Claims are leases. If a worker crashes after applying but before
   acknowledging, another worker re-applies the event, which is safe because of layer 2.

### A4. What happens if PostgreSQL succeeds but Redis fails?

The commit is the moment of truth: the submission, the stats and the outbox event are
written atomically. After the commit, the API tries a best-effort fast-path apply to Redis.
If that fails, the request still returns `201`, and the response says the leaderboard update
is `pending`.

The worker retries with exponential backoff plus jitter (`OUTBOX_BASE_BACKOFF`, capped).
After `OUTBOX_MAX_ATTEMPTS` the event is marked `dead`. That raises an alert
(`ScoreSyncOutboxDeadLetters`), and an admin can retry it once Redis is healthy. No data is
lost, because PostgreSQL still holds everything and a rebuild can always regenerate Redis.
There are no distributed transactions and no dual writes without a recovery path.

### A5. How are Redis leaderboards rebuilt?

`LeaderboardRebuilder.Rebuild(board)` does the following:

1. Take a PostgreSQL advisory lock for the board, so only one rebuild runs at a time.
2. Record `t0` from the database clock, then read the board's rows in a `REPEATABLE READ`
   snapshot. Each board is one indexed query on `user_game_stats`, ordered and aggregated
   in SQL.
3. Stream the rows into temp keys that share the board's hash tag, in pipelined chunks.
4. Swap all the keys in with one `MULTI`/`RENAME` block. Readers never see a half-built board.
5. **Replay** every `score.submitted` event that was not processed before `t0`. Those events
   might have landed on the old keys during the build. Replaying is safe because apply is
   idempotent (A3).

Rebuilds can be triggered in three ways: by an admin (`POST /admin/leaderboards/rebuild`),
from the CLI (`scoresync rebuild`), or automatically by the **reconciler**. The reconciler
compares `ZCARD` with PostgreSQL participant counts and compares the top-K entries, then
rebuilds any board that has drifted. This also covers a cold or empty Redis after a disaster.

### A6. How do daily and weekly boundaries work?

* There is one deployment-wide IANA timezone, `LEADERBOARD_TIMEZONE`, defaulting to UTC.
  It is fixed at go-live.
* Daily periods run `[00:00, 24:00)` local time. Weekly periods are ISO-8601 weeks starting
  Monday, keyed by ISO week-year (`2026-W53` can contain early-January dates). Monthly
  periods are calendar months.
* DST is handled by computing boundaries with `time.Date` in the zone, never by adding
  24 hours, so 23-hour and 25-hour days are correct.
* The period is taken from **server receive time**. A request that starts before midnight
  and commits after midnight still counts for the day it was received. The archiver waits
  a grace window (5 min) before finalising a closed period.

### A7. How are historical rankings retrieved?

From PostgreSQL. Two sources:

* `user_game_stats` holds per-period aggregates forever. Any closed period, or any
  arbitrary day-granular date range, can be re-ranked in SQL. This is what reports use.
* `leaderboard_snapshots` holds frozen final standings for every closed
  daily/weekly/monthly board (global and per game), up to `ARCHIVE_TOP_N` rows per board.
  It also holds a daily `as_of` snapshot of every all-time board, which powers
  `/leaderboards/me/history` (rank over time).

The leaderboard endpoints serve live Redis data while the key exists. After that they fall
back to the archive, and the response says so with `"source": "archive"`. Redis TTLs are
used only to keep memory in check.

### A8. How can multiple API instances update the same leaderboard safely?

* PostgreSQL serialises the only true read-modify-write: the stats upsert. It does this with
  row locks from `INSERT … ON CONFLICT DO UPDATE`, so the result is computed under the lock
  and returned (`RETURNING`).
* Redis updates are single Lua scripts, atomic per board, carrying absolute monotonic values.
  Two instances applying any interleaving of events converge on the same final state.
* Workers claim events with `FOR UPDATE SKIP LOCKED` plus a lease, so replicas share load
  without double-claiming, and a dead replica's leases expire.
* Singleton jobs (archiver, reconciler, rebuild) take `pg_try_advisory_lock`, so running N
  worker replicas is safe.
* Rate limits and brute-force counters live in Redis, so the limits apply globally across
  instances rather than separately on each one.

### A9. How are score submissions protected against cheating?

What this codebase enforces:

* Identity comes only from the verified JWT. The request body has no `user_id`, so a client
  cannot write another user's score. Suspended users are rejected.
* Server-side validation: an integer value, `0 ≤ score ≤ max_score`, and the game must be
  active.
* The server assigns the submission time. Client clocks are ignored.
* A per-user score rate limit (GCRA in Redis), plus the global per-IP limit and a
  load shedder.
* Required idempotency keys stop replay amplification.
* A full audit trail: every submission is stored with its request hash and client IP.
* Admins can suspend an account. Suspension revokes all of that user's sessions and removes
  them from every leaderboard through the outbox, and rebuilds exclude them.

What a real game would additionally need (documented, out of scope):

* **Authoritative game servers.** Clients should never report scores at all. The game
  server, using a service credential, submits the result of a match it simulated. This is
  the only robust defence.
* **Signed score attestations.** If scores must come from clients, the game server issues a
  session nonce at match start and the client returns an HMAC or Ed25519 signature over
  `(user, game, nonce, score, duration)`. Each nonce is single-use and bound to a time window.
* **Replay and telemetry validation.** Re-simulate deterministic inputs, or check that
  score-per-second is physically plausible.
* **Statistical anomaly detection.** Flag z-score outliers against the game's distribution
  and sudden jumps from a user's history, and route them to manual review before they hit
  the public boards (shadow leaderboards).
* **Device and account signals**: attestation (Play Integrity / App Attest), account age,
  and multi-account detection.

### A10. How does the application scale horizontally?

* **API instances are stateless.** Sessions live in PostgreSQL and Redis. The SSE hub keeps
  one Redis subscription per instance and coalesces reads per board, so Redis load is
  proportional to *boards × instances*, not to connected clients.
* **Workers scale out** through `SKIP LOCKED` leases. Throughput is bounded by Redis
  pipelining, and there are about 8 scripts per event in one round trip per batch.
* **Redis.** Keys are hash-tagged per board, so the same code runs on Redis Cluster, with
  boards spread across shards. Read-only rank scripts use `EVALSHA_RO`, so they can be
  served by replicas.
* **PostgreSQL.** The write path is three statements in one transaction. For larger scale:
  read replicas for reports and profile reads, monthly range partitioning of
  `score_submissions` (append-only, and the largest table), and PgBouncer in transaction
  mode. The code avoids session state except for the worker's dedicated LISTEN connection.
* **Hot keys.** A single extremely hot game board is bounded by one Redis shard, which
  handles roughly 100k+ simple ops/s. Beyond that, the next step is sharding the board by
  `user_id` hash into N sub-boards with a merge-on-read top-N. We have not built that.

### A11. How do ad-hoc competitions stay consistent?

* Competitions are another kind of game board, reusing the Lua scripts, member
  encoding, rebuilder and reconciler, rather than a parallel ranking system.
* Membership is decided in the submission transaction under a **shared** per-game
  advisory lock. Creating a competition or changing its window holds the lock
  **exclusively**, then recomputes entries from history. Because of the lock, the
  recompute can neither miss nor double-count a submission that is in flight.
  Submissions only take the lock shared, so they never block each other.
* Events carry membership as of submission time, and workers re-validate it against the
  current window before applying. This makes window edits and deletions safe against
  late or replayed events.
* *Rejected:* computing competition boards on the fly from `score_submissions`. That
  is correct but O(n) per read, and it loses the real-time sorted-set path.

---

## Part B — Technology decisions

### B1. Go 1.26, single binary with subcommands

One artifact and one image: `api`, `worker`, `migrate`, `seed`, `rebuild` and
`create-admin` share configuration and wiring. Compose runs the same image with
different commands.

### B2. Router: **chi** (over Gin)

chi is a thin layer on `net/http`. Handlers are plain `http.HandlerFunc`, middleware is
`func(http.Handler) http.Handler`, and the stdlib `httptest`, `http.ResponseController`
(needed for SSE flushing and per-request deadlines) and the wider ecosystem work unchanged.
Its route patterns give us low-cardinality metric labels. Gin's custom `*gin.Context`,
custom binding/validation layer and its own `ResponseWriter` wrapper add coupling that we
do not need.

*Considered:* the Go 1.22+ stdlib `ServeMux`, which has method and wildcard patterns. It
lacks route groups with scoped middleware and a matched-pattern API that is convenient for
metrics, and chi costs almost nothing on top of it.

### B3. PostgreSQL via **pgx v5** (no ORM)

Hand-written SQL in the repositories. Every statement starts with a `-- name: X` comment,
which the pgx `QueryTracer` uses for metrics and span names. pgxpool provides pooling.
pgx's native `LISTEN/NOTIFY` support drives the outbox wakeup.

*Rejected:* ORMs (hidden queries, poor control over locking and `ON CONFLICT`). sqlc would
be a fine addition later, but it is an extra code-generation step.

### B4. Migrations: a small embedded migrator

About 150 lines. Versioned `NNNN_name.up.sql`/`.down.sql` files are embedded with
`embed.FS`. Each migration is applied in a transaction, serialised by
`pg_advisory_lock`, and tracked in `schema_migrations`. `golang-migrate` would add a large
dependency tree for the same behaviour.

### B5. Redis via **go-redis v9**

It supports scripts (`EVALSHA` with `NOSCRIPT` fallback, and `EVALSHA_RO`), pipelining,
Pub/Sub, connection pooling and hooks, which we use for metrics and tracing. We target
Redis 7.2+/8, which provides `ZRANGE … REV`, `EVAL_RO` and the `no-writes` script flag.

Redis is configured with AOF (`everysec`) plus RDB, and **`maxmemory-policy noeviction`**.
Eviction would silently corrupt rankings, whereas noeviction fails loudly and the outbox
retries.

### B6. Security primitives

* **Argon2id** (`golang.org/x/crypto/argon2`) with the OWASP baseline `m=19 MiB, t=2, p=1`,
  configurable. Hashes are stored as PHC strings, so the parameters can be raised later
  without breaking existing hashes; old hashes are transparently re-hashed on login.
  Hashing runs behind a concurrency semaphore. Logins for unknown emails still run a dummy
  hash, so response timing does not reveal which emails exist.
* **JWT** (`golang-jwt/jwt/v5`): HS256 access tokens (15 min). The algorithm is pinned, and
  `iss`, `aud` and `exp` are validated. A `sid` claim names the refresh-token family.
* **Refresh tokens** are opaque 256-bit random values. Only `sha256(token)` is stored. Every
  use **rotates** the token. Presenting an already-rotated token is treated as theft: the
  whole family is revoked, and its `sid` is added to the access-token denylist.
* The denylist check **fails open** when Redis is unreachable, and this is logged and
  counted in a metric. Its only job is to cut short the ≤15-minute lifetime of access
  tokens after a logout. Refresh tokens, the long-lived credential, are always enforced in
  PostgreSQL. Failing closed would make a Redis outage take down the whole API, including
  score submission, which the outbox is designed to keep working.

### B7. Rate limiting: GCRA in Redis (Lua)

It is a single key per identity, with O(1) work, exact burst semantics and a computable
`Retry-After`. Being shared across instances is the reason it lives in Redis. The policies
are global per-IP, auth per-IP, and score submission per user. Brute-force protection is a
separate failure counter per account and per IP, with a temporary lockout. Like the
denylist, the limiter fails open when Redis is unavailable, and this is counted.

### B8. Observability

`log/slog` (stdlib, JSON), `prometheus/client_golang`, and the OpenTelemetry SDK with the
OTLP/HTTP exporter. Tracing is off unless an endpoint is configured, so there is no cost by
default. We wrote our own pgx tracer and go-redis hook rather than pulling in more contrib
modules.

### B9. Validation without reflection

Request DTOs are validated by explicit `Validate()` functions that return field-level
errors. Rules live in `domain` (username, email, score). This avoids struct-tag validation
frameworks, and the rules are directly unit-testable.

### B10. IDs: UUIDv7

UUIDv7 keys are time-ordered, so B-tree index inserts stay local. They are not
enumerable, which avoids IDOR-by-increment. They are generated in Go.

### B11. Testing

Unit tests for pure logic. Integration tests in `tests/integration` run against real
PostgreSQL 18 and Redis 8 through **testcontainers-go**. One container pair is shared per
package, and tables and keys are reset between tests. Benchmarks run against the same
containers. The full suite runs with `-race`.

---

## Assumptions (explicit defaults for ambiguous requirements)

| Topic | Assumption |
|---|---|
| Score type | Non-negative integers. Decimals are expressed in scaled units. |
| Ordering | Per game: `sort_order` `desc` (higher is better, default) or `asc` (lower is better, `best` strategy only). Immutable after creation. |
| Idempotency key | Required on score submission (1–128 chars, scoped per user, retained with the submission permanently). |
| Leaderboard reads | Public (no auth). `/me` variants require auth. Rate-limited per IP. |
| Reports | ADMIN only. They expose per-user activity (submission counts). |
| Competitions | Both are supported. Calendar periods (daily/weekly/monthly) work as competitions, and so do ad-hoc competitions over a custom window, for one game each. Every in-window submission counts, with no registration. Multi-game ad-hoc competitions are future work. |
| Game deletion | `DELETE` is allowed only when the game has no submissions (otherwise `409`, deactivate instead). History is never destroyed. |
| Account statuses | `active` and `suspended`. Self-service account deletion (GDPR) is future work. |
| Refresh transport | JSON body. A cookie-based variant for browsers is future work. |
| Concurrent refresh | Strict rotation. Two simultaneous refreshes with the same token revoke the family, and the client must log in again. Security takes priority over convenience. |
