-- ScoreSync initial schema.
-- PostgreSQL is the source of truth; Redis is derived state rebuilt from these tables.

CREATE EXTENSION IF NOT EXISTS citext;

-- ---------------------------------------------------------------------------
-- Identity
-- ---------------------------------------------------------------------------
CREATE TABLE users (
    id                  uuid        PRIMARY KEY,
    email               citext      NOT NULL,
    username            citext      NOT NULL,
    display_name        text        NOT NULL DEFAULT '',
    password_hash       text        NOT NULL,
    role                text        NOT NULL DEFAULT 'USER',
    status              text        NOT NULL DEFAULT 'active',
    password_changed_at timestamptz NOT NULL DEFAULT now(),
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT users_email_key        UNIQUE (email),
    CONSTRAINT users_username_key     UNIQUE (username),
    CONSTRAINT users_role_check       CHECK (role IN ('USER', 'ADMIN')),
    CONSTRAINT users_status_check     CHECK (status IN ('active', 'suspended')),
    CONSTRAINT users_email_len        CHECK (char_length(email) BETWEEN 3 AND 254),
    CONSTRAINT users_username_len     CHECK (char_length(username) BETWEEN 3 AND 32),
    CONSTRAINT users_display_name_len CHECK (char_length(display_name) <= 64)
);
-- Admin listing (keyset pagination, newest first).
CREATE INDEX users_created_idx ON users (created_at DESC, id DESC);

CREATE TABLE refresh_tokens (
    id             uuid        PRIMARY KEY,
    user_id        uuid        NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    family_id      uuid        NOT NULL,
    token_hash     bytea       NOT NULL,
    expires_at     timestamptz NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    revoked_at     timestamptz,
    revoked_reason text,
    replaced_by    uuid        REFERENCES refresh_tokens (id) ON DELETE SET NULL,
    user_agent     text,
    ip             inet,
    CONSTRAINT refresh_tokens_hash_key UNIQUE (token_hash),
    CONSTRAINT refresh_tokens_reason_check CHECK (
        revoked_reason IS NULL OR revoked_reason IN
        ('rotated', 'logout', 'reuse_detected', 'password_change', 'suspended', 'logout_all')
    )
);
CREATE INDEX refresh_tokens_user_active_idx ON refresh_tokens (user_id) WHERE revoked_at IS NULL;
CREATE INDEX refresh_tokens_family_idx      ON refresh_tokens (family_id);
CREATE INDEX refresh_tokens_expires_idx     ON refresh_tokens (expires_at);
CREATE INDEX refresh_tokens_replaced_by_idx ON refresh_tokens (replaced_by) WHERE replaced_by IS NOT NULL;

-- ---------------------------------------------------------------------------
-- Games
-- ---------------------------------------------------------------------------
CREATE TABLE games (
    id               uuid        PRIMARY KEY,
    slug             citext      NOT NULL,
    name             text        NOT NULL,
    description      text        NOT NULL DEFAULT '',
    scoring_strategy text        NOT NULL,
    max_score        bigint      NOT NULL,
    global_weight    integer     NOT NULL DEFAULT 100,
    status           text        NOT NULL DEFAULT 'active',
    created_by       uuid        REFERENCES users (id) ON DELETE SET NULL,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT games_slug_key        UNIQUE (slug),
    CONSTRAINT games_name_len        CHECK (char_length(name) BETWEEN 1 AND 100),
    CONSTRAINT games_description_len CHECK (char_length(description) <= 2000),
    CONSTRAINT games_strategy_check  CHECK (scoring_strategy IN ('best', 'cumulative')),
    CONSTRAINT games_max_score_check CHECK (max_score > 0 AND max_score <= 1000000000000),
    CONSTRAINT games_weight_check    CHECK (global_weight BETWEEN 0 AND 1000),
    CONSTRAINT games_status_check    CHECK (status IN ('active', 'inactive'))
);
CREATE INDEX games_list_idx       ON games (created_at DESC, id DESC);
CREATE INDEX games_created_by_idx ON games (created_by);

-- ---------------------------------------------------------------------------
-- Scores
-- ---------------------------------------------------------------------------
-- Append-only audit trail of every accepted submission. Candidate for monthly
-- range partitioning on submitted_at at large scale (see architecture-decisions A10).
CREATE TABLE score_submissions (
    id              uuid        PRIMARY KEY,
    user_id         uuid        NOT NULL REFERENCES users (id) ON DELETE RESTRICT,
    game_id         uuid        NOT NULL REFERENCES games (id) ON DELETE RESTRICT,
    score           bigint      NOT NULL,
    idempotency_key text        NOT NULL,
    request_hash    bytea       NOT NULL,
    client_ip       inet,
    submitted_at    timestamptz NOT NULL,
    CONSTRAINT score_submissions_score_check CHECK (score >= 0),
    CONSTRAINT score_submissions_key_len     CHECK (char_length(idempotency_key) BETWEEN 1 AND 128),
    -- Idempotency scope is per user: one key can never produce two submissions.
    CONSTRAINT score_submissions_idempotency_key UNIQUE (user_id, idempotency_key)
);
CREATE INDEX score_submissions_history_idx   ON score_submissions (user_id, game_id, submitted_at DESC, id DESC);
CREATE INDEX score_submissions_game_time_idx ON score_submissions (game_id, submitted_at);

-- Absolute per-period aggregates. One row per (game, period, user).
-- period_type 'all' uses period_start = 1970-01-01.
-- *_achieved_at = when the current value was first reached (tie-break key).
CREATE TABLE user_game_stats (
    game_id            uuid        NOT NULL REFERENCES games (id) ON DELETE RESTRICT,
    period_type        text        NOT NULL,
    period_start       date        NOT NULL,
    user_id            uuid        NOT NULL REFERENCES users (id) ON DELETE RESTRICT,
    best_score         bigint      NOT NULL,
    best_achieved_at   timestamptz NOT NULL,
    total_score        bigint      NOT NULL,
    total_achieved_at  timestamptz NOT NULL,
    submission_count   integer     NOT NULL,
    first_submitted_at timestamptz NOT NULL,
    last_submitted_at  timestamptz NOT NULL,
    PRIMARY KEY (game_id, period_type, period_start, user_id),
    CONSTRAINT user_game_stats_period_check CHECK (period_type IN ('all', 'daily', 'weekly', 'monthly')),
    CONSTRAINT user_game_stats_best_check   CHECK (best_score >= 0),
    CONSTRAINT user_game_stats_total_check  CHECK (total_score >= 0 AND total_score <= 9007199254740991),
    CONSTRAINT user_game_stats_count_check  CHECK (submission_count > 0)
);
-- "My games", suspension cleanup.
CREATE INDEX user_game_stats_user_idx   ON user_game_stats (user_id, period_type, period_start);
-- Cross-game reports over date ranges.
CREATE INDEX user_game_stats_period_idx ON user_game_stats (period_type, period_start);

-- ---------------------------------------------------------------------------
-- Transactional outbox
-- ---------------------------------------------------------------------------
CREATE TABLE outbox_events (
    id              bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_type      text        NOT NULL,
    payload         jsonb       NOT NULL,
    headers         jsonb       NOT NULL DEFAULT '{}'::jsonb,
    status          text        NOT NULL DEFAULT 'pending',
    attempts        integer     NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    locked_until    timestamptz,
    last_error      text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    processed_at    timestamptz,
    CONSTRAINT outbox_events_status_check CHECK (status IN ('pending', 'processed', 'dead'))
);
CREATE INDEX outbox_events_pending_idx   ON outbox_events (next_attempt_at, id) WHERE status = 'pending';
CREATE INDEX outbox_events_processed_idx ON outbox_events (processed_at)        WHERE status = 'processed';
CREATE INDEX outbox_events_dead_idx      ON outbox_events (id)                  WHERE status = 'dead';

-- Wake LISTENing workers on commit. Statement-level so a multi-row insert
-- produces one notification; NOTIFY is delivered only if the transaction commits.
CREATE FUNCTION outbox_events_notify() RETURNS trigger
    LANGUAGE plpgsql AS
$$
BEGIN
    PERFORM pg_notify('outbox_events', '');
    RETURN NULL;
END;
$$;

CREATE TRIGGER outbox_events_notify_trg
    AFTER INSERT ON outbox_events
    FOR EACH STATEMENT EXECUTE FUNCTION outbox_events_notify();

-- ---------------------------------------------------------------------------
-- History
-- ---------------------------------------------------------------------------
-- Frozen standings: final results of closed periods, and daily as-of snapshots
-- of the all-time boards (rank history).
CREATE TABLE leaderboard_snapshots (
    id           bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    scope        text        NOT NULL,
    game_id      uuid        REFERENCES games (id) ON DELETE CASCADE,
    period_type  text        NOT NULL,
    period_start date        NOT NULL,
    as_of        date        NOT NULL,
    rank         integer     NOT NULL,
    user_id      uuid        NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    score        bigint      NOT NULL,
    achieved_at  timestamptz NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT leaderboard_snapshots_scope_check  CHECK (scope IN ('global', 'game')),
    CONSTRAINT leaderboard_snapshots_scope_game   CHECK ((scope = 'global') = (game_id IS NULL)),
    CONSTRAINT leaderboard_snapshots_period_check CHECK (period_type IN ('all', 'daily', 'weekly', 'monthly')),
    CONSTRAINT leaderboard_snapshots_rank_check   CHECK (rank > 0)
);
CREATE UNIQUE INDEX leaderboard_snapshots_rank_key
    ON leaderboard_snapshots (scope, game_id, period_type, period_start, as_of, rank) NULLS NOT DISTINCT;
CREATE INDEX leaderboard_snapshots_user_idx
    ON leaderboard_snapshots (user_id, scope, period_type, as_of);
CREATE INDEX leaderboard_snapshots_game_idx
    ON leaderboard_snapshots (game_id) WHERE game_id IS NOT NULL;

-- Idempotency ledger for the archiver.
CREATE TABLE leaderboard_archive_runs (
    period_type  text        NOT NULL,
    period_start date        NOT NULL,
    as_of        date        NOT NULL,
    boards       integer     NOT NULL,
    rows_written integer     NOT NULL,
    completed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (period_type, period_start, as_of)
);

-- ---------------------------------------------------------------------------
-- Administrative audit trail
-- ---------------------------------------------------------------------------
CREATE TABLE admin_audit_log (
    id          bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    actor_id    uuid        REFERENCES users (id) ON DELETE SET NULL,
    action      text        NOT NULL,
    target_type text        NOT NULL,
    target_id   text        NOT NULL,
    details     jsonb       NOT NULL DEFAULT '{}'::jsonb,
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX admin_audit_log_target_idx ON admin_audit_log (target_type, target_id, created_at DESC);
CREATE INDEX admin_audit_log_actor_idx  ON admin_audit_log (actor_id);
