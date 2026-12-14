-- Ad-hoc competitions: one game ranked over a custom window [starts_at, ends_at).
CREATE TABLE competitions (
    id          uuid        PRIMARY KEY,
    game_id     uuid        NOT NULL REFERENCES games (id) ON DELETE RESTRICT,
    slug        citext      NOT NULL,
    name        text        NOT NULL,
    description text        NOT NULL DEFAULT '',
    starts_at   timestamptz NOT NULL,
    ends_at     timestamptz NOT NULL,
    created_by  uuid        REFERENCES users (id) ON DELETE SET NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT competitions_slug_key        UNIQUE (slug),
    CONSTRAINT competitions_name_len        CHECK (char_length(name) BETWEEN 1 AND 100),
    CONSTRAINT competitions_description_len CHECK (char_length(description) <= 2000),
    CONSTRAINT competitions_window_check    CHECK (ends_at >= starts_at + interval '1 minute'
                                                   AND ends_at <= starts_at + interval '366 days')
);
-- "Live competitions of this game at time t" (every submission) and listings.
CREATE INDEX competitions_game_window_idx ON competitions (game_id, starts_at, ends_at);
CREATE INDEX competitions_list_idx        ON competitions (starts_at DESC, id DESC);
CREATE INDEX competitions_created_by_idx  ON competitions (created_by);

-- Absolute per-player aggregates inside a competition window; same shape and
-- semantics as user_game_stats so the shared ranking SQL applies unchanged.
-- Final standings are therefore permanent and never depend on Redis.
CREATE TABLE competition_entries (
    competition_id     uuid        NOT NULL REFERENCES competitions (id) ON DELETE CASCADE,
    user_id            uuid        NOT NULL REFERENCES users (id) ON DELETE RESTRICT,
    game_id            uuid        NOT NULL REFERENCES games (id) ON DELETE RESTRICT,
    best_score         bigint      NOT NULL,
    best_achieved_at   timestamptz NOT NULL,
    total_score        bigint      NOT NULL,
    total_achieved_at  timestamptz NOT NULL,
    submission_count   integer     NOT NULL,
    first_submitted_at timestamptz NOT NULL,
    last_submitted_at  timestamptz NOT NULL,
    PRIMARY KEY (competition_id, user_id),
    CONSTRAINT competition_entries_best_check  CHECK (best_score >= 0),
    CONSTRAINT competition_entries_total_check CHECK (total_score >= 0 AND total_score <= 9007199254740991),
    CONSTRAINT competition_entries_count_check CHECK (submission_count > 0)
);
CREATE INDEX competition_entries_user_idx ON competition_entries (user_id);
CREATE INDEX competition_entries_game_idx ON competition_entries (game_id);
