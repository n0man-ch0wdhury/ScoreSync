-- Lower-is-better games (times, strokes, moves).
-- 'desc' = higher value ranks first (all existing games), 'asc' = lower first.
-- Immutable after creation, like scoring_strategy and max_score.
ALTER TABLE games
    ADD COLUMN sort_order text NOT NULL DEFAULT 'desc',
    ADD CONSTRAINT games_sort_order_check CHECK (sort_order IN ('desc', 'asc')),
    -- A cumulative total where lower is better has no sensible meaning.
    ADD CONSTRAINT games_sort_order_strategy_check CHECK (sort_order = 'desc' OR scoring_strategy = 'best');
