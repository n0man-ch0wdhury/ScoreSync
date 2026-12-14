ALTER TABLE games
    DROP CONSTRAINT IF EXISTS games_sort_order_strategy_check,
    DROP CONSTRAINT IF EXISTS games_sort_order_check,
    DROP COLUMN IF EXISTS sort_order;
