DROP TABLE IF EXISTS admin_audit_log;
DROP TABLE IF EXISTS leaderboard_archive_runs;
DROP TABLE IF EXISTS leaderboard_snapshots;
DROP TRIGGER IF EXISTS outbox_events_notify_trg ON outbox_events;
DROP FUNCTION IF EXISTS outbox_events_notify();
DROP TABLE IF EXISTS outbox_events;
DROP TABLE IF EXISTS user_game_stats;
DROP TABLE IF EXISTS score_submissions;
DROP TABLE IF EXISTS games;
DROP TABLE IF EXISTS refresh_tokens;
DROP TABLE IF EXISTS users;
-- citext is intentionally left installed: other schemas in the database may use it.
