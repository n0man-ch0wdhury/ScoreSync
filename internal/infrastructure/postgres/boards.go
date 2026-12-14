package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

// Shared SQL fragments. They are the single SQL definition of the ranking
// rules and must stay equivalent to domain.Stats.LeaderboardValue,
// domain.RankValue, domain.GamePoints and the Redis member ordering:
//
//	ORDER BY rank_value DESC, achieved_at ASC, user_id DESC
//
// rank_value is the game value, negated for lower-is-better games, which is
// exactly what Redis stores as the sorted-set score.
// boardRowsFrom joins an aggregate row (alias s: user_game_stats or
// competition_entries, which share their columns) with its game (g) and
// requires an active user; suspended users never appear on any board.
func boardRowsFrom(table string) string {
	return `
FROM ` + table + ` s
JOIN games g ON g.id = s.game_id
JOIN users u ON u.id = s.user_id AND u.status = 'active'
CROSS JOIN LATERAL (
    SELECT CASE WHEN g.scoring_strategy = 'cumulative' THEN s.total_score ELSE s.best_score END AS value,
           CASE WHEN g.scoring_strategy = 'cumulative' THEN s.total_score
                WHEN g.sort_order = 'asc' THEN -s.best_score
                ELSE s.best_score END AS rank_value,
           CASE WHEN g.scoring_strategy = 'cumulative' THEN s.total_achieved_at ELSE s.best_achieved_at END AS achieved_at,
           g.sort_order = 'asc' AS lower_is_better
) v`
}

var (
	boardRows       = boardRowsFrom("user_game_stats")
	competitionRows = boardRowsFrom("competition_entries")
)

const (
	// Global points: lower-is-better games score the distance below max_score.
	contributionExpr = `LEAST(floor((CASE WHEN g.sort_order = 'asc' THEN GREATEST(g.max_score - v.value, 0) ELSE v.value END)::numeric
        * g.global_weight * 100 / g.max_score), 9007199254740991)::bigint`

	// rankOrder orders aggregated global rows (value = points, always higher first).
	rankOrder = `ORDER BY value DESC, achieved_at ASC, user_id DESC`
)

// gameBoardSQL returns the FROM clause, filter and arguments selecting one
// game board's rows: a calendar period of user_game_stats, or a
// competition's entries. Placeholders start at $1.
func gameBoardSQL(b domain.Board) (name, from, where string, args []any) {
	if b.Period.Type == domain.PeriodCompetition {
		return "Competition", competitionRows, "s.competition_id = $1", []any{b.Period.Key}
	}
	pt, start := periodArgs(b)
	return "Game", boardRows, "s.game_id = $1 AND s.period_type = $2 AND s.period_start = $3", []any{b.GameID, pt, start}
}

// BoardRepo implements application.BoardSource, reading boards from the
// source of truth for rebuilds and reconciliation.
type BoardRepo struct{ db *DB }

func NewBoardRepo(db *DB) *BoardRepo { return &BoardRepo{db: db} }

func periodArgs(b domain.Board) (string, time.Time) {
	return string(b.Period.Type), b.Period.StartDate
}

// Stream reads the board inside a REPEATABLE READ READ ONLY transaction, so
// every row comes from one snapshot, and returns the transaction's start
// time (now() is fixed for the transaction) as the replay watermark.
func (r *BoardRepo) Stream(ctx context.Context, b domain.Board, fn func(application.SeedRow) error) (time.Time, error) {
	var t0 time.Time
	err := pgx.BeginTxFunc(ctx, r.db.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, "-- name: SnapshotTime\nSELECT now()").Scan(&t0); err != nil {
			return err
		}
		pt, start := periodArgs(b)
		var rows pgx.Rows
		var err error
		if b.Scope == domain.ScopeGlobal {
			rows, err = tx.Query(ctx, `-- name: StreamGlobalBoard
SELECT s.user_id, s.game_id, v.value, v.achieved_at, v.lower_is_better, `+contributionExpr+boardRows+`
WHERE s.period_type = $1 AND s.period_start = $2 AND g.global_weight > 0
ORDER BY s.user_id`, pt, start)
		} else {
			name, from, where, args := gameBoardSQL(b)
			rows, err = tx.Query(ctx, `-- name: Stream`+name+`Board
SELECT s.user_id, v.value, v.achieved_at, v.lower_is_better`+from+`
WHERE `+where, args...)
		}
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var row application.SeedRow
			if b.Scope == domain.ScopeGlobal {
				err = rows.Scan(&row.UserID, &row.GameID, &row.Value, &row.AchievedAt, &row.LowerIsBetter, &row.Contribution)
			} else {
				err = rows.Scan(&row.UserID, &row.Value, &row.AchievedAt, &row.LowerIsBetter)
			}
			if err != nil {
				return err
			}
			row.Value = min(row.Value, domain.MaxExactScore)
			if err := fn(row); err != nil {
				return err
			}
		}
		return rows.Err()
	})
	if err != nil {
		return time.Time{}, fmt.Errorf("stream board %s: %w", b, err)
	}
	return t0, nil
}

// Count returns the number of players PostgreSQL places on the board.
func (r *BoardRepo) Count(ctx context.Context, b domain.Board) (int64, error) {
	pt, start := periodArgs(b)
	var n int64
	var err error
	if b.Scope == domain.ScopeGlobal {
		err = r.db.q(ctx).QueryRow(ctx, `-- name: CountGlobalBoard
SELECT count(DISTINCT s.user_id)`+boardRows+`
WHERE s.period_type = $1 AND s.period_start = $2 AND g.global_weight > 0`, pt, start).Scan(&n)
	} else {
		name, from, where, args := gameBoardSQL(b)
		err = r.db.q(ctx).QueryRow(ctx, `-- name: Count`+name+`Board
SELECT count(*)`+from+`
WHERE `+where, args...).Scan(&n)
	}
	return n, mapErr("count board", err)
}

// TopK computes the top k of a board in SQL with the same ordering as Redis.
func (r *BoardRepo) TopK(ctx context.Context, b domain.Board, k int) ([]domain.Entry, error) {
	pt, start := periodArgs(b)
	var rows pgx.Rows
	var err error
	if b.Scope == domain.ScopeGlobal {
		rows, err = r.db.q(ctx).Query(ctx, `-- name: TopKGlobal
SELECT user_id, value, achieved_at FROM (
    SELECT s.user_id,
           LEAST(sum(`+contributionExpr+`), 9007199254740991)::bigint AS value,
           max(v.achieved_at) AS achieved_at`+boardRows+`
    WHERE s.period_type = $1 AND s.period_start = $2 AND g.global_weight > 0
    GROUP BY s.user_id
) agg `+rankOrder+` LIMIT $3`, pt, start, k)
	} else {
		name, from, where, args := gameBoardSQL(b)
		rows, err = r.db.q(ctx).Query(ctx, `-- name: TopK`+name+`
SELECT s.user_id, v.value, v.achieved_at`+from+`
WHERE `+where+`
ORDER BY v.rank_value DESC, v.achieved_at ASC, s.user_id DESC LIMIT $`+fmt.Sprint(len(args)+1), append(args, k)...)
	}
	if err != nil {
		return nil, mapErr("top k", err)
	}
	defer rows.Close()
	var out []domain.Entry
	for rows.Next() {
		var e domain.Entry
		if err := rows.Scan(&e.UserID, &e.Score, &e.AchievedAt); err != nil {
			return nil, mapErr("scan top k", err)
		}
		e.Rank = int64(len(out) + 1)
		out = append(out, e)
	}
	return out, mapErr("top k", rows.Err())
}

// ArchiveRepo implements application.ArchiveRepository.
type ArchiveRepo struct{ db *DB }

func NewArchiveRepo(db *DB) *ArchiveRepo { return &ArchiveRepo{db: db} }

// ArchivePeriod freezes the final (or as-of) standings of every board of a
// period. The ledger row is inserted first in the same transaction: a
// concurrent archiver blocks on its primary key and then skips.
func (r *ArchiveRepo) ArchivePeriod(ctx context.Context, p domain.Period, asOf time.Time, topN int) (bool, int, int, error) {
	pt, start := string(p.Type), p.StartDate
	var boards, rowsWritten int
	done := false
	err := r.db.WithinTx(ctx, func(ctx context.Context) error {
		q := r.db.q(ctx)
		tag, err := q.Exec(ctx, `-- name: ClaimArchiveRun
INSERT INTO leaderboard_archive_runs (period_type, period_start, as_of, boards, rows_written)
VALUES ($1, $2, $3, 0, 0) ON CONFLICT DO NOTHING`, pt, start, asOf)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return nil // already archived
		}
		done = true

		var gameRows, gameBoards int
		if err := q.QueryRow(ctx, `-- name: ArchiveGameBoards
WITH ranked AS (
    SELECT s.game_id, s.user_id, v.value, v.achieved_at,
           row_number() OVER (PARTITION BY s.game_id ORDER BY v.rank_value DESC, v.achieved_at ASC, s.user_id DESC) AS rn`+boardRows+`
    WHERE s.period_type = $1 AND s.period_start = $2
), ins AS (
    INSERT INTO leaderboard_snapshots (scope, game_id, period_type, period_start, as_of, rank, user_id, score, achieved_at)
    SELECT 'game', game_id, $1, $2, $3, rn, user_id, value, achieved_at FROM ranked WHERE rn <= $4
    RETURNING game_id
)
SELECT count(*), count(DISTINCT game_id) FROM ins`, pt, start, asOf, topN).Scan(&gameRows, &gameBoards); err != nil {
			return err
		}

		var globalRows int
		if err := q.QueryRow(ctx, `-- name: ArchiveGlobalBoard
WITH agg AS (
    SELECT s.user_id,
           LEAST(sum(`+contributionExpr+`), 9007199254740991)::bigint AS value,
           max(v.achieved_at) AS achieved_at`+boardRows+`
    WHERE s.period_type = $1 AND s.period_start = $2 AND g.global_weight > 0
    GROUP BY s.user_id
), ranked AS (
    SELECT user_id, value, achieved_at, row_number() OVER (`+rankOrder+`) AS rn FROM agg
), ins AS (
    INSERT INTO leaderboard_snapshots (scope, game_id, period_type, period_start, as_of, rank, user_id, score, achieved_at)
    SELECT 'global', NULL, $1, $2, $3, rn, user_id, value, achieved_at FROM ranked WHERE rn <= $4
    RETURNING 1
)
SELECT count(*) FROM ins`, pt, start, asOf, topN).Scan(&globalRows); err != nil {
			return err
		}
		boards = gameBoards
		if globalRows > 0 {
			boards++
		}
		rowsWritten = gameRows + globalRows
		_, err = q.Exec(ctx, `-- name: CompleteArchiveRun
UPDATE leaderboard_archive_runs SET boards = $4, rows_written = $5, completed_at = now()
WHERE period_type = $1 AND period_start = $2 AND as_of = $3`, pt, start, asOf, boards, rowsWritten)
		return err
	})
	if err != nil {
		return false, 0, 0, mapErr("archive period", err)
	}
	return done, boards, rowsWritten, nil
}

func gameArg(b domain.Board) *uuid.UUID {
	if b.Scope == domain.ScopeGlobal {
		return nil
	}
	id := b.GameID
	return &id
}

// Page reads one page of an archived board.
func (r *ArchiveRepo) Page(ctx context.Context, b domain.Board, asOf time.Time, offset, limit int64) ([]domain.Entry, int64, error) {
	pt, start := periodArgs(b)
	var total int64
	if err := r.db.q(ctx).QueryRow(ctx, `-- name: ArchiveCount
SELECT count(*) FROM leaderboard_snapshots
WHERE scope = $1 AND game_id IS NOT DISTINCT FROM $2 AND period_type = $3 AND period_start = $4 AND as_of = $5`,
		string(b.Scope), gameArg(b), pt, start, asOf).Scan(&total); err != nil {
		return nil, 0, mapErr("archive count", err)
	}
	rows, err := r.db.q(ctx).Query(ctx, `-- name: ArchivePage
SELECT rank, user_id, score, achieved_at FROM leaderboard_snapshots
WHERE scope = $1 AND game_id IS NOT DISTINCT FROM $2 AND period_type = $3 AND period_start = $4 AND as_of = $5
  AND rank > $6
ORDER BY rank LIMIT $7`, string(b.Scope), gameArg(b), pt, start, asOf, offset, limit)
	if err != nil {
		return nil, 0, mapErr("archive page", err)
	}
	defer rows.Close()
	var out []domain.Entry
	for rows.Next() {
		var e domain.Entry
		if err := rows.Scan(&e.Rank, &e.UserID, &e.Score, &e.AchievedAt); err != nil {
			return nil, 0, mapErr("scan archive", err)
		}
		out = append(out, e)
	}
	return out, total, mapErr("archive page", rows.Err())
}

// UserHistory returns the user's daily as-of all-time ranks.
func (r *ArchiveRepo) UserHistory(ctx context.Context, userID, gameID uuid.UUID, from, to time.Time) ([]domain.RankPoint, error) {
	scope := domain.ScopeGlobal
	var game *uuid.UUID
	if gameID != uuid.Nil {
		scope, game = domain.ScopeGame, &gameID
	}
	rows, err := r.db.q(ctx).Query(ctx, `-- name: UserRankHistory
SELECT as_of, rank, score FROM leaderboard_snapshots
WHERE user_id = $1 AND scope = $2 AND game_id IS NOT DISTINCT FROM $3
  AND period_type = 'all' AND as_of BETWEEN $4 AND $5
ORDER BY as_of`, userID, string(scope), game, from, to)
	if err != nil {
		return nil, mapErr("rank history", err)
	}
	defer rows.Close()
	var out []domain.RankPoint
	for rows.Next() {
		var p domain.RankPoint
		if err := rows.Scan(&p.AsOf, &p.Rank, &p.Score); err != nil {
			return nil, mapErr("scan rank history", err)
		}
		out = append(out, p)
	}
	return out, mapErr("rank history", rows.Err())
}

// ReportRepo implements application.ReportRepository.
type ReportRepo struct{ db *DB }

func NewReportRepo(db *DB) *ReportRepo { return &ReportRepo{db: db} }

// TopPlayers ranks players over an arbitrary day range using the daily
// aggregates, and ranks the previous window of equal length in the same
// statement to compute rank changes.
//
// Per (user, game) over a range: best strategy takes the max daily best (and
// the earliest time that max was reached); cumulative sums daily totals.
// Global reports convert each to points with the contribution formula.
func (r *ReportRepo) TopPlayers(ctx context.Context, q application.ReportQuery) ([]application.ReportRow, error) {
	var game *uuid.UUID
	if q.GameID != uuid.Nil {
		game = &q.GameID
	}
	var out []application.ReportRow
	err := r.db.WithinTx(ctx, func(ctx context.Context) error {
		// Reports may scan more data than OLTP queries; allow longer, bounded.
		if _, err := r.db.q(ctx).Exec(ctx, "-- name: ReportTimeout\nSET LOCAL statement_timeout = '30s'"); err != nil {
			return err
		}
		rows, err := r.db.q(ctx).Query(ctx, `-- name: TopPlayersReport
WITH windows(w, from_d, to_d) AS (
    VALUES ('cur', $1::date, $2::date), ('prev', $3::date, $4::date)
), per_game AS (
    SELECT w.w, s.user_id, s.game_id, g.global_weight, g.max_score, g.sort_order = 'asc' AS lower_is_better,
           CASE WHEN g.scoring_strategy = 'cumulative' THEN LEAST(sum(s.total_score), 9007199254740991)
                WHEN g.sort_order = 'asc' THEN min(s.best_score)
                ELSE max(s.best_score) END::bigint AS value,
           CASE WHEN g.scoring_strategy = 'cumulative'
                THEN max(s.total_achieved_at)
                -- earliest time the range's best value was reached
                ELSE (array_agg(s.best_achieved_at ORDER BY
                        CASE WHEN g.sort_order = 'asc' THEN s.best_score ELSE -s.best_score END,
                        s.best_achieved_at))[1] END AS achieved_at,
           sum(s.submission_count) AS submissions
    FROM windows w
    JOIN user_game_stats s ON s.period_type = 'daily' AND s.period_start >= w.from_d AND s.period_start < w.to_d
    JOIN games g ON g.id = s.game_id
    JOIN users u ON u.id = s.user_id AND u.status = 'active'
    WHERE ($5::uuid IS NULL AND g.global_weight > 0) OR s.game_id = $5::uuid
    GROUP BY w.w, s.user_id, s.game_id, g.global_weight, g.max_score, g.scoring_strategy, g.sort_order
), per_user AS (
    SELECT w, user_id,
           CASE WHEN $5::uuid IS NULL
                THEN LEAST(sum(floor((CASE WHEN lower_is_better THEN GREATEST(max_score - value, 0) ELSE value END)::numeric
                                     * global_weight * 100 / max_score)), 9007199254740991)
                ELSE sum(value) END::bigint AS score,
           -- ranking key: points (global) or the signed game value (game report)
           CASE WHEN $5::uuid IS NULL
                THEN LEAST(sum(floor((CASE WHEN lower_is_better THEN GREATEST(max_score - value, 0) ELSE value END)::numeric
                                     * global_weight * 100 / max_score)), 9007199254740991)
                ELSE sum(CASE WHEN lower_is_better THEN -value ELSE value END) END::bigint AS rank_score,
           max(achieved_at) AS achieved_at,
           count(*) AS games_played,
           sum(submissions)::bigint AS submissions
    FROM per_game GROUP BY w, user_id
), ranked AS (
    SELECT *, row_number() OVER (PARTITION BY w ORDER BY rank_score DESC, achieved_at ASC, user_id DESC) AS rn
    FROM per_user
)
SELECT c.rn, c.user_id, u.username, u.display_name, c.score, c.games_played, c.submissions, p.rn
FROM ranked c
JOIN users u ON u.id = c.user_id
LEFT JOIN ranked p ON p.w = 'prev' AND p.user_id = c.user_id
WHERE c.w = 'cur' AND c.rn <= $6
ORDER BY c.rn`, q.From, q.To, q.PrevFrom, q.PrevTo, game, q.Limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var row application.ReportRow
			if err := rows.Scan(&row.Rank, &row.UserID, &row.Username, &row.DisplayName, &row.Score,
				&row.GamesPlayed, &row.Submissions, &row.PreviousRank); err != nil {
				return err
			}
			out = append(out, row)
		}
		return rows.Err()
	})
	return out, mapErr("top players report", err)
}
