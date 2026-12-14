package postgres

import (
	"context"
	"fmt"
	"net/netip"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

// ScoreRepo implements application.ScoreRepository.
type ScoreRepo struct{ db *DB }

func NewScoreRepo(db *DB) *ScoreRepo { return &ScoreRepo{db: db} }

const submissionColumns = `id, user_id, game_id, score, idempotency_key, request_hash, client_ip, submitted_at`

func scanSubmission(row pgx.Row) (*domain.Submission, error) {
	var s domain.Submission
	var ip *netip.Addr
	if err := row.Scan(&s.ID, &s.UserID, &s.GameID, &s.Score, &s.IdempotencyKey, &s.RequestHash, &ip, &s.SubmittedAt); err != nil {
		return nil, err
	}
	if ip != nil {
		s.ClientIP = *ip
	}
	return &s, nil
}

func (r *ScoreRepo) InsertSubmission(ctx context.Context, s *domain.Submission) (bool, error) {
	tag, err := r.db.q(ctx).Exec(ctx, `-- name: InsertSubmission
INSERT INTO score_submissions (id, user_id, game_id, score, idempotency_key, request_hash, client_ip, submitted_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (user_id, idempotency_key) DO NOTHING`,
		s.ID, s.UserID, s.GameID, s.Score, s.IdempotencyKey, s.RequestHash, ipArg(s.ClientIP), s.SubmittedAt)
	if err != nil {
		return false, mapErr("insert submission", err)
	}
	return tag.RowsAffected() == 1, nil
}

func (r *ScoreRepo) GetByIdempotencyKey(ctx context.Context, userID uuid.UUID, key string) (*domain.Submission, error) {
	s, err := scanSubmission(r.db.q(ctx).QueryRow(ctx, `-- name: GetSubmissionByKey
SELECT `+submissionColumns+` FROM score_submissions WHERE user_id = $1 AND idempotency_key = $2`, userID, key))
	return s, notFound(err, "submission", "get submission by key")
}

// UpsertStats folds one submission into the all-time and current
// daily/weekly/monthly rows in a single statement.
//
// Concurrency: INSERT ... ON CONFLICT DO UPDATE takes a row lock per target
// row, and the new values are computed from the locked row, so concurrent
// submissions by the same user to the same game serialise correctly without
// application-level locking. Rows are inserted in a fixed order (ORDER BY
// ord), so two transactions can never lock them in opposite orders
// (no deadlocks). RETURNING yields the absolute post-update state that the
// outbox event carries.
//
// For lower-is-better games the "best" score is the minimum (LEAST), and its
// achieved-at moves only on a strictly lower value.
func (r *ScoreRepo) UpsertStats(ctx context.Context, s *domain.Submission, periods []domain.Period, lowerIsBetter bool) ([]domain.Stats, error) {
	types := make([]string, len(periods))
	starts := make([]time.Time, len(periods))
	for i, p := range periods {
		types[i], starts[i] = string(p.Type), p.StartDate
	}
	rows, err := r.db.q(ctx).Query(ctx, `-- name: UpsertStats
INSERT INTO user_game_stats AS s (game_id, period_type, period_start, user_id,
    best_score, best_achieved_at, total_score, total_achieved_at, submission_count, first_submitted_at, last_submitted_at)
SELECT $1, p.period_type, p.period_start, $2, $3, $4, LEAST($3, 9007199254740991), $4, 1, $4, $4
FROM unnest($5::text[], $6::date[]) WITH ORDINALITY AS p(period_type, period_start, ord)
ORDER BY p.ord
ON CONFLICT (game_id, period_type, period_start, user_id) DO UPDATE SET
    best_score        = CASE WHEN $7 THEN LEAST(s.best_score, EXCLUDED.best_score)
                             ELSE GREATEST(s.best_score, EXCLUDED.best_score) END,
    best_achieved_at  = CASE WHEN ($7 AND EXCLUDED.best_score < s.best_score)
                               OR (NOT $7 AND EXCLUDED.best_score > s.best_score)
                             THEN EXCLUDED.best_achieved_at ELSE s.best_achieved_at END,
    total_score       = LEAST(s.total_score + EXCLUDED.total_score, 9007199254740991),
    total_achieved_at = CASE WHEN EXCLUDED.total_score > 0 AND s.total_score < 9007199254740991
                             THEN EXCLUDED.total_achieved_at ELSE s.total_achieved_at END,
    submission_count  = s.submission_count + 1,
    last_submitted_at = GREATEST(s.last_submitted_at, EXCLUDED.last_submitted_at)
RETURNING period_type, period_start, best_score, best_achieved_at, total_score, total_achieved_at,
          submission_count, first_submitted_at, last_submitted_at`,
		s.GameID, s.UserID, s.Score, s.SubmittedAt, types, starts, lowerIsBetter)
	if err != nil {
		return nil, mapErr("upsert stats", err)
	}
	defer rows.Close()
	byType := make(map[domain.PeriodType]domain.Stats, len(periods))
	for rows.Next() {
		st := domain.Stats{UserID: s.UserID, GameID: s.GameID}
		var pt string
		if err := rows.Scan(&pt, &st.PeriodStart, &st.BestScore, &st.BestAchievedAt, &st.TotalScore, &st.TotalAchievedAt,
			&st.SubmissionCount, &st.FirstSubmittedAt, &st.LastSubmittedAt); err != nil {
			return nil, mapErr("scan stats", err)
		}
		st.PeriodType = domain.PeriodType(pt)
		byType[st.PeriodType] = st
	}
	if err := rows.Err(); err != nil {
		return nil, mapErr("upsert stats", err)
	}
	// RETURNING order is unspecified; restore the caller's order.
	out := make([]domain.Stats, len(periods))
	for i, p := range periods {
		st, ok := byType[p.Type]
		if !ok {
			return nil, fmt.Errorf("upsert stats: missing row for %s", p.Type)
		}
		out[i] = st
	}
	return out, nil
}

const statsColumns = `user_id, game_id, period_type, period_start, best_score, best_achieved_at, total_score,
    total_achieved_at, submission_count, first_submitted_at, last_submitted_at`

func scanStats(row pgx.Row) (*domain.Stats, error) {
	var st domain.Stats
	var pt string
	if err := row.Scan(&st.UserID, &st.GameID, &pt, &st.PeriodStart, &st.BestScore, &st.BestAchievedAt, &st.TotalScore,
		&st.TotalAchievedAt, &st.SubmissionCount, &st.FirstSubmittedAt, &st.LastSubmittedAt); err != nil {
		return nil, err
	}
	st.PeriodType = domain.PeriodType(pt)
	return &st, nil
}

func (r *ScoreRepo) GetStats(ctx context.Context, userID, gameID uuid.UUID, p domain.Period) (*domain.Stats, error) {
	st, err := scanStats(r.db.q(ctx).QueryRow(ctx, `-- name: GetStats
SELECT `+statsColumns+` FROM user_game_stats
WHERE game_id = $1 AND period_type = $2 AND period_start = $3 AND user_id = $4`,
		gameID, string(p.Type), p.StartDate, userID))
	return st, notFound(err, "stats", "get stats")
}

func (r *ScoreRepo) UserGames(ctx context.Context, userID uuid.UUID) ([]application.UserGame, error) {
	rows, err := r.db.q(ctx).Query(ctx, `-- name: UserGames
SELECT s.user_id, s.game_id, s.period_type, s.period_start, s.best_score, s.best_achieved_at, s.total_score,
       s.total_achieved_at, s.submission_count, s.first_submitted_at, s.last_submitted_at,
       g.id, g.slug, g.name, g.description, g.scoring_strategy, g.sort_order, g.max_score, g.global_weight, g.status,
       g.created_by, g.created_at, g.updated_at
FROM user_game_stats s JOIN games g ON g.id = s.game_id
WHERE s.user_id = $1 AND s.period_type = 'all'
ORDER BY s.last_submitted_at DESC`, userID)
	if err != nil {
		return nil, mapErr("user games", err)
	}
	defer rows.Close()
	var out []application.UserGame
	for rows.Next() {
		var ug application.UserGame
		var pt, strategy, order, status string
		if err := rows.Scan(&ug.Stats.UserID, &ug.Stats.GameID, &pt, &ug.Stats.PeriodStart, &ug.Stats.BestScore,
			&ug.Stats.BestAchievedAt, &ug.Stats.TotalScore, &ug.Stats.TotalAchievedAt, &ug.Stats.SubmissionCount,
			&ug.Stats.FirstSubmittedAt, &ug.Stats.LastSubmittedAt,
			&ug.Game.ID, &ug.Game.Slug, &ug.Game.Name, &ug.Game.Description, &strategy, &order, &ug.Game.MaxScore,
			&ug.Game.GlobalWeight, &status, &ug.Game.CreatedBy, &ug.Game.CreatedAt, &ug.Game.UpdatedAt); err != nil {
			return nil, mapErr("scan user game", err)
		}
		ug.Stats.PeriodType = domain.PeriodType(pt)
		ug.Game.ScoringStrategy, ug.Game.SortOrder, ug.Game.Status =
			domain.ScoringStrategy(strategy), domain.SortOrder(order), domain.GameStatus(status)
		out = append(out, ug)
	}
	return out, mapErr("user games", rows.Err())
}

func (r *ScoreRepo) UserStatsSince(ctx context.Context, userID uuid.UUID, since time.Time) ([]domain.Stats, error) {
	rows, err := r.db.q(ctx).Query(ctx, `-- name: UserStatsSince
SELECT `+statsColumns+` FROM user_game_stats
WHERE user_id = $1 AND (period_type = 'all' OR period_start >= $2)`, userID, since)
	if err != nil {
		return nil, mapErr("user stats since", err)
	}
	defer rows.Close()
	var out []domain.Stats
	for rows.Next() {
		st, err := scanStats(rows)
		if err != nil {
			return nil, mapErr("scan stats", err)
		}
		out = append(out, *st)
	}
	return out, mapErr("user stats since", rows.Err())
}

func (r *ScoreRepo) History(ctx context.Context, userID, gameID uuid.UUID, page application.PageRequest) ([]domain.Submission, string, error) {
	cur, err := decodeCursor(page.Cursor)
	if err != nil {
		return nil, "", err
	}
	limit := clampLimit(page.Limit, 50, 200)
	var curT *time.Time
	var curID *uuid.UUID
	if cur != nil {
		id, err := uuid.Parse(cur.ID)
		if err != nil {
			return nil, "", domain.ErrValidation(domain.FieldError{Field: "cursor", Message: "invalid cursor"})
		}
		curT, curID = &cur.T, &id
	}
	rows, err := r.db.q(ctx).Query(ctx, `-- name: SubmissionHistory
SELECT `+submissionColumns+` FROM score_submissions
WHERE user_id = $1 AND game_id = $2
  AND ($3::timestamptz IS NULL OR (submitted_at, id) < ($3, $4))
ORDER BY submitted_at DESC, id DESC
LIMIT $5`, userID, gameID, curT, curID, limit+1)
	if err != nil {
		return nil, "", mapErr("submission history", err)
	}
	defer rows.Close()
	var out []domain.Submission
	for rows.Next() {
		s, err := scanSubmission(rows)
		if err != nil {
			return nil, "", mapErr("scan submission", err)
		}
		out = append(out, *s)
	}
	if err := rows.Err(); err != nil {
		return nil, "", mapErr("submission history", err)
	}
	next := ""
	if len(out) > limit {
		out = out[:limit]
		last := out[limit-1]
		next = encodeCursor(last.SubmittedAt, last.ID.String())
	}
	return out, next, nil
}
