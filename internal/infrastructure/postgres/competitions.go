package postgres

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

// CompetitionRepo implements application.CompetitionRepository.
type CompetitionRepo struct{ db *DB }

func NewCompetitionRepo(db *DB) *CompetitionRepo { return &CompetitionRepo{db: db} }

const competitionColumns = `id, game_id, slug, name, description, starts_at, ends_at, created_by, created_at, updated_at`

func scanCompetition(row pgx.Row) (*domain.Competition, error) {
	var c domain.Competition
	if err := row.Scan(&c.ID, &c.GameID, &c.Slug, &c.Name, &c.Description, &c.StartsAt, &c.EndsAt,
		&c.CreatedBy, &c.CreatedAt, &c.UpdatedAt); err != nil {
		return nil, err
	}
	return &c, nil
}

func collectCompetitions(rows pgx.Rows) ([]domain.Competition, error) {
	defer rows.Close()
	var out []domain.Competition
	for rows.Next() {
		c, err := scanCompetition(rows)
		if err != nil {
			return nil, mapErr("scan competition", err)
		}
		out = append(out, *c)
	}
	return out, mapErr("list competitions", rows.Err())
}

func (r *CompetitionRepo) Create(ctx context.Context, c *domain.Competition) error {
	_, err := r.db.q(ctx).Exec(ctx, `-- name: CreateCompetition
INSERT INTO competitions (id, game_id, slug, name, description, starts_at, ends_at, created_by, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		c.ID, c.GameID, c.Slug, c.Name, c.Description, c.StartsAt, c.EndsAt, c.CreatedBy, c.CreatedAt, c.UpdatedAt)
	return mapErr("create competition", err)
}

func (r *CompetitionRepo) GetByID(ctx context.Context, id uuid.UUID) (*domain.Competition, error) {
	c, err := scanCompetition(r.db.q(ctx).QueryRow(ctx, `-- name: GetCompetition
SELECT `+competitionColumns+` FROM competitions WHERE id = $1`, id))
	return c, notFound(err, "competition", "get competition")
}

func (r *CompetitionRepo) GetMany(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]domain.Competition, error) {
	out := make(map[uuid.UUID]domain.Competition, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := r.db.q(ctx).Query(ctx, `-- name: GetCompetitions
SELECT `+competitionColumns+` FROM competitions WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, mapErr("get competitions", err)
	}
	list, err := collectCompetitions(rows)
	if err != nil {
		return nil, err
	}
	for _, c := range list {
		out[c.ID] = c
	}
	return out, nil
}

func (r *CompetitionRepo) Update(ctx context.Context, c *domain.Competition) error {
	tag, err := r.db.q(ctx).Exec(ctx, `-- name: UpdateCompetition
UPDATE competitions SET name = $2, description = $3, starts_at = $4, ends_at = $5, updated_at = now()
WHERE id = $1`, c.ID, c.Name, c.Description, c.StartsAt, c.EndsAt)
	if err != nil {
		return mapErr("update competition", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrNotFound("competition")
	}
	return nil
}

func (r *CompetitionRepo) Delete(ctx context.Context, id uuid.UUID) error {
	tag, err := r.db.q(ctx).Exec(ctx, `-- name: DeleteCompetition
DELETE FROM competitions WHERE id = $1`, id)
	if err != nil {
		return mapErr("delete competition", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrNotFound("competition")
	}
	return nil
}

func (r *CompetitionRepo) List(ctx context.Context, f application.CompetitionFilter) ([]domain.Competition, string, error) {
	cur, err := decodeCursor(f.Page.Cursor)
	if err != nil {
		return nil, "", err
	}
	limit := clampLimit(f.Page.Limit, 50, 100)
	var curT *time.Time
	var curID *uuid.UUID
	if cur != nil {
		id, err := uuid.Parse(cur.ID)
		if err != nil {
			return nil, "", domain.ErrValidation(domain.FieldError{Field: "cursor", Message: "invalid cursor"})
		}
		curT, curID = &cur.T, &id
	}
	var game *uuid.UUID
	if f.GameID != uuid.Nil {
		game = &f.GameID
	}
	rows, err := r.db.q(ctx).Query(ctx, `-- name: ListCompetitions
SELECT `+competitionColumns+` FROM competitions
WHERE ($1::uuid IS NULL OR game_id = $1)
  AND CASE $2
        WHEN 'scheduled' THEN starts_at > $3
        WHEN 'live'      THEN starts_at <= $3 AND ends_at > $3
        WHEN 'ended'     THEN ends_at <= $3
        ELSE true END
  AND ($4::timestamptz IS NULL OR (starts_at, id) < ($4, $5))
ORDER BY starts_at DESC, id DESC
LIMIT $6`, game, string(f.State), f.Now, curT, curID, limit+1)
	if err != nil {
		return nil, "", mapErr("list competitions", err)
	}
	out, err := collectCompetitions(rows)
	if err != nil {
		return nil, "", err
	}
	next := ""
	if len(out) > limit {
		out = out[:limit]
		last := out[limit-1]
		next = encodeCursor(last.StartsAt, last.ID.String())
	}
	return out, next, nil
}

func (r *CompetitionRepo) EndingAfter(ctx context.Context, t time.Time) ([]domain.Competition, error) {
	rows, err := r.db.q(ctx).Query(ctx, `-- name: CompetitionsEndingAfter
SELECT `+competitionColumns+` FROM competitions WHERE ends_at > $1 ORDER BY starts_at`, t)
	if err != nil {
		return nil, mapErr("competitions ending after", err)
	}
	return collectCompetitions(rows)
}

func lockKey(gameID uuid.UUID) string { return "competitions:" + gameID.String() }

func (r *CompetitionRepo) LockGameShared(ctx context.Context, gameID uuid.UUID) error {
	_, err := r.db.q(ctx).Exec(ctx, `-- name: LockGameCompetitionsShared
SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))`, lockKey(gameID))
	return mapErr("lock game competitions (shared)", err)
}

func (r *CompetitionRepo) LockGameExclusive(ctx context.Context, gameID uuid.UUID) error {
	_, err := r.db.q(ctx).Exec(ctx, `-- name: LockGameCompetitionsExclusive
SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, lockKey(gameID))
	return mapErr("lock game competitions (exclusive)", err)
}

func (r *CompetitionRepo) LiveForGame(ctx context.Context, gameID uuid.UUID, at time.Time) ([]domain.Competition, error) {
	rows, err := r.db.q(ctx).Query(ctx, `-- name: LiveCompetitionsForGame
SELECT `+competitionColumns+` FROM competitions
WHERE game_id = $1 AND starts_at <= $2 AND ends_at > $2
ORDER BY id`, gameID, at)
	if err != nil {
		return nil, mapErr("live competitions", err)
	}
	return collectCompetitions(rows)
}

// UpsertEntries mirrors ScoreRepo.UpsertStats: one statement, row locks
// taken in a fixed (id) order, absolute post-update state returned.
func (r *CompetitionRepo) UpsertEntries(ctx context.Context, s *domain.Submission, comps []domain.Competition, lowerIsBetter bool) ([]domain.Stats, error) {
	if len(comps) == 0 {
		return nil, nil
	}
	ids := make([]uuid.UUID, len(comps))
	for i, c := range comps {
		ids[i] = c.ID
	}
	slices.SortFunc(ids, func(a, b uuid.UUID) int { return strings.Compare(a.String(), b.String()) })
	rows, err := r.db.q(ctx).Query(ctx, `-- name: UpsertCompetitionEntries
INSERT INTO competition_entries AS e (competition_id, user_id, game_id,
    best_score, best_achieved_at, total_score, total_achieved_at, submission_count, first_submitted_at, last_submitted_at)
SELECT c.id, $1, $2, $3, $4, LEAST($3, 9007199254740991), $4, 1, $4, $4
FROM unnest($5::uuid[]) WITH ORDINALITY AS c(id, ord)
ORDER BY c.ord
ON CONFLICT (competition_id, user_id) DO UPDATE SET
    best_score        = CASE WHEN $6 THEN LEAST(e.best_score, EXCLUDED.best_score)
                             ELSE GREATEST(e.best_score, EXCLUDED.best_score) END,
    best_achieved_at  = CASE WHEN ($6 AND EXCLUDED.best_score < e.best_score)
                               OR (NOT $6 AND EXCLUDED.best_score > e.best_score)
                             THEN EXCLUDED.best_achieved_at ELSE e.best_achieved_at END,
    total_score       = LEAST(e.total_score + EXCLUDED.total_score, 9007199254740991),
    total_achieved_at = CASE WHEN EXCLUDED.total_score > 0 AND e.total_score < 9007199254740991
                             THEN EXCLUDED.total_achieved_at ELSE e.total_achieved_at END,
    submission_count  = e.submission_count + 1,
    last_submitted_at = GREATEST(e.last_submitted_at, EXCLUDED.last_submitted_at)
RETURNING competition_id, best_score, best_achieved_at, total_score, total_achieved_at,
          submission_count, first_submitted_at, last_submitted_at`,
		s.UserID, s.GameID, s.Score, s.SubmittedAt, ids, lowerIsBetter)
	if err != nil {
		return nil, mapErr("upsert competition entries", err)
	}
	defer rows.Close()
	byID := make(map[uuid.UUID]domain.Stats, len(comps))
	for rows.Next() {
		var id uuid.UUID
		st := domain.Stats{UserID: s.UserID, GameID: s.GameID, PeriodType: domain.PeriodCompetition}
		if err := rows.Scan(&id, &st.BestScore, &st.BestAchievedAt, &st.TotalScore, &st.TotalAchievedAt,
			&st.SubmissionCount, &st.FirstSubmittedAt, &st.LastSubmittedAt); err != nil {
			return nil, mapErr("scan competition entry", err)
		}
		byID[id] = st
	}
	if err := rows.Err(); err != nil {
		return nil, mapErr("upsert competition entries", err)
	}
	out := make([]domain.Stats, len(comps))
	for i, c := range comps {
		out[i] = byID[c.ID]
	}
	return out, nil
}

// Backfill recomputes a competition from submission history, with the same
// semantics as the incremental upsert: best = max (min for lower-is-better)
// reached first; total achieved = last submission that increased the total.
func (r *CompetitionRepo) Backfill(ctx context.Context, c *domain.Competition, lowerIsBetter bool) (int64, error) {
	if _, err := r.db.q(ctx).Exec(ctx, `-- name: ClearCompetitionEntries
DELETE FROM competition_entries WHERE competition_id = $1`, c.ID); err != nil {
		return 0, mapErr("clear competition entries", err)
	}
	tag, err := r.db.q(ctx).Exec(ctx, `-- name: BackfillCompetition
INSERT INTO competition_entries (competition_id, user_id, game_id,
    best_score, best_achieved_at, total_score, total_achieved_at, submission_count, first_submitted_at, last_submitted_at)
SELECT $1, s.user_id, $2,
       CASE WHEN $5 THEN min(s.score) ELSE max(s.score) END,
       (array_agg(s.submitted_at ORDER BY CASE WHEN $5 THEN s.score ELSE -s.score END, s.submitted_at))[1],
       LEAST(sum(s.score), 9007199254740991),
       COALESCE(max(s.submitted_at) FILTER (WHERE s.score > 0), min(s.submitted_at)),
       count(*), min(s.submitted_at), max(s.submitted_at)
FROM score_submissions s
WHERE s.game_id = $2 AND s.submitted_at >= $3 AND s.submitted_at < $4
GROUP BY s.user_id`, c.ID, c.GameID, c.StartsAt, c.EndsAt, lowerIsBetter)
	if err != nil {
		return 0, mapErr("backfill competition", err)
	}
	return tag.RowsAffected(), nil
}

func (r *CompetitionRepo) UserEntries(ctx context.Context, userID uuid.UUID, endsAfter time.Time) ([]application.CompetitionEntry, error) {
	rows, err := r.db.q(ctx).Query(ctx, `-- name: UserCompetitionEntries
SELECT c.id, c.game_id, c.slug, c.name, c.description, c.starts_at, c.ends_at, c.created_by, c.created_at, c.updated_at,
       e.best_score, e.best_achieved_at, e.total_score, e.total_achieved_at,
       e.submission_count, e.first_submitted_at, e.last_submitted_at
FROM competition_entries e JOIN competitions c ON c.id = e.competition_id
WHERE e.user_id = $1 AND c.ends_at > $2`, userID, endsAfter)
	if err != nil {
		return nil, mapErr("user competition entries", err)
	}
	defer rows.Close()
	var out []application.CompetitionEntry
	for rows.Next() {
		var ce application.CompetitionEntry
		c, st := &ce.Competition, &ce.Stats
		if err := rows.Scan(&c.ID, &c.GameID, &c.Slug, &c.Name, &c.Description, &c.StartsAt, &c.EndsAt, &c.CreatedBy,
			&c.CreatedAt, &c.UpdatedAt, &st.BestScore, &st.BestAchievedAt, &st.TotalScore, &st.TotalAchievedAt,
			&st.SubmissionCount, &st.FirstSubmittedAt, &st.LastSubmittedAt); err != nil {
			return nil, mapErr("scan user competition entry", err)
		}
		st.UserID, st.GameID, st.PeriodType = userID, c.GameID, domain.PeriodCompetition
		out = append(out, ce)
	}
	return out, mapErr("user competition entries", rows.Err())
}

// rankedCompetitionCTE ranks a competition's entries ($1 = competition id)
// with the shared rules (rank_value DESC, achieved_at ASC, user_id DESC).
func rankedCompetitionCTE() string {
	return `ranked AS (
    SELECT s.user_id, v.value, v.achieved_at, s.submission_count, u.username, u.display_name,
           row_number() OVER (ORDER BY v.rank_value DESC, v.achieved_at ASC, s.user_id DESC) AS rn` +
		competitionRows + `
    WHERE s.competition_id = $1
)`
}

func (r *CompetitionRepo) Page(ctx context.Context, b domain.Board, offset, limit int64) ([]domain.Entry, int64, error) {
	rows, err := r.db.q(ctx).Query(ctx, `-- name: CompetitionPage
WITH `+rankedCompetitionCTE()+`
SELECT rn, user_id, value, achieved_at, username, display_name, (SELECT count(*) FROM ranked)
FROM ranked WHERE rn > $2 ORDER BY rn LIMIT $3`, b.Period.Key, offset, limit)
	if err != nil {
		return nil, 0, mapErr("competition page", err)
	}
	defer rows.Close()
	var out []domain.Entry
	var total int64
	for rows.Next() {
		var e domain.Entry
		if err := rows.Scan(&e.Rank, &e.UserID, &e.Score, &e.AchievedAt, &e.Username, &e.DisplayName, &total); err != nil {
			return nil, 0, mapErr("scan competition page", err)
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, mapErr("competition page", err)
	}
	if len(out) == 0 { // offset beyond the end: still report the size
		if err := r.db.q(ctx).QueryRow(ctx, `-- name: CompetitionSize
SELECT count(*)`+competitionRows+` WHERE s.competition_id = $1`, b.Period.Key).Scan(&total); err != nil {
			return nil, 0, mapErr("competition size", err)
		}
	}
	return out, total, nil
}

func (r *CompetitionRepo) Standing(ctx context.Context, b domain.Board, userID uuid.UUID, radius int64) (*domain.Standing, error) {
	rows, err := r.db.q(ctx).Query(ctx, `-- name: CompetitionStanding
WITH `+rankedCompetitionCTE()+`, me AS (SELECT rn FROM ranked WHERE user_id = $2)
SELECT r.rn, r.user_id, r.value, r.achieved_at, r.username, r.display_name, (SELECT count(*) FROM ranked)
FROM ranked r, me
WHERE r.rn BETWEEN me.rn - $3 AND me.rn + $3
ORDER BY r.rn`, b.Period.Key, userID, radius)
	if err != nil {
		return nil, mapErr("competition standing", err)
	}
	defer rows.Close()
	var st *domain.Standing
	var neighbors []domain.Entry
	for rows.Next() {
		var e domain.Entry
		var total int64
		if err := rows.Scan(&e.Rank, &e.UserID, &e.Score, &e.AchievedAt, &e.Username, &e.DisplayName, &total); err != nil {
			return nil, mapErr("scan competition standing", err)
		}
		if e.UserID == userID {
			st = &domain.Standing{Board: b, UserID: userID, Rank: e.Rank, Score: e.Score, AchievedAt: e.AchievedAt,
				Total: total, Percentile: domain.Percentile(e.Rank, total)}
		}
		neighbors = append(neighbors, e)
	}
	if err := rows.Err(); err != nil {
		return nil, mapErr("competition standing", err)
	}
	if st != nil && radius > 0 {
		st.Neighbors = neighbors
	}
	return st, nil
}

func (r *CompetitionRepo) Report(ctx context.Context, competitionID uuid.UUID, limit int) ([]application.ReportRow, error) {
	rows, err := r.db.q(ctx).Query(ctx, `-- name: CompetitionReport
WITH `+rankedCompetitionCTE()+`
SELECT rn, user_id, username, display_name, value, submission_count FROM ranked
WHERE rn <= $2 ORDER BY rn`, competitionID.String(), limit)
	if err != nil {
		return nil, mapErr("competition report", err)
	}
	defer rows.Close()
	var out []application.ReportRow
	for rows.Next() {
		row := application.ReportRow{GamesPlayed: 1}
		if err := rows.Scan(&row.Rank, &row.UserID, &row.Username, &row.DisplayName, &row.Score, &row.Submissions); err != nil {
			return nil, mapErr("scan competition report", err)
		}
		out = append(out, row)
	}
	return out, mapErr("competition report", rows.Err())
}
