package postgres

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

// GameRepo implements application.GameRepository.
type GameRepo struct{ db *DB }

func NewGameRepo(db *DB) *GameRepo { return &GameRepo{db: db} }

const gameColumns = `id, slug, name, description, scoring_strategy, sort_order, max_score, global_weight, status, created_by, created_at, updated_at`

func scanGame(row pgx.Row) (*domain.Game, error) {
	var g domain.Game
	var strategy, order, status string
	err := row.Scan(&g.ID, &g.Slug, &g.Name, &g.Description, &strategy, &order, &g.MaxScore, &g.GlobalWeight, &status,
		&g.CreatedBy, &g.CreatedAt, &g.UpdatedAt)
	if err != nil {
		return nil, err
	}
	g.ScoringStrategy, g.SortOrder, g.Status = domain.ScoringStrategy(strategy), domain.SortOrder(order), domain.GameStatus(status)
	return &g, nil
}

func (r *GameRepo) Create(ctx context.Context, g *domain.Game) error {
	_, err := r.db.q(ctx).Exec(ctx, `-- name: CreateGame
INSERT INTO games (id, slug, name, description, scoring_strategy, sort_order, max_score, global_weight, status, created_by, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`,
		g.ID, g.Slug, g.Name, g.Description, string(g.ScoringStrategy), string(g.SortOrder), g.MaxScore, g.GlobalWeight,
		string(g.Status), g.CreatedBy, g.CreatedAt, g.UpdatedAt)
	return mapErr("create game", err)
}

func (r *GameRepo) GetByID(ctx context.Context, id uuid.UUID) (*domain.Game, error) {
	g, err := scanGame(r.db.q(ctx).QueryRow(ctx, `-- name: GetGame
SELECT `+gameColumns+` FROM games WHERE id = $1`, id))
	return g, notFound(err, "game", "get game")
}

func (r *GameRepo) Update(ctx context.Context, id uuid.UUID, u domain.GameUpdate) (*domain.Game, error) {
	var status *string
	if u.Status != nil {
		s := string(*u.Status)
		status = &s
	}
	g, err := scanGame(r.db.q(ctx).QueryRow(ctx, `-- name: UpdateGame
UPDATE games SET
    name          = COALESCE($2, name),
    description   = COALESCE($3, description),
    global_weight = COALESCE($4, global_weight),
    status        = COALESCE($5, status),
    updated_at    = now()
WHERE id = $1
RETURNING `+gameColumns, id, u.Name, u.Description, u.GlobalWeight, status))
	return g, notFound(err, "game", "update game")
}

// Delete relies on ON DELETE RESTRICT foreign keys: a game with any
// submission cannot be removed (mapped to a conflict).
func (r *GameRepo) Delete(ctx context.Context, id uuid.UUID) error {
	tag, err := r.db.q(ctx).Exec(ctx, `-- name: DeleteGame
DELETE FROM games WHERE id = $1`, id)
	if err != nil {
		return mapErr("delete game", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrNotFound("game")
	}
	return nil
}

func (r *GameRepo) List(ctx context.Context, f application.GameFilter) ([]domain.Game, string, error) {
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
	rows, err := r.db.q(ctx).Query(ctx, `-- name: ListGames
SELECT `+gameColumns+` FROM games
WHERE ($1 = '' OR status = $1)
  AND ($2::timestamptz IS NULL OR (created_at, id) < ($2, $3))
ORDER BY created_at DESC, id DESC
LIMIT $4`, string(f.Status), curT, curID, limit+1)
	if err != nil {
		return nil, "", mapErr("list games", err)
	}
	games, err := collectGames(rows)
	if err != nil {
		return nil, "", err
	}
	next := ""
	if len(games) > limit {
		games = games[:limit]
		last := games[limit-1]
		next = encodeCursor(last.CreatedAt, last.ID.String())
	}
	return games, next, nil
}

func (r *GameRepo) ListAll(ctx context.Context) ([]domain.Game, error) {
	rows, err := r.db.q(ctx).Query(ctx, `-- name: ListAllGames
SELECT `+gameColumns+` FROM games ORDER BY created_at`)
	if err != nil {
		return nil, mapErr("list all games", err)
	}
	return collectGames(rows)
}

func collectGames(rows pgx.Rows) ([]domain.Game, error) {
	defer rows.Close()
	var out []domain.Game
	for rows.Next() {
		g, err := scanGame(rows)
		if err != nil {
			return nil, mapErr("scan game", err)
		}
		out = append(out, *g)
	}
	return out, mapErr("list games", rows.Err())
}

func (r *GameRepo) Stats(ctx context.Context, id uuid.UUID) (*application.GameStats, error) {
	var st application.GameStats
	err := r.db.q(ctx).QueryRow(ctx, `-- name: GameStats
SELECT count(s.user_id),
       COALESCE(sum(s.submission_count), 0),
       COALESCE(avg(CASE WHEN g.scoring_strategy = 'cumulative' THEN s.total_score ELSE s.best_score END), 0)::float8,
       -- "Top" value is the best one: the minimum for lower-is-better games.
       COALESCE(CASE WHEN g.sort_order = 'asc' THEN min(s.best_score)
                     ELSE max(CASE WHEN g.scoring_strategy = 'cumulative' THEN s.total_score ELSE s.best_score END) END, 0),
       max(s.last_submitted_at)
FROM games g
LEFT JOIN user_game_stats s ON s.game_id = g.id AND s.period_type = 'all' AND s.period_start = '1970-01-01'
WHERE g.id = $1
GROUP BY g.id`, id).Scan(&st.Players, &st.Submissions, &st.AverageValue, &st.TopValue, &st.LastSubmissionAt)
	if err != nil {
		return nil, notFound(err, "game", "game stats")
	}
	return &st, nil
}
