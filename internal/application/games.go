package application

import (
	"context"
	"log/slog"
	"strings"

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

// GameService manages games. Mutations are ADMIN-only and audited.
type GameService struct {
	tx     TxManager
	games  GameRepository
	outbox OutboxRepository
	board  LeaderboardStore
	audit  AuditLog
	cal    domain.Calendar
	clock  Clock
	log    *slog.Logger
}

func NewGameService(tx TxManager, games GameRepository, outbox OutboxRepository, board LeaderboardStore,
	audit AuditLog, cal domain.Calendar, clock Clock, log *slog.Logger) *GameService {
	return &GameService{tx: tx, games: games, outbox: outbox, board: board, audit: audit, cal: cal, clock: clock, log: log}
}

// Create adds a game.
func (s *GameService) Create(ctx context.Context, p *Principal, in domain.NewGameInput) (*domain.Game, error) {
	if err := RequireAdmin(p); err != nil {
		return nil, err
	}
	in.Slug = strings.TrimSpace(in.Slug)
	in.Name = strings.TrimSpace(in.Name)
	if in.ScoringStrategy == "" {
		in.ScoringStrategy = domain.StrategyBest
	}
	if in.SortOrder == "" {
		in.SortOrder = domain.SortHigherFirst
	}
	if err := in.Validate(); err != nil {
		return nil, err
	}
	weight := domain.DefaultGlobalWeight
	if in.GlobalWeight != nil {
		weight = *in.GlobalWeight
	}
	now := s.clock.Now().UTC()
	creator := p.UserID
	g := &domain.Game{
		ID: uuid.Must(uuid.NewV7()), Slug: in.Slug, Name: in.Name, Description: in.Description,
		ScoringStrategy: in.ScoringStrategy, SortOrder: in.SortOrder, MaxScore: in.MaxScore, GlobalWeight: weight,
		Status: domain.GameActive, CreatedBy: &creator, CreatedAt: now, UpdatedAt: now,
	}
	err := s.tx.WithinTx(ctx, func(ctx context.Context) error {
		if err := s.games.Create(ctx, g); err != nil {
			return err
		}
		return s.audit.Record(ctx, p.UserID, "game.create", "game", g.ID.String(), map[string]any{"slug": g.Slug})
	})
	if err != nil {
		return nil, err
	}
	return g, nil
}

// Get returns a game.
func (s *GameService) Get(ctx context.Context, id uuid.UUID) (*domain.Game, error) {
	return s.games.GetByID(ctx, id)
}

// List returns games. Non-admins only see active games.
func (s *GameService) List(ctx context.Context, p *Principal, f GameFilter) ([]domain.Game, string, error) {
	if !p.IsAdmin() {
		f.Status = domain.GameActive
	}
	return s.games.List(ctx, f)
}

// Update changes mutable game fields. A global weight change re-weights every
// player's global points, so it enqueues a global rebuild in the same
// transaction.
func (s *GameService) Update(ctx context.Context, p *Principal, id uuid.UUID, u domain.GameUpdate) (*domain.Game, error) {
	if err := RequireAdmin(p); err != nil {
		return nil, err
	}
	if u.Name != nil {
		n := strings.TrimSpace(*u.Name)
		u.Name = &n
	}
	if err := u.Validate(); err != nil {
		return nil, err
	}
	var updated *domain.Game
	err := s.tx.WithinTx(ctx, func(ctx context.Context) error {
		before, err := s.games.GetByID(ctx, id)
		if err != nil {
			return err
		}
		if updated, err = s.games.Update(ctx, id, u); err != nil {
			return err
		}
		details := map[string]any{}
		if u.GlobalWeight != nil && *u.GlobalWeight != before.GlobalWeight {
			details["global_weight"] = map[string]int{"from": before.GlobalWeight, "to": *u.GlobalWeight}
			if _, err := s.outbox.Enqueue(ctx, domain.EventRebuildRequested, domain.RebuildRequested{
				Scope: domain.RebuildGlobal, Reason: "global_weight changed for game " + id.String(),
			}, nil); err != nil {
				return err
			}
		}
		if u.Status != nil && *u.Status != before.Status {
			details["status"] = map[string]string{"from": string(before.Status), "to": string(*u.Status)}
		}
		return s.audit.Record(ctx, p.UserID, "game.update", "game", id.String(), details)
	})
	if err != nil {
		return nil, err
	}
	return updated, nil
}

// Delete removes a game that never received a submission. Games with history
// must be deactivated instead (the repository reports a conflict).
func (s *GameService) Delete(ctx context.Context, p *Principal, id uuid.UUID) error {
	if err := RequireAdmin(p); err != nil {
		return err
	}
	return s.tx.WithinTx(ctx, func(ctx context.Context) error {
		if err := s.games.Delete(ctx, id); err != nil {
			return err
		}
		return s.audit.Record(ctx, p.UserID, "game.delete", "game", id.String(), nil)
	})
}

// GameStatsView combines PostgreSQL aggregates with the live board size.
type GameStatsView struct {
	Game              *domain.Game
	Stats             *GameStats
	LivePlayers       int64
	TodayParticipants int64
}

// Stats returns statistics for a game.
func (s *GameService) Stats(ctx context.Context, id uuid.UUID) (*GameStatsView, error) {
	g, err := s.games.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	st, err := s.games.Stats(ctx, id)
	if err != nil {
		return nil, err
	}
	view := &GameStatsView{Game: g, Stats: st}
	now := s.clock.Now()
	// Live counts are best-effort: Redis being down must not fail the request.
	if n, err := s.board.Count(ctx, domain.GameBoard(id, s.cal.AllTime())); err == nil {
		view.LivePlayers = n
	} else {
		s.log.WarnContext(ctx, "live player count unavailable", "error", err)
	}
	if n, err := s.board.Count(ctx, domain.GameBoard(id, s.cal.PeriodAt(domain.PeriodDaily, now))); err == nil {
		view.TodayParticipants = n
	}
	return view, nil
}
