package application

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
	"github.com/n0man-ch0wdhury/scoresync/internal/observability"
)

// CompetitionService manages ad-hoc competitions. Mutations are ADMIN-only
// and audited.
//
// Consistency: creating a competition, or changing its window, recomputes
// its entries from score_submissions while holding the game's exclusive
// competition lock (submissions hold it shared), and enqueues a rebuild of
// the competition board through the outbox, in the same transaction.
type CompetitionService struct {
	tx     TxManager
	comps  CompetitionRepository
	games  GameRepository
	outbox OutboxRepository
	board  LeaderboardStore
	audit  AuditLog
	clock  Clock
	log    *slog.Logger
}

func NewCompetitionService(tx TxManager, comps CompetitionRepository, games GameRepository, outbox OutboxRepository,
	board LeaderboardStore, audit AuditLog, clock Clock, log *slog.Logger) *CompetitionService {
	return &CompetitionService{tx: tx, comps: comps, games: games, outbox: outbox, board: board, audit: audit, clock: clock, log: log}
}

// CompetitionView is a competition with its game and derived state.
type CompetitionView struct {
	Competition *domain.Competition
	Game        *domain.Game
	State       domain.CompetitionState
}

func (s *CompetitionService) view(c *domain.Competition, g *domain.Game) *CompetitionView {
	return &CompetitionView{Competition: c, Game: g, State: c.State(s.clock.Now())}
}

// Create adds a competition. Windows in the past are allowed: entries are
// backfilled from submission history.
func (s *CompetitionService) Create(ctx context.Context, p *Principal, in domain.NewCompetitionInput) (*CompetitionView, error) {
	if err := RequireAdmin(p); err != nil {
		return nil, err
	}
	in.Slug, in.Name = strings.TrimSpace(in.Slug), strings.TrimSpace(in.Name)
	in.StartsAt, in.EndsAt = normalizeTime(in.StartsAt), normalizeTime(in.EndsAt)
	if err := in.Validate(); err != nil {
		return nil, err
	}
	game, err := s.games.GetByID(ctx, in.GameID)
	if err != nil {
		return nil, err
	}
	now := s.clock.Now().UTC()
	creator := p.UserID
	c := &domain.Competition{
		ID: uuid.Must(uuid.NewV7()), GameID: game.ID, Slug: in.Slug, Name: in.Name, Description: in.Description,
		StartsAt: in.StartsAt, EndsAt: in.EndsAt, CreatedBy: &creator, CreatedAt: now, UpdatedAt: now,
	}
	err = s.tx.WithinTx(ctx, func(ctx context.Context) error {
		if err := s.comps.LockGameExclusive(ctx, game.ID); err != nil {
			return err
		}
		if err := s.comps.Create(ctx, c); err != nil {
			return err
		}
		n, err := s.comps.Backfill(ctx, c, game.LowerIsBetter())
		if err != nil {
			return err
		}
		if err := s.enqueueRebuild(ctx, c, "competition created"); err != nil {
			return err
		}
		return s.audit.Record(ctx, p.UserID, "competition.create", "competition", c.ID.String(),
			map[string]any{"slug": c.Slug, "game_id": c.GameID.String(), "backfilled_entries": n})
	})
	if err != nil {
		return nil, err
	}
	return s.view(c, game), nil
}

// Get returns a competition with its game.
func (s *CompetitionService) Get(ctx context.Context, id uuid.UUID) (*CompetitionView, error) {
	c, err := s.comps.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	g, err := s.games.GetByID(ctx, c.GameID)
	if err != nil {
		return nil, err
	}
	return s.view(c, g), nil
}

// List pages through competitions, optionally by game and state.
func (s *CompetitionService) List(ctx context.Context, f CompetitionFilter) ([]CompetitionView, string, error) {
	if f.State != "" && !f.State.Valid() {
		return nil, "", domain.ErrValidation(domain.FieldError{Field: "state", Message: "must be scheduled, live or ended"})
	}
	f.Now = s.clock.Now()
	list, next, err := s.comps.List(ctx, f)
	if err != nil {
		return nil, "", err
	}
	games := map[uuid.UUID]*domain.Game{}
	out := make([]CompetitionView, 0, len(list))
	for i := range list {
		g, ok := games[list[i].GameID]
		if !ok {
			if g, err = s.games.GetByID(ctx, list[i].GameID); err != nil {
				return nil, "", err
			}
			games[g.ID] = g
		}
		out = append(out, *s.view(&list[i], g))
	}
	return out, next, nil
}

// Update edits a competition. A window change recomputes all entries and
// rebuilds the board.
func (s *CompetitionService) Update(ctx context.Context, p *Principal, id uuid.UUID, u domain.CompetitionUpdate) (*CompetitionView, error) {
	if err := RequireAdmin(p); err != nil {
		return nil, err
	}
	if u.StartsAt != nil {
		t := normalizeTime(*u.StartsAt)
		u.StartsAt = &t
	}
	if u.EndsAt != nil {
		t := normalizeTime(*u.EndsAt)
		u.EndsAt = &t
	}
	if err := u.Validate(); err != nil {
		return nil, err
	}
	var updated domain.Competition
	var game *domain.Game
	err := s.tx.WithinTx(ctx, func(ctx context.Context) error {
		before, err := s.comps.GetByID(ctx, id)
		if err != nil {
			return err
		}
		if game, err = s.games.GetByID(ctx, before.GameID); err != nil {
			return err
		}
		updated = u.Apply(*before)
		if err := domain.ValidateWindow(updated.StartsAt, updated.EndsAt); err != nil {
			return err
		}
		windowChanged := !updated.StartsAt.Equal(before.StartsAt) || !updated.EndsAt.Equal(before.EndsAt)
		if windowChanged {
			if err := s.comps.LockGameExclusive(ctx, game.ID); err != nil {
				return err
			}
		}
		if err := s.comps.Update(ctx, &updated); err != nil {
			return err
		}
		details := map[string]any{}
		if windowChanged {
			n, err := s.comps.Backfill(ctx, &updated, game.LowerIsBetter())
			if err != nil {
				return err
			}
			if err := s.enqueueRebuild(ctx, &updated, "competition window changed"); err != nil {
				return err
			}
			details["window"] = map[string]any{
				"from": []time.Time{before.StartsAt, before.EndsAt}, "to": []time.Time{updated.StartsAt, updated.EndsAt},
				"entries": n,
			}
		}
		return s.audit.Record(ctx, p.UserID, "competition.update", "competition", id.String(), details)
	})
	if err != nil {
		return nil, err
	}
	return s.view(&updated, game), nil
}

// Delete removes a competition, its entries and its live board.
func (s *CompetitionService) Delete(ctx context.Context, p *Principal, id uuid.UUID) error {
	if err := RequireAdmin(p); err != nil {
		return err
	}
	var c *domain.Competition
	var game *domain.Game
	err := s.tx.WithinTx(ctx, func(ctx context.Context) error {
		var err error
		if c, err = s.comps.GetByID(ctx, id); err != nil {
			return err
		}
		if game, err = s.games.GetByID(ctx, c.GameID); err != nil {
			return err
		}
		if err := s.comps.Delete(ctx, id); err != nil {
			return err
		}
		return s.audit.Record(ctx, p.UserID, "competition.delete", "competition", id.String(), map[string]any{"slug": c.Slug})
	})
	if err != nil {
		return err
	}
	// Best effort: stale events can no longer recreate it (workers drop
	// updates for unknown competitions) and the key expires regardless.
	if err := s.board.DeleteBoard(ctx, domain.CompetitionBoard(c, game)); err != nil {
		s.log.WarnContext(ctx, "delete competition board", "error", err)
	}
	return nil
}

func (s *CompetitionService) enqueueRebuild(ctx context.Context, c *domain.Competition, reason string) error {
	_, err := s.outbox.Enqueue(ctx, domain.EventRebuildRequested, domain.RebuildRequested{
		Scope: domain.RebuildCompetition, GameID: c.GameID, CompetitionID: c.ID, Reason: reason,
	}, observability.InjectTraceContext(ctx))
	return err
}

// normalizeTime stores windows in UTC at the millisecond precision used for
// submission timestamps, so window membership is exact.
func normalizeTime(t time.Time) time.Time {
	if t.IsZero() {
		return t
	}
	return t.UTC().Truncate(time.Millisecond)
}
