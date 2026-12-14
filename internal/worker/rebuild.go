// Package worker contains background processing: the outbox relay, the
// leaderboard rebuilder, the archiver, the reconciler and maintenance jobs.
// Every job is safe to run on several replicas at once.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
	"github.com/n0man-ch0wdhury/scoresync/internal/observability"
)

// ErrBusy means another process is already rebuilding the board.
var ErrBusy = errors.New("board rebuild already in progress")

// Rebuilder regenerates Redis boards from PostgreSQL.
type Rebuilder struct {
	source  application.BoardSource
	store   application.LeaderboardStore
	outbox  application.OutboxRepository
	games   application.GameRepository
	locker  application.Locker
	cal     domain.Calendar
	ret     domain.Retention
	clock   application.Clock
	log     *slog.Logger
	metrics *observability.Metrics
}

func NewRebuilder(source application.BoardSource, store application.LeaderboardStore, outbox application.OutboxRepository,
	games application.GameRepository, locker application.Locker, cal domain.Calendar, ret domain.Retention,
	clock application.Clock, log *slog.Logger, metrics *observability.Metrics) *Rebuilder {
	return &Rebuilder{source: source, store: store, outbox: outbox, games: games, locker: locker,
		cal: cal, ret: ret, clock: clock, log: log, metrics: metrics}
}

// Rebuild replaces one board atomically:
//
//  1. take a cluster-wide lock for the board;
//  2. stream the board from one PostgreSQL snapshot into temp keys;
//  3. swap them in with RENAME (readers never see a partial board);
//  4. replay every score event not processed before the snapshot began —
//     such events may have been applied to the old keys during the build.
//     Replay is safe because applying an event is idempotent.
func (r *Rebuilder) Rebuild(ctx context.Context, b domain.Board) error {
	unlock, ok, err := r.locker.TryLock(ctx, "rebuild:"+b.String())
	if err != nil {
		return err
	}
	if !ok {
		return ErrBusy
	}
	defer unlock()

	start := time.Now()
	builder, err := r.store.NewBuilder(ctx, b, r.ret.ExpireAt(b.Period))
	if err != nil {
		return err
	}
	t0, err := r.source.Stream(ctx, b, func(row application.SeedRow) error { return builder.Add(ctx, row) })
	if err != nil {
		builder.Abort(ctx)
		r.metrics.Rebuilds.WithLabelValues(string(b.Scope), "error").Inc()
		return err
	}
	if err := builder.Commit(ctx); err != nil {
		r.metrics.Rebuilds.WithLabelValues(string(b.Scope), "error").Inc()
		return err
	}
	replayed, err := r.replay(ctx, b, t0)
	if err != nil {
		r.metrics.Rebuilds.WithLabelValues(string(b.Scope), "error").Inc()
		return fmt.Errorf("replay after rebuild of %s: %w", b, err)
	}
	r.metrics.Rebuilds.WithLabelValues(string(b.Scope), "ok").Inc()
	r.log.InfoContext(ctx, "board rebuilt", "board", b.String(), "replayed_updates", replayed,
		"duration_ms", time.Since(start).Milliseconds())
	return nil
}

func (r *Rebuilder) replay(ctx context.Context, b domain.Board, t0 time.Time) (int, error) {
	target := b.String()
	var after int64
	count := 0
	const page = 500
	for {
		events, err := r.outbox.NotProcessedBefore(ctx, t0, after, page)
		if err != nil {
			return count, err
		}
		var updates []domain.BoardUpdate
		for _, ev := range events {
			after = ev.ID
			var sr domain.ScoreRecorded
			if err := json.Unmarshal(ev.Payload, &sr); err != nil {
				continue // poison events are dead-lettered by the relay
			}
			ups, err := sr.BoardUpdates(r.cal, r.ret)
			if err != nil {
				continue
			}
			for _, u := range ups {
				if u.Board.String() == target {
					updates = append(updates, u)
				}
			}
		}
		if len(updates) > 0 {
			if err := r.store.Apply(ctx, updates); err != nil {
				return count, err
			}
			count += len(updates)
		}
		if len(events) < page {
			return count, nil
		}
	}
}

// LiveBoards lists every board that can currently exist in Redis for the
// scope: all-time plus the current and previous daily/weekly/monthly periods
// still inside their retention window.
func (r *Rebuilder) LiveBoards(ctx context.Context, scope domain.RebuildScope, gameID uuid.UUID) ([]domain.Board, error) {
	now := r.clock.Now()
	periods := []domain.Period{r.cal.AllTime()}
	for _, pt := range domain.TimedPeriods {
		cur := r.cal.PeriodAt(pt, now)
		periods = append(periods, cur)
		if prev := r.cal.Previous(cur); r.ret.ExpireAt(prev).After(now) {
			periods = append(periods, prev)
		}
	}
	var boards []domain.Board
	if scope == domain.RebuildAll || scope == domain.RebuildGlobal {
		for _, p := range periods {
			boards = append(boards, domain.GlobalBoard(p))
		}
	}
	// Game boards carry their sort order so readers (the reconciler) decode
	// stored rank values correctly.
	var games []domain.Game
	switch scope {
	case domain.RebuildAll:
		var err error
		if games, err = r.games.ListAll(ctx); err != nil {
			return nil, err
		}
	case domain.RebuildGame:
		g, err := r.games.GetByID(ctx, gameID)
		if err != nil {
			return nil, err
		}
		games = []domain.Game{*g}
	}
	for i := range games {
		for _, p := range periods {
			boards = append(boards, domain.BoardFor(&games[i], p))
		}
	}
	return boards, nil
}

// RebuildScope rebuilds every live board in scope. Boards already being
// rebuilt elsewhere are skipped (that rebuild covers them).
func (r *Rebuilder) RebuildScope(ctx context.Context, scope domain.RebuildScope, gameID uuid.UUID) error {
	boards, err := r.LiveBoards(ctx, scope, gameID)
	if err != nil {
		return err
	}
	var errs []error
	for _, b := range boards {
		if err := r.Rebuild(ctx, b); err != nil && !errors.Is(err, ErrBusy) {
			errs = append(errs, err)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return errors.Join(errs...)
}
