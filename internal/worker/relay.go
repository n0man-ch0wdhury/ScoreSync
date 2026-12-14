package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
	"github.com/n0man-ch0wdhury/scoresync/internal/observability"
)

// RelayConfig tunes outbox processing.
type RelayConfig struct {
	BatchSize    int
	Lease        time.Duration
	MaxAttempts  int
	BaseBackoff  time.Duration
	MaxBackoff   time.Duration
	PollInterval time.Duration
}

// Relay moves outbox events into Redis. It is the guarantee behind the
// API's best-effort fast path: every committed event is eventually applied,
// retried with exponential backoff, or dead-lettered for an operator.
type Relay struct {
	outbox    application.OutboxRepository
	store     application.LeaderboardStore
	users     application.UserRepository
	scores    application.ScoreRepository
	games     application.GameRepository
	rebuilder *Rebuilder
	cal       domain.Calendar
	ret       domain.Retention
	clock     application.Clock
	cfg       RelayConfig
	log       *slog.Logger
	metrics   *observability.Metrics
}

func NewRelay(outbox application.OutboxRepository, store application.LeaderboardStore, users application.UserRepository,
	scores application.ScoreRepository, games application.GameRepository, rebuilder *Rebuilder, cal domain.Calendar,
	ret domain.Retention, clock application.Clock, cfg RelayConfig, log *slog.Logger, metrics *observability.Metrics) *Relay {
	return &Relay{outbox: outbox, store: store, users: users, scores: scores, games: games, rebuilder: rebuilder,
		cal: cal, ret: ret, clock: clock, cfg: cfg, log: log, metrics: metrics}
}

// Run processes batches until ctx is cancelled. It wakes on NOTIFY, on the
// poll ticker (the fallback that guarantees progress), and immediately again
// while full batches keep arriving (draining a backlog).
func (r *Relay) Run(ctx context.Context, wake <-chan struct{}) {
	ticker := time.NewTicker(r.cfg.PollInterval)
	defer ticker.Stop()
	for {
		n, err := r.ProcessBatch(ctx)
		if err != nil && ctx.Err() == nil {
			r.metrics.WorkerFailures.WithLabelValues("outbox_relay").Inc()
			r.log.ErrorContext(ctx, "outbox batch failed", "error", err)
		}
		if n >= r.cfg.BatchSize && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-wake:
		case <-ticker.C:
		}
	}
}

// ProcessBatch claims and handles one batch; it returns the number claimed.
// It deliberately finishes the batch even if ctx is cancelled mid-way
// (graceful shutdown), bounded by a short timeout.
func (r *Relay) ProcessBatch(ctx context.Context) (int, error) {
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	events, err := r.outbox.Claim(ctx, r.cfg.BatchSize, r.cfg.Lease)
	if err != nil || len(events) == 0 {
		return 0, err
	}
	// Finish what we claimed even during shutdown (bounded by the lease).
	work, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.Lease)
	defer cancel()
	start := time.Now()

	var scoreEvents []application.OutboxEvent
	for _, ev := range events {
		if ev.Type == domain.EventScoreRecorded {
			scoreEvents = append(scoreEvents, ev)
			continue
		}
		r.finish(work, ev, r.handleControl(work, ev))
	}
	if len(scoreEvents) > 0 {
		if err := r.handleScores(work, scoreEvents); err != nil {
			return len(events), err
		}
	}
	r.metrics.WorkerDuration.WithLabelValues("outbox_relay").Observe(time.Since(start).Seconds())
	r.metrics.WorkerJobs.WithLabelValues("outbox_relay", "ok").Inc()
	return len(events), nil
}

// permanentError marks failures that retrying cannot fix (malformed payload).
type permanentError struct{ error }

func (r *Relay) handleScores(ctx context.Context, events []application.OutboxEvent) error {
	type item struct {
		ev      application.OutboxEvent
		payload domain.ScoreRecorded
		updates []domain.BoardUpdate
	}
	decoded := make([]item, 0, len(events))
	for _, ev := range events {
		var p domain.ScoreRecorded
		if err := json.Unmarshal(ev.Payload, &p); err != nil {
			r.finish(ctx, ev, permanentError{fmt.Errorf("decode payload: %w", err)})
			continue
		}
		decoded = append(decoded, item{ev: ev, payload: p})
	}
	// Apply competition values only against the competition's *current*
	// window (it may have been edited or deleted since the submission).
	ptrs := make([]*domain.ScoreRecorded, len(decoded))
	for i := range decoded {
		ptrs[i] = &decoded[i].payload
	}
	if err := r.rebuilder.RestrictCompetitions(ctx, ptrs); err != nil {
		for _, it := range decoded {
			r.finish(ctx, it.ev, err)
		}
		return err
	}
	items := make([]item, 0, len(decoded))
	userIDs := make([]uuid.UUID, 0, len(decoded))
	for _, it := range decoded {
		ups, err := it.payload.BoardUpdates(r.cal, r.ret)
		if err != nil {
			r.finish(ctx, it.ev, permanentError{err})
			continue
		}
		it.updates = ups
		items = append(items, it)
		userIDs = append(userIDs, it.payload.UserID)
	}
	if len(items) == 0 {
		return nil
	}
	// Never resurrect a suspended user: skip their pending events.
	statuses, err := r.users.Statuses(ctx, userIDs)
	if err != nil {
		for _, it := range items {
			r.finish(ctx, it.ev, err)
		}
		return err
	}

	groups := make([][]domain.BoardUpdate, 0, len(items))
	applied := make([]item, 0, len(items))
	links := make([]trace.Link, 0, len(items))
	var skipped []int64
	for _, it := range items {
		if statuses[it.payload.UserID] != domain.UserActive {
			skipped = append(skipped, it.ev.ID)
			continue
		}
		groups = append(groups, it.updates)
		applied = append(applied, it)
		// Link the batch span to every request that produced an event.
		links = append(links, trace.LinkFromContext(observability.ExtractTraceContext(ctx, it.ev.Headers)))
	}
	ctx, span := observability.Tracer().Start(ctx, "outbox.apply_batch",
		trace.WithLinks(links...), trace.WithAttributes(attribute.Int("outbox.batch_size", len(applied))))
	defer span.End()
	if len(skipped) > 0 {
		if err := r.outbox.MarkProcessed(ctx, skipped...); err != nil {
			return err
		}
		r.metrics.OutboxEvents.WithLabelValues(domain.EventScoreRecorded, "skipped").Add(float64(len(skipped)))
	}
	if len(groups) == 0 {
		return nil
	}

	errs := r.store.ApplyGroups(ctx, groups)
	var ok []int64
	var changed []domain.Board
	now := r.clock.Now()
	for i, it := range applied {
		if errs[i] != nil {
			r.finish(ctx, it.ev, errs[i])
			continue
		}
		ok = append(ok, it.ev.ID)
		r.metrics.OutboxLag.Observe(now.Sub(it.ev.CreatedAt).Seconds())
		for _, u := range it.updates {
			changed = append(changed, u.Board)
		}
	}
	r.metrics.LeaderboardUpdates.WithLabelValues("worker", "applied").Add(float64(len(ok)))
	if len(ok) > 0 {
		if err := r.outbox.MarkProcessed(ctx, ok...); err != nil {
			// The events will be re-delivered after the lease and re-applied
			// idempotently; nothing is lost.
			return fmt.Errorf("acknowledge %d events: %w", len(ok), err)
		}
		r.metrics.OutboxEvents.WithLabelValues(domain.EventScoreRecorded, "processed").Add(float64(len(ok)))
	}
	if err := r.store.Publish(ctx, changed); err != nil {
		r.log.WarnContext(ctx, "publish board changes", "error", err)
	}
	return nil
}

func (r *Relay) handleControl(ctx context.Context, ev application.OutboxEvent) error {
	switch ev.Type {
	case domain.EventUserSuspended, domain.EventUserReactivated:
		var p domain.UserStatusChanged
		if err := json.Unmarshal(ev.Payload, &p); err != nil || p.UserID == uuid.Nil {
			return permanentError{fmt.Errorf("decode %s payload: %w", ev.Type, err)}
		}
		if ev.Type == domain.EventUserSuspended {
			return r.removeUser(ctx, p.UserID)
		}
		return r.restoreUser(ctx, p.UserID)
	case domain.EventRebuildRequested:
		var p domain.RebuildRequested
		if err := json.Unmarshal(ev.Payload, &p); err != nil || !p.Scope.Valid() {
			return permanentError{fmt.Errorf("decode rebuild payload: %w", err)}
		}
		if p.Scope == domain.RebuildCompetition {
			return r.rebuilder.RebuildCompetition(ctx, p.CompetitionID)
		}
		return r.rebuilder.RebuildScope(ctx, p.Scope, p.GameID)
	default:
		return permanentError{fmt.Errorf("unknown event type %q", ev.Type)}
	}
}

// liveSince is the oldest period start whose board may still be in Redis.
func (r *Relay) liveSince() time.Time {
	longest := time.Duration(0)
	for _, d := range r.ret {
		longest = max(longest, d)
	}
	t := r.clock.Now().Add(-longest - 32*24*time.Hour)
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
}

// competitionsLiveSince: competitions ending after this may still have keys.
func (r *Relay) competitionsLiveSince() time.Time {
	return r.clock.Now().Add(-r.ret[domain.PeriodCompetition])
}

func (r *Relay) removeUser(ctx context.Context, userID uuid.UUID) error {
	rows, err := r.scores.UserStatsSince(ctx, userID, r.liveSince())
	if err != nil {
		return err
	}
	globalGames := map[string][]uuid.UUID{}
	globalBoards := map[string]domain.Board{}
	var changed []domain.Board
	for _, st := range rows {
		p := r.cal.FromStartDate(st.PeriodType, st.PeriodStart)
		gb := domain.GameBoard(st.GameID, p)
		if err := r.store.Remove(ctx, gb, userID, nil); err != nil {
			return err
		}
		glob := domain.GlobalBoard(p)
		globalBoards[glob.String()] = glob
		globalGames[glob.String()] = append(globalGames[glob.String()], st.GameID)
		changed = append(changed, gb)
	}
	for name, b := range globalBoards {
		if err := r.store.Remove(ctx, b, userID, globalGames[name]); err != nil {
			return err
		}
		changed = append(changed, b)
	}
	entries, err := r.rebuilder.comps.UserEntries(ctx, userID, r.competitionsLiveSince())
	if err != nil {
		return err
	}
	for i := range entries {
		cb := domain.GameBoard(entries[i].Competition.GameID, entries[i].Competition.Period())
		if err := r.store.Remove(ctx, cb, userID, nil); err != nil {
			return err
		}
		changed = append(changed, cb)
	}
	r.log.InfoContext(ctx, "removed suspended user from leaderboards", "affected_user_id", userID.String(), "boards", len(changed))
	return r.store.Publish(ctx, changed)
}

func (r *Relay) restoreUser(ctx context.Context, userID uuid.UUID) error {
	rows, err := r.scores.UserStatsSince(ctx, userID, r.liveSince())
	if err != nil {
		return err
	}
	games, err := r.games.ListAll(ctx)
	if err != nil {
		return err
	}
	byID := make(map[uuid.UUID]*domain.Game, len(games))
	for i := range games {
		byID[games[i].ID] = &games[i]
	}
	now := r.clock.Now()
	var updates []domain.BoardUpdate
	for _, st := range rows {
		g, ok := byID[st.GameID]
		if !ok {
			continue
		}
		p := r.cal.FromStartDate(st.PeriodType, st.PeriodStart)
		exp := r.ret.ExpireAt(p)
		if !exp.IsZero() && !exp.After(now) {
			continue // board already expired; do not recreate it
		}
		v, at := st.LeaderboardValue(g.ScoringStrategy)
		lower := g.LowerIsBetter()
		updates = append(updates, domain.BoardUpdate{Board: domain.BoardFor(g, p), UserID: userID, Value: v, AchievedAt: at,
			ExpireAt: exp, LowerIsBetter: lower})
		if g.InGlobalRanking() {
			updates = append(updates, domain.BoardUpdate{Board: domain.GlobalBoard(p), UserID: userID, Value: v, AchievedAt: at,
				ExpireAt: exp, GameID: g.ID, LowerIsBetter: lower,
				Contribution: domain.GamePoints(v, g.GlobalWeight, g.MaxScore, lower)})
		}
	}
	entries, err := r.rebuilder.comps.UserEntries(ctx, userID, r.competitionsLiveSince())
	if err != nil {
		return err
	}
	for i := range entries {
		c, st := &entries[i].Competition, &entries[i].Stats
		g, ok := byID[c.GameID]
		if !ok || c.StartsAt.After(now) {
			continue
		}
		v, at := st.LeaderboardValue(g.ScoringStrategy)
		updates = append(updates, domain.BoardUpdate{Board: domain.CompetitionBoard(c, g), UserID: userID, Value: v,
			AchievedAt: at, ExpireAt: r.ret.ExpireAt(c.Period()), LowerIsBetter: g.LowerIsBetter()})
	}
	if err := r.store.Apply(ctx, updates); err != nil {
		return err
	}
	boards := make([]domain.Board, len(updates))
	for i, u := range updates {
		boards[i] = u.Board
	}
	return r.store.Publish(ctx, boards)
}

// finish acknowledges an event or schedules its retry / dead-letters it.
func (r *Relay) finish(ctx context.Context, ev application.OutboxEvent, err error) {
	if err == nil {
		if mErr := r.outbox.MarkProcessed(ctx, ev.ID); mErr != nil {
			r.log.ErrorContext(ctx, "acknowledge event", "event_id", ev.ID, "error", mErr)
			return
		}
		r.metrics.OutboxEvents.WithLabelValues(ev.Type, "processed").Inc()
		return
	}
	var pe permanentError
	permanent := errors.As(err, &pe)
	dead := permanent || ev.Attempts >= r.cfg.MaxAttempts
	retryAt := r.clock.Now().Add(Backoff(ev.Attempts, r.cfg.BaseBackoff, r.cfg.MaxBackoff))
	if fErr := r.outbox.Fail(ctx, ev.ID, err.Error(), retryAt, dead); fErr != nil {
		r.log.ErrorContext(ctx, "record event failure", "event_id", ev.ID, "error", fErr)
		return
	}
	result := "retried"
	if dead {
		result = "dead"
		r.log.ErrorContext(ctx, "outbox event dead-lettered", "event_id", ev.ID, "event_type", ev.Type,
			"attempts", ev.Attempts, "error", err)
	} else {
		r.log.WarnContext(ctx, "outbox event failed; will retry", "event_id", ev.ID, "event_type", ev.Type,
			"attempts", ev.Attempts, "retry_at", retryAt, "error", err)
	}
	r.metrics.OutboxEvents.WithLabelValues(ev.Type, result).Inc()
}

// Backoff is exponential with "equal jitter": a random delay in [d/2, d]
// where d = base·2^(attempt-1), capped. Jitter spreads retries so a Redis
// outage does not end in a synchronised thundering herd.
func Backoff(attempt int, base, maxDelay time.Duration) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := base
	for i := 1; i < attempt && d < maxDelay; i++ {
		d *= 2
	}
	d = min(d, maxDelay)
	half := d / 2
	if half <= 0 {
		return d
	}
	return half + rand.N(half+1) //nolint:gosec // G404: retry jitter, not security-sensitive
}
