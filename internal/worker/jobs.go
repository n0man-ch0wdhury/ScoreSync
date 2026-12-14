package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
	"github.com/n0man-ch0wdhury/scoresync/internal/observability"
)

// --- Runner ------------------------------------------------------------------

// Job is a periodic background task.
type Job struct {
	Name     string
	Interval time.Duration
	Timeout  time.Duration
	Run      func(ctx context.Context) error
}

// RunPeriodic executes job immediately and then every Interval until ctx is
// cancelled. A panic or error in one run is logged and counted; it never
// kills the worker process.
func RunPeriodic(ctx context.Context, job Job, log *slog.Logger, metrics *observability.Metrics) {
	ticker := time.NewTicker(job.Interval)
	defer ticker.Stop()
	for {
		runOnce(ctx, job, log, metrics)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func runOnce(ctx context.Context, job Job, log *slog.Logger, metrics *observability.Metrics) {
	if job.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, job.Timeout)
		defer cancel()
	}
	start := time.Now()
	err := func() (err error) {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("panic: %v\n%s", r, debug.Stack())
			}
		}()
		return job.Run(ctx)
	}()
	metrics.WorkerDuration.WithLabelValues(job.Name).Observe(time.Since(start).Seconds())
	if err != nil && !errors.Is(err, context.Canceled) {
		metrics.WorkerJobs.WithLabelValues(job.Name, "error").Inc()
		metrics.WorkerFailures.WithLabelValues(job.Name).Inc()
		log.ErrorContext(ctx, "background job failed", "job", job.Name, "error", err)
		return
	}
	metrics.WorkerJobs.WithLabelValues(job.Name, "ok").Inc()
}

// --- Archiver --------------------------------------------------------------------

// Archiver freezes closed periods into leaderboard_snapshots, computed from
// PostgreSQL, so history never depends on Redis key expiry.
type Archiver struct {
	archive application.ArchiveRepository
	locker  application.Locker
	cal     domain.Calendar
	clock   application.Clock
	topN    int
	grace   time.Duration
	log     *slog.Logger
}

func NewArchiver(archive application.ArchiveRepository, locker application.Locker, cal domain.Calendar,
	clock application.Clock, topN int, grace time.Duration, log *slog.Logger) *Archiver {
	return &Archiver{archive: archive, locker: locker, cal: cal, clock: clock, topN: topN, grace: grace, log: log}
}

// lookback is how many closed periods are (re)checked each run, so a worker
// that was down for a while backfills missed archives.
var lookback = map[domain.PeriodType]int{domain.PeriodDaily: 7, domain.PeriodWeekly: 5, domain.PeriodMonthly: 3}

// RunOnce archives every closed, not-yet-archived period in the lookback
// window, plus the all-time "as of yesterday" snapshot for rank history.
// Archiving is idempotent, and the lock keeps replicas from duplicating work.
func (a *Archiver) RunOnce(ctx context.Context) error {
	unlock, ok, err := a.locker.TryLock(ctx, "archiver")
	if err != nil || !ok {
		return err
	}
	defer unlock()

	now := a.clock.Now()
	var errs []error
	for _, pt := range domain.TimedPeriods {
		p := a.cal.PeriodAt(pt, now)
		for range lookback[pt] {
			p = a.cal.Previous(p)
			if p.End.Add(a.grace).After(now) {
				continue // still accepting late in-flight events
			}
			if err := a.archive1(ctx, p, p.LastDate()); err != nil {
				errs = append(errs, err)
			}
		}
	}
	// Daily as-of snapshot of all-time boards (powers rank history). Only the
	// most recent closed day is taken: a late backfill would be mislabeled.
	yesterday := a.cal.Previous(a.cal.PeriodAt(domain.PeriodDaily, now))
	if !yesterday.End.Add(a.grace).After(now) {
		if err := a.archive1(ctx, a.cal.AllTime(), yesterday.LastDate()); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (a *Archiver) archive1(ctx context.Context, p domain.Period, asOf time.Time) error {
	done, boards, rows, err := a.archive.ArchivePeriod(ctx, p, asOf, a.topN)
	if err != nil {
		return fmt.Errorf("archive %s/%s: %w", p.Type, p.Key, err)
	}
	if done {
		a.log.InfoContext(ctx, "period archived", "period_type", p.Type, "period", p.Key,
			"as_of", asOf.Format(time.DateOnly), "boards", boards, "rows", rows)
	}
	return nil
}

// --- Reconciler --------------------------------------------------------------------

// Reconciler detects drift between Redis and PostgreSQL (lost keys, a
// flushed or restored Redis, stale contributions after a weight change) and
// rebuilds the affected boards.
type Reconciler struct {
	source    application.BoardSource
	store     application.LeaderboardStore
	rebuilder *Rebuilder
	locker    application.Locker
	topK      int
	settle    time.Duration
	log       *slog.Logger
	metrics   *observability.Metrics
}

func NewReconciler(source application.BoardSource, store application.LeaderboardStore, rebuilder *Rebuilder,
	locker application.Locker, topK int, settle time.Duration, log *slog.Logger, metrics *observability.Metrics) *Reconciler {
	return &Reconciler{source: source, store: store, rebuilder: rebuilder, locker: locker, topK: topK,
		settle: settle, log: log, metrics: metrics}
}

// RunOnce checks every live board. A board is rebuilt only if it still
// differs after a settle delay: transient differences caused by events in
// flight resolve themselves, persistent ones are real drift.
func (rc *Reconciler) RunOnce(ctx context.Context) error {
	unlock, ok, err := rc.locker.TryLock(ctx, "reconciler")
	if err != nil || !ok {
		return err
	}
	defer unlock()

	boards, err := rc.rebuilder.LiveBoards(ctx, domain.RebuildAll, uuid.Nil)
	if err != nil {
		return err
	}
	var suspects []domain.Board
	for _, b := range boards {
		drift, err := rc.Drift(ctx, b)
		if err != nil {
			return err
		}
		if drift != "" {
			suspects = append(suspects, b)
		}
	}
	if len(suspects) == 0 {
		return nil
	}
	select {
	case <-time.After(rc.settle):
	case <-ctx.Done():
		return ctx.Err()
	}
	var errs []error
	for _, b := range suspects {
		drift, err := rc.Drift(ctx, b)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if drift == "" {
			continue
		}
		rc.metrics.ReconcileDrift.WithLabelValues(string(b.Scope)).Inc()
		rc.log.WarnContext(ctx, "leaderboard drift detected; rebuilding", "board", b.String(), "reason", drift)
		if err := rc.rebuilder.Rebuild(ctx, b); err != nil && !errors.Is(err, ErrBusy) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Drift returns a non-empty reason when Redis disagrees with PostgreSQL on
// participant count or on the exact top-K (identity, order and score).
func (rc *Reconciler) Drift(ctx context.Context, b domain.Board) (string, error) {
	want, err := rc.source.Count(ctx, b)
	if err != nil {
		return "", err
	}
	got, err := rc.store.Count(ctx, b)
	if err != nil {
		return "", err
	}
	if want != got {
		return fmt.Sprintf("count redis=%d postgres=%d", got, want), nil
	}
	if want == 0 {
		return "", nil
	}
	expected, err := rc.source.TopK(ctx, b, rc.topK)
	if err != nil {
		return "", err
	}
	actual, _, err := rc.store.Top(ctx, b, 0, int64(len(expected)))
	if err != nil {
		return "", err
	}
	if len(actual) != len(expected) {
		return fmt.Sprintf("top-k length redis=%d postgres=%d", len(actual), len(expected)), nil
	}
	for i := range expected {
		if actual[i].UserID != expected[i].UserID || actual[i].Score != expected[i].Score {
			return fmt.Sprintf("rank %d differs", i+1), nil
		}
	}
	return "", nil
}

// --- Maintenance -------------------------------------------------------------------

// Maintenance prunes old rows and publishes queue-health gauges.
type Maintenance struct {
	outbox             application.OutboxRepository
	tokens             application.RefreshTokenRepository
	clock              application.Clock
	processedRetention time.Duration
	log                *slog.Logger
	metrics            *observability.Metrics
}

func NewMaintenance(outbox application.OutboxRepository, tokens application.RefreshTokenRepository, clock application.Clock,
	processedRetention time.Duration, log *slog.Logger, metrics *observability.Metrics) *Maintenance {
	return &Maintenance{outbox: outbox, tokens: tokens, clock: clock, processedRetention: processedRetention, log: log, metrics: metrics}
}

// Cleanup deletes acknowledged outbox events and long-expired refresh tokens.
func (m *Maintenance) Cleanup(ctx context.Context) error {
	now := m.clock.Now()
	n, err := m.outbox.DeleteProcessedBefore(ctx, now.Add(-m.processedRetention))
	if err != nil {
		return err
	}
	t, err := m.tokens.DeleteExpired(ctx, now.Add(-7*24*time.Hour))
	if err != nil {
		return err
	}
	if n > 0 || t > 0 {
		m.log.InfoContext(ctx, "cleanup complete", "outbox_events_deleted", n, "refresh_tokens_deleted", t)
	}
	return nil
}

// Backlog refreshes the outbox gauges used for alerting.
func (m *Maintenance) Backlog(ctx context.Context) error {
	b, err := m.outbox.Backlog(ctx)
	if err != nil {
		return err
	}
	m.metrics.OutboxBacklog.Set(float64(b.Pending))
	m.metrics.OutboxDead.Set(float64(b.Dead))
	age := 0.0
	if b.OldestPending != nil {
		age = m.clock.Now().Sub(*b.OldestPending).Seconds()
	}
	m.metrics.OutboxOldestAge.Set(max(age, 0))
	return nil
}
