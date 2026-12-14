package postgres

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Locker implements application.Locker with session-level advisory locks.
// The lock lives on a dedicated pooled connection held until unlock, so a
// crashed process releases it automatically when its connection drops.
type Locker struct {
	pool *pgxpool.Pool
	log  *slog.Logger
}

func NewLocker(pool *pgxpool.Pool, log *slog.Logger) *Locker { return &Locker{pool: pool, log: log} }

func (l *Locker) TryLock(ctx context.Context, key string) (func(), bool, error) {
	conn, err := l.pool.Acquire(ctx)
	if err != nil {
		return nil, false, err
	}
	var ok bool
	if err := conn.QueryRow(ctx, "-- name: TryAdvisoryLock\nSELECT pg_try_advisory_lock(hashtextextended($1, 0))", key).Scan(&ok); err != nil {
		conn.Release()
		return nil, false, mapErr("try advisory lock", err)
	}
	if !ok {
		conn.Release()
		return nil, false, nil
	}
	unlock := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := conn.Exec(ctx, "-- name: AdvisoryUnlock\nSELECT pg_advisory_unlock(hashtextextended($1, 0))", key); err != nil {
			l.log.Error("advisory unlock failed; destroying connection", "key", key, "error", err)
			// Closing the connection guarantees the lock is released.
			_ = conn.Conn().Close(ctx)
		}
		conn.Release()
	}
	return unlock, true, nil
}

// Listener delivers PostgreSQL NOTIFY wake-ups on a dedicated connection
// (outside the pool), reconnecting with backoff. Notifications are only a
// latency optimisation: consumers must also poll, so a missed notification
// never loses work.
type Listener struct {
	cfg     *pgx.ConnConfig
	channel string
	log     *slog.Logger
}

func NewListener(pool *pgxpool.Pool, channel string, log *slog.Logger) *Listener {
	return &Listener{cfg: pool.Config().ConnConfig.Copy(), channel: channel, log: log}
}

// Run blocks until ctx is cancelled, signalling wake (non-blocking) for
// every notification and after each reconnect.
func (l *Listener) Run(ctx context.Context, wake chan<- struct{}) {
	backoff := 100 * time.Millisecond
	for ctx.Err() == nil {
		err := l.listen(ctx, wake, func() { backoff = 100 * time.Millisecond })
		if ctx.Err() != nil {
			return
		}
		l.log.Warn("outbox listener disconnected; reconnecting", "error", err, "backoff", backoff)
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return
		}
		backoff = min(backoff*2, 10*time.Second)
	}
}

func (l *Listener) listen(ctx context.Context, wake chan<- struct{}, connected func()) error {
	conn, err := pgx.ConnectConfig(ctx, l.cfg)
	if err != nil {
		return err
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = conn.Close(cctx)
	}()
	if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{l.channel}.Sanitize()); err != nil {
		return err
	}
	connected()
	signal(wake) // catch up on anything committed while disconnected
	for {
		if _, err := conn.WaitForNotification(ctx); err != nil {
			return err
		}
		signal(wake)
	}
}

func signal(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
