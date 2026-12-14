// Package postgres implements the application's persistence ports on
// PostgreSQL using pgx v5. Every SQL statement starts with a
// "-- name: X" comment that the query tracer uses for metrics.
package postgres

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
	"github.com/n0man-ch0wdhury/scoresync/internal/observability"
)

// PoolConfig configures the connection pool.
type PoolConfig struct {
	URL              string
	MaxConns         int32
	MinConns         int32
	MaxConnLifetime  time.Duration
	MaxConnIdleTime  time.Duration
	StatementTimeout time.Duration
	ApplicationName  string
}

// NewPool opens and verifies a pgx pool with metrics instrumentation.
func NewPool(ctx context.Context, cfg PoolConfig, metrics *observability.Metrics) (*pgxpool.Pool, error) {
	pc, err := pgxpool.ParseConfig(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	if cfg.MaxConns > 0 {
		pc.MaxConns = cfg.MaxConns
	}
	pc.MinConns = cfg.MinConns
	if cfg.MaxConnLifetime > 0 {
		pc.MaxConnLifetime = cfg.MaxConnLifetime
		pc.MaxConnLifetimeJitter = cfg.MaxConnLifetime / 10
	}
	if cfg.MaxConnIdleTime > 0 {
		pc.MaxConnIdleTime = cfg.MaxConnIdleTime
	}
	pc.HealthCheckPeriod = 30 * time.Second
	rp := pc.ConnConfig.RuntimeParams
	if cfg.ApplicationName != "" {
		rp["application_name"] = cfg.ApplicationName
	}
	if cfg.StatementTimeout > 0 {
		rp["statement_timeout"] = strconv.FormatInt(cfg.StatementTimeout.Milliseconds(), 10)
	}
	// Abort sessions stuck "idle in transaction" (e.g. a crashed request).
	rp["idle_in_transaction_session_timeout"] = "60000"
	rp["timezone"] = "UTC"
	if metrics != nil {
		pc.ConnConfig.Tracer = &queryTracer{metrics: metrics}
	}

	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}
	return pool, nil
}

// DB wraps the pool and resolves the active transaction from the context.
type DB struct {
	pool *pgxpool.Pool
}

func NewDB(pool *pgxpool.Pool) *DB { return &DB{pool: pool} }

// Pool exposes the underlying pool (health checks, listener).
func (db *DB) Pool() *pgxpool.Pool { return db.pool }

type querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type txKey struct{}

func (db *DB) q(ctx context.Context) querier {
	if tx, ok := ctx.Value(txKey{}).(pgx.Tx); ok {
		return tx
	}
	return db.pool
}

// WithinTx implements application.TxManager. Nested calls join the outer tx.
func (db *DB) WithinTx(ctx context.Context, fn func(ctx context.Context) error) error {
	if _, ok := ctx.Value(txKey{}).(pgx.Tx); ok {
		return fn(ctx)
	}
	return pgx.BeginTxFunc(ctx, db.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		return fn(context.WithValue(ctx, txKey{}, tx))
	})
}

// Ping checks connectivity (readiness probe).
func (db *DB) Ping(ctx context.Context) error { return db.pool.Ping(ctx) }

// --- Error mapping -------------------------------------------------------------

const (
	pgRestrictViolation   = "23001" // ON DELETE RESTRICT
	pgUniqueViolation     = "23505"
	pgForeignKeyViolation = "23503"
	pgCheckViolation      = "23514"
)

// constraintMessages maps constraint names to client-safe conflict messages.
var constraintMessages = map[string]struct{ field, msg string }{
	"users_email_key":                   {"email", "email is already registered"},
	"users_username_key":                {"username", "username is already taken"},
	"games_slug_key":                    {"slug", "slug is already in use"},
	"score_submissions_game_id_fkey":    {"", "game has submissions; deactivate it instead of deleting"},
	"user_game_stats_game_id_fkey":      {"", "game has submissions; deactivate it instead of deleting"},
	"score_submissions_idempotency_key": {"Idempotency-Key", "Idempotency-Key was already used"},
}

// mapErr converts driver errors into domain errors where the client can act
// on them; everything else is wrapped with the operation name.
func mapErr(op string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return err // callers translate into a resource-specific not-found
	}
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		switch pe.Code {
		case pgUniqueViolation, pgForeignKeyViolation, pgRestrictViolation:
			if m, ok := constraintMessages[pe.ConstraintName]; ok {
				return &domain.Error{Code: domain.CodeConflict, Message: m.msg, Fields: fieldErr(m.field, m.msg), Err: err}
			}
			return &domain.Error{Code: domain.CodeConflict, Message: "conflicting resource state", Err: err}
		case pgCheckViolation:
			return &domain.Error{Code: domain.CodeValidation, Message: "value violates a constraint", Err: err}
		}
	}
	return fmt.Errorf("%s: %w", op, err)
}

func fieldErr(field, msg string) []domain.FieldError {
	if field == "" {
		return nil
	}
	return []domain.FieldError{{Field: field, Message: msg}}
}

func notFound(err error, resource, op string) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrNotFound(resource)
	}
	return mapErr(op, err)
}

// --- Keyset cursors --------------------------------------------------------------

// cursor is an opaque (time, id) keyset position.
type cursor struct {
	T  time.Time `json:"t"`
	ID string    `json:"i"`
}

func encodeCursor(t time.Time, id string) string {
	b, _ := json.Marshal(cursor{T: t, ID: id})
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeCursor(s string) (*cursor, error) {
	if s == "" {
		return nil, nil
	}
	b, err := base64.RawURLEncoding.DecodeString(s)
	var c cursor
	if err == nil {
		err = json.Unmarshal(b, &c)
	}
	if err != nil || c.ID == "" {
		return nil, domain.ErrValidation(domain.FieldError{Field: "cursor", Message: "invalid cursor"})
	}
	return &c, nil
}

func clampLimit(n, def, maxN int) int {
	if n <= 0 {
		return def
	}
	return min(n, maxN)
}

// --- Instrumentation -------------------------------------------------------------

type traceKey struct{}

type traceData struct {
	name  string
	start time.Time
}

// queryTracer records per-query latency and errors labelled by the
// "-- name:" comment, keeping metric cardinality bounded.
type queryTracer struct {
	metrics *observability.Metrics
}

func (t *queryTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	return context.WithValue(ctx, traceKey{}, traceData{name: queryName(data.SQL), start: time.Now()})
}

func (t *queryTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	td, ok := ctx.Value(traceKey{}).(traceData)
	if !ok {
		return
	}
	t.metrics.DBDuration.WithLabelValues(td.name).Observe(time.Since(td.start).Seconds())
	if data.Err != nil && !errors.Is(data.Err, pgx.ErrNoRows) {
		t.metrics.DBErrors.WithLabelValues(td.name).Inc()
	}
}

func queryName(sql string) string {
	const prefix = "-- name: "
	if len(sql) > len(prefix) && sql[:len(prefix)] == prefix {
		rest := sql[len(prefix):]
		for i := 0; i < len(rest) && i < 64; i++ {
			if rest[i] == '\n' || rest[i] == ' ' {
				return rest[:i]
			}
		}
	}
	return "unnamed"
}

// PoolCollector exports pgxpool statistics (active/idle connections, waits).
type PoolCollector struct {
	pool                                    *pgxpool.Pool
	acquired, idle, total, max, waits, wait *prometheus.Desc
}

func NewPoolCollector(pool *pgxpool.Pool) *PoolCollector {
	d := func(n, h string) *prometheus.Desc { return prometheus.NewDesc("scoresync_db_pool_"+n, h, nil, nil) }
	return &PoolCollector{
		pool:     pool,
		acquired: d("acquired_connections", "Connections currently in use."),
		idle:     d("idle_connections", "Idle connections."),
		total:    d("total_connections", "Open connections."),
		max:      d("max_connections", "Configured maximum."),
		waits:    d("empty_acquire_total", "Acquires that had to wait for a connection."),
		wait:     d("acquire_wait_seconds_total", "Total time spent waiting for connections."),
	}
}

func (c *PoolCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{c.acquired, c.idle, c.total, c.max, c.waits, c.wait} {
		ch <- d
	}
}

func (c *PoolCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.pool.Stat()
	ch <- prometheus.MustNewConstMetric(c.acquired, prometheus.GaugeValue, float64(s.AcquiredConns()))
	ch <- prometheus.MustNewConstMetric(c.idle, prometheus.GaugeValue, float64(s.IdleConns()))
	ch <- prometheus.MustNewConstMetric(c.total, prometheus.GaugeValue, float64(s.TotalConns()))
	ch <- prometheus.MustNewConstMetric(c.max, prometheus.GaugeValue, float64(s.MaxConns()))
	ch <- prometheus.MustNewConstMetric(c.waits, prometheus.CounterValue, float64(s.EmptyAcquireCount()))
	ch <- prometheus.MustNewConstMetric(c.wait, prometheus.CounterValue, s.EmptyAcquireWaitTime().Seconds())
}
