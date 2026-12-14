package postgres

import (
	"context"
	"fmt"
	"io/fs"
	"log/slog"
	"regexp"
	"sort"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Migration is one versioned schema change with its rollback.
type Migration struct {
	Version int
	Name    string
	Up      string
	Down    string
}

// MigrationStatus reports whether a migration has been applied.
type MigrationStatus struct {
	Version   int
	Name      string
	AppliedAt *time.Time
}

var migrationFile = regexp.MustCompile(`^(\d{4})_([a-z0-9_]+)\.(up|down)\.sql$`)

// LoadMigrations reads NNNN_name.up.sql / .down.sql pairs from fsys.
func LoadMigrations(fsys fs.FS) ([]Migration, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, err
	}
	byVersion := map[int]*Migration{}
	for _, e := range entries {
		m := migrationFile.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		v, _ := strconv.Atoi(m[1])
		body, err := fs.ReadFile(fsys, e.Name())
		if err != nil {
			return nil, err
		}
		mig := byVersion[v]
		if mig == nil {
			mig = &Migration{Version: v, Name: m[2]}
			byVersion[v] = mig
		} else if mig.Name != m[2] {
			return nil, fmt.Errorf("migration %04d has conflicting names %q and %q", v, mig.Name, m[2])
		}
		if m[3] == "up" {
			mig.Up = string(body)
		} else {
			mig.Down = string(body)
		}
	}
	out := make([]Migration, 0, len(byVersion))
	for _, m := range byVersion {
		if m.Up == "" || m.Down == "" {
			return nil, fmt.Errorf("migration %04d_%s must have both up and down files", m.Version, m.Name)
		}
		out = append(out, *m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Version < out[j].Version })
	return out, nil
}

// migrationLockID is an arbitrary constant shared by all instances.
const migrationLockID int64 = 0x5C0E5C0E

// Migrator applies migrations. Concurrent runs (several replicas starting at
// once) are serialised with a session-level advisory lock, and each
// migration runs in its own transaction together with its bookkeeping row.
type Migrator struct {
	pool       *pgxpool.Pool
	migrations []Migration
	log        *slog.Logger
}

func NewMigrator(pool *pgxpool.Pool, migrations []Migration, log *slog.Logger) *Migrator {
	return &Migrator{pool: pool, migrations: migrations, log: log}
}

func (m *Migrator) withLock(ctx context.Context, fn func(conn *pgxpool.Conn) error) error {
	conn, err := m.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "-- name: MigrationLock\nSELECT pg_advisory_lock($1)", migrationLockID); err != nil {
		return fmt.Errorf("acquire migration lock: %w", err)
	}
	defer func() {
		// Use a fresh context: the caller's may already be cancelled.
		uctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := conn.Exec(uctx, "-- name: MigrationUnlock\nSELECT pg_advisory_unlock($1)", migrationLockID); err != nil {
			m.log.Error("release migration lock", "error", err)
		}
	}()
	if _, err := conn.Exec(ctx, `-- name: MigrationTable
CREATE TABLE IF NOT EXISTS schema_migrations (
    version    integer     PRIMARY KEY,
    name       text        NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now()
)`); err != nil {
		return fmt.Errorf("create schema_migrations: %w", err)
	}
	return fn(conn)
}

func applied(ctx context.Context, conn *pgxpool.Conn) (map[int]time.Time, error) {
	rows, err := conn.Query(ctx, "-- name: MigrationApplied\nSELECT version, applied_at FROM schema_migrations")
	if err != nil {
		return nil, err
	}
	out := map[int]time.Time{}
	for rows.Next() {
		var v int
		var t time.Time
		if err := rows.Scan(&v, &t); err != nil {
			return nil, err
		}
		out[v] = t
	}
	return out, rows.Err()
}

// Up applies every pending migration in order and returns their versions.
func (m *Migrator) Up(ctx context.Context) ([]int, error) {
	var done []int
	err := m.withLock(ctx, func(conn *pgxpool.Conn) error {
		have, err := applied(ctx, conn)
		if err != nil {
			return err
		}
		for _, mig := range m.migrations {
			if _, ok := have[mig.Version]; ok {
				continue
			}
			err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
				if _, err := tx.Exec(ctx, mig.Up); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, "-- name: MigrationRecord\nINSERT INTO schema_migrations (version, name) VALUES ($1, $2)", mig.Version, mig.Name)
				return err
			})
			if err != nil {
				return fmt.Errorf("migration %04d_%s up: %w", mig.Version, mig.Name, err)
			}
			m.log.Info("migration applied", "version", mig.Version, "name", mig.Name)
			done = append(done, mig.Version)
		}
		return nil
	})
	return done, err
}

// Down rolls back the latest `steps` applied migrations.
func (m *Migrator) Down(ctx context.Context, steps int) ([]int, error) {
	if steps < 1 {
		return nil, fmt.Errorf("steps must be >= 1")
	}
	var done []int
	err := m.withLock(ctx, func(conn *pgxpool.Conn) error {
		have, err := applied(ctx, conn)
		if err != nil {
			return err
		}
		for i := len(m.migrations) - 1; i >= 0 && len(done) < steps; i-- {
			mig := m.migrations[i]
			if _, ok := have[mig.Version]; !ok {
				continue
			}
			err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
				if _, err := tx.Exec(ctx, mig.Down); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, "-- name: MigrationForget\nDELETE FROM schema_migrations WHERE version = $1", mig.Version)
				return err
			})
			if err != nil {
				return fmt.Errorf("migration %04d_%s down: %w", mig.Version, mig.Name, err)
			}
			m.log.Info("migration rolled back", "version", mig.Version, "name", mig.Name)
			done = append(done, mig.Version)
		}
		return nil
	})
	return done, err
}

// Status lists every known migration and when it was applied.
func (m *Migrator) Status(ctx context.Context) ([]MigrationStatus, error) {
	var out []MigrationStatus
	err := m.withLock(ctx, func(conn *pgxpool.Conn) error {
		have, err := applied(ctx, conn)
		if err != nil {
			return err
		}
		for _, mig := range m.migrations {
			st := MigrationStatus{Version: mig.Version, Name: mig.Name}
			if t, ok := have[mig.Version]; ok {
				st.AppliedAt = &t
			}
			out = append(out, st)
		}
		return nil
	})
	return out, err
}
