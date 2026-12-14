package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

// OutboxRepo implements application.OutboxRepository: a transactional outbox
// with lease-based claiming, exponential-backoff retries and dead-lettering.
type OutboxRepo struct{ db *DB }

func NewOutboxRepo(db *DB) *OutboxRepo { return &OutboxRepo{db: db} }

// Enqueue inserts an event in the caller's transaction. The table's
// statement trigger issues NOTIFY, delivered only if that transaction commits.
func (r *OutboxRepo) Enqueue(ctx context.Context, eventType string, payload any, headers map[string]string) (int64, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return 0, fmt.Errorf("marshal %s payload: %w", eventType, err)
	}
	if headers == nil {
		headers = map[string]string{}
	}
	var id int64
	err = r.db.q(ctx).QueryRow(ctx, `-- name: EnqueueOutbox
INSERT INTO outbox_events (event_type, payload, headers) VALUES ($1, $2, $3) RETURNING id`,
		eventType, body, headers).Scan(&id)
	return id, mapErr("enqueue outbox", err)
}

func (r *OutboxRepo) MarkProcessed(ctx context.Context, ids ...int64) error {
	if len(ids) == 0 {
		return nil
	}
	_, err := r.db.q(ctx).Exec(ctx, `-- name: MarkOutboxProcessed
UPDATE outbox_events
SET status = 'processed', processed_at = now(), locked_until = NULL, last_error = NULL
WHERE id = ANY($1) AND status = 'pending'`, ids)
	return mapErr("mark processed", err)
}

// Claim leases due events. SKIP LOCKED lets any number of workers claim
// disjoint batches; the lease (locked_until) lets another worker reclaim the
// batch if this one dies before acknowledging.
func (r *OutboxRepo) Claim(ctx context.Context, limit int, lease time.Duration) ([]application.OutboxEvent, error) {
	rows, err := r.db.q(ctx).Query(ctx, `-- name: ClaimOutbox
UPDATE outbox_events o
SET locked_until = now() + $2::interval, attempts = o.attempts + 1
FROM (
    SELECT id FROM outbox_events
    WHERE status = 'pending' AND next_attempt_at <= now()
      AND (locked_until IS NULL OR locked_until < now())
    ORDER BY next_attempt_at, id
    LIMIT $1
    FOR UPDATE SKIP LOCKED
) c
WHERE o.id = c.id
RETURNING o.id, o.event_type, o.payload, o.headers, o.status, o.attempts, o.next_attempt_at,
          COALESCE(o.last_error, ''), o.created_at, o.processed_at`, limit, lease)
	if err != nil {
		return nil, mapErr("claim outbox", err)
	}
	return collectEvents(rows)
}

func collectEvents(rows pgx.Rows) ([]application.OutboxEvent, error) {
	defer rows.Close()
	var out []application.OutboxEvent
	for rows.Next() {
		var e application.OutboxEvent
		var status string
		if err := rows.Scan(&e.ID, &e.Type, &e.Payload, &e.Headers, &status, &e.Attempts, &e.NextAttemptAt,
			&e.LastError, &e.CreatedAt, &e.ProcessedAt); err != nil {
			return nil, mapErr("scan outbox event", err)
		}
		e.Status = application.OutboxStatus(status)
		out = append(out, e)
	}
	return out, mapErr("read outbox events", rows.Err())
}

func (r *OutboxRepo) Fail(ctx context.Context, id int64, errMsg string, retryAt time.Time, dead bool) error {
	if len(errMsg) > 2000 {
		errMsg = errMsg[:2000]
	}
	_, err := r.db.q(ctx).Exec(ctx, `-- name: FailOutbox
UPDATE outbox_events
SET status = CASE WHEN $4 THEN 'dead' ELSE 'pending' END,
    next_attempt_at = $3, locked_until = NULL, last_error = $2
WHERE id = $1 AND status = 'pending'`, id, errMsg, retryAt, dead)
	return mapErr("fail outbox", err)
}

const outboxColumns = `id, event_type, payload, headers, status, attempts, next_attempt_at, COALESCE(last_error, ''), created_at, processed_at`

func (r *OutboxRepo) List(ctx context.Context, status application.OutboxStatus, page application.PageRequest) ([]application.OutboxEvent, string, error) {
	limit := clampLimit(page.Limit, 50, 200)
	var after *int64
	if page.Cursor != "" {
		n, err := strconv.ParseInt(page.Cursor, 10, 64)
		if err != nil {
			return nil, "", domain.ErrValidation(domain.FieldError{Field: "cursor", Message: "invalid cursor"})
		}
		after = &n
	}
	rows, err := r.db.q(ctx).Query(ctx, `-- name: ListOutbox
SELECT `+outboxColumns+` FROM outbox_events
WHERE status = $1 AND ($2::bigint IS NULL OR id < $2)
ORDER BY id DESC LIMIT $3`, string(status), after, limit+1)
	if err != nil {
		return nil, "", mapErr("list outbox", err)
	}
	events, err := collectEvents(rows)
	if err != nil {
		return nil, "", err
	}
	next := ""
	if len(events) > limit {
		events = events[:limit]
		next = strconv.FormatInt(events[limit-1].ID, 10)
	}
	return events, next, nil
}

func (r *OutboxRepo) Retry(ctx context.Context, id int64) error {
	tag, err := r.db.q(ctx).Exec(ctx, `-- name: RetryOutbox
UPDATE outbox_events
SET status = 'pending', attempts = 0, next_attempt_at = now(), locked_until = NULL
WHERE id = $1 AND status = 'dead'`, id)
	if err != nil {
		return mapErr("retry outbox", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrNotFound("dead-lettered event")
	}
	return nil
}

func (r *OutboxRepo) Backlog(ctx context.Context) (*application.OutboxBacklog, error) {
	var b application.OutboxBacklog
	err := r.db.q(ctx).QueryRow(ctx, `-- name: OutboxBacklog
SELECT (SELECT count(*) FROM outbox_events WHERE status = 'pending'),
       (SELECT count(*) FROM outbox_events WHERE status = 'dead'),
       (SELECT min(created_at) FROM outbox_events WHERE status = 'pending')`).Scan(&b.Pending, &b.Dead, &b.OldestPending)
	return &b, mapErr("outbox backlog", err)
}

// DeleteProcessedBefore prunes acknowledged events in small batches so the
// cleanup never holds long locks.
func (r *OutboxRepo) DeleteProcessedBefore(ctx context.Context, before time.Time) (int64, error) {
	var total int64
	for {
		tag, err := r.db.q(ctx).Exec(ctx, `-- name: PruneOutbox
DELETE FROM outbox_events WHERE id IN (
    SELECT id FROM outbox_events WHERE status = 'processed' AND processed_at < $1 LIMIT 5000)`, before)
		if err != nil {
			return total, mapErr("prune outbox", err)
		}
		total += tag.RowsAffected()
		if tag.RowsAffected() < 5000 || ctx.Err() != nil {
			return total, ctx.Err()
		}
	}
}

func (r *OutboxRepo) NotProcessedBefore(ctx context.Context, t time.Time, afterID int64, limit int) ([]application.OutboxEvent, error) {
	rows, err := r.db.q(ctx).Query(ctx, `-- name: OutboxReplay
SELECT `+outboxColumns+` FROM outbox_events
WHERE event_type = $1 AND id > $3
  AND (status = 'pending' OR (status = 'processed' AND processed_at >= $2))
ORDER BY id LIMIT $4`, domain.EventScoreRecorded, t, afterID, limit)
	if err != nil {
		return nil, mapErr("outbox replay", err)
	}
	return collectEvents(rows)
}
