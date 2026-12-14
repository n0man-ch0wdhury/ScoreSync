package postgres

import (
	"context"
	"errors"
	"net/netip"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

// UserRepo implements application.UserRepository.
type UserRepo struct{ db *DB }

func NewUserRepo(db *DB) *UserRepo { return &UserRepo{db: db} }

const userColumns = `id, email, username, display_name, password_hash, role, status, password_changed_at, created_at, updated_at`

func scanUser(row pgx.Row) (*domain.User, error) {
	var u domain.User
	var role, status string
	err := row.Scan(&u.ID, &u.Email, &u.Username, &u.DisplayName, &u.PasswordHash, &role, &status,
		&u.PasswordChangedAt, &u.CreatedAt, &u.UpdatedAt)
	if err != nil {
		return nil, err
	}
	u.Role, u.Status = domain.Role(role), domain.UserStatus(status)
	return &u, nil
}

func (r *UserRepo) Create(ctx context.Context, u *domain.User) error {
	_, err := r.db.q(ctx).Exec(ctx, `-- name: CreateUser
INSERT INTO users (id, email, username, display_name, password_hash, role, status, password_changed_at, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		u.ID, u.Email, u.Username, u.DisplayName, u.PasswordHash, string(u.Role), string(u.Status),
		u.PasswordChangedAt, u.CreatedAt, u.UpdatedAt)
	return mapErr("create user", err)
}

func (r *UserRepo) GetByID(ctx context.Context, id uuid.UUID) (*domain.User, error) {
	u, err := scanUser(r.db.q(ctx).QueryRow(ctx, `-- name: GetUserByID
SELECT `+userColumns+` FROM users WHERE id = $1`, id))
	return u, notFound(err, "user", "get user")
}

func (r *UserRepo) GetByEmail(ctx context.Context, email string) (*domain.User, error) {
	u, err := scanUser(r.db.q(ctx).QueryRow(ctx, `-- name: GetUserByEmail
SELECT `+userColumns+` FROM users WHERE email = $1`, email))
	return u, notFound(err, "user", "get user by email")
}

func (r *UserRepo) UpdateProfile(ctx context.Context, id uuid.UUID, username, displayName *string) (*domain.User, error) {
	u, err := scanUser(r.db.q(ctx).QueryRow(ctx, `-- name: UpdateUserProfile
UPDATE users SET
    username     = COALESCE($2, username),
    display_name = COALESCE($3, display_name),
    updated_at   = now()
WHERE id = $1
RETURNING `+userColumns, id, username, displayName))
	return u, notFound(err, "user", "update profile")
}

func (r *UserRepo) UpdatePasswordHash(ctx context.Context, id uuid.UUID, hash string, changedAt time.Time) error {
	tag, err := r.db.q(ctx).Exec(ctx, `-- name: UpdateUserPassword
UPDATE users SET password_hash = $2, password_changed_at = $3, updated_at = now() WHERE id = $1`, id, hash, changedAt)
	if err != nil {
		return mapErr("update password", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrNotFound("user")
	}
	return nil
}

func (r *UserRepo) UpdateRoleStatus(ctx context.Context, id uuid.UUID, role *domain.Role, status *domain.UserStatus) (*domain.User, error) {
	var roleArg, statusArg *string
	if role != nil {
		s := string(*role)
		roleArg = &s
	}
	if status != nil {
		s := string(*status)
		statusArg = &s
	}
	u, err := scanUser(r.db.q(ctx).QueryRow(ctx, `-- name: UpdateUserRoleStatus
UPDATE users SET role = COALESCE($2, role), status = COALESCE($3, status), updated_at = now()
WHERE id = $1
RETURNING `+userColumns, id, roleArg, statusArg))
	return u, notFound(err, "user", "update role/status")
}

func (r *UserRepo) List(ctx context.Context, f application.UserFilter) ([]domain.User, string, error) {
	cur, err := decodeCursor(f.Page.Cursor)
	if err != nil {
		return nil, "", err
	}
	limit := clampLimit(f.Page.Limit, 50, 200)
	var curT *time.Time
	var curID *uuid.UUID
	if cur != nil {
		id, err := uuid.Parse(cur.ID)
		if err != nil {
			return nil, "", domain.ErrValidation(domain.FieldError{Field: "cursor", Message: "invalid cursor"})
		}
		curT, curID = &cur.T, &id
	}
	rows, err := r.db.q(ctx).Query(ctx, `-- name: ListUsers
SELECT `+userColumns+` FROM users
WHERE ($1 = '' OR status = $1)
  AND ($2 = '' OR role = $2)
  AND ($3::timestamptz IS NULL OR (created_at, id) < ($3, $4))
ORDER BY created_at DESC, id DESC
LIMIT $5`, string(f.Status), string(f.Role), curT, curID, limit+1)
	if err != nil {
		return nil, "", mapErr("list users", err)
	}
	defer rows.Close()
	var out []domain.User
	for rows.Next() {
		u, err := scanUser(rows)
		if err != nil {
			return nil, "", mapErr("scan user", err)
		}
		out = append(out, *u)
	}
	if err := rows.Err(); err != nil {
		return nil, "", mapErr("list users", err)
	}
	next := ""
	if len(out) > limit {
		out = out[:limit]
		last := out[limit-1]
		next = encodeCursor(last.CreatedAt, last.ID.String())
	}
	return out, next, nil
}

func (r *UserRepo) Summaries(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]domain.UserSummary, error) {
	out := make(map[uuid.UUID]domain.UserSummary, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := r.db.q(ctx).Query(ctx, `-- name: UserSummaries
SELECT id, username, display_name FROM users WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, mapErr("user summaries", err)
	}
	defer rows.Close()
	for rows.Next() {
		var s domain.UserSummary
		if err := rows.Scan(&s.ID, &s.Username, &s.DisplayName); err != nil {
			return nil, mapErr("scan summary", err)
		}
		out[s.ID] = s
	}
	return out, mapErr("user summaries", rows.Err())
}

func (r *UserRepo) Statuses(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]domain.UserStatus, error) {
	out := make(map[uuid.UUID]domain.UserStatus, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := r.db.q(ctx).Query(ctx, `-- name: UserStatuses
SELECT id, status FROM users WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, mapErr("user statuses", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id uuid.UUID
		var st string
		if err := rows.Scan(&id, &st); err != nil {
			return nil, mapErr("scan status", err)
		}
		out[id] = domain.UserStatus(st)
	}
	return out, mapErr("user statuses", rows.Err())
}

// TokenRepo implements application.RefreshTokenRepository.
type TokenRepo struct{ db *DB }

func NewTokenRepo(db *DB) *TokenRepo { return &TokenRepo{db: db} }

func ipArg(a netip.Addr) *netip.Addr {
	if !a.IsValid() {
		return nil
	}
	return &a
}

func (r *TokenRepo) Create(ctx context.Context, t *application.RefreshToken) error {
	_, err := r.db.q(ctx).Exec(ctx, `-- name: CreateRefreshToken
INSERT INTO refresh_tokens (id, user_id, family_id, token_hash, expires_at, created_at, user_agent, ip)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		t.ID, t.UserID, t.FamilyID, t.TokenHash, t.ExpiresAt, t.CreatedAt, t.UserAgent, ipArg(t.IP))
	return mapErr("create refresh token", err)
}

func (r *TokenRepo) GetByHash(ctx context.Context, hash []byte) (*application.RefreshToken, error) {
	var t application.RefreshToken
	var reason *string
	var ip *netip.Addr
	var ua *string
	err := r.db.q(ctx).QueryRow(ctx, `-- name: GetRefreshTokenByHash
SELECT id, user_id, family_id, token_hash, expires_at, created_at, revoked_at, revoked_reason, user_agent, ip
FROM refresh_tokens WHERE token_hash = $1`, hash).Scan(
		&t.ID, &t.UserID, &t.FamilyID, &t.TokenHash, &t.ExpiresAt, &t.CreatedAt, &t.RevokedAt, &reason, &ua, &ip)
	if err != nil {
		return nil, notFound(err, "refresh token", "get refresh token")
	}
	if reason != nil {
		t.RevokedReason = *reason
	}
	if ua != nil {
		t.UserAgent = *ua
	}
	if ip != nil {
		t.IP = *ip
	}
	return &t, nil
}

// Rotate revokes the old token only if still active, then inserts its
// replacement — both in one transaction, so exactly one concurrent caller wins.
func (r *TokenRepo) Rotate(ctx context.Context, oldID uuid.UUID, next *application.RefreshToken) error {
	return r.db.WithinTx(ctx, func(ctx context.Context) error {
		if err := r.Create(ctx, next); err != nil {
			return err
		}
		tag, err := r.db.q(ctx).Exec(ctx, `-- name: RotateRefreshToken
UPDATE refresh_tokens SET revoked_at = now(), revoked_reason = 'rotated', replaced_by = $2
WHERE id = $1 AND revoked_at IS NULL`, oldID, next.ID)
		if err != nil {
			return mapErr("rotate refresh token", err)
		}
		if tag.RowsAffected() == 0 {
			return application.ErrTokenNotActive
		}
		return nil
	})
}

func (r *TokenRepo) RevokeFamily(ctx context.Context, familyID uuid.UUID, reason string) error {
	_, err := r.db.q(ctx).Exec(ctx, `-- name: RevokeTokenFamily
UPDATE refresh_tokens SET revoked_at = now(), revoked_reason = $2
WHERE family_id = $1 AND revoked_at IS NULL`, familyID, reason)
	return mapErr("revoke family", err)
}

func (r *TokenRepo) RevokeAllForUser(ctx context.Context, userID uuid.UUID, reason string) ([]uuid.UUID, error) {
	rows, err := r.db.q(ctx).Query(ctx, `-- name: RevokeUserTokens
UPDATE refresh_tokens SET revoked_at = now(), revoked_reason = $2
WHERE user_id = $1 AND revoked_at IS NULL
RETURNING family_id`, userID, reason)
	if err != nil {
		return nil, mapErr("revoke user tokens", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return nil, mapErr("revoke user tokens", err)
	}
	seen := make(map[uuid.UUID]struct{}, len(ids))
	out := ids[:0]
	for _, id := range ids {
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			out = append(out, id)
		}
	}
	return out, nil
}

func (r *TokenRepo) DeleteExpired(ctx context.Context, before time.Time) (int64, error) {
	tag, err := r.db.q(ctx).Exec(ctx, `-- name: DeleteExpiredTokens
DELETE FROM refresh_tokens WHERE expires_at < $1`, before)
	if err != nil {
		return 0, mapErr("delete expired tokens", err)
	}
	return tag.RowsAffected(), nil
}

// AuditRepo implements application.AuditLog.
type AuditRepo struct{ db *DB }

func NewAuditRepo(db *DB) *AuditRepo { return &AuditRepo{db: db} }

func (r *AuditRepo) Record(ctx context.Context, actorID uuid.UUID, action, targetType, targetID string, details map[string]any) error {
	if details == nil {
		details = map[string]any{}
	}
	var actor *uuid.UUID
	if actorID != uuid.Nil {
		actor = &actorID
	}
	_, err := r.db.q(ctx).Exec(ctx, `-- name: RecordAudit
INSERT INTO admin_audit_log (actor_id, action, target_type, target_id, details) VALUES ($1, $2, $3, $4, $5)`,
		actor, action, targetType, targetID, details)
	return mapErr("record audit", err)
}

var errNoRows = pgx.ErrNoRows

func isNoRows(err error) bool { return errors.Is(err, errNoRows) }
