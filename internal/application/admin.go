package application

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
	"github.com/n0man-ch0wdhury/scoresync/internal/observability"
)

// AdminService implements user moderation and operational controls.
type AdminService struct {
	tx        TxManager
	users     UserRepository
	tokens    RefreshTokenRepository
	denylist  SessionDenylist
	outbox    OutboxRepository
	games     GameRepository
	audit     AuditLog
	accessTTL time.Duration
	log       *slog.Logger
	metrics   *observability.Metrics
}

func NewAdminService(tx TxManager, users UserRepository, tokens RefreshTokenRepository, denylist SessionDenylist,
	outbox OutboxRepository, games GameRepository, audit AuditLog, accessTTL time.Duration,
	log *slog.Logger, metrics *observability.Metrics) *AdminService {
	return &AdminService{tx: tx, users: users, tokens: tokens, denylist: denylist, outbox: outbox,
		games: games, audit: audit, accessTTL: accessTTL, log: log, metrics: metrics}
}

// ListUsers pages through accounts.
func (s *AdminService) ListUsers(ctx context.Context, p *Principal, f UserFilter) ([]domain.User, string, error) {
	if err := RequireAdmin(p); err != nil {
		return nil, "", err
	}
	if f.Role != "" && !f.Role.Valid() {
		return nil, "", domain.ErrValidation(domain.FieldError{Field: "role", Message: "unknown role"})
	}
	if f.Status != "" && !f.Status.Valid() {
		return nil, "", domain.ErrValidation(domain.FieldError{Field: "status", Message: "unknown status"})
	}
	return s.users.List(ctx, f)
}

type AdminUserUpdate struct {
	Role   *domain.Role
	Status *domain.UserStatus
}

// UpdateUser changes a user's role and/or status. Suspension and role
// changes revoke every session (in the same transaction), so new privileges
// or restrictions apply immediately. Suspension also removes the user from
// all live leaderboards via the outbox.
func (s *AdminService) UpdateUser(ctx context.Context, p *Principal, id uuid.UUID, in AdminUserUpdate) (*domain.User, error) {
	if err := RequireAdmin(p); err != nil {
		return nil, err
	}
	var v domain.Validator
	v.Check(in.Role != nil || in.Status != nil, "body", "role or status is required")
	if in.Role != nil {
		v.Check(in.Role.Valid(), "role", "must be USER or ADMIN")
	}
	if in.Status != nil {
		v.Check(in.Status.Valid(), "status", "must be active or suspended")
	}
	if err := v.Err(); err != nil {
		return nil, err
	}
	if id == p.UserID {
		return nil, domain.ErrForbidden("administrators cannot change their own role or status")
	}

	var updated *domain.User
	var revoked []uuid.UUID
	err := s.tx.WithinTx(ctx, func(ctx context.Context) error {
		before, err := s.users.GetByID(ctx, id)
		if err != nil {
			return err
		}
		if updated, err = s.users.UpdateRoleStatus(ctx, id, in.Role, in.Status); err != nil {
			return err
		}
		details := map[string]any{}
		statusChanged := updated.Status != before.Status
		roleChanged := updated.Role != before.Role
		if statusChanged {
			details["status"] = map[string]string{"from": string(before.Status), "to": string(updated.Status)}
			evType := domain.EventUserReactivated
			if updated.Status == domain.UserSuspended {
				evType = domain.EventUserSuspended
			}
			if _, err := s.outbox.Enqueue(ctx, evType, domain.UserStatusChanged{UserID: id}, observability.InjectTraceContext(ctx)); err != nil {
				return err
			}
		}
		if roleChanged {
			details["role"] = map[string]string{"from": string(before.Role), "to": string(updated.Role)}
		}
		if (statusChanged && updated.Status == domain.UserSuspended) || roleChanged {
			reason := "logout_all"
			if updated.Status == domain.UserSuspended {
				reason = "suspended"
			}
			if revoked, err = s.tokens.RevokeAllForUser(ctx, id, reason); err != nil {
				return err
			}
		}
		return s.audit.Record(ctx, p.UserID, "user.update", "user", id.String(), details)
	})
	if err != nil {
		return nil, err
	}
	for _, sid := range revoked {
		if err := s.denylist.Revoke(ctx, sid, s.accessTTL); err != nil {
			s.metrics.FailOpen.WithLabelValues("session_denylist_write").Inc()
			s.log.WarnContext(ctx, "denylist session after admin update", "error", err)
		}
	}
	return updated, nil
}

// RequestRebuild enqueues a leaderboard rebuild for the worker.
func (s *AdminService) RequestRebuild(ctx context.Context, p *Principal, scope domain.RebuildScope, gameID uuid.UUID) (int64, error) {
	if err := RequireAdmin(p); err != nil {
		return 0, err
	}
	if !scope.Valid() {
		return 0, domain.ErrValidation(domain.FieldError{Field: "scope", Message: "must be all, global or game"})
	}
	if scope == domain.RebuildGame {
		if gameID == uuid.Nil {
			return 0, domain.ErrValidation(domain.FieldError{Field: "game_id", Message: "is required for scope=game"})
		}
		if _, err := s.games.GetByID(ctx, gameID); err != nil {
			return 0, err
		}
	} else {
		gameID = uuid.Nil
	}
	var id int64
	err := s.tx.WithinTx(ctx, func(ctx context.Context) error {
		var err error
		id, err = s.outbox.Enqueue(ctx, domain.EventRebuildRequested,
			domain.RebuildRequested{Scope: scope, GameID: gameID, Reason: "admin request"}, observability.InjectTraceContext(ctx))
		if err != nil {
			return err
		}
		return s.audit.Record(ctx, p.UserID, "leaderboard.rebuild", "leaderboard", string(scope),
			map[string]any{"game_id": gameID.String(), "event_id": id})
	})
	return id, err
}

// ListOutbox pages through outbox events by status.
func (s *AdminService) ListOutbox(ctx context.Context, p *Principal, status OutboxStatus, page PageRequest) ([]OutboxEvent, string, error) {
	if err := RequireAdmin(p); err != nil {
		return nil, "", err
	}
	if status == "" {
		status = OutboxDead
	}
	if status != OutboxPending && status != OutboxDead && status != OutboxProcessed {
		return nil, "", domain.ErrValidation(domain.FieldError{Field: "status", Message: "must be pending, processed or dead"})
	}
	return s.outbox.List(ctx, status, page)
}

// RetryOutbox moves a dead-lettered event back to pending.
func (s *AdminService) RetryOutbox(ctx context.Context, p *Principal, id int64) error {
	if err := RequireAdmin(p); err != nil {
		return err
	}
	return s.tx.WithinTx(ctx, func(ctx context.Context) error {
		if err := s.outbox.Retry(ctx, id); err != nil {
			return err
		}
		return s.audit.Record(ctx, p.UserID, "outbox.retry", "outbox_event", strconv.FormatInt(id, 10), nil)
	})
}

// OutboxBacklog reports queue health.
func (s *AdminService) OutboxBacklog(ctx context.Context, p *Principal) (*OutboxBacklog, error) {
	if err := RequireAdmin(p); err != nil {
		return nil, err
	}
	return s.outbox.Backlog(ctx)
}
