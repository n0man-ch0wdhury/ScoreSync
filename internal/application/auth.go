package application

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
	"github.com/n0man-ch0wdhury/scoresync/internal/observability"
)

// Principal is the authenticated caller.
type Principal struct {
	UserID    uuid.UUID
	Role      domain.Role
	SessionID uuid.UUID
	ExpiresAt time.Time
}

// IsAdmin reports whether the caller holds the ADMIN role.
func (p *Principal) IsAdmin() bool { return p != nil && p.Role == domain.RoleAdmin }

// RequireAdmin is the service-level RBAC check (defence in depth: routes
// check roles too).
func RequireAdmin(p *Principal) error {
	if p == nil {
		return domain.ErrUnauthorized("authentication required")
	}
	if !p.IsAdmin() {
		return domain.ErrForbidden("administrator role required")
	}
	return nil
}

// ClientMeta describes where a request came from (for sessions and audit).
type ClientMeta struct {
	IP        netip.Addr
	UserAgent string
}

// AuthResult is returned by every operation that starts or renews a session.
type AuthResult struct {
	User             *domain.User
	AccessToken      string
	AccessExpiresAt  time.Time
	RefreshToken     string
	RefreshExpiresAt time.Time
}

type RegisterInput struct {
	Email       string
	Username    string
	Password    string
	DisplayName string
}

type AuthConfig struct {
	AccessTTL  time.Duration
	RefreshTTL time.Duration
}

// AuthService implements registration, login and session management.
type AuthService struct {
	tx       TxManager
	users    UserRepository
	tokens   RefreshTokenRepository
	hasher   PasswordHasher
	issuer   TokenIssuer
	denylist SessionDenylist
	guard    LoginGuard
	clock    Clock
	cfg      AuthConfig
	log      *slog.Logger
	metrics  *observability.Metrics
}

func NewAuthService(tx TxManager, users UserRepository, tokens RefreshTokenRepository, hasher PasswordHasher,
	issuer TokenIssuer, denylist SessionDenylist, guard LoginGuard, clock Clock, cfg AuthConfig,
	log *slog.Logger, metrics *observability.Metrics) *AuthService {
	return &AuthService{tx: tx, users: users, tokens: tokens, hasher: hasher, issuer: issuer,
		denylist: denylist, guard: guard, clock: clock, cfg: cfg, log: log, metrics: metrics}
}

// Register creates a USER account and starts a session.
func (s *AuthService) Register(ctx context.Context, in RegisterInput, meta ClientMeta) (*AuthResult, error) {
	in.Email = domain.NormalizeEmail(in.Email)
	in.Username = strings.TrimSpace(in.Username)
	var v domain.Validator
	v.Add("email", domain.ValidateEmail(in.Email))
	v.Add("username", domain.ValidateUsername(in.Username))
	v.Add("password", domain.ValidatePassword(in.Password, "password"))
	v.Add("display_name", domain.ValidateDisplayName(in.DisplayName))
	if err := v.Err(); err != nil {
		return nil, err
	}

	hash, err := s.hasher.Hash(ctx, in.Password)
	if err != nil {
		return nil, fmt.Errorf("hash password: %w", err)
	}
	now := s.clock.Now().UTC()
	u := &domain.User{
		ID: uuid.Must(uuid.NewV7()), Email: in.Email, Username: in.Username, DisplayName: in.DisplayName,
		PasswordHash: hash, Role: domain.RoleUser, Status: domain.UserActive,
		PasswordChangedAt: now, CreatedAt: now, UpdatedAt: now,
	}
	var res *AuthResult
	err = s.tx.WithinTx(ctx, func(ctx context.Context) error {
		if err := s.users.Create(ctx, u); err != nil {
			return err
		}
		var err error
		res, err = s.startSession(ctx, u, meta)
		return err
	})
	if err != nil {
		return nil, err
	}
	s.log.InfoContext(ctx, "user registered", "registered_user_id", u.ID.String())
	return res, nil
}

// Login verifies credentials with brute-force protection.
func (s *AuthService) Login(ctx context.Context, email, password string, meta ClientMeta) (*AuthResult, error) {
	email = domain.NormalizeEmail(email)
	if email == "" || password == "" || len(password) > 4*domain.MaxPasswordLen {
		return nil, domain.NewError(domain.CodeInvalidCredentials, "invalid email or password")
	}
	ip := meta.IP.String()

	if wait, err := s.guard.Check(ctx, email, ip); err != nil {
		// Fail open: brute-force protection must not take login down with Redis.
		s.metrics.FailOpen.WithLabelValues("login_guard").Inc()
		s.log.WarnContext(ctx, "login guard unavailable, failing open", "error", err)
	} else if wait > 0 {
		return nil, domain.ErrRateLimited(wait)
	}

	fail := func() error {
		s.metrics.LoginFailures.Inc()
		if err := s.guard.RecordFailure(ctx, email, ip); err != nil {
			s.log.WarnContext(ctx, "record login failure", "error", err)
		}
		return domain.NewError(domain.CodeInvalidCredentials, "invalid email or password")
	}

	u, err := s.users.GetByEmail(ctx, email)
	if domain.IsCode(err, domain.CodeNotFound) {
		s.hasher.VerifyDummy(ctx, password) // equalise timing
		return nil, fail()
	}
	if err != nil {
		return nil, err
	}
	ok, rehash, err := s.hasher.Verify(ctx, password, u.PasswordHash)
	if err != nil {
		return nil, fmt.Errorf("verify password: %w", err)
	}
	if !ok {
		return nil, fail()
	}
	if !u.IsActive() {
		return nil, domain.NewError(domain.CodeAccountSuspended, "account is suspended")
	}
	if err := s.guard.Reset(ctx, email); err != nil {
		s.log.WarnContext(ctx, "reset login guard", "error", err)
	}
	if rehash {
		s.upgradeHash(ctx, u, password)
	}
	return s.startSession(ctx, u, meta)
}

// upgradeHash transparently re-hashes with current parameters. Failure is
// non-fatal: the old hash still verifies.
func (s *AuthService) upgradeHash(ctx context.Context, u *domain.User, password string) {
	h, err := s.hasher.Hash(ctx, password)
	if err == nil {
		err = s.users.UpdatePasswordHash(ctx, u.ID, h, u.PasswordChangedAt)
	}
	if err != nil {
		s.log.WarnContext(ctx, "password rehash failed", "error", err)
	}
}

// Refresh rotates a refresh token. Presenting an already-rotated token is
// treated as theft: the whole session family is revoked.
func (s *AuthService) Refresh(ctx context.Context, refreshToken string, meta ClientMeta) (*AuthResult, error) {
	invalid := domain.ErrUnauthorized("invalid or expired refresh token")
	if refreshToken == "" || len(refreshToken) > 128 {
		return nil, invalid
	}
	rt, err := s.tokens.GetByHash(ctx, hashToken(refreshToken))
	if domain.IsCode(err, domain.CodeNotFound) {
		return nil, invalid
	}
	if err != nil {
		return nil, err
	}
	now := s.clock.Now()
	if rt.RevokedAt != nil {
		if rt.RevokedReason == "rotated" {
			s.revokeForReuse(ctx, rt)
		}
		return nil, invalid
	}
	if !now.Before(rt.ExpiresAt) {
		return nil, invalid
	}
	u, err := s.users.GetByID(ctx, rt.UserID)
	if err != nil {
		return nil, err
	}
	if !u.IsActive() {
		return nil, domain.NewError(domain.CodeAccountSuspended, "account is suspended")
	}

	plain, next := s.newRefreshToken(u.ID, rt.FamilyID, meta)
	if err := s.tokens.Rotate(ctx, rt.ID, next); err != nil {
		if errors.Is(err, ErrTokenNotActive) {
			// Lost a race with another use of the same token: indistinguishable
			// from replay by an attacker, so treat it as reuse.
			s.revokeForReuse(ctx, rt)
			return nil, invalid
		}
		return nil, err
	}
	access, exp, err := s.issuer.Issue(u.ID, u.Role, rt.FamilyID)
	if err != nil {
		return nil, err
	}
	return &AuthResult{User: u, AccessToken: access, AccessExpiresAt: exp, RefreshToken: plain, RefreshExpiresAt: next.ExpiresAt}, nil
}

func (s *AuthService) revokeForReuse(ctx context.Context, rt *RefreshToken) {
	s.log.WarnContext(ctx, "refresh token reuse detected; revoking session family",
		"session_id", rt.FamilyID.String(), "affected_user_id", rt.UserID.String())
	if err := s.tokens.RevokeFamily(ctx, rt.FamilyID, "reuse_detected"); err != nil {
		s.log.ErrorContext(ctx, "revoke family after reuse", "error", err)
	}
	s.denySessions(ctx, rt.FamilyID)
}

// Logout ends the caller's session (refresh family + outstanding access tokens).
func (s *AuthService) Logout(ctx context.Context, p *Principal) error {
	if err := s.tokens.RevokeFamily(ctx, p.SessionID, "logout"); err != nil {
		return err
	}
	s.denySessions(ctx, p.SessionID)
	return nil
}

// LogoutAll ends every session of the caller.
func (s *AuthService) LogoutAll(ctx context.Context, p *Principal) error {
	return s.RevokeAllSessions(ctx, p.UserID, "logout_all")
}

// RevokeAllSessions is used by logout-all, password changes and suspensions.
func (s *AuthService) RevokeAllSessions(ctx context.Context, userID uuid.UUID, reason string) error {
	families, err := s.tokens.RevokeAllForUser(ctx, userID, reason)
	if err != nil {
		return err
	}
	s.denySessions(ctx, families...)
	return nil
}

func (s *AuthService) denySessions(ctx context.Context, sids ...uuid.UUID) {
	for _, sid := range sids {
		if err := s.denylist.Revoke(ctx, sid, s.cfg.AccessTTL); err != nil {
			// Access tokens expire within AccessTTL regardless.
			s.metrics.FailOpen.WithLabelValues("session_denylist_write").Inc()
			s.log.WarnContext(ctx, "denylist session", "error", err)
		}
	}
}

// Authenticate verifies an access token and returns the principal.
func (s *AuthService) Authenticate(ctx context.Context, token string) (*Principal, error) {
	claims, err := s.issuer.Parse(token)
	if err != nil {
		return nil, domain.ErrUnauthorized("invalid or expired access token")
	}
	revoked, err := s.denylist.IsRevoked(ctx, claims.SessionID)
	if err != nil {
		// Fail open (documented in ADR B6): refresh tokens remain enforced
		// in PostgreSQL; access tokens are short-lived.
		s.metrics.FailOpen.WithLabelValues("session_denylist").Inc()
		s.log.WarnContext(ctx, "session denylist unavailable, failing open", "error", err)
	} else if revoked {
		return nil, domain.ErrUnauthorized("session has been revoked")
	}
	return &Principal{UserID: claims.UserID, Role: claims.Role, SessionID: claims.SessionID, ExpiresAt: claims.ExpiresAt}, nil
}

// ChangePassword verifies the current password, stores the new one, revokes
// every other session and returns a fresh session for the caller.
func (s *AuthService) ChangePassword(ctx context.Context, p *Principal, current, next string, meta ClientMeta) (*AuthResult, error) {
	var v domain.Validator
	v.Check(current != "", "current_password", "is required")
	v.Add("new_password", domain.ValidatePassword(next, "new_password"))
	v.Check(next != current, "new_password", "must differ from the current password")
	if err := v.Err(); err != nil {
		return nil, err
	}
	u, err := s.users.GetByID(ctx, p.UserID)
	if err != nil {
		return nil, err
	}
	ok, _, err := s.hasher.Verify(ctx, current, u.PasswordHash)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, domain.NewError(domain.CodeInvalidCredentials, "current password is incorrect")
	}
	hash, err := s.hasher.Hash(ctx, next)
	if err != nil {
		return nil, err
	}
	var res *AuthResult
	var families []uuid.UUID
	err = s.tx.WithinTx(ctx, func(ctx context.Context) error {
		if err := s.users.UpdatePasswordHash(ctx, u.ID, hash, s.clock.Now().UTC()); err != nil {
			return err
		}
		var err error
		if families, err = s.tokens.RevokeAllForUser(ctx, u.ID, "password_change"); err != nil {
			return err
		}
		res, err = s.startSession(ctx, u, meta)
		return err
	})
	if err != nil {
		return nil, err
	}
	s.denySessions(ctx, families...)
	return res, nil
}

func (s *AuthService) startSession(ctx context.Context, u *domain.User, meta ClientMeta) (*AuthResult, error) {
	family := uuid.Must(uuid.NewV7())
	plain, rt := s.newRefreshToken(u.ID, family, meta)
	if err := s.tokens.Create(ctx, rt); err != nil {
		return nil, err
	}
	access, exp, err := s.issuer.Issue(u.ID, u.Role, family)
	if err != nil {
		return nil, err
	}
	return &AuthResult{User: u, AccessToken: access, AccessExpiresAt: exp, RefreshToken: plain, RefreshExpiresAt: rt.ExpiresAt}, nil
}

func (s *AuthService) newRefreshToken(userID, family uuid.UUID, meta ClientMeta) (string, *RefreshToken) {
	var b [32]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never fails (Go 1.24+)
	plain := base64.RawURLEncoding.EncodeToString(b[:])
	now := s.clock.Now().UTC()
	ua := meta.UserAgent
	if len(ua) > 256 {
		ua = ua[:256]
	}
	return plain, &RefreshToken{
		ID: uuid.Must(uuid.NewV7()), UserID: userID, FamilyID: family, TokenHash: hashToken(plain),
		CreatedAt: now, ExpiresAt: now.Add(s.cfg.RefreshTTL), UserAgent: ua, IP: meta.IP,
	}
}

func hashToken(plain string) []byte {
	h := sha256.Sum256([]byte(plain))
	return h[:]
}
