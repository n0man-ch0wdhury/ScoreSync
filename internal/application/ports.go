// Package application contains ScoreSync's use cases. Services orchestrate
// domain rules and talk to infrastructure exclusively through the ports
// (interfaces) declared in this file.
package application

import (
	"context"
	"errors"
	"net/netip"
	"time"

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

// Clock abstracts time so tests can control it.
type Clock interface{ Now() time.Time }

// SystemClock is the real clock.
type SystemClock struct{}

func (SystemClock) Now() time.Time { return time.Now() }

// TxManager runs fn in a database transaction. Repositories called with the
// ctx passed to fn participate in that transaction. Nested calls reuse the
// outer transaction.
type TxManager interface {
	WithinTx(ctx context.Context, fn func(ctx context.Context) error) error
}

// Locker provides cluster-wide mutual exclusion (PostgreSQL advisory locks).
type Locker interface {
	// TryLock returns ok=false if another holder owns key. unlock must be
	// called when ok is true.
	TryLock(ctx context.Context, key string) (unlock func(), ok bool, err error)
}

// --- Users & sessions ----------------------------------------------------------

// PageRequest holds cursor-pagination parameters.
type PageRequest struct {
	Cursor string
	Limit  int
}

type UserFilter struct {
	Status domain.UserStatus
	Role   domain.Role
	Page   PageRequest
}

type UserRepository interface {
	Create(ctx context.Context, u *domain.User) error
	GetByID(ctx context.Context, id uuid.UUID) (*domain.User, error)
	GetByEmail(ctx context.Context, email string) (*domain.User, error)
	UpdateProfile(ctx context.Context, id uuid.UUID, username, displayName *string) (*domain.User, error)
	UpdatePasswordHash(ctx context.Context, id uuid.UUID, hash string, changedAt time.Time) error
	UpdateRoleStatus(ctx context.Context, id uuid.UUID, role *domain.Role, status *domain.UserStatus) (*domain.User, error)
	List(ctx context.Context, f UserFilter) ([]domain.User, string, error)
	Summaries(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]domain.UserSummary, error)
	// Statuses returns the status of each existing user in ids.
	Statuses(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]domain.UserStatus, error)
}

// RefreshToken is a stored, hashed refresh credential. All tokens of one
// login session share a FamilyID, which is also the access token's sid claim.
type RefreshToken struct {
	ID            uuid.UUID
	UserID        uuid.UUID
	FamilyID      uuid.UUID
	TokenHash     []byte
	ExpiresAt     time.Time
	CreatedAt     time.Time
	RevokedAt     *time.Time
	RevokedReason string
	UserAgent     string
	IP            netip.Addr
}

// ErrTokenNotActive is returned by Rotate when the token was revoked
// concurrently (or already rotated).
var ErrTokenNotActive = errors.New("refresh token is not active")

type RefreshTokenRepository interface {
	Create(ctx context.Context, t *RefreshToken) error
	GetByHash(ctx context.Context, hash []byte) (*RefreshToken, error)
	// Rotate revokes oldID (only if still active) and inserts next atomically.
	Rotate(ctx context.Context, oldID uuid.UUID, next *RefreshToken) error
	RevokeFamily(ctx context.Context, familyID uuid.UUID, reason string) error
	// RevokeAllForUser revokes every active token and returns affected families.
	RevokeAllForUser(ctx context.Context, userID uuid.UUID, reason string) ([]uuid.UUID, error)
	DeleteExpired(ctx context.Context, before time.Time) (int64, error)
}

// PasswordHasher hashes and verifies passwords (Argon2id).
type PasswordHasher interface {
	Hash(ctx context.Context, password string) (string, error)
	// Verify reports whether password matches encoded and whether the stored
	// hash uses outdated parameters and should be re-hashed.
	Verify(ctx context.Context, password, encoded string) (ok, needsRehash bool, err error)
	// VerifyDummy burns the same CPU/memory as Verify, so logins for unknown
	// accounts are indistinguishable by timing.
	VerifyDummy(ctx context.Context, password string)
}

// AccessClaims are the verified contents of an access token.
type AccessClaims struct {
	UserID    uuid.UUID
	Role      domain.Role
	SessionID uuid.UUID
	TokenID   string
	ExpiresAt time.Time
}

type TokenIssuer interface {
	Issue(userID uuid.UUID, role domain.Role, sessionID uuid.UUID) (token string, expiresAt time.Time, err error)
	Parse(token string) (*AccessClaims, error)
}

// SessionDenylist revokes access tokens of a session before they expire.
type SessionDenylist interface {
	Revoke(ctx context.Context, sessionID uuid.UUID, ttl time.Duration) error
	IsRevoked(ctx context.Context, sessionID uuid.UUID) (bool, error)
}

// LoginGuard implements brute-force protection.
type LoginGuard interface {
	// Check returns a positive duration when the account or IP is locked out.
	Check(ctx context.Context, email, ip string) (time.Duration, error)
	RecordFailure(ctx context.Context, email, ip string) error
	Reset(ctx context.Context, email string) error
}

// --- Games -------------------------------------------------------------------

type GameFilter struct {
	Status domain.GameStatus // empty = any
	Page   PageRequest
}

// GameStats are aggregate statistics for one game (all-time).
type GameStats struct {
	Players          int64
	Submissions      int64
	AverageValue     float64
	TopValue         int64
	LastSubmissionAt *time.Time
}

type GameRepository interface {
	Create(ctx context.Context, g *domain.Game) error
	GetByID(ctx context.Context, id uuid.UUID) (*domain.Game, error)
	Update(ctx context.Context, id uuid.UUID, u domain.GameUpdate) (*domain.Game, error)
	Delete(ctx context.Context, id uuid.UUID) error
	List(ctx context.Context, f GameFilter) ([]domain.Game, string, error)
	ListAll(ctx context.Context) ([]domain.Game, error)
	Stats(ctx context.Context, id uuid.UUID) (*GameStats, error)
}

// --- Scores ------------------------------------------------------------------

// UserGame is one game a user has played, with all-time stats.
type UserGame struct {
	Game  domain.Game
	Stats domain.Stats
}

type ScoreRepository interface {
	// InsertSubmission returns false (and no error) when (user, key) exists.
	InsertSubmission(ctx context.Context, s *domain.Submission) (bool, error)
	GetByIdempotencyKey(ctx context.Context, userID uuid.UUID, key string) (*domain.Submission, error)
	// UpsertStats atomically folds the submission into every period row and
	// returns the absolute post-update state, in the order of periods.
	UpsertStats(ctx context.Context, s *domain.Submission, periods []domain.Period, lowerIsBetter bool) ([]domain.Stats, error)
	GetStats(ctx context.Context, userID, gameID uuid.UUID, p domain.Period) (*domain.Stats, error)
	UserGames(ctx context.Context, userID uuid.UUID) ([]UserGame, error)
	// UserStatsSince lists the user's all-time rows plus timed-period rows
	// starting on/after since (used to add/remove a user from live boards).
	UserStatsSince(ctx context.Context, userID uuid.UUID, since time.Time) ([]domain.Stats, error)
	History(ctx context.Context, userID, gameID uuid.UUID, page PageRequest) ([]domain.Submission, string, error)
}

// --- Competitions --------------------------------------------------------------

type CompetitionFilter struct {
	GameID uuid.UUID               // uuid.Nil = any game
	State  domain.CompetitionState // empty = any
	Now    time.Time
	Page   PageRequest
}

// CompetitionEntry is one player's aggregate inside a competition.
type CompetitionEntry struct {
	Competition domain.Competition
	Stats       domain.Stats
}

type CompetitionRepository interface {
	Create(ctx context.Context, c *domain.Competition) error
	GetByID(ctx context.Context, id uuid.UUID) (*domain.Competition, error)
	// GetMany returns the existing competitions among ids.
	GetMany(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]domain.Competition, error)
	// Update persists name, description and window.
	Update(ctx context.Context, c *domain.Competition) error
	Delete(ctx context.Context, id uuid.UUID) error
	List(ctx context.Context, f CompetitionFilter) ([]domain.Competition, string, error)
	// EndingAfter lists competitions whose window ends after t (live boards).
	EndingAfter(ctx context.Context, t time.Time) ([]domain.Competition, error)

	// LockGameShared / LockGameExclusive take a transaction-scoped advisory
	// lock on a game's competitions. Submissions hold it shared (they never
	// block each other); creating or re-windowing a competition holds it
	// exclusively, so a backfill can never miss an in-flight submission.
	LockGameShared(ctx context.Context, gameID uuid.UUID) error
	LockGameExclusive(ctx context.Context, gameID uuid.UUID) error

	// LiveForGame lists competitions of the game whose window contains at.
	LiveForGame(ctx context.Context, gameID uuid.UUID, at time.Time) ([]domain.Competition, error)
	// UpsertEntries folds a submission into each competition (absolute
	// post-update state, in the order of comps).
	UpsertEntries(ctx context.Context, s *domain.Submission, comps []domain.Competition, lowerIsBetter bool) ([]domain.Stats, error)
	// Backfill recomputes every entry of c from score_submissions in its window.
	Backfill(ctx context.Context, c *domain.Competition, lowerIsBetter bool) (int64, error)
	// UserEntries lists a user's entries in competitions ending after t.
	UserEntries(ctx context.Context, userID uuid.UUID, endsAfter time.Time) ([]CompetitionEntry, error)

	// Final standings straight from PostgreSQL (used once Redis keys expire).
	Page(ctx context.Context, b domain.Board, offset, limit int64) ([]domain.Entry, int64, error)
	Standing(ctx context.Context, b domain.Board, userID uuid.UUID, radius int64) (*domain.Standing, error)
	Report(ctx context.Context, competitionID uuid.UUID, limit int) ([]ReportRow, error)
}

// --- Outbox --------------------------------------------------------------------

type OutboxStatus string

const (
	OutboxPending   OutboxStatus = "pending"
	OutboxProcessed OutboxStatus = "processed"
	OutboxDead      OutboxStatus = "dead"
)

type OutboxEvent struct {
	ID            int64
	Type          string
	Payload       []byte
	Headers       map[string]string
	Status        OutboxStatus
	Attempts      int
	NextAttemptAt time.Time
	LastError     string
	CreatedAt     time.Time
	ProcessedAt   *time.Time
}

type OutboxBacklog struct {
	Pending       int64
	Dead          int64
	OldestPending *time.Time
}

type OutboxRepository interface {
	Enqueue(ctx context.Context, eventType string, payload any, headers map[string]string) (int64, error)
	MarkProcessed(ctx context.Context, ids ...int64) error
	// Claim leases up to limit due events (FOR UPDATE SKIP LOCKED) and
	// increments their attempt counter.
	Claim(ctx context.Context, limit int, lease time.Duration) ([]OutboxEvent, error)
	Fail(ctx context.Context, id int64, errMsg string, retryAt time.Time, dead bool) error
	List(ctx context.Context, status OutboxStatus, page PageRequest) ([]OutboxEvent, string, error)
	Retry(ctx context.Context, id int64) error
	Backlog(ctx context.Context) (*OutboxBacklog, error)
	DeleteProcessedBefore(ctx context.Context, before time.Time) (int64, error)
	// NotProcessedBefore pages through score events that were not processed
	// before t (pending, or processed at/after t), for rebuild replay.
	NotProcessedBefore(ctx context.Context, t time.Time, afterID int64, limit int) ([]OutboxEvent, error)
}

// --- Leaderboards ------------------------------------------------------------

// SeedRow is one row used to rebuild a board from PostgreSQL. For global
// boards there is one row per (user, game) and rows MUST arrive grouped by
// user; for game boards GameID is uuid.Nil.
type SeedRow struct {
	UserID       uuid.UUID
	GameID       uuid.UUID
	Value        int64
	AchievedAt   time.Time
	Contribution int64
	// LowerIsBetter is the source game's direction; stores rank by
	// domain.RankValue(Value, LowerIsBetter).
	LowerIsBetter bool
}

// BoardBuilder writes a replacement board to temporary keys and swaps it in
// atomically on Commit.
type BoardBuilder interface {
	Add(ctx context.Context, row SeedRow) error
	Commit(ctx context.Context) error
	Abort(ctx context.Context)
}

// LeaderboardStore is the Redis sorted-set engine.
type LeaderboardStore interface {
	// Apply idempotently applies updates (one atomic script per board).
	Apply(ctx context.Context, updates []domain.BoardUpdate) error
	// ApplyGroups applies several independent groups in one round trip and
	// reports an error per group.
	ApplyGroups(ctx context.Context, groups [][]domain.BoardUpdate) []error
	// Top returns ranked entries (without names) and the board size.
	Top(ctx context.Context, b domain.Board, offset, limit int64) ([]domain.Entry, int64, error)
	// Standing returns nil when the user is not on the board.
	Standing(ctx context.Context, b domain.Board, userID uuid.UUID, radius int64) (*domain.Standing, error)
	Standings(ctx context.Context, boards []domain.Board, userID uuid.UUID) ([]*domain.Standing, error)
	Count(ctx context.Context, b domain.Board) (int64, error)
	Remove(ctx context.Context, b domain.Board, userID uuid.UUID, gameIDs []uuid.UUID) error
	// DeleteBoard drops a whole board (e.g. a deleted competition).
	DeleteBoard(ctx context.Context, b domain.Board) error
	NewBuilder(ctx context.Context, b domain.Board, expireAt time.Time) (BoardBuilder, error)
	Publish(ctx context.Context, boards []domain.Board) error
}

// BoardSource reads board contents from PostgreSQL (source of truth).
type BoardSource interface {
	// Stream emits the board's rows from one consistent snapshot and returns
	// the snapshot's start time (database clock).
	Stream(ctx context.Context, b domain.Board, fn func(SeedRow) error) (time.Time, error)
	Count(ctx context.Context, b domain.Board) (int64, error)
	TopK(ctx context.Context, b domain.Board, k int) ([]domain.Entry, error)
}

// ArchiveRepository stores frozen standings in PostgreSQL.
type ArchiveRepository interface {
	// ArchivePeriod snapshots every board of a period (global + each game)
	// as of asOf. It is idempotent: returns done=false if already archived.
	ArchivePeriod(ctx context.Context, p domain.Period, asOf time.Time, topN int) (done bool, boards, rows int, err error)
	Page(ctx context.Context, b domain.Board, asOf time.Time, offset, limit int64) ([]domain.Entry, int64, error)
	UserHistory(ctx context.Context, userID uuid.UUID, gameID uuid.UUID, from, to time.Time) ([]domain.RankPoint, error)
}

// --- Reports -------------------------------------------------------------------

// ReportQuery covers [From, To) in civil dates, compared with [PrevFrom, PrevTo).
type ReportQuery struct {
	GameID   uuid.UUID // uuid.Nil = global
	From     time.Time
	To       time.Time
	PrevFrom time.Time
	PrevTo   time.Time
	Limit    int
}

type ReportRow struct {
	Rank         int64
	UserID       uuid.UUID
	Username     string
	DisplayName  string
	Score        int64
	GamesPlayed  int64
	Submissions  int64
	PreviousRank *int64
}

type ReportRepository interface {
	TopPlayers(ctx context.Context, q ReportQuery) ([]ReportRow, error)
}

// --- Audit ---------------------------------------------------------------------

type AuditLog interface {
	Record(ctx context.Context, actorID uuid.UUID, action, targetType, targetID string, details map[string]any) error
}
