package domain

import (
	"crypto/sha256"
	"encoding/binary"
	"net/netip"
	"time"

	"github.com/google/uuid"
)

// Submission is one accepted score report.
type Submission struct {
	ID             uuid.UUID
	UserID         uuid.UUID
	GameID         uuid.UUID
	Score          int64
	IdempotencyKey string
	RequestHash    []byte
	ClientIP       netip.Addr
	SubmittedAt    time.Time
}

// MaxIdempotencyKeyLen bounds the client-chosen key.
const MaxIdempotencyKeyLen = 128

// ValidateIdempotencyKey accepts 1–128 printable ASCII characters.
func ValidateIdempotencyKey(key string) error {
	if key == "" {
		return ErrValidation(FieldError{"Idempotency-Key", "header is required"})
	}
	if len(key) > MaxIdempotencyKeyLen {
		return ErrValidation(FieldError{"Idempotency-Key", "must be at most 128 characters"})
	}
	for i := 0; i < len(key); i++ {
		if key[i] < 0x21 || key[i] > 0x7e {
			return ErrValidation(FieldError{"Idempotency-Key", "must contain only printable ASCII without spaces"})
		}
	}
	return nil
}

// SubmissionRequestHash fingerprints the semantic content of a submission so
// a reused Idempotency-Key with a different payload is detected.
func SubmissionRequestHash(gameID uuid.UUID, score int64) []byte {
	h := sha256.New()
	h.Write([]byte("score-submission/v1"))
	h.Write(gameID[:])
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(score))
	h.Write(b[:])
	return h.Sum(nil)
}

// Stats are the absolute aggregates for one (user, game, period).
type Stats struct {
	UserID           uuid.UUID
	GameID           uuid.UUID
	PeriodType       PeriodType
	PeriodStart      time.Time // civil date, UTC midnight
	BestScore        int64
	BestAchievedAt   time.Time
	TotalScore       int64
	TotalAchievedAt  time.Time
	SubmissionCount  int
	FirstSubmittedAt time.Time
	LastSubmittedAt  time.Time
}

// LeaderboardValue returns the value a strategy ranks by, and when that value
// was reached (the tie-break key).
func (s *Stats) LeaderboardValue(strategy ScoringStrategy) (int64, time.Time) {
	if strategy == StrategyCumulative {
		return min(s.TotalScore, MaxExactScore), s.TotalAchievedAt
	}
	return s.BestScore, s.BestAchievedAt
}

// SubmissionTime normalizes a server timestamp to the millisecond precision
// shared by PostgreSQL and the Redis member encoding.
func SubmissionTime(t time.Time) time.Time { return t.UTC().Truncate(time.Millisecond) }
