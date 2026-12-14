package domain

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// Scope distinguishes the cross-game board from per-game boards.
type Scope string

const (
	ScopeGlobal Scope = "global"
	ScopeGame   Scope = "game"
)

// Board identifies one ranked set: (scope, game, period).
type Board struct {
	Scope  Scope
	GameID uuid.UUID // uuid.Nil for global boards
	Period Period
	// LowerIsBetter marks a lower-is-better game board. It does not change
	// the board's identity (String, Redis key); it tells readers that stored
	// rank values are negated game values. Global boards are always points.
	LowerIsBetter bool
}

// GlobalBoard returns the global board for a period.
func GlobalBoard(p Period) Board { return Board{Scope: ScopeGlobal, Period: p} }

// GameBoard returns a game's board for a period. Use BoardFor when scores
// will be read, so lower-is-better values are decoded correctly.
func GameBoard(gameID uuid.UUID, p Period) Board {
	return Board{Scope: ScopeGame, GameID: gameID, Period: p}
}

// BoardFor returns a game's board for a period, carrying its sort order.
func BoardFor(g *Game, p Period) Board {
	b := GameBoard(g.ID, p)
	b.LowerIsBetter = g.LowerIsBetter()
	return b
}

// RankValue maps a game value onto the "higher ranks first" axis used by
// Redis and SQL: lower-is-better values are negated. Applying it twice
// returns the original value.
func RankValue(value int64, lowerIsBetter bool) int64 {
	if lowerIsBetter {
		return -value
	}
	return value
}

// String is a stable, human-readable board identifier
// ("global", "game:<id>", "game:<id>:daily:2026-12-14", "daily:2026-12-14").
func (b Board) String() string {
	var s string
	if b.Scope == ScopeGlobal {
		if b.Period.IsAllTime() {
			return "global"
		}
	} else {
		s = "game:" + b.GameID.String()
		if b.Period.IsAllTime() {
			return s
		}
		s += ":"
	}
	return s + string(b.Period.Type) + ":" + b.Period.Key
}

// --- Member encoding ---------------------------------------------------------

// maxMemberMillis is the inverted-time base: 13 decimal digits covers
// timestamps until the year 2286.
const maxMemberMillis int64 = 9_999_999_999_999

// memberPrefixLen is the width of the inverted-time prefix.
const memberPrefixLen = 13

// EncodeMember builds the sorted-set member for a user.
//
// Redis orders equal scores lexicographically, and ZREVRANGE reverses that
// order. Prefixing the member with (max - achievedAtMillis) therefore ranks
// the earliest achiever first among equal scores; identical milliseconds fall
// back to the user ID (higher first). SQL reproduces this ordering with
// ORDER BY value DESC, achieved_at ASC, user_id DESC.
func EncodeMember(userID uuid.UUID, achievedAt time.Time) string {
	ms := achievedAt.UnixMilli()
	ms = max(0, min(ms, maxMemberMillis))
	b := make([]byte, 0, memberPrefixLen+1+36)
	b = appendPadded(b, maxMemberMillis-ms)
	b = append(b, '|')
	b = append(b, userID.String()...)
	return string(b)
}

func appendPadded(b []byte, v int64) []byte {
	var buf [memberPrefixLen]byte
	for i := memberPrefixLen - 1; i >= 0; i-- {
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return append(b, buf[:]...)
}

// ErrBadMember reports a member string that does not match the encoding.
var ErrBadMember = errors.New("malformed leaderboard member")

// DecodeMember extracts the user ID and tie-break time from a member.
func DecodeMember(member string) (uuid.UUID, time.Time, error) {
	if len(member) != memberPrefixLen+1+36 || member[memberPrefixLen] != '|' {
		return uuid.Nil, time.Time{}, ErrBadMember
	}
	inv, err := strconv.ParseInt(member[:memberPrefixLen], 10, 64)
	if err != nil {
		return uuid.Nil, time.Time{}, ErrBadMember
	}
	id, err := uuid.Parse(member[memberPrefixLen+1:])
	if err != nil {
		return uuid.Nil, time.Time{}, ErrBadMember
	}
	return id, time.UnixMilli(maxMemberMillis - inv).UTC(), nil
}

// --- Scoring math --------------------------------------------------------------

// Contribution converts a per-game value into global points:
//
//	floor(value × weight × 100 / maxScore)
//
// A perfect best score in a weight-100 game is worth 10,000 points. The
// computation uses arbitrary precision so it can never overflow, and the
// result is clamped to MaxExactScore. SQL uses the identical expression.
func Contribution(value int64, weight int, maxScore int64) int64 {
	if value <= 0 || weight <= 0 || maxScore <= 0 {
		return 0
	}
	n := new(big.Int).SetInt64(value)
	n.Mul(n, big.NewInt(int64(weight)*100))
	n.Quo(n, big.NewInt(maxScore))
	if !n.IsInt64() || n.Int64() > MaxExactScore {
		return MaxExactScore
	}
	return n.Int64()
}

// GamePoints converts a game value into global points, honouring the
// game's direction. For lower-is-better games the distance below max_score
// is what earns points, so a perfect 0 is worth the full weight×100:
//
//	floor((maxScore − value) × weight × 100 / maxScore)
func GamePoints(value int64, weight int, maxScore int64, lowerIsBetter bool) int64 {
	if lowerIsBetter {
		value = max(maxScore-value, 0)
	}
	return Contribution(value, weight, maxScore)
}

// Percentile is the share of players ranked at or below the user, in percent,
// rounded to two decimals: 100 × (N − rank + 1) / N. Rank is 1-based.
func Percentile(rank, total int64) float64 {
	if rank < 1 || total < 1 || rank > total {
		return 0
	}
	p := 100 * float64(total-rank+1) / float64(total)
	return math.Round(p*100) / 100
}

// --- Read models -------------------------------------------------------------

// Entry is one ranked row.
type Entry struct {
	Rank        int64
	UserID      uuid.UUID
	Username    string
	DisplayName string
	Score       int64
	AchievedAt  time.Time
}

// Page is a slice of a leaderboard.
type Page struct {
	Board   Board
	Entries []Entry
	Total   int64
	Offset  int64
	Limit   int64
	// Source is "live" (Redis) or "archive" (PostgreSQL snapshot).
	Source string
}

// Standing is one user's position on a board.
type Standing struct {
	Board      Board
	UserID     uuid.UUID
	Rank       int64 // 1-based
	Score      int64
	AchievedAt time.Time
	Total      int64
	Percentile float64
	Neighbors  []Entry
}

// RankPoint is one point of a user's rank history.
type RankPoint struct {
	AsOf  time.Time
	Rank  int64
	Score int64
}

// --- Updates -------------------------------------------------------------------

// BoardUpdate is an absolute, idempotent "user now has value V reached at T"
// instruction for one board. Applying it twice, or out of order, is a no-op.
type BoardUpdate struct {
	Board      Board
	UserID     uuid.UUID
	Value      int64
	AchievedAt time.Time
	// For global boards: the game this value came from and its global points.
	GameID       uuid.UUID
	Contribution int64
	// LowerIsBetter is the source game's direction. Stores rank by
	// RankValue(Value, LowerIsBetter), so "strictly better" is always
	// "strictly greater" in storage.
	LowerIsBetter bool
	// ExpireAt is when Redis may drop the board (zero = never).
	ExpireAt time.Time
}

// Validate guards against corrupt events reaching the store.
func (u *BoardUpdate) Validate() error {
	if u.UserID == uuid.Nil {
		return fmt.Errorf("board update: missing user id")
	}
	if u.Value < 0 || u.Value > MaxExactScore {
		return fmt.Errorf("board update: value %d out of range", u.Value)
	}
	if u.Board.Scope == ScopeGlobal && (u.GameID == uuid.Nil || u.Contribution < 0) {
		return fmt.Errorf("board update: global update needs game id and contribution")
	}
	return nil
}
