package domain

import (
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Outbox event types. Payloads are versioned JSON; consumers must tolerate
// unknown fields.
const (
	EventScoreRecorded    = "score.recorded"
	EventUserSuspended    = "user.suspended"
	EventUserReactivated  = "user.reactivated"
	EventRebuildRequested = "leaderboard.rebuild_requested"
)

// PeriodValue is the absolute leaderboard state of one (user, game, period)
// after a submission, as computed under PostgreSQL row locks.
type PeriodValue struct {
	Type       PeriodType `json:"type"`
	Key        string     `json:"key"`
	Value      int64      `json:"value"`
	AchievedAt time.Time  `json:"achieved_at"`
}

// ScoreRecorded is emitted in the same transaction as the submission.
// It carries absolute values, never deltas, which is what makes processing
// idempotent and order-insensitive.
type ScoreRecorded struct {
	Version      int             `json:"v"`
	SubmissionID uuid.UUID       `json:"submission_id"`
	UserID       uuid.UUID       `json:"user_id"`
	GameID       uuid.UUID       `json:"game_id"`
	Score        int64           `json:"score"`
	SubmittedAt  time.Time       `json:"submitted_at"`
	Strategy     ScoringStrategy `json:"strategy"`
	SortOrder    SortOrder       `json:"sort_order,omitempty"` // empty in v1 events = desc
	MaxScore     int64           `json:"max_score"`
	GlobalWeight int             `json:"global_weight"`
	Periods      []PeriodValue   `json:"periods"`
	// Competitions holds the player's absolute state in every competition
	// of this game whose window contains the submission (v1 events: none).
	Competitions []CompetitionValue `json:"competitions,omitempty"`
}

// NewScoreRecorded builds the event from the post-upsert stats rows.
func NewScoreRecorded(sub *Submission, game *Game, stats []Stats, cal Calendar) ScoreRecorded {
	ev := ScoreRecorded{
		Version:      1,
		SubmissionID: sub.ID,
		UserID:       sub.UserID,
		GameID:       sub.GameID,
		Score:        sub.Score,
		SubmittedAt:  sub.SubmittedAt,
		Strategy:     game.ScoringStrategy,
		SortOrder:    game.SortOrder,
		MaxScore:     game.MaxScore,
		GlobalWeight: game.GlobalWeight,
		Periods:      make([]PeriodValue, 0, len(stats)),
	}
	for i := range stats {
		s := &stats[i]
		v, at := s.LeaderboardValue(game.ScoringStrategy)
		p := cal.FromStartDate(s.PeriodType, s.PeriodStart)
		ev.Periods = append(ev.Periods, PeriodValue{Type: s.PeriodType, Key: p.Key, Value: v, AchievedAt: at})
	}
	return ev
}

// Retention says how long Redis keeps a closed period's board. History is
// served from PostgreSQL afterwards; this only bounds memory.
type Retention map[PeriodType]time.Duration

// DefaultRetention keeps recent periods live for comparisons.
func DefaultRetention() Retention {
	return Retention{
		PeriodDaily:   7 * 24 * time.Hour,
		PeriodWeekly:  28 * 24 * time.Hour,
		PeriodMonthly: 90 * 24 * time.Hour,
		// Ended competitions stay live in Redis for a month; final standings
		// are served from PostgreSQL afterwards.
		PeriodCompetition: 30 * 24 * time.Hour,
	}
}

// ExpireAt returns when a period's Redis keys may be dropped (zero = never).
func (r Retention) ExpireAt(p Period) time.Time {
	if p.IsAllTime() {
		return time.Time{}
	}
	return p.End.Add(r[p.Type])
}

// BoardUpdates expands the event into one update per affected board: the game
// board for each period, plus the global board for each period when the game
// participates in global rankings.
func (e *ScoreRecorded) BoardUpdates(cal Calendar, ret Retention) ([]BoardUpdate, error) {
	if e.UserID == uuid.Nil || e.GameID == uuid.Nil {
		return nil, fmt.Errorf("score.recorded: missing ids")
	}
	lower := e.SortOrder == SortLowerFirst
	out := make([]BoardUpdate, 0, 2*len(e.Periods))
	for _, pv := range e.Periods {
		p, err := cal.ParseKey(pv.Type, pv.Key)
		if err != nil {
			return nil, fmt.Errorf("score.recorded: period %s/%s: %w", pv.Type, pv.Key, err)
		}
		value := max(0, min(pv.Value, MaxExactScore))
		exp := ret.ExpireAt(p)
		gb := GameBoard(e.GameID, p)
		gb.LowerIsBetter = lower
		out = append(out, BoardUpdate{
			Board: gb, UserID: e.UserID, LowerIsBetter: lower,
			Value: value, AchievedAt: pv.AchievedAt, ExpireAt: exp,
		})
		if e.GlobalWeight > 0 {
			out = append(out, BoardUpdate{
				Board: GlobalBoard(p), UserID: e.UserID, LowerIsBetter: lower,
				Value: value, AchievedAt: pv.AchievedAt, ExpireAt: exp,
				GameID:       e.GameID,
				Contribution: GamePoints(value, e.GlobalWeight, e.MaxScore, lower),
			})
		}
	}
	for _, cv := range e.Competitions {
		if cv.CompetitionID == uuid.Nil || !cv.EndsAt.After(cv.StartsAt) {
			return nil, fmt.Errorf("score.recorded: invalid competition value %+v", cv)
		}
		p := CompetitionPeriod(cv.CompetitionID, cv.StartsAt, cv.EndsAt)
		gb := GameBoard(e.GameID, p)
		gb.LowerIsBetter = lower
		out = append(out, BoardUpdate{
			Board: gb, UserID: e.UserID, LowerIsBetter: lower,
			Value: max(0, min(cv.Value, MaxExactScore)), AchievedAt: cv.AchievedAt, ExpireAt: ret.ExpireAt(p),
		})
	}
	return out, nil
}

// RestrictCompetitions keeps only competition values whose competition still
// exists and whose *current* window contains the submission, and refreshes
// the window bounds. Workers call it before applying an event, so a
// competition that was deleted or re-windowed after the submission is never
// resurrected by a stale event.
func (e *ScoreRecorded) RestrictCompetitions(current map[uuid.UUID]Competition) {
	kept := e.Competitions[:0]
	for _, cv := range e.Competitions {
		c, ok := current[cv.CompetitionID]
		if !ok || !c.Contains(e.SubmittedAt) {
			continue
		}
		cv.StartsAt, cv.EndsAt = c.StartsAt, c.EndsAt
		kept = append(kept, cv)
	}
	e.Competitions = kept
}

// CompetitionIDs lists the competitions referenced by the event.
func (e *ScoreRecorded) CompetitionIDs() []uuid.UUID {
	ids := make([]uuid.UUID, len(e.Competitions))
	for i, cv := range e.Competitions {
		ids[i] = cv.CompetitionID
	}
	return ids
}

// UserStatusChanged is emitted when an account is suspended or reactivated.
type UserStatusChanged struct {
	UserID uuid.UUID `json:"user_id"`
}

// RebuildScope selects which boards to rebuild.
type RebuildScope string

const (
	RebuildAll    RebuildScope = "all"
	RebuildGlobal RebuildScope = "global"
	RebuildGame   RebuildScope = "game"
	// RebuildCompetition rebuilds one competition board (after creation or a
	// window change).
	RebuildCompetition RebuildScope = "competition"
)

// Valid reports whether s is a known scope.
func (s RebuildScope) Valid() bool {
	return s == RebuildAll || s == RebuildGlobal || s == RebuildGame || s == RebuildCompetition
}

// RebuildRequested asks the worker to regenerate boards from PostgreSQL.
type RebuildRequested struct {
	Scope         RebuildScope `json:"scope"`
	GameID        uuid.UUID    `json:"game_id,omitempty"`
	CompetitionID uuid.UUID    `json:"competition_id,omitempty"`
	Reason        string       `json:"reason"`
}
