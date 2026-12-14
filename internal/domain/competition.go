package domain

import (
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

// PeriodCompetition is the period type of an ad-hoc competition window. It
// is deliberately NOT part of PeriodType.Valid(): competitions are addressed
// by id, never through the calendar `period` parameter.
const PeriodCompetition PeriodType = "competition"

const (
	MinCompetitionDuration = time.Minute
	MaxCompetitionDuration = 366 * 24 * time.Hour
)

// CompetitionState is derived from the window and the current time.
type CompetitionState string

const (
	CompetitionScheduled CompetitionState = "scheduled"
	CompetitionLive      CompetitionState = "live"
	CompetitionEnded     CompetitionState = "ended"
)

// Valid reports whether s is a known state.
func (s CompetitionState) Valid() bool {
	return s == CompetitionScheduled || s == CompetitionLive || s == CompetitionEnded
}

// Competition is an ad-hoc ranking of one game over a custom time window
// [StartsAt, EndsAt). Every submission to the game whose server receive time
// falls inside the window counts; scoring strategy and sort order are the
// game's.
type Competition struct {
	ID          uuid.UUID
	GameID      uuid.UUID
	Slug        string
	Name        string
	Description string
	StartsAt    time.Time
	EndsAt      time.Time
	CreatedBy   *uuid.UUID
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

// State reports where now falls relative to the window.
func (c *Competition) State(now time.Time) CompetitionState {
	switch {
	case now.Before(c.StartsAt):
		return CompetitionScheduled
	case now.Before(c.EndsAt):
		return CompetitionLive
	default:
		return CompetitionEnded
	}
}

// Contains reports whether a submission received at t counts.
func (c *Competition) Contains(t time.Time) bool {
	return !t.Before(c.StartsAt) && t.Before(c.EndsAt)
}

// Period expresses the window as a board period (key = competition id).
func (c *Competition) Period() Period {
	return CompetitionPeriod(c.ID, c.StartsAt, c.EndsAt)
}

// CompetitionPeriod builds the board period of a competition window.
func CompetitionPeriod(id uuid.UUID, start, end time.Time) Period {
	return Period{Type: PeriodCompetition, Key: id.String(), Start: start, End: end}
}

// CompetitionBoard returns the competition's board, carrying the game's
// sort order.
func CompetitionBoard(c *Competition, g *Game) Board {
	return BoardFor(g, c.Period())
}

// NewCompetitionInput is the shape of a create request.
type NewCompetitionInput struct {
	GameID      uuid.UUID
	Slug        string
	Name        string
	Description string
	StartsAt    time.Time
	EndsAt      time.Time
}

// Validate checks every field. Windows may lie in the past (retroactive
// competitions are backfilled from submission history).
func (in *NewCompetitionInput) Validate() error {
	var v Validator
	v.Check(in.GameID != uuid.Nil, "game_id", "is required")
	v.Add("slug", ValidateSlug(in.Slug))
	v.Add("name", validateGameName(in.Name))
	v.Add("description", validateDescription(in.Description))
	v.Add("ends_at", ValidateWindow(in.StartsAt, in.EndsAt))
	return v.Err()
}

// ValidateWindow enforces 1 minute <= duration <= 366 days.
func ValidateWindow(start, end time.Time) error {
	if start.IsZero() || end.IsZero() {
		return ErrValidation(FieldError{"starts_at", "starts_at and ends_at are required (RFC 3339)"})
	}
	d := end.Sub(start)
	if d < MinCompetitionDuration {
		return ErrValidation(FieldError{"ends_at", "must be at least 1 minute after starts_at"})
	}
	if d > MaxCompetitionDuration {
		return ErrValidation(FieldError{"ends_at", "competition windows may span at most 366 days"})
	}
	return nil
}

// CompetitionUpdate is a partial update. The game is immutable; changing the
// window recomputes entries from submission history.
type CompetitionUpdate struct {
	Name        *string
	Description *string
	StartsAt    *time.Time
	EndsAt      *time.Time
}

// WindowChanged reports whether the update touches the window.
func (u *CompetitionUpdate) WindowChanged() bool { return u.StartsAt != nil || u.EndsAt != nil }

// Apply returns c with the update applied (c itself is not modified).
func (u *CompetitionUpdate) Apply(c Competition) Competition {
	if u.Name != nil {
		c.Name = strings.TrimSpace(*u.Name)
	}
	if u.Description != nil {
		c.Description = *u.Description
	}
	if u.StartsAt != nil {
		c.StartsAt = u.StartsAt.UTC()
	}
	if u.EndsAt != nil {
		c.EndsAt = u.EndsAt.UTC()
	}
	return c
}

// Validate checks the provided fields; the resulting window is validated by
// the caller after Apply.
func (u *CompetitionUpdate) Validate() error {
	var v Validator
	v.Check(u.Name != nil || u.Description != nil || u.WindowChanged(), "body", "at least one field must be provided")
	if u.Name != nil {
		v.Add("name", validateGameName(*u.Name))
	}
	if u.Description != nil {
		v.Check(utf8.ValidString(*u.Description) && utf8.RuneCountInString(*u.Description) <= 2000,
			"description", "must be at most 2000 characters")
	}
	return v.Err()
}

// CompetitionValue is the absolute state of one player in one competition
// after a submission (carried by the ScoreRecorded event).
type CompetitionValue struct {
	CompetitionID uuid.UUID `json:"competition_id"`
	StartsAt      time.Time `json:"starts_at"`
	EndsAt        time.Time `json:"ends_at"`
	Value         int64     `json:"value"`
	AchievedAt    time.Time `json:"achieved_at"`
}
