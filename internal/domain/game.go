package domain

import (
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

// ScoringStrategy decides how submissions become a leaderboard value.
type ScoringStrategy string

const (
	// StrategyBest ranks by the highest single submission (default).
	StrategyBest ScoringStrategy = "best"
	// StrategyCumulative ranks by the sum of all submissions.
	StrategyCumulative ScoringStrategy = "cumulative"
)

// Valid reports whether s is a known strategy.
func (s ScoringStrategy) Valid() bool { return s == StrategyBest || s == StrategyCumulative }

// SortOrder decides which direction ranks first.
type SortOrder string

const (
	// SortHigherFirst ranks the highest value first (points; default).
	SortHigherFirst SortOrder = "desc"
	// SortLowerFirst ranks the lowest value first (times, strokes, moves).
	SortLowerFirst SortOrder = "asc"
)

// Valid reports whether o is a known sort order.
func (o SortOrder) Valid() bool { return o == SortHigherFirst || o == SortLowerFirst }

// GameStatus controls whether a game accepts submissions.
type GameStatus string

const (
	GameActive   GameStatus = "active"
	GameInactive GameStatus = "inactive"
)

// Valid reports whether s is a known status.
func (s GameStatus) Valid() bool { return s == GameActive || s == GameInactive }

const (
	// MaxExactScore is the largest integer a Redis (float64) score represents
	// exactly. Every leaderboard value is clamped to it.
	MaxExactScore int64 = 1<<53 - 1
	// MaxGameMaxScore bounds a single submission. It keeps
	// value*weight*100 well inside int64 and leaves headroom for cumulative sums.
	MaxGameMaxScore int64 = 1_000_000_000_000
	// DefaultGlobalWeight makes a perfect best score worth 10,000 global points.
	DefaultGlobalWeight = 100
	MaxGlobalWeight     = 1000
)

// Game is a competitive activity with its own leaderboards.
type Game struct {
	ID              uuid.UUID
	Slug            string
	Name            string
	Description     string
	ScoringStrategy ScoringStrategy
	SortOrder       SortOrder
	MaxScore        int64
	GlobalWeight    int
	Status          GameStatus
	CreatedBy       *uuid.UUID
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// LowerIsBetter reports whether the lowest value ranks first.
func (g *Game) LowerIsBetter() bool { return g.SortOrder == SortLowerFirst }

// AcceptsSubmissions reports whether new scores may be recorded.
func (g *Game) AcceptsSubmissions() bool { return g.Status == GameActive }

// ValidateScore enforces the per-game score domain: 0 <= score <= MaxScore.
func (g *Game) ValidateScore(score int64) error {
	if score < 0 {
		return ErrValidation(FieldError{"score", "must be >= 0"})
	}
	if score > g.MaxScore {
		return ErrValidation(FieldError{"score", "exceeds this game's maximum score"})
	}
	return nil
}

// InGlobalRanking reports whether this game contributes to global boards.
func (g *Game) InGlobalRanking() bool { return g.GlobalWeight > 0 }

// NewGameInput is the validated shape of a create request.
type NewGameInput struct {
	Slug            string
	Name            string
	Description     string
	ScoringStrategy ScoringStrategy
	SortOrder       SortOrder
	MaxScore        int64
	GlobalWeight    *int
}

// Validate checks every field and reports all problems at once.
func (in *NewGameInput) Validate() error {
	var v Validator
	v.Add("slug", ValidateSlug(in.Slug))
	v.Add("name", validateGameName(in.Name))
	v.Add("description", validateDescription(in.Description))
	v.Check(in.ScoringStrategy.Valid(), "scoring_strategy", "must be 'best' or 'cumulative'")
	v.Check(in.SortOrder.Valid(), "sort_order", "must be 'desc' (higher is better) or 'asc' (lower is better)")
	// A cumulative total where lower is better has no sensible meaning: every
	// extra submission would make the player worse.
	v.Check(in.SortOrder != SortLowerFirst || in.ScoringStrategy == StrategyBest, "sort_order",
		"lower-is-better games must use the 'best' scoring strategy")
	v.Check(in.MaxScore > 0 && in.MaxScore <= MaxGameMaxScore, "max_score", "must be between 1 and 1000000000000")
	if in.GlobalWeight != nil {
		v.Check(*in.GlobalWeight >= 0 && *in.GlobalWeight <= MaxGlobalWeight, "global_weight", "must be between 0 and 1000")
	}
	return v.Err()
}

// GameUpdate is a partial update. Scoring strategy, sort order and max score
// are deliberately immutable: changing them would silently rewrite history.
type GameUpdate struct {
	Name         *string
	Description  *string
	GlobalWeight *int
	Status       *GameStatus
}

// Empty reports whether the update changes nothing.
func (u *GameUpdate) Empty() bool {
	return u.Name == nil && u.Description == nil && u.GlobalWeight == nil && u.Status == nil
}

// Validate checks the provided fields.
func (u *GameUpdate) Validate() error {
	var v Validator
	if u.Name != nil {
		v.Add("name", validateGameName(*u.Name))
	}
	if u.Description != nil {
		v.Add("description", validateDescription(*u.Description))
	}
	if u.GlobalWeight != nil {
		v.Check(*u.GlobalWeight >= 0 && *u.GlobalWeight <= MaxGlobalWeight, "global_weight", "must be between 0 and 1000")
	}
	if u.Status != nil {
		v.Check(u.Status.Valid(), "status", "must be 'active' or 'inactive'")
	}
	v.Check(!u.Empty(), "body", "at least one field must be provided")
	return v.Err()
}

// ValidateSlug allows 3–64 lowercase letters, digits and single hyphens.
func ValidateSlug(slug string) error {
	n := len(slug)
	if n < 3 || n > 64 {
		return ErrValidation(FieldError{"slug", "must be 3-64 characters"})
	}
	if slug[0] == '-' || slug[n-1] == '-' || strings.Contains(slug, "--") {
		return ErrValidation(FieldError{"slug", "must not start/end with '-' or contain '--'"})
	}
	for i := 0; i < n; i++ {
		if c := slug[i]; (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
			return ErrValidation(FieldError{"slug", "may contain only lowercase letters, digits and '-'"})
		}
	}
	return nil
}

func validateGameName(name string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return ErrValidation(FieldError{"name", "is required"})
	}
	if !utf8.ValidString(name) || utf8.RuneCountInString(name) > 100 {
		return ErrValidation(FieldError{"name", "must be at most 100 characters"})
	}
	return nil
}

func validateDescription(d string) error {
	if !utf8.ValidString(d) || utf8.RuneCountInString(d) > 2000 {
		return ErrValidation(FieldError{"description", "must be at most 2000 characters"})
	}
	return nil
}
