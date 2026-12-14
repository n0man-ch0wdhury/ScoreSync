package http

import (
	"time"

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

// Response DTOs decouple the wire format from domain structs: fields such
// as password hashes or idempotency request hashes can never leak by
// accident because they are simply not part of any DTO.

type userDTO struct {
	ID          uuid.UUID `json:"id"`
	Email       string    `json:"email,omitempty"`
	Username    string    `json:"username"`
	DisplayName string    `json:"display_name"`
	Role        string    `json:"role,omitempty"`
	Status      string    `json:"status,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

// privateUser includes fields only the owner or an admin may see.
func privateUser(u *domain.User) userDTO {
	return userDTO{ID: u.ID, Email: u.Email, Username: u.Username, DisplayName: u.DisplayName,
		Role: string(u.Role), Status: string(u.Status), CreatedAt: u.CreatedAt}
}

type authDTO struct {
	User             userDTO   `json:"user"`
	TokenType        string    `json:"token_type"`
	AccessToken      string    `json:"access_token"`
	ExpiresIn        int64     `json:"expires_in"`
	AccessExpiresAt  time.Time `json:"access_expires_at"`
	RefreshToken     string    `json:"refresh_token"`
	RefreshExpiresAt time.Time `json:"refresh_expires_at"`
}

func toAuthDTO(res *application.AuthResult) authDTO {
	return authDTO{
		User: privateUser(res.User), TokenType: "Bearer", AccessToken: res.AccessToken,
		ExpiresIn:       int64(time.Until(res.AccessExpiresAt).Seconds()),
		AccessExpiresAt: res.AccessExpiresAt, RefreshToken: res.RefreshToken, RefreshExpiresAt: res.RefreshExpiresAt,
	}
}

type gameDTO struct {
	ID              uuid.UUID `json:"id"`
	Slug            string    `json:"slug"`
	Name            string    `json:"name"`
	Description     string    `json:"description"`
	ScoringStrategy string    `json:"scoring_strategy"`
	SortOrder       string    `json:"sort_order"`
	MaxScore        int64     `json:"max_score"`
	GlobalWeight    int       `json:"global_weight"`
	Status          string    `json:"status"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

func toGameDTO(g *domain.Game) gameDTO {
	return gameDTO{ID: g.ID, Slug: g.Slug, Name: g.Name, Description: g.Description,
		ScoringStrategy: string(g.ScoringStrategy), SortOrder: string(g.SortOrder), MaxScore: g.MaxScore, GlobalWeight: g.GlobalWeight,
		Status: string(g.Status), CreatedAt: g.CreatedAt, UpdatedAt: g.UpdatedAt}
}

type gameRefDTO struct {
	ID   uuid.UUID `json:"id"`
	Slug string    `json:"slug"`
	Name string    `json:"name"`
}

type statsDTO struct {
	LeaderboardValue int64     `json:"leaderboard_value"`
	BestScore        int64     `json:"best_score"`
	TotalScore       int64     `json:"total_score"`
	SubmissionCount  int       `json:"submission_count"`
	FirstSubmittedAt time.Time `json:"first_submitted_at"`
	LastSubmittedAt  time.Time `json:"last_submitted_at"`
}

func toStatsDTO(s *domain.Stats, strategy domain.ScoringStrategy) statsDTO {
	v, _ := s.LeaderboardValue(strategy)
	return statsDTO{LeaderboardValue: v, BestScore: s.BestScore, TotalScore: s.TotalScore, SubmissionCount: s.SubmissionCount,
		FirstSubmittedAt: s.FirstSubmittedAt, LastSubmittedAt: s.LastSubmittedAt}
}

type submissionDTO struct {
	ID          uuid.UUID `json:"id"`
	GameID      uuid.UUID `json:"game_id"`
	Score       int64     `json:"score"`
	SubmittedAt time.Time `json:"submitted_at"`
}

func toSubmissionDTO(s *domain.Submission) submissionDTO {
	return submissionDTO{ID: s.ID, GameID: s.GameID, Score: s.Score, SubmittedAt: s.SubmittedAt}
}

type entryDTO struct {
	Rank        int64     `json:"rank"`
	UserID      uuid.UUID `json:"user_id"`
	Username    string    `json:"username"`
	DisplayName string    `json:"display_name"`
	Score       int64     `json:"score"`
	AchievedAt  time.Time `json:"achieved_at"`
}

func toEntries(es []domain.Entry) []entryDTO {
	out := make([]entryDTO, len(es))
	for i, e := range es {
		out[i] = entryDTO{Rank: e.Rank, UserID: e.UserID, Username: e.Username, DisplayName: e.DisplayName,
			Score: e.Score, AchievedAt: e.AchievedAt}
	}
	return out
}

type boardDTO struct {
	Scope     string     `json:"scope"`
	GameID    *uuid.UUID `json:"game_id,omitempty"`
	Period    string     `json:"period"`
	PeriodKey string     `json:"period_key"`
	Start     *time.Time `json:"start,omitempty"`
	End       *time.Time `json:"end,omitempty"`
}

func toBoardDTO(b domain.Board) boardDTO {
	d := boardDTO{Scope: string(b.Scope), Period: string(b.Period.Type), PeriodKey: b.Period.Key}
	if b.Scope == domain.ScopeGame {
		id := b.GameID
		d.GameID = &id
	}
	if !b.Period.IsAllTime() {
		s, e := b.Period.Start, b.Period.End
		d.Start, d.End = &s, &e
	}
	return d
}

type pageDTO struct {
	Board      boardDTO   `json:"board"`
	Source     string     `json:"source"`
	Total      int64      `json:"total"`
	Offset     int64      `json:"offset"`
	Limit      int64      `json:"limit"`
	NextOffset *int64     `json:"next_offset"`
	Entries    []entryDTO `json:"entries"`
}

func toPageDTO(p *domain.Page) pageDTO {
	d := pageDTO{Board: toBoardDTO(p.Board), Source: p.Source, Total: p.Total, Offset: p.Offset, Limit: p.Limit,
		Entries: toEntries(p.Entries)}
	if next := p.Offset + int64(len(p.Entries)); next < p.Total && len(p.Entries) > 0 {
		d.NextOffset = &next
	}
	return d
}

type standingDTO struct {
	Board      boardDTO   `json:"board"`
	UserID     uuid.UUID  `json:"user_id"`
	Rank       int64      `json:"rank"`
	Score      int64      `json:"score"`
	Percentile float64    `json:"percentile"`
	Total      int64      `json:"total"`
	AchievedAt time.Time  `json:"achieved_at"`
	Neighbors  []entryDTO `json:"neighbors,omitempty"`
}

func toStandingDTO(s *domain.Standing) *standingDTO {
	if s == nil {
		return nil
	}
	return &standingDTO{Board: toBoardDTO(s.Board), UserID: s.UserID, Rank: s.Rank, Score: s.Score,
		Percentile: s.Percentile, Total: s.Total, AchievedAt: s.AchievedAt, Neighbors: toEntries(s.Neighbors)}
}

type listDTO[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"next_cursor,omitempty"`
}
