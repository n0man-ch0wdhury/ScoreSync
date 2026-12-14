package http

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/delivery/http/middleware"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

// submitScoreRequest intentionally has no user_id: identity comes only from
// the verified access token, so a caller can never write another user's score.
type submitScoreRequest struct {
	// json.Number lets us reject fractional values explicitly ("12.5") with a
	// precise validation error instead of a generic decode failure.
	Score *json.Number `json:"score"`
}

type leaderboardStatusDTO struct {
	Status     string   `json:"status"`
	Rank       *int64   `json:"rank,omitempty"`
	Total      *int64   `json:"total,omitempty"`
	Percentile *float64 `json:"percentile,omitempty"`
}

type submitResponse struct {
	Submission  submissionDTO        `json:"submission"`
	Game        gameRefDTO           `json:"game"`
	Stats       statsDTO             `json:"stats"`
	Leaderboard leaderboardStatusDTO `json:"leaderboard"`
	Replayed    bool                 `json:"replayed"`
	// Competitions lists the live competitions this submission counted toward.
	Competitions []competitionRefDTO `json:"competitions"`
}

func (s *Server) submitScore(w http.ResponseWriter, r *http.Request) {
	gameID, err := pathUUID(r, "id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	var req submitScoreRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	if req.Score == nil {
		s.handlerError(w, r, domain.ErrValidation(domain.FieldError{Field: "score", Message: "is required"}))
		return
	}
	score, err := req.Score.Int64()
	if err != nil || strings.ContainsAny(req.Score.String(), ".eE") {
		s.handlerError(w, r, domain.ErrValidation(domain.FieldError{Field: "score", Message: "must be an integer"}))
		return
	}
	res, err := s.svc.Scores.Submit(r.Context(), middleware.PrincipalFrom(r.Context()), application.SubmitInput{
		GameID: gameID, Score: score, IdempotencyKey: r.Header.Get("Idempotency-Key"), ClientIP: middleware.IPFrom(r.Context()),
	})
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	body := submitResponse{
		Submission:   toSubmissionDTO(res.Submission),
		Game:         gameRefDTO{ID: res.Game.ID, Slug: res.Game.Slug, Name: res.Game.Name},
		Stats:        toStatsDTO(res.Stats, res.Game.ScoringStrategy),
		Leaderboard:  leaderboardStatusDTO{Status: res.SyncStatus},
		Replayed:     res.Replayed,
		Competitions: make([]competitionRefDTO, 0, len(res.Competitions)),
	}
	for _, c := range res.Competitions {
		body.Competitions = append(body.Competitions, competitionRefDTO{ID: c.ID, Slug: c.Slug, Name: c.Name, EndsAt: c.EndsAt})
	}
	if st := res.Standing; st != nil {
		body.Leaderboard.Rank, body.Leaderboard.Total, body.Leaderboard.Percentile = &st.Rank, &st.Total, &st.Percentile
	}
	status := http.StatusCreated
	if res.Replayed {
		w.Header().Set("Idempotent-Replayed", "true")
		status = http.StatusOK
	} else {
		w.Header().Set("Location", "/api/v1/games/"+gameID.String()+"/scores/history")
	}
	writeJSON(w, status, body)
}

type myScoreDTO struct {
	Game     gameRefDTO   `json:"game"`
	Stats    statsDTO     `json:"stats"`
	Standing *standingDTO `json:"standing"`
}

func (s *Server) myScore(w http.ResponseWriter, r *http.Request) {
	gameID, err := pathUUID(r, "id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	m, err := s.svc.Scores.Mine(r.Context(), middleware.PrincipalFrom(r.Context()), gameID)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, myScoreDTO{
		Game:     gameRefDTO{ID: m.Game.ID, Slug: m.Game.Slug, Name: m.Game.Name},
		Stats:    toStatsDTO(m.Stats, m.Game.ScoringStrategy),
		Standing: toStandingDTO(m.Standing),
	})
}

func (s *Server) scoreHistory(w http.ResponseWriter, r *http.Request) {
	gameID, err := pathUUID(r, "id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	target, err := queryUUID(r, "user_id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	limit, err := queryInt(r, "limit", 50, 1, 200)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	subs, next, err := s.svc.Scores.History(r.Context(), middleware.PrincipalFrom(r.Context()), gameID, target,
		application.PageRequest{Cursor: r.URL.Query().Get("cursor"), Limit: int(limit)})
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	items := make([]submissionDTO, len(subs))
	for i := range subs {
		items[i] = toSubmissionDTO(&subs[i])
	}
	writeJSON(w, http.StatusOK, listDTO[submissionDTO]{Items: items, NextCursor: next})
}
