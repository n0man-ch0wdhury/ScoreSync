package http

import (
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/delivery/http/middleware"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

type competitionRefDTO struct {
	ID     uuid.UUID `json:"id"`
	Slug   string    `json:"slug"`
	Name   string    `json:"name"`
	EndsAt time.Time `json:"ends_at"`
}

type competitionGameDTO struct {
	ID              uuid.UUID `json:"id"`
	Slug            string    `json:"slug"`
	Name            string    `json:"name"`
	ScoringStrategy string    `json:"scoring_strategy"`
	SortOrder       string    `json:"sort_order"`
}

type competitionDTO struct {
	ID          uuid.UUID          `json:"id"`
	Slug        string             `json:"slug"`
	Name        string             `json:"name"`
	Description string             `json:"description"`
	Game        competitionGameDTO `json:"game"`
	StartsAt    time.Time          `json:"starts_at"`
	EndsAt      time.Time          `json:"ends_at"`
	State       string             `json:"state"`
	CreatedAt   time.Time          `json:"created_at"`
	UpdatedAt   time.Time          `json:"updated_at"`
}

func toCompetitionDTO(v *application.CompetitionView) competitionDTO {
	c, g := v.Competition, v.Game
	return competitionDTO{
		ID: c.ID, Slug: c.Slug, Name: c.Name, Description: c.Description,
		Game: competitionGameDTO{ID: g.ID, Slug: g.Slug, Name: g.Name,
			ScoringStrategy: string(g.ScoringStrategy), SortOrder: string(g.SortOrder)},
		StartsAt: c.StartsAt, EndsAt: c.EndsAt, State: string(v.State), CreatedAt: c.CreatedAt, UpdatedAt: c.UpdatedAt,
	}
}

type createCompetitionRequest struct {
	GameID      uuid.UUID `json:"game_id"`
	Slug        string    `json:"slug"`
	Name        string    `json:"name"`
	Description string    `json:"description"`
	StartsAt    time.Time `json:"starts_at"`
	EndsAt      time.Time `json:"ends_at"`
}

func (s *Server) createCompetition(w http.ResponseWriter, r *http.Request) {
	var req createCompetitionRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	v, err := s.svc.Competitions.Create(r.Context(), middleware.PrincipalFrom(r.Context()), domain.NewCompetitionInput{
		GameID: req.GameID, Slug: req.Slug, Name: req.Name, Description: req.Description,
		StartsAt: req.StartsAt, EndsAt: req.EndsAt,
	})
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	w.Header().Set("Location", "/api/v1/competitions/"+v.Competition.ID.String())
	writeJSON(w, http.StatusCreated, toCompetitionDTO(v))
}

func (s *Server) listCompetitions(w http.ResponseWriter, r *http.Request) {
	limit, err := queryInt(r, "limit", 50, 1, 100)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	gameID, err := queryUUID(r, "game_id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	q := r.URL.Query()
	list, next, err := s.svc.Competitions.List(r.Context(), application.CompetitionFilter{
		GameID: gameID, State: domain.CompetitionState(q.Get("state")),
		Page: application.PageRequest{Cursor: q.Get("cursor"), Limit: int(limit)},
	})
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	items := make([]competitionDTO, len(list))
	for i := range list {
		items[i] = toCompetitionDTO(&list[i])
	}
	writeJSON(w, http.StatusOK, listDTO[competitionDTO]{Items: items, NextCursor: next})
}

func (s *Server) getCompetition(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	v, err := s.svc.Competitions.Get(r.Context(), id)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toCompetitionDTO(v))
}

type updateCompetitionRequest struct {
	Name        *string    `json:"name"`
	Description *string    `json:"description"`
	StartsAt    *time.Time `json:"starts_at"`
	EndsAt      *time.Time `json:"ends_at"`
}

func (s *Server) updateCompetition(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	var req updateCompetitionRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	v, err := s.svc.Competitions.Update(r.Context(), middleware.PrincipalFrom(r.Context()), id, domain.CompetitionUpdate{
		Name: req.Name, Description: req.Description, StartsAt: req.StartsAt, EndsAt: req.EndsAt,
	})
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toCompetitionDTO(v))
}

func (s *Server) deleteCompetition(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	if err := s.svc.Competitions.Delete(r.Context(), middleware.PrincipalFrom(r.Context()), id); err != nil {
		s.handlerError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// competitionBoard resolves the {id} path parameter into a board.
func (s *Server) competitionBoard(w http.ResponseWriter, r *http.Request) (domain.Board, bool) {
	id, err := pathUUID(r, "id")
	if err == nil {
		var b domain.Board
		if b, err = s.svc.Leaderboards.CompetitionBoard(r.Context(), id); err == nil {
			return b, true
		}
	}
	s.handlerError(w, r, err)
	return domain.Board{}, false
}

func (s *Server) competitionLeaderboard(w http.ResponseWriter, r *http.Request) {
	if b, ok := s.competitionBoard(w, r); ok {
		s.page(w, r, b)
	}
}

func (s *Server) competitionMe(w http.ResponseWriter, r *http.Request) {
	if b, ok := s.competitionBoard(w, r); ok {
		s.standing(w, r, b, 0)
	}
}

func (s *Server) competitionAroundMe(w http.ResponseWriter, r *http.Request) {
	if b, ok := s.competitionBoard(w, r); ok {
		s.standing(w, r, b, 5)
	}
}

func (s *Server) competitionStream(w http.ResponseWriter, r *http.Request) {
	if b, ok := s.competitionBoard(w, r); ok {
		s.serveStream(w, r, b)
	}
}

func (s *Server) competitionReport(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	limit, err := queryInt(r, "limit", 100, 1, 1000)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	rep, err := s.svc.Reports.CompetitionReport(r.Context(), middleware.PrincipalFrom(r.Context()), id, int(limit))
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toReportDTO(rep))
}
