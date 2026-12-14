package http

import (
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/delivery/http/middleware"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

func clientMeta(r *http.Request) application.ClientMeta {
	return application.ClientMeta{IP: middleware.IPFrom(r.Context()), UserAgent: r.UserAgent()}
}

// --- Auth ----------------------------------------------------------------------

type registerRequest struct {
	Email       string `json:"email"`
	Username    string `json:"username"`
	Password    string `json:"password"`
	DisplayName string `json:"display_name"`
}

func (s *Server) register(w http.ResponseWriter, r *http.Request) {
	var req registerRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	res, err := s.svc.Auth.Register(r.Context(), application.RegisterInput{
		Email: req.Email, Username: req.Username, Password: req.Password, DisplayName: req.DisplayName,
	}, clientMeta(r))
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, toAuthDTO(res))
}

type loginRequest struct {
	Email    string `json:"email"`
	Password string `json:"password"`
}

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	var req loginRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	res, err := s.svc.Auth.Login(r.Context(), req.Email, req.Password, clientMeta(r))
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toAuthDTO(res))
}

type refreshRequest struct {
	RefreshToken string `json:"refresh_token"`
}

func (s *Server) refresh(w http.ResponseWriter, r *http.Request) {
	var req refreshRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	res, err := s.svc.Auth.Refresh(r.Context(), req.RefreshToken, clientMeta(r))
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toAuthDTO(res))
}

func (s *Server) logout(w http.ResponseWriter, r *http.Request) {
	if err := s.svc.Auth.Logout(r.Context(), middleware.PrincipalFrom(r.Context())); err != nil {
		s.handlerError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) logoutAll(w http.ResponseWriter, r *http.Request) {
	if err := s.svc.Auth.LogoutAll(r.Context(), middleware.PrincipalFrom(r.Context())); err != nil {
		s.handlerError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// --- Users -----------------------------------------------------------------------

func (s *Server) getMe(w http.ResponseWriter, r *http.Request) {
	u, err := s.svc.Users.Me(r.Context(), middleware.PrincipalFrom(r.Context()))
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, privateUser(u))
}

type updateMeRequest struct {
	Username    *string `json:"username"`
	DisplayName *string `json:"display_name"`
}

func (s *Server) updateMe(w http.ResponseWriter, r *http.Request) {
	var req updateMeRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	u, err := s.svc.Users.UpdateMe(r.Context(), middleware.PrincipalFrom(r.Context()),
		application.UpdateProfileInput{Username: req.Username, DisplayName: req.DisplayName})
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, privateUser(u))
}

type changePasswordRequest struct {
	CurrentPassword string `json:"current_password"`
	NewPassword     string `json:"new_password"`
}

func (s *Server) changePassword(w http.ResponseWriter, r *http.Request) {
	var req changePasswordRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	res, err := s.svc.Auth.ChangePassword(r.Context(), middleware.PrincipalFrom(r.Context()),
		req.CurrentPassword, req.NewPassword, clientMeta(r))
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toAuthDTO(res))
}

type myGameDTO struct {
	Game  gameRefDTO `json:"game"`
	Stats statsDTO   `json:"stats"`
}

func (s *Server) myGames(w http.ResponseWriter, r *http.Request) {
	games, err := s.svc.Users.MyGames(r.Context(), middleware.PrincipalFrom(r.Context()))
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	items := make([]myGameDTO, len(games))
	for i := range games {
		g := &games[i]
		items[i] = myGameDTO{Game: gameRefDTO{ID: g.Game.ID, Slug: g.Game.Slug, Name: g.Game.Name},
			Stats: toStatsDTO(&g.Stats, g.Game.ScoringStrategy)}
	}
	writeJSON(w, http.StatusOK, listDTO[myGameDTO]{Items: items})
}

type profileDTO struct {
	ID          uuid.UUID    `json:"id"`
	Username    string       `json:"username"`
	DisplayName string       `json:"display_name"`
	CreatedAt   time.Time    `json:"created_at"`
	GamesPlayed int          `json:"games_played"`
	Global      *standingDTO `json:"global"`
}

func (s *Server) userProfile(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	prof, err := s.svc.Users.Profile(r.Context(), id)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	dto := profileDTO{ID: prof.User.ID, Username: prof.User.Username, DisplayName: prof.User.DisplayName,
		CreatedAt: prof.User.CreatedAt, GamesPlayed: prof.GamesPlayed}
	board := domain.GlobalBoard(s.svc.Leaderboards.Calendar().AllTime())
	if st, err := s.svc.Leaderboards.Standing(r.Context(), board, id, 0); err == nil {
		dto.Global = toStandingDTO(st)
	} else if !domain.IsCode(err, domain.CodeNotFound) {
		s.log.WarnContext(r.Context(), "profile standing unavailable", "error", err)
	}
	writeJSON(w, http.StatusOK, dto)
}

// --- Games -----------------------------------------------------------------------

type createGameRequest struct {
	Slug            string `json:"slug"`
	Name            string `json:"name"`
	Description     string `json:"description"`
	ScoringStrategy string `json:"scoring_strategy"`
	SortOrder       string `json:"sort_order"`
	MaxScore        int64  `json:"max_score"`
	GlobalWeight    *int   `json:"global_weight"`
}

func (s *Server) createGame(w http.ResponseWriter, r *http.Request) {
	var req createGameRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	g, err := s.svc.Games.Create(r.Context(), middleware.PrincipalFrom(r.Context()), domain.NewGameInput{
		Slug: req.Slug, Name: req.Name, Description: req.Description,
		ScoringStrategy: domain.ScoringStrategy(req.ScoringStrategy), SortOrder: domain.SortOrder(req.SortOrder),
		MaxScore: req.MaxScore, GlobalWeight: req.GlobalWeight,
	})
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	w.Header().Set("Location", "/api/v1/games/"+g.ID.String())
	writeJSON(w, http.StatusCreated, toGameDTO(g))
}

func (s *Server) listGames(w http.ResponseWriter, r *http.Request) {
	limit, err := queryInt(r, "limit", 50, 1, 100)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	status := domain.GameStatus(r.URL.Query().Get("status"))
	if status != "" && !status.Valid() {
		s.handlerError(w, r, domain.ErrValidation(domain.FieldError{Field: "status", Message: "must be active or inactive"}))
		return
	}
	games, next, err := s.svc.Games.List(r.Context(), middleware.PrincipalFrom(r.Context()), application.GameFilter{
		Status: status, Page: application.PageRequest{Cursor: r.URL.Query().Get("cursor"), Limit: int(limit)},
	})
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	items := make([]gameDTO, len(games))
	for i := range games {
		items[i] = toGameDTO(&games[i])
	}
	writeJSON(w, http.StatusOK, listDTO[gameDTO]{Items: items, NextCursor: next})
}

func (s *Server) getGame(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	g, err := s.svc.Games.Get(r.Context(), id)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toGameDTO(g))
}

type updateGameRequest struct {
	Name         *string `json:"name"`
	Description  *string `json:"description"`
	GlobalWeight *int    `json:"global_weight"`
	Status       *string `json:"status"`
}

func (s *Server) updateGame(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	var req updateGameRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	u := domain.GameUpdate{Name: req.Name, Description: req.Description, GlobalWeight: req.GlobalWeight}
	if req.Status != nil {
		st := domain.GameStatus(*req.Status)
		u.Status = &st
	}
	g, err := s.svc.Games.Update(r.Context(), middleware.PrincipalFrom(r.Context()), id, u)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toGameDTO(g))
}

func (s *Server) deleteGame(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	if err := s.svc.Games.Delete(r.Context(), middleware.PrincipalFrom(r.Context()), id); err != nil {
		s.handlerError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type gameStatsDTO struct {
	Game              gameDTO    `json:"game"`
	Players           int64      `json:"players"`
	LivePlayers       int64      `json:"live_players"`
	TodayParticipants int64      `json:"today_participants"`
	Submissions       int64      `json:"submissions"`
	AverageValue      float64    `json:"average_value"`
	TopValue          int64      `json:"top_value"`
	LastSubmissionAt  *time.Time `json:"last_submission_at"`
}

func (s *Server) gameStats(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	v, err := s.svc.Games.Stats(r.Context(), id)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, gameStatsDTO{
		Game: toGameDTO(v.Game), Players: v.Stats.Players, LivePlayers: v.LivePlayers, TodayParticipants: v.TodayParticipants,
		Submissions: v.Stats.Submissions, AverageValue: v.Stats.AverageValue, TopValue: v.Stats.TopValue,
		LastSubmissionAt: v.Stats.LastSubmissionAt,
	})
}
