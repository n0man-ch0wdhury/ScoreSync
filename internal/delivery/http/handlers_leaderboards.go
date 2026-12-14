package http

import (
	"encoding/csv"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/delivery/http/middleware"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

// boardFromRequest resolves the board addressed by path/query parameters.
// fixedPeriod forces the period for /daily, /weekly, /monthly routes.
func (s *Server) boardFromRequest(r *http.Request, gameID uuid.UUID, fixedPeriod domain.PeriodType) (domain.Board, error) {
	q := r.URL.Query()
	period := fixedPeriod
	if period == "" {
		period = domain.PeriodType(q.Get("period"))
	}
	if gameID == uuid.Nil {
		var err error
		if gameID, err = queryUUID(r, "game_id"); err != nil {
			return domain.Board{}, err
		}
	}
	return s.svc.Leaderboards.ResolveBoard(r.Context(), application.BoardQuery{GameID: gameID, Period: period, Date: q.Get("date")})
}

func (s *Server) page(w http.ResponseWriter, r *http.Request, b domain.Board) {
	offset, err := queryInt(r, "offset", 0, 0, 1_000_000)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	limit, err := queryInt(r, "limit", 25, 1, int64(s.cfg.MaxPageSize))
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	p, err := s.svc.Leaderboards.Page(r.Context(), b, offset, limit)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	if p.Source == "live" {
		// Public, rapidly changing: allow tiny shared caching at the edge.
		w.Header().Set("Cache-Control", "public, max-age=1")
	}
	writeJSON(w, http.StatusOK, toPageDTO(p))
}

func (s *Server) globalBoard(w http.ResponseWriter, r *http.Request) {
	b, err := s.boardFromRequest(r, uuid.Nil, domain.PeriodAll)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	s.page(w, r, b)
}

func (s *Server) gameBoard(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	b, err := s.boardFromRequest(r, id, "")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	s.page(w, r, b)
}

func (s *Server) periodBoard(pt domain.PeriodType) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		b, err := s.boardFromRequest(r, uuid.Nil, pt)
		if err != nil {
			s.handlerError(w, r, err)
			return
		}
		s.page(w, r, b)
	}
}

func (s *Server) standing(w http.ResponseWriter, r *http.Request, b domain.Board, defaultRadius int64) {
	radius, err := queryInt(r, "radius", defaultRadius, 0, int64(s.cfg.MaxRadius))
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	st, err := s.svc.Leaderboards.Standing(r.Context(), b, middleware.PrincipalFrom(r.Context()).UserID, radius)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toStandingDTO(st))
}

func (s *Server) globalAroundMe(w http.ResponseWriter, r *http.Request) {
	b, err := s.boardFromRequest(r, uuid.Nil, "")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	s.standing(w, r, b, 5)
}

func (s *Server) gameMe(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	b, err := s.boardFromRequest(r, id, "")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	s.standing(w, r, b, 0)
}

func (s *Server) gameAroundMe(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	b, err := s.boardFromRequest(r, id, "")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	s.standing(w, r, b, 5)
}

type summaryGameDTO struct {
	Game     gameRefDTO   `json:"game"`
	Stats    statsDTO     `json:"stats"`
	Standing *standingDTO `json:"standing"`
}

type summaryDTO struct {
	Global *standingDTO     `json:"global"`
	Games  []summaryGameDTO `json:"games"`
}

func (s *Server) mySummary(w http.ResponseWriter, r *http.Request) {
	sum, err := s.svc.Leaderboards.Summary(r.Context(), middleware.PrincipalFrom(r.Context()))
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	out := summaryDTO{Global: toStandingDTO(sum.Global), Games: make([]summaryGameDTO, len(sum.Games))}
	for i := range sum.Games {
		g := &sum.Games[i]
		out.Games[i] = summaryGameDTO{
			Game:     gameRefDTO{ID: g.Game.ID, Slug: g.Game.Slug, Name: g.Game.Name},
			Stats:    toStatsDTO(&g.Stats, g.Game.ScoringStrategy),
			Standing: toStandingDTO(g.Standing),
		}
	}
	writeJSON(w, http.StatusOK, out)
}

type rankPointDTO struct {
	AsOf  string `json:"as_of"`
	Rank  int64  `json:"rank"`
	Score int64  `json:"score"`
}

func (s *Server) myHistory(w http.ResponseWriter, r *http.Request) {
	gameID, err := queryUUID(r, "game_id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	q := r.URL.Query()
	pts, err := s.svc.Leaderboards.History(r.Context(), middleware.PrincipalFrom(r.Context()).UserID, gameID, q.Get("from"), q.Get("to"))
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	items := make([]rankPointDTO, len(pts))
	for i, p := range pts {
		items[i] = rankPointDTO{AsOf: p.AsOf.Format(time.DateOnly), Rank: p.Rank, Score: p.Score}
	}
	writeJSON(w, http.StatusOK, listDTO[rankPointDTO]{Items: items})
}

// --- Reports -------------------------------------------------------------------

type reportRowDTO struct {
	Rank         int64     `json:"rank"`
	UserID       uuid.UUID `json:"user_id"`
	Username     string    `json:"username"`
	DisplayName  string    `json:"display_name"`
	Score        int64     `json:"score"`
	GamesPlayed  int64     `json:"games_played"`
	Submissions  int64     `json:"submissions"`
	PreviousRank *int64    `json:"previous_rank"`
	RankChange   *int64    `json:"rank_change"`
}

type reportDTO struct {
	Scope          string         `json:"scope"`
	Game           *gameRefDTO    `json:"game,omitempty"`
	Competition    *gameRefDTO    `json:"competition,omitempty"`
	PeriodType     string         `json:"period_type"`
	PeriodKey      string         `json:"period_key,omitempty"`
	PeriodStart    time.Time      `json:"period_start"`
	PeriodEnd      time.Time      `json:"period_end"`
	PreviousStart  *time.Time     `json:"previous_period_start,omitempty"`
	PreviousEnd    *time.Time     `json:"previous_period_end,omitempty"`
	GeneratedAt    time.Time      `json:"generated_at"`
	ScoreSemantics string         `json:"score_semantics"`
	Rows           []reportRowDTO `json:"rows"`
}

func (s *Server) reportFromRequest(r *http.Request, gameID uuid.UUID) (*application.Report, error) {
	q := r.URL.Query()
	if gameID == uuid.Nil {
		var err error
		if gameID, err = queryUUID(r, "game_id"); err != nil {
			return nil, err
		}
	}
	limit, err := queryInt(r, "limit", 100, 1, 1000)
	if err != nil {
		return nil, err
	}
	return s.svc.Reports.TopPlayers(r.Context(), middleware.PrincipalFrom(r.Context()), application.ReportRequest{
		GameID: gameID, Period: domain.PeriodType(q.Get("period")), Date: q.Get("date"),
		From: q.Get("from"), To: q.Get("to"), Limit: int(limit),
	})
}

func toReportDTO(rep *application.Report) reportDTO {
	d := reportDTO{
		Scope: "global", PeriodType: rep.PeriodType, PeriodKey: rep.PeriodKey,
		PeriodStart: rep.Start, PeriodEnd: rep.End, GeneratedAt: rep.GeneratedAt,
		ScoreSemantics: "global points: sum over games of floor(value * global_weight * 100 / max_score); " +
			"lower-is-better games use (max_score - value) in place of value",
		Rows: make([]reportRowDTO, len(rep.Rows)),
	}
	if !rep.PreviousStart.IsZero() {
		ps, pe := rep.PreviousStart, rep.PreviousEnd
		d.PreviousStart, d.PreviousEnd = &ps, &pe
	}
	if rep.Game != nil {
		d.Scope = "game"
		d.Game = &gameRefDTO{ID: rep.Game.ID, Slug: rep.Game.Slug, Name: rep.Game.Name}
		d.ScoreSemantics = "game value (" + string(rep.Game.ScoringStrategy) + " strategy)"
		if rep.Game.LowerIsBetter() {
			d.ScoreSemantics += ", lower is better"
		}
	}
	if c := rep.Competition; c != nil {
		d.Scope = "competition"
		d.Competition = &gameRefDTO{ID: c.ID, Slug: c.Slug, Name: c.Name}
	}
	for i := range rep.Rows {
		row := &rep.Rows[i]
		d.Rows[i] = reportRowDTO{Rank: row.Rank, UserID: row.UserID, Username: row.Username, DisplayName: row.DisplayName,
			Score: row.Score, GamesPlayed: row.GamesPlayed, Submissions: row.Submissions,
			PreviousRank: row.PreviousRank, RankChange: row.RankChange()}
	}
	return d
}

func (s *Server) topPlayersReport(w http.ResponseWriter, r *http.Request) {
	rep, err := s.reportFromRequest(r, uuid.Nil)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toReportDTO(rep))
}

func (s *Server) gameTopPlayersReport(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	rep, err := s.reportFromRequest(r, id)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toReportDTO(rep))
}

// exportCSV streams the report as CSV. Cells are neutralised against CSV
// formula injection because usernames and display names are user-controlled.
//
// With competition_id the competition's final (or live) standings are
// exported instead of a calendar window.
func (s *Server) exportCSV(w http.ResponseWriter, r *http.Request) {
	var rep *application.Report
	compID, err := queryUUID(r, "competition_id")
	if err == nil && compID != uuid.Nil {
		var limit int64
		if limit, err = queryInt(r, "limit", 100, 1, 1000); err == nil {
			rep, err = s.svc.Reports.CompetitionReport(r.Context(), middleware.PrincipalFrom(r.Context()), compID, int(limit))
		}
	} else if err == nil {
		rep, err = s.reportFromRequest(r, uuid.Nil)
	}
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	d := toReportDTO(rep)
	name := "top-players-" + d.Scope + "-" + d.PeriodStart.Format("20060102") + "-" + d.PeriodEnd.Format("20060102") + ".csv"
	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="`+name+`"`)
	w.WriteHeader(http.StatusOK)
	cw := csv.NewWriter(w)
	_ = cw.Write([]string{"rank", "user_id", "username", "display_name", "score", "games_played", "submissions",
		"previous_rank", "rank_change", "period_start", "period_end"})
	start, end := d.PeriodStart.UTC().Format(time.RFC3339), d.PeriodEnd.UTC().Format(time.RFC3339)
	for _, row := range d.Rows {
		_ = cw.Write([]string{
			strconv.FormatInt(row.Rank, 10), row.UserID.String(), csvSafe(row.Username), csvSafe(row.DisplayName),
			strconv.FormatInt(row.Score, 10), strconv.FormatInt(row.GamesPlayed, 10), strconv.FormatInt(row.Submissions, 10),
			optInt(row.PreviousRank), optInt(row.RankChange), start, end,
		})
	}
	cw.Flush()
	if err := cw.Error(); err != nil {
		s.log.WarnContext(r.Context(), "csv export interrupted", "error", err)
	}
}

// csvSafe prefixes values that spreadsheet software would evaluate as
// formulas (OWASP "CSV injection").
func csvSafe(v string) string {
	if v != "" && strings.ContainsRune("=+-@\t\r", rune(v[0])) {
		return "'" + v
	}
	return v
}

func optInt(p *int64) string {
	if p == nil {
		return ""
	}
	return strconv.FormatInt(*p, 10)
}

// --- Admin ---------------------------------------------------------------------

func (s *Server) adminListUsers(w http.ResponseWriter, r *http.Request) {
	limit, err := queryInt(r, "limit", 50, 1, 200)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	q := r.URL.Query()
	users, next, err := s.svc.Admin.ListUsers(r.Context(), middleware.PrincipalFrom(r.Context()), application.UserFilter{
		Status: domain.UserStatus(q.Get("status")), Role: domain.Role(q.Get("role")),
		Page: application.PageRequest{Cursor: q.Get("cursor"), Limit: int(limit)},
	})
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	items := make([]userDTO, len(users))
	for i := range users {
		items[i] = privateUser(&users[i])
	}
	writeJSON(w, http.StatusOK, listDTO[userDTO]{Items: items, NextCursor: next})
}

type adminUpdateUserRequest struct {
	Role   *string `json:"role"`
	Status *string `json:"status"`
}

func (s *Server) adminUpdateUser(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	var req adminUpdateUserRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	var in application.AdminUserUpdate
	if req.Role != nil {
		role := domain.Role(*req.Role)
		in.Role = &role
	}
	if req.Status != nil {
		st := domain.UserStatus(*req.Status)
		in.Status = &st
	}
	u, err := s.svc.Admin.UpdateUser(r.Context(), middleware.PrincipalFrom(r.Context()), id, in)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, privateUser(u))
}

type rebuildRequest struct {
	Scope  string     `json:"scope"`
	GameID *uuid.UUID `json:"game_id"`
}

func (s *Server) adminRebuild(w http.ResponseWriter, r *http.Request) {
	var req rebuildRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	gameID := uuid.Nil
	if req.GameID != nil {
		gameID = *req.GameID
	}
	id, err := s.svc.Admin.RequestRebuild(r.Context(), middleware.PrincipalFrom(r.Context()), domain.RebuildScope(req.Scope), gameID)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"event_id": id, "status": "queued"})
}

type outboxEventDTO struct {
	ID            int64      `json:"id"`
	Type          string     `json:"type"`
	Status        string     `json:"status"`
	Attempts      int        `json:"attempts"`
	LastError     string     `json:"last_error,omitempty"`
	NextAttemptAt time.Time  `json:"next_attempt_at"`
	CreatedAt     time.Time  `json:"created_at"`
	ProcessedAt   *time.Time `json:"processed_at,omitempty"`
}

func (s *Server) adminListOutbox(w http.ResponseWriter, r *http.Request) {
	limit, err := queryInt(r, "limit", 50, 1, 200)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	q := r.URL.Query()
	events, next, err := s.svc.Admin.ListOutbox(r.Context(), middleware.PrincipalFrom(r.Context()),
		application.OutboxStatus(q.Get("status")), application.PageRequest{Cursor: q.Get("cursor"), Limit: int(limit)})
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	items := make([]outboxEventDTO, len(events))
	for i, e := range events {
		items[i] = outboxEventDTO{ID: e.ID, Type: e.Type, Status: string(e.Status), Attempts: e.Attempts, LastError: e.LastError,
			NextAttemptAt: e.NextAttemptAt, CreatedAt: e.CreatedAt, ProcessedAt: e.ProcessedAt}
	}
	writeJSON(w, http.StatusOK, listDTO[outboxEventDTO]{Items: items, NextCursor: next})
}

func (s *Server) adminOutboxStats(w http.ResponseWriter, r *http.Request) {
	b, err := s.svc.Admin.OutboxBacklog(r.Context(), middleware.PrincipalFrom(r.Context()))
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"pending": b.Pending, "dead": b.Dead, "oldest_pending_at": b.OldestPending})
}

func (s *Server) adminRetryOutbox(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(chi.URLParam(r, "id"), 10, 64)
	if err != nil || id < 1 {
		s.handlerError(w, r, domain.ErrValidation(domain.FieldError{Field: "id", Message: "must be a positive integer"}))
		return
	}
	if err := s.svc.Admin.RetryOutbox(r.Context(), middleware.PrincipalFrom(r.Context()), id); err != nil {
		s.handlerError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
