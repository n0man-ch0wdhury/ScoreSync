package application

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
	"github.com/n0man-ch0wdhury/scoresync/internal/observability"
)

type LeaderboardConfig struct {
	MaxPageSize int
	MaxRadius   int
	MaxOffset   int64
}

// LeaderboardService serves rankings: live from Redis, falling back to the
// PostgreSQL archive once a closed period's keys have expired.
type LeaderboardService struct {
	board   LeaderboardStore
	users   UserRepository
	scores  ScoreRepository
	games   GameRepository
	archive ArchiveRepository
	comps   CompetitionRepository
	cal     domain.Calendar
	clock   Clock
	cfg     LeaderboardConfig
	log     *slog.Logger
	metrics *observability.Metrics
}

func NewLeaderboardService(board LeaderboardStore, users UserRepository, scores ScoreRepository, games GameRepository,
	archive ArchiveRepository, comps CompetitionRepository, cal domain.Calendar, clock Clock, cfg LeaderboardConfig,
	log *slog.Logger, metrics *observability.Metrics) *LeaderboardService {
	if cfg.MaxOffset <= 0 {
		cfg.MaxOffset = 1_000_000
	}
	return &LeaderboardService{board: board, users: users, scores: scores, games: games, archive: archive, comps: comps,
		cal: cal, clock: clock, cfg: cfg, log: log, metrics: metrics}
}

// Calendar exposes the period calendar (used by handlers for parsing).
func (s *LeaderboardService) Calendar() domain.Calendar { return s.cal }

// BoardQuery identifies a board from request parameters.
type BoardQuery struct {
	GameID uuid.UUID // uuid.Nil = global
	Period domain.PeriodType
	Date   string // YYYY-MM-DD inside the wanted period; empty = now
}

// ResolveBoard validates a query and returns the concrete board.
func (s *LeaderboardService) ResolveBoard(ctx context.Context, q BoardQuery) (domain.Board, error) {
	if q.Period == "" {
		q.Period = domain.PeriodAll
	}
	if !q.Period.Valid() {
		return domain.Board{}, domain.ErrValidation(domain.FieldError{Field: "period", Message: "must be all, daily, weekly or monthly"})
	}
	p := s.cal.AllTime()
	if q.Period != domain.PeriodAll {
		at := s.clock.Now()
		if q.Date != "" {
			d, err := s.cal.ParseDate("date", q.Date)
			if err != nil {
				return domain.Board{}, err
			}
			at = d
		}
		p = s.cal.PeriodAt(q.Period, at)
	}
	if q.GameID == uuid.Nil {
		return domain.GlobalBoard(p), nil
	}
	g, err := s.games.GetByID(ctx, q.GameID)
	if err != nil {
		return domain.Board{}, err
	}
	return domain.BoardFor(g, p), nil
}

// CompetitionBoard resolves a competition's board (with the game's order).
func (s *LeaderboardService) CompetitionBoard(ctx context.Context, id uuid.UUID) (domain.Board, error) {
	c, err := s.comps.GetByID(ctx, id)
	if err != nil {
		return domain.Board{}, err
	}
	g, err := s.games.GetByID(ctx, c.GameID)
	if err != nil {
		return domain.Board{}, err
	}
	return domain.CompetitionBoard(c, g), nil
}

// Page returns one page of a board.
func (s *LeaderboardService) Page(ctx context.Context, b domain.Board, offset, limit int64) (*domain.Page, error) {
	var v domain.Validator
	v.Check(limit >= 1 && limit <= int64(s.cfg.MaxPageSize), "limit", "out of range")
	v.Check(offset >= 0 && offset <= s.cfg.MaxOffset, "offset", "out of range")
	if err := v.Err(); err != nil {
		return nil, err
	}
	entries, total, err := s.board.Top(ctx, b, offset, limit)
	if err != nil {
		return nil, unavailable(err)
	}
	page := &domain.Page{Board: b, Entries: entries, Total: total, Offset: offset, Limit: limit, Source: "live"}
	if total == 0 && s.isClosed(b.Period) {
		// Expired live keys: serve history from PostgreSQL. Competitions keep
		// their entries forever, so their final standings are always exact.
		if b.Period.Type == domain.PeriodCompetition {
			entries, total, err = s.comps.Page(ctx, b, offset, limit)
		} else {
			entries, total, err = s.archive.Page(ctx, b, b.Period.LastDate(), offset, limit)
		}
		if err != nil {
			return nil, err
		}
		page.Entries, page.Total, page.Source = entries, total, "archive"
	}
	s.metrics.LeaderboardReads.WithLabelValues("page", page.Source).Inc()
	if err := s.decorate(ctx, page.Entries); err != nil {
		return nil, err
	}
	return page, nil
}

func (s *LeaderboardService) isClosed(p domain.Period) bool {
	return !p.IsAllTime() && !s.clock.Now().Before(p.End)
}

// Standing returns a user's rank, score, percentile and neighbours.
func (s *LeaderboardService) Standing(ctx context.Context, b domain.Board, userID uuid.UUID, radius int64) (*domain.Standing, error) {
	if radius < 0 || radius > int64(s.cfg.MaxRadius) {
		return nil, domain.ErrValidation(domain.FieldError{Field: "radius", Message: "out of range"})
	}
	st, err := s.board.Standing(ctx, b, userID, radius)
	if err != nil {
		return nil, unavailable(err)
	}
	source := "live"
	if st == nil && b.Period.Type == domain.PeriodCompetition && s.isClosed(b.Period) {
		if exists, cerr := s.board.Count(ctx, b); cerr == nil && exists == 0 {
			if st, err = s.comps.Standing(ctx, b, userID, radius); err != nil {
				return nil, err
			}
			source = "archive"
		}
	}
	if st == nil {
		return nil, domain.ErrNotFound("ranking for this user on this leaderboard")
	}
	s.metrics.LeaderboardReads.WithLabelValues("standing", source).Inc()
	if err := s.decorate(ctx, st.Neighbors); err != nil {
		return nil, err
	}
	return st, nil
}

// GameStanding pairs a game with the caller's standing on it.
type GameStanding struct {
	Game     domain.Game
	Stats    domain.Stats
	Standing *domain.Standing
}

// Summary is the caller's overview across all boards.
type Summary struct {
	Global *domain.Standing
	Games  []GameStanding
}

// Summary returns the caller's global rank and their rank in every game
// played, using a single pipelined round trip to Redis.
func (s *LeaderboardService) Summary(ctx context.Context, p *Principal) (*Summary, error) {
	played, err := s.scores.UserGames(ctx, p.UserID)
	if err != nil {
		return nil, err
	}
	boards := make([]domain.Board, 0, len(played)+1)
	boards = append(boards, domain.GlobalBoard(s.cal.AllTime()))
	for _, ug := range played {
		boards = append(boards, domain.BoardFor(&ug.Game, s.cal.AllTime()))
	}
	standings, err := s.board.Standings(ctx, boards, p.UserID)
	if err != nil {
		return nil, unavailable(err)
	}
	out := &Summary{Global: standings[0], Games: make([]GameStanding, 0, len(played))}
	for i, ug := range played {
		out.Games = append(out.Games, GameStanding{Game: ug.Game, Stats: ug.Stats, Standing: standings[i+1]})
	}
	return out, nil
}

// History returns daily as-of ranks of the user's all-time standing (global
// when gameID is uuid.Nil) between from and to (inclusive civil dates).
func (s *LeaderboardService) History(ctx context.Context, userID, gameID uuid.UUID, from, to string) ([]domain.RankPoint, error) {
	now := s.clock.Now().In(s.cal.Location())
	end := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	start := end.AddDate(0, 0, -30)
	var v domain.Validator
	if from != "" {
		d, err := s.cal.ParseDate("from", from)
		v.Add("from", err)
		start = civil(d)
	}
	if to != "" {
		d, err := s.cal.ParseDate("to", to)
		v.Add("to", err)
		end = civil(d)
	}
	if err := v.Err(); err != nil {
		return nil, err
	}
	if end.Before(start) || end.Sub(start) > 366*24*time.Hour {
		return nil, domain.ErrValidation(domain.FieldError{Field: "from", Message: "range must be 0-366 days"})
	}
	if gameID != uuid.Nil {
		if _, err := s.games.GetByID(ctx, gameID); err != nil {
			return nil, err
		}
	}
	return s.archive.UserHistory(ctx, userID, gameID, start, end)
}

// decorate fills usernames for ranked entries with one batched lookup.
func (s *LeaderboardService) decorate(ctx context.Context, entries []domain.Entry) error {
	if len(entries) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, len(entries))
	for i, e := range entries {
		ids[i] = e.UserID
	}
	names, err := s.users.Summaries(ctx, ids)
	if err != nil {
		return err
	}
	for i := range entries {
		if n, ok := names[entries[i].UserID]; ok {
			entries[i].Username, entries[i].DisplayName = n.Username, n.DisplayName
		}
	}
	return nil
}

func civil(t time.Time) time.Time {
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
}

// unavailable wraps a ranking-store failure as a 503-class domain error.
func unavailable(err error) error {
	if domain.CodeOf(err) != "" {
		return err
	}
	return &domain.Error{Code: domain.CodeUnavailable, Message: "leaderboard store temporarily unavailable", Err: err}
}
