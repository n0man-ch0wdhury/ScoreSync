package application

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

// ReportService builds top-player reports from PostgreSQL (never from Redis),
// so any historical window can be reported accurately.
type ReportService struct {
	reports ReportRepository
	games   GameRepository
	comps   CompetitionRepository
	cal     domain.Calendar
	clock   Clock
}

func NewReportService(reports ReportRepository, games GameRepository, comps CompetitionRepository, cal domain.Calendar, clock Clock) *ReportService {
	return &ReportService{reports: reports, games: games, comps: comps, cal: cal, clock: clock}
}

// CompetitionReport ranks a competition's players from PostgreSQL. ADMIN only.
// Competitions have no "previous period", so rank changes are not reported.
func (s *ReportService) CompetitionReport(ctx context.Context, p *Principal, id uuid.UUID, limit int) (*Report, error) {
	if err := RequireAdmin(p); err != nil {
		return nil, err
	}
	if limit == 0 {
		limit = 100
	}
	if limit < 1 || limit > maxReportLimit {
		return nil, domain.ErrValidation(domain.FieldError{Field: "limit", Message: "must be 1-1000"})
	}
	c, err := s.comps.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	g, err := s.games.GetByID(ctx, c.GameID)
	if err != nil {
		return nil, err
	}
	rows, err := s.comps.Report(ctx, id, limit)
	if err != nil {
		return nil, err
	}
	return &Report{Game: g, Competition: c, PeriodType: string(domain.PeriodCompetition), PeriodKey: c.Slug,
		Start: c.StartsAt, End: c.EndsAt, Rows: rows, GeneratedAt: s.clock.Now().UTC()}, nil
}

// ReportRequest selects the window either by competition period (period +
// optional date inside it) or by an explicit inclusive date range.
type ReportRequest struct {
	GameID uuid.UUID
	Period domain.PeriodType // daily | weekly | monthly | "" (custom range)
	Date   string
	From   string
	To     string
	Limit  int
}

// Report is a ranked report with comparison to the preceding window.
type Report struct {
	Game          *domain.Game
	Competition   *domain.Competition
	PeriodType    string
	PeriodKey     string
	Start         time.Time // inclusive instant
	End           time.Time // exclusive instant
	PreviousStart time.Time
	PreviousEnd   time.Time
	Rows          []ReportRow
	GeneratedAt   time.Time
}

const (
	maxReportDays  = 366
	maxReportLimit = 1000
)

// TopPlayers generates a report. ADMIN only.
func (s *ReportService) TopPlayers(ctx context.Context, p *Principal, req ReportRequest) (*Report, error) {
	if err := RequireAdmin(p); err != nil {
		return nil, err
	}
	if req.Limit == 0 {
		req.Limit = 100
	}
	if req.Limit < 1 || req.Limit > maxReportLimit {
		return nil, domain.ErrValidation(domain.FieldError{Field: "limit", Message: "must be 1-1000"})
	}
	rep := &Report{GeneratedAt: s.clock.Now().UTC()}
	q := ReportQuery{GameID: req.GameID, Limit: req.Limit}

	switch {
	case req.Period != "":
		if req.Period == domain.PeriodAll || !req.Period.Valid() {
			return nil, domain.ErrValidation(domain.FieldError{Field: "period", Message: "must be daily, weekly or monthly"})
		}
		at := s.clock.Now()
		if req.Date != "" {
			d, err := s.cal.ParseDate("date", req.Date)
			if err != nil {
				return nil, err
			}
			at = d
		}
		cur := s.cal.PeriodAt(req.Period, at)
		prev := s.cal.Previous(cur)
		q.From, q.To = cur.StartDate, s.cal.Next(cur).StartDate
		q.PrevFrom, q.PrevTo = prev.StartDate, cur.StartDate
		rep.PeriodType, rep.PeriodKey = string(req.Period), cur.Key
		rep.Start, rep.End, rep.PreviousStart, rep.PreviousEnd = cur.Start, cur.End, prev.Start, prev.End
	default:
		var v domain.Validator
		v.Check(req.From != "", "from", "is required when period is not set")
		v.Check(req.To != "", "to", "is required when period is not set")
		if err := v.Err(); err != nil {
			return nil, err
		}
		from, err := s.cal.ParseDate("from", req.From)
		if err != nil {
			return nil, err
		}
		to, err := s.cal.ParseDate("to", req.To)
		if err != nil {
			return nil, err
		}
		days := int(civil(to).Sub(civil(from)).Hours()/24) + 1
		if days < 1 || days > maxReportDays {
			return nil, domain.ErrValidation(domain.FieldError{Field: "to", Message: "range must cover 1-366 days with from <= to"})
		}
		q.From = civil(from)
		q.To = q.From.AddDate(0, 0, days)
		q.PrevFrom, q.PrevTo = q.From.AddDate(0, 0, -days), q.From
		loc := s.cal.Location()
		inLoc := func(d time.Time) time.Time { return time.Date(d.Year(), d.Month(), d.Day(), 0, 0, 0, 0, loc) }
		rep.PeriodType = "custom"
		rep.Start, rep.End = inLoc(q.From), inLoc(q.To)
		rep.PreviousStart, rep.PreviousEnd = inLoc(q.PrevFrom), inLoc(q.PrevTo)
	}

	if req.GameID != uuid.Nil {
		g, err := s.games.GetByID(ctx, req.GameID)
		if err != nil {
			return nil, err
		}
		rep.Game = g
	}
	rows, err := s.reports.TopPlayers(ctx, q)
	if err != nil {
		return nil, err
	}
	rep.Rows = rows
	return rep, nil
}

// RankChange is positive when the player climbed (previous rank − rank).
func (r *ReportRow) RankChange() *int64 {
	if r.PreviousRank == nil {
		return nil
	}
	d := *r.PreviousRank - r.Rank
	return &d
}
