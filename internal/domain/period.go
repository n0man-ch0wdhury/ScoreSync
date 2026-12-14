package domain

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// PeriodType identifies a leaderboard time window.
type PeriodType string

const (
	PeriodAll     PeriodType = "all"
	PeriodDaily   PeriodType = "daily"
	PeriodWeekly  PeriodType = "weekly"
	PeriodMonthly PeriodType = "monthly"
)

// TimedPeriods are the rolling windows (everything except all-time).
var TimedPeriods = []PeriodType{PeriodDaily, PeriodWeekly, PeriodMonthly}

// AllPeriodTypes lists every period, all-time first.
var AllPeriodTypes = []PeriodType{PeriodAll, PeriodDaily, PeriodWeekly, PeriodMonthly}

// Valid reports whether p is a known period type.
func (p PeriodType) Valid() bool {
	switch p {
	case PeriodAll, PeriodDaily, PeriodWeekly, PeriodMonthly:
		return true
	}
	return false
}

// AllTimeStart is the sentinel period_start for all-time rows.
var AllTimeStart = time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)

// Period is one concrete window, e.g. daily 2026-12-14 or weekly 2026-W51.
type Period struct {
	Type PeriodType
	// Key is the stable identifier used in Redis keys and the API:
	// "all", "2026-12-14", "2026-W51", "2026-12".
	Key string
	// Start and End are instants in the calendar's zone; End is exclusive.
	// For all-time both are zero.
	Start time.Time
	End   time.Time
	// StartDate is the civil start date (UTC midnight) used as period_start in SQL.
	StartDate time.Time
}

// IsAllTime reports whether p is the all-time period.
func (p Period) IsAllTime() bool { return p.Type == PeriodAll }

// Contains reports whether t falls inside the period.
func (p Period) Contains(t time.Time) bool {
	if p.IsAllTime() {
		return true
	}
	return !t.Before(p.Start) && t.Before(p.End)
}

// LastDate is the civil date of the period's final day (UTC midnight).
func (p Period) LastDate() time.Time {
	if p.IsAllTime() {
		return p.StartDate
	}
	last := p.End.Add(-time.Nanosecond)
	return time.Date(last.Year(), last.Month(), last.Day(), 0, 0, 0, 0, time.UTC)
}

// Calendar computes period boundaries in one deployment-wide timezone.
// Boundaries are always computed with time.Date in the zone, never by adding
// fixed durations, so DST transitions yield correct 23h/25h days.
type Calendar struct {
	loc *time.Location
}

// NewCalendar builds a calendar for loc (nil means UTC).
func NewCalendar(loc *time.Location) Calendar {
	if loc == nil {
		loc = time.UTC
	}
	return Calendar{loc: loc}
}

// Location returns the calendar's zone.
func (c Calendar) Location() *time.Location {
	if c.loc == nil {
		return time.UTC
	}
	return c.loc
}

// AllTime returns the all-time period.
func (c Calendar) AllTime() Period {
	return Period{Type: PeriodAll, Key: "all", StartDate: AllTimeStart}
}

// PeriodAt returns the period of type pt containing instant t.
func (c Calendar) PeriodAt(pt PeriodType, t time.Time) Period {
	loc := c.Location()
	lt := t.In(loc)
	y, m, d := lt.Date()
	switch pt {
	case PeriodDaily:
		start := time.Date(y, m, d, 0, 0, 0, 0, loc)
		return c.build(pt, start, time.Date(y, m, d+1, 0, 0, 0, 0, loc), start.Format("2006-01-02"))
	case PeriodWeekly:
		offset := (int(lt.Weekday()) + 6) % 7 // Monday = 0
		start := time.Date(y, m, d-offset, 0, 0, 0, 0, loc)
		end := time.Date(y, m, d-offset+7, 0, 0, 0, 0, loc)
		isoY, isoW := start.ISOWeek()
		return c.build(pt, start, end, fmt.Sprintf("%04d-W%02d", isoY, isoW))
	case PeriodMonthly:
		start := time.Date(y, m, 1, 0, 0, 0, 0, loc)
		return c.build(pt, start, time.Date(y, m+1, 1, 0, 0, 0, 0, loc), start.Format("2006-01"))
	default:
		return c.AllTime()
	}
}

func (c Calendar) build(pt PeriodType, start, end time.Time, key string) Period {
	y, m, d := start.Date()
	return Period{
		Type:      pt,
		Key:       key,
		Start:     start,
		End:       end,
		StartDate: time.Date(y, m, d, 0, 0, 0, 0, time.UTC),
	}
}

// Previous returns the period immediately before p.
func (c Calendar) Previous(p Period) Period {
	if p.IsAllTime() {
		return p
	}
	return c.PeriodAt(p.Type, p.Start.Add(-time.Nanosecond))
}

// Next returns the period immediately after p.
func (c Calendar) Next(p Period) Period {
	if p.IsAllTime() {
		return p
	}
	return c.PeriodAt(p.Type, p.End)
}

// FromStartDate rebuilds a period from its SQL period_start date.
func (c Calendar) FromStartDate(pt PeriodType, startDate time.Time) Period {
	if pt == PeriodAll {
		return c.AllTime()
	}
	y, m, d := startDate.Date()
	return c.PeriodAt(pt, time.Date(y, m, d, 12, 0, 0, 0, c.Location()))
}

// ParseKey parses a period key ("2026-12-14", "2026-W51", "2026-12").
func (c Calendar) ParseKey(pt PeriodType, key string) (Period, error) {
	bad := func(msg string) (Period, error) {
		return Period{}, ErrValidation(FieldError{"period", msg})
	}
	loc := c.Location()
	switch pt {
	case PeriodAll:
		return c.AllTime(), nil
	case PeriodDaily:
		t, err := time.ParseInLocation("2006-01-02", key, loc)
		if err != nil {
			return bad("daily period must be YYYY-MM-DD")
		}
		return c.PeriodAt(pt, t), nil
	case PeriodMonthly:
		t, err := time.ParseInLocation("2006-01", key, loc)
		if err != nil {
			return bad("monthly period must be YYYY-MM")
		}
		return c.PeriodAt(pt, t), nil
	case PeriodWeekly:
		y, w, ok := parseISOWeek(key)
		if !ok {
			return bad("weekly period must be YYYY-Www (ISO-8601)")
		}
		// Jan 4th is always in ISO week 1.
		jan4 := time.Date(y, time.January, 4, 0, 0, 0, 0, loc)
		monday := jan4.AddDate(0, 0, -((int(jan4.Weekday())+6)%7)+(w-1)*7)
		p := c.PeriodAt(pt, monday)
		if p.Key != key {
			return bad("week number out of range for that year")
		}
		return p, nil
	}
	return bad("unknown period type")
}

func parseISOWeek(key string) (year, week int, ok bool) {
	y, w, found := strings.Cut(key, "-W")
	if !found || len(y) != 4 || len(w) != 2 {
		return 0, 0, false
	}
	year, err1 := strconv.Atoi(y)
	week, err2 := strconv.Atoi(w)
	if err1 != nil || err2 != nil || week < 1 || week > 53 {
		return 0, 0, false
	}
	return year, week, true
}

// ParseDate parses YYYY-MM-DD as a civil date in the calendar's zone.
func (c Calendar) ParseDate(field, s string) (time.Time, error) {
	t, err := time.ParseInLocation("2006-01-02", s, c.Location())
	if err != nil {
		return time.Time{}, ErrValidation(FieldError{field, "must be a date in YYYY-MM-DD format"})
	}
	return t, nil
}
