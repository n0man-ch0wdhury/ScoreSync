package domain

import (
	"testing"
	"time"
)

func mustLoad(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	if err != nil {
		t.Skipf("tzdata for %s unavailable: %v", name, err)
	}
	return loc
}

func TestPeriodAtUTC(t *testing.T) {
	cal := NewCalendar(time.UTC)
	at := time.Date(2026, 12, 14, 23, 59, 59, 0, time.UTC) // a Monday

	tests := []struct {
		pt        PeriodType
		key       string
		start     time.Time
		end       time.Time
		startDate string
	}{
		{PeriodDaily, "2026-12-14", time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC), "2026-12-14"},
		{PeriodWeekly, "2026-W51", time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC), "2026-12-14"},
		{PeriodMonthly, "2026-12", time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC), "2026-12-01"},
	}
	for _, tt := range tests {
		p := cal.PeriodAt(tt.pt, at)
		if p.Key != tt.key || !p.Start.Equal(tt.start) || !p.End.Equal(tt.end) {
			t.Errorf("%s: got key=%s %v..%v", tt.pt, p.Key, p.Start, p.End)
		}
		if got := p.StartDate.Format("2006-01-02"); got != tt.startDate {
			t.Errorf("%s: start date %s want %s", tt.pt, got, tt.startDate)
		}
		if !p.Contains(at) || p.Contains(p.End) || !p.Contains(p.Start) {
			t.Errorf("%s: Contains boundaries wrong", tt.pt)
		}
	}
}

func TestISOWeekYearBoundaries(t *testing.T) {
	cal := NewCalendar(time.UTC)
	// 2026 starts on a Thursday, so it has 53 ISO weeks and 2027-01-01..03 belong to 2026-W53.
	p := cal.PeriodAt(PeriodWeekly, time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC))
	if p.Key != "2026-W53" || p.StartDate.Format("2006-01-02") != "2026-12-28" {
		t.Fatalf("got %s starting %s", p.Key, p.StartDate.Format("2006-01-02"))
	}
	// 2024-12-30 (Monday) is ISO week 2025-W01.
	p = cal.PeriodAt(PeriodWeekly, time.Date(2024, 12, 31, 0, 0, 0, 0, time.UTC))
	if p.Key != "2025-W01" {
		t.Fatalf("got %s want 2025-W01", p.Key)
	}

	parsed, err := cal.ParseKey(PeriodWeekly, "2026-W53")
	if err != nil || !parsed.Start.Equal(time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("parse 2026-W53: %v %v", parsed.Start, err)
	}
	if _, err := cal.ParseKey(PeriodWeekly, "2025-W53"); err == nil {
		t.Fatal("2025 has only 52 ISO weeks; W53 must be rejected")
	}
	for _, bad := range []string{"2026-51", "2026-W00", "2026-W54", "26-W01", "2026-Wxx"} {
		if _, err := cal.ParseKey(PeriodWeekly, bad); err == nil {
			t.Errorf("expected %q to be rejected", bad)
		}
	}
}

func TestParseKeyRoundTrip(t *testing.T) {
	cal := NewCalendar(time.UTC)
	at := time.Date(2026, 2, 28, 18, 0, 0, 0, time.UTC)
	for _, pt := range TimedPeriods {
		p := cal.PeriodAt(pt, at)
		q, err := cal.ParseKey(pt, p.Key)
		if err != nil {
			t.Fatalf("%s %s: %v", pt, p.Key, err)
		}
		if q.Key != p.Key || !q.Start.Equal(p.Start) || !q.End.Equal(p.End) {
			t.Fatalf("%s round trip: %+v vs %+v", pt, p, q)
		}
		r := cal.FromStartDate(pt, p.StartDate)
		if r.Key != p.Key {
			t.Fatalf("%s FromStartDate: %s vs %s", pt, r.Key, p.Key)
		}
	}
	if _, err := cal.ParseKey(PeriodDaily, "2026-02-30"); err == nil {
		t.Fatal("invalid date accepted")
	}
}

func TestPreviousAndNext(t *testing.T) {
	cal := NewCalendar(time.UTC)
	jan := cal.PeriodAt(PeriodMonthly, time.Date(2027, 1, 15, 0, 0, 0, 0, time.UTC))
	if prev := cal.Previous(jan); prev.Key != "2026-12" {
		t.Fatalf("previous of 2027-01 = %s", prev.Key)
	}
	if next := cal.Next(jan); next.Key != "2027-02" {
		t.Fatalf("next of 2027-01 = %s", next.Key)
	}
	d := cal.PeriodAt(PeriodDaily, time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))
	if cal.Previous(d).Key != "2026-12-31" {
		t.Fatal("previous day across year boundary")
	}
}

func TestDaylightSavingDays(t *testing.T) {
	ny := mustLoad(t, "America/New_York")
	cal := NewCalendar(ny)
	// US DST starts 2026-03-08: the local day is 23 hours long.
	p := cal.PeriodAt(PeriodDaily, time.Date(2026, 3, 8, 12, 0, 0, 0, ny))
	if d := p.End.Sub(p.Start); d != 23*time.Hour {
		t.Fatalf("DST start day length = %v, want 23h", d)
	}
	// DST ends 2026-11-01: 25 hours.
	p = cal.PeriodAt(PeriodDaily, time.Date(2026, 11, 1, 12, 0, 0, 0, ny))
	if d := p.End.Sub(p.Start); d != 25*time.Hour {
		t.Fatalf("DST end day length = %v, want 25h", d)
	}
}

func TestTimezoneDecidesDay(t *testing.T) {
	tokyo := mustLoad(t, "Asia/Tokyo")
	// 2026-12-14 20:00 UTC is already 2026-12-15 05:00 in Tokyo.
	instant := time.Date(2026, 12, 14, 20, 0, 0, 0, time.UTC)
	if k := NewCalendar(time.UTC).PeriodAt(PeriodDaily, instant).Key; k != "2026-12-14" {
		t.Fatalf("UTC key %s", k)
	}
	if k := NewCalendar(tokyo).PeriodAt(PeriodDaily, instant).Key; k != "2026-12-15" {
		t.Fatalf("Tokyo key %s", k)
	}
}
