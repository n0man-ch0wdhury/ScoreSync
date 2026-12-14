package domain

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestEncodeMemberRoundTrip(t *testing.T) {
	id := uuid.MustParse("0193b3a4-0000-7000-8000-000000000001")
	at := time.Date(2026, 12, 14, 10, 30, 0, 123_000_000, time.UTC)
	m := EncodeMember(id, at)
	gotID, gotAt, err := DecodeMember(m)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if gotID != id || !gotAt.Equal(at) {
		t.Fatalf("round trip mismatch: %v %v", gotID, gotAt)
	}
}

func TestDecodeMemberRejectsGarbage(t *testing.T) {
	for _, m := range []string{"", "abc", strings.Repeat("9", 13) + "|not-a-uuid-at-all-not-a-uuid-at-all", "x" + EncodeMember(uuid.New(), time.Now())[1:]} {
		if _, _, err := DecodeMember(m); err == nil {
			t.Errorf("expected error for %q", m)
		}
	}
}

// Redis orders equal scores lexicographically and ZREVRANGE reverses it.
// Sorting members descending must therefore yield: earliest achiever first,
// then higher user id on identical timestamps.
func TestMemberOrderingMatchesTieBreakRule(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	low := uuid.MustParse("00000000-0000-7000-8000-000000000001")
	high := uuid.MustParse("ffffffff-0000-7000-8000-000000000001")
	mid := uuid.MustParse("80000000-0000-7000-8000-000000000001")

	type row struct {
		name   string
		member string
	}
	rows := []row{
		{"late-low", EncodeMember(low, base.Add(time.Hour))},
		{"early-mid", EncodeMember(mid, base)},
		{"same-ms-low", EncodeMember(low, base.Add(time.Minute))},
		{"same-ms-high", EncodeMember(high, base.Add(time.Minute))},
	}
	slices.SortFunc(rows, func(a, b row) int { return -strings.Compare(a.member, b.member) })

	want := []string{"early-mid", "same-ms-high", "same-ms-low", "late-low"}
	for i, r := range rows {
		if r.name != want[i] {
			t.Fatalf("position %d: got %s want %s (full: %v)", i, r.name, want[i], rows)
		}
	}
}

func TestContribution(t *testing.T) {
	tests := []struct {
		name   string
		value  int64
		weight int
		max    int64
		want   int64
	}{
		{"perfect default weight", 1000, 100, 1000, 10_000},
		{"half", 500, 100, 1000, 5_000},
		{"floors", 1, 100, 3, 3333}, // 1*100*100/3 = 3333.33
		{"floors to zero", 1, 1, 1000, 0},
		{"zero weight excluded", 1000, 0, 1000, 0},
		{"zero value", 0, 100, 1000, 0},
		{"double weight", 1000, 200, 1000, 20_000},
		{"cumulative exceeds max", 5000, 100, 1000, 50_000},
		{"huge values do not overflow", MaxExactScore, 1000, 1, MaxExactScore},
		{"max game scale", 1_000_000_000_000, 1000, 1_000_000_000_000, 100_000},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Contribution(tt.value, tt.weight, tt.max); got != tt.want {
				t.Fatalf("Contribution(%d,%d,%d)=%d want %d", tt.value, tt.weight, tt.max, got, tt.want)
			}
		})
	}
}

func TestPercentile(t *testing.T) {
	tests := []struct {
		rank, total int64
		want        float64
	}{
		{1, 1, 100},
		{1, 4, 100},
		{4, 4, 25},
		{2, 3, 66.67},
		{0, 10, 0},
		{11, 10, 0},
	}
	for _, tt := range tests {
		if got := Percentile(tt.rank, tt.total); got != tt.want {
			t.Errorf("Percentile(%d,%d)=%v want %v", tt.rank, tt.total, got, tt.want)
		}
	}
}

func TestBoardString(t *testing.T) {
	cal := NewCalendar(time.UTC)
	gid := uuid.MustParse("0193b3a4-0000-7000-8000-0000000000aa")
	day := cal.PeriodAt(PeriodDaily, time.Date(2026, 12, 14, 5, 0, 0, 0, time.UTC))
	cases := map[string]Board{
		"global":               GlobalBoard(cal.AllTime()),
		"daily:2026-12-14":     GlobalBoard(day),
		"game:" + gid.String(): GameBoard(gid, cal.AllTime()),
		"game:" + gid.String() + ":daily:2026-12-14": GameBoard(gid, day),
	}
	for want, b := range cases {
		if got := b.String(); got != want {
			t.Errorf("got %q want %q", got, want)
		}
	}
}

func TestScoreRecordedBoardUpdates(t *testing.T) {
	cal := NewCalendar(time.UTC)
	at := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	user, game := uuid.New(), uuid.New()
	sub := &Submission{ID: uuid.New(), UserID: user, GameID: game, Score: 500, SubmittedAt: at}
	g := &Game{ID: game, ScoringStrategy: StrategyBest, MaxScore: 1000, GlobalWeight: 100}

	var stats []Stats
	for _, pt := range AllPeriodTypes {
		p := cal.PeriodAt(pt, at)
		if pt == PeriodAll {
			p = cal.AllTime()
		}
		stats = append(stats, Stats{
			UserID: user, GameID: game, PeriodType: pt, PeriodStart: p.StartDate,
			BestScore: 500, BestAchievedAt: at, TotalScore: 900, TotalAchievedAt: at, SubmissionCount: 2,
		})
	}
	ev := NewScoreRecorded(sub, g, stats, cal)
	ups, err := ev.BoardUpdates(cal, DefaultRetention())
	if err != nil {
		t.Fatal(err)
	}
	if len(ups) != 8 {
		t.Fatalf("want 8 updates (4 periods x game+global), got %d", len(ups))
	}
	for _, u := range ups {
		if err := u.Validate(); err != nil {
			t.Fatalf("invalid update %+v: %v", u, err)
		}
		if u.Value != 500 {
			t.Fatalf("best strategy must use best score, got %d", u.Value)
		}
		if u.Board.Scope == ScopeGlobal && u.Contribution != 5000 {
			t.Fatalf("contribution = %d, want 5000", u.Contribution)
		}
		if u.Board.Period.IsAllTime() != u.ExpireAt.IsZero() {
			t.Fatalf("only all-time boards may be non-expiring: %+v", u)
		}
	}

	g.GlobalWeight = 0
	g.ScoringStrategy = StrategyCumulative
	ev = NewScoreRecorded(sub, g, stats, cal)
	ups, err = ev.BoardUpdates(cal, DefaultRetention())
	if err != nil {
		t.Fatal(err)
	}
	if len(ups) != 4 {
		t.Fatalf("weight 0 must skip global boards, got %d updates", len(ups))
	}
	if ups[0].Value != 900 {
		t.Fatalf("cumulative strategy must use total, got %d", ups[0].Value)
	}
}

func BenchmarkEncodeMember(b *testing.B) {
	id, at := uuid.New(), time.Now()
	b.ReportAllocs()
	for b.Loop() {
		_ = EncodeMember(id, at)
	}
}

func BenchmarkDecodeMember(b *testing.B) {
	m := EncodeMember(uuid.New(), time.Now())
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := DecodeMember(m); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkContribution(b *testing.B) {
	b.ReportAllocs()
	for i := int64(0); b.Loop(); i++ {
		_ = Contribution(i%1_000_000, 150, 1_000_000)
	}
}

func BenchmarkPeriodAtWeekly(b *testing.B) {
	cal := NewCalendar(time.UTC)
	t := time.Now()
	b.ReportAllocs()
	for b.Loop() {
		_ = cal.PeriodAt(PeriodWeekly, t)
	}
}
