package domain

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestCompetitionWindowAndState(t *testing.T) {
	start := time.Date(2026, 12, 14, 18, 0, 0, 0, time.UTC)
	c := &Competition{ID: uuid.New(), StartsAt: start, EndsAt: start.Add(2 * time.Hour)}

	for _, tc := range []struct {
		at    time.Time
		state CompetitionState
		in    bool
	}{
		{start.Add(-time.Millisecond), CompetitionScheduled, false},
		{start, CompetitionLive, true}, // start is inclusive
		{start.Add(2*time.Hour - time.Millisecond), CompetitionLive, true},
		{start.Add(2 * time.Hour), CompetitionEnded, false}, // end is exclusive
	} {
		if got := c.State(tc.at); got != tc.state {
			t.Errorf("state at %v = %s want %s", tc.at, got, tc.state)
		}
		if got := c.Contains(tc.at); got != tc.in {
			t.Errorf("contains %v = %v want %v", tc.at, got, tc.in)
		}
	}

	b := CompetitionBoard(c, &Game{ID: uuid.New(), SortOrder: SortLowerFirst})
	if b.Period.Type != PeriodCompetition || !b.LowerIsBetter || b.String() != "game:"+b.GameID.String()+":competition:"+c.ID.String() {
		t.Fatalf("board: %+v %s", b, b)
	}
	if PeriodCompetition.Valid() {
		t.Fatal("competition must not be accepted as a calendar period parameter")
	}
}

func TestValidateWindow(t *testing.T) {
	start := time.Now()
	if err := ValidateWindow(start, start.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	for name, end := range map[string]time.Time{
		"zero length":  start,
		"backwards":    start.Add(-time.Hour),
		"too short":    start.Add(30 * time.Second),
		"over a year":  start.Add(367 * 24 * time.Hour),
		"missing time": {},
	} {
		if err := ValidateWindow(start, end); !IsCode(err, CodeValidation) {
			t.Errorf("%s: accepted", name)
		}
	}
	in := NewCompetitionInput{Slug: "x", StartsAt: start, EndsAt: start}
	if err := in.Validate(); err == nil {
		t.Fatal("invalid input accepted")
	}
}

func TestCompetitionUpdateApply(t *testing.T) {
	base := Competition{Name: "Old", StartsAt: time.Unix(0, 0).UTC(), EndsAt: time.Unix(3600, 0).UTC()}
	var u CompetitionUpdate
	if err := u.Validate(); err == nil {
		t.Fatal("empty update accepted")
	}
	end := time.Unix(7200, 0)
	name := "  New  "
	u = CompetitionUpdate{Name: &name, EndsAt: &end}
	got := u.Apply(base)
	if got.Name != "New" || !got.EndsAt.Equal(end) || !got.StartsAt.Equal(base.StartsAt) || base.Name != "Old" {
		t.Fatalf("apply: %+v (base %+v)", got, base)
	}
	if !u.WindowChanged() {
		t.Fatal("window change not detected")
	}
}

// Events carry the competition membership at submission time; workers must
// drop values for deleted or re-windowed competitions and use the current
// window when applying.
func TestRestrictCompetitionsAndBoardUpdates(t *testing.T) {
	at := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	kept, moved, deleted := uuid.New(), uuid.New(), uuid.New()
	ev := ScoreRecorded{
		UserID: uuid.New(), GameID: uuid.New(), SubmittedAt: at, SortOrder: SortLowerFirst,
		Competitions: []CompetitionValue{
			{CompetitionID: kept, StartsAt: at.Add(-time.Hour), EndsAt: at.Add(time.Hour), Value: 500, AchievedAt: at},
			{CompetitionID: moved, StartsAt: at.Add(-time.Hour), EndsAt: at.Add(time.Hour), Value: 500, AchievedAt: at},
			{CompetitionID: deleted, StartsAt: at.Add(-time.Hour), EndsAt: at.Add(time.Hour), Value: 500, AchievedAt: at},
		},
	}
	newEnd := at.Add(3 * time.Hour)
	ev.RestrictCompetitions(map[uuid.UUID]Competition{
		kept:  {ID: kept, StartsAt: at.Add(-time.Hour), EndsAt: newEnd},   // extended: still contains
		moved: {ID: moved, StartsAt: at.Add(time.Minute), EndsAt: newEnd}, // now starts after the submission
	})
	if len(ev.Competitions) != 1 || ev.Competitions[0].CompetitionID != kept || !ev.Competitions[0].EndsAt.Equal(newEnd) {
		t.Fatalf("restricted: %+v", ev.Competitions)
	}

	ups, err := ev.BoardUpdates(NewCalendar(time.UTC), DefaultRetention())
	if err != nil || len(ups) != 1 {
		t.Fatalf("updates: %v %v", ups, err)
	}
	u := ups[0]
	if u.Board.Period.Type != PeriodCompetition || u.Board.Period.Key != kept.String() || !u.LowerIsBetter ||
		!u.ExpireAt.Equal(newEnd.Add(DefaultRetention()[PeriodCompetition])) {
		t.Fatalf("competition update: %+v", u)
	}
}
