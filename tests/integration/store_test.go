package integration

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
	rds "github.com/n0man-ch0wdhury/scoresync/internal/infrastructure/redis"
)

func TestStoreOrderingEdgesAndExpiry(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	store := h.app.Store
	cal := h.app.Calendar
	game := uuid.New()
	board := domain.GameBoard(game, cal.AllTime())

	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	users := make([]uuid.UUID, 5)
	for i := range users {
		users[i] = uuid.New()
		// Equal values; user i reached it i minutes after user 0.
		if err := store.Apply(ctx, []domain.BoardUpdate{{Board: board, UserID: users[i], Value: 100, AchievedAt: base.Add(time.Duration(i) * time.Minute)}}); err != nil {
			t.Fatal(err)
		}
	}
	entries, total, err := store.Top(ctx, board, 0, 10)
	if err != nil || total != 5 {
		t.Fatalf("top: %v total=%d", err, total)
	}
	for i, e := range entries {
		if e.UserID != users[i] || e.Rank != int64(i+1) || !e.AchievedAt.Equal(base.Add(time.Duration(i)*time.Minute)) {
			t.Fatalf("tie-break order wrong at %d: %+v", i, e)
		}
	}

	// A later equal value must not steal the earlier tie-break timestamp.
	if err := store.Apply(ctx, []domain.BoardUpdate{{Board: board, UserID: users[0], Value: 100, AchievedAt: base.Add(time.Hour)}}); err != nil {
		t.Fatal(err)
	}
	if st, _ := store.Standing(ctx, board, users[0], 0); st.Rank != 1 {
		t.Fatalf("equal resubmission moved user: rank %d", st.Rank)
	}

	// Neighbour windows clamp at the top and bottom.
	st, err := store.Standing(ctx, board, users[0], 2)
	if err != nil || len(st.Neighbors) != 3 || st.Neighbors[0].Rank != 1 {
		t.Fatalf("top window: %+v %v", st, err)
	}
	st, err = store.Standing(ctx, board, users[4], 2)
	if err != nil || len(st.Neighbors) != 3 || st.Neighbors[2].UserID != users[4] || st.Percentile != 20 {
		t.Fatalf("bottom window: %+v %v", st, err)
	}
	if st, err := store.Standing(ctx, board, uuid.New(), 2); err != nil || st != nil {
		t.Fatalf("unknown user should have no standing: %+v %v", st, err)
	}
	if st, err := store.Standing(ctx, domain.GameBoard(uuid.New(), cal.AllTime()), users[0], 0); err != nil || st != nil {
		t.Fatalf("missing board should have no standing: %+v %v", st, err)
	}

	// Period boards expire after retention; all-time boards never expire.
	day := cal.PeriodAt(domain.PeriodDaily, time.Now())
	dayBoard := domain.GameBoard(game, day)
	if err := store.Apply(ctx, []domain.BoardUpdate{{Board: dayBoard, UserID: users[0], Value: 1, AchievedAt: time.Now(),
		ExpireAt: h.app.Retention.ExpireAt(day)}}); err != nil {
		t.Fatal(err)
	}
	keyTTL := func(b domain.Board) time.Duration {
		return h.app.Redis.PTTL(ctx, "{leaderboard:"+b.String()+"}").Val()
	}
	if ttl := keyTTL(dayBoard); ttl <= 0 || ttl > 9*24*time.Hour {
		t.Fatalf("daily ttl %v", ttl)
	}
	if ttl := keyTTL(board); ttl != -1 {
		t.Fatalf("all-time board must be persistent, ttl %v", ttl)
	}
}

func TestStoreScriptsSurviveScriptFlush(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	if err := h.app.Redis.ScriptFlush(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	b := domain.GameBoard(uuid.New(), h.app.Calendar.AllTime())
	if err := h.app.Store.Apply(ctx, []domain.BoardUpdate{{Board: b, UserID: uuid.New(), Value: 5, AchievedAt: time.Now()}}); err != nil {
		t.Fatalf("apply after SCRIPT FLUSH must reload scripts: %v", err)
	}
	if n, _ := h.app.Store.Count(ctx, b); n != 1 {
		t.Fatalf("count %d", n)
	}
}

func TestGCRARateLimiter(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	p := rds.Policy{Name: "itest", Rate: 1, Period: time.Hour, Burst: 3}
	for i := range 3 {
		d, err := h.app.Limiter.Allow(ctx, p, "client")
		if err != nil || !d.Allowed {
			t.Fatalf("request %d within burst denied: %+v %v", i, d, err)
		}
		if d.Remaining != int64(2-i) {
			t.Fatalf("remaining %d want %d", d.Remaining, 2-i)
		}
	}
	d, err := h.app.Limiter.Allow(ctx, p, "client")
	if err != nil || d.Allowed || d.RetryAfter < 59*time.Minute {
		t.Fatalf("4th request: %+v %v", d, err)
	}
	if d, _ := h.app.Limiter.Allow(ctx, p, "other-client"); !d.Allowed {
		t.Fatal("limits must be per identity")
	}
}
