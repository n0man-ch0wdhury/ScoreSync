package integration

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
)

// TestLowerIsBetterGame covers a time-based game end to end: the lowest
// value ranks first everywhere (live Redis boards, standings, global points,
// rebuilds, the archive and reports), worse submissions never overwrite a
// personal best, and ties still go to whoever got there first.
func TestLowerIsBetterGame(t *testing.T) {
	clock := &fakeClock{}
	day := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC) // Monday, ISO week 2026-W51
	clock.Set(day)
	tick := func() { clock.Set(clock.Now().Add(time.Second)) }
	h := newHarness(t, clock)
	admin := h.admin()

	// Lower-is-better requires the "best" strategy.
	r := h.do("POST", "/api/v1/games", admin.AccessToken, map[string]any{
		"slug": "bad-combo", "name": "Bad", "scoring_strategy": "cumulative", "sort_order": "asc", "max_score": 100})
	expectStatus(t, r, http.StatusUnprocessableEntity)

	r = h.do("POST", "/api/v1/games", admin.AccessToken, map[string]any{
		"slug": "speed-run", "name": "Speed Run", "sort_order": "asc", "max_score": 600_000, "global_weight": 100})
	expectStatus(t, r, http.StatusCreated)
	var game struct {
		ID        uuid.UUID `json:"id"`
		SortOrder string    `json:"sort_order"`
	}
	r.json(t, &game)
	if game.SortOrder != "asc" {
		t.Fatalf("sort_order %q", game.SortOrder)
	}
	gamePath := "/api/v1/leaderboards/games/" + game.ID.String()

	alice, bob, carol := h.register("alice"), h.register("bob"), h.register("carol")
	steps := []struct {
		s     session
		ms    int64
		wantR int64 // expected live rank in the submit response
	}{
		{alice, 90_000, 1},
		{bob, 120_000, 2},
		{carol, 90_000, 2}, // ties alice, but alice got there first
		{alice, 95_000, 1}, // slower: must not overwrite alice's best
		{bob, 80_000, 1},   // faster: bob takes the lead
	}
	for _, st := range steps {
		tick()
		r := h.submit(st.s, game.ID, st.ms, "")
		expectStatus(t, r, http.StatusCreated)
		var out struct {
			Leaderboard struct {
				Rank int64 `json:"rank"`
			} `json:"leaderboard"`
		}
		r.json(t, &out)
		if out.Leaderboard.Rank != st.wantR {
			t.Fatalf("submit %d ms: rank %d want %d", st.ms, out.Leaderboard.Rank, st.wantR)
		}
	}

	wantOrder := []struct {
		user  uuid.UUID
		score int64
	}{{bob.UserID, 80_000}, {alice.UserID, 90_000}, {carol.UserID, 90_000}}
	checkBoard := func(label string, p pageOut) {
		t.Helper()
		if p.Total != 3 || len(p.Entries) != 3 {
			t.Fatalf("%s: %+v", label, p)
		}
		for i, w := range wantOrder {
			if e := p.Entries[i]; e.UserID != w.user || e.Score != w.score || e.Rank != int64(i+1) {
				t.Fatalf("%s rank %d: got %+v want %s %d", label, i+1, e, w.user, w.score)
			}
		}
	}
	checkBoard("all-time", h.board(gamePath))
	checkBoard("daily", h.board("/api/v1/leaderboards/daily?game_id="+game.ID.String()))

	// Personal best is the minimum; the slower run only counted as a submission.
	r = h.do("GET", "/api/v1/games/"+game.ID.String()+"/scores/me", alice.AccessToken, nil)
	expectStatus(t, r, http.StatusOK)
	var mine struct {
		Stats struct {
			BestScore       int64 `json:"best_score"`
			SubmissionCount int   `json:"submission_count"`
		} `json:"stats"`
		Standing struct {
			Rank  int64 `json:"rank"`
			Score int64 `json:"score"`
		} `json:"standing"`
	}
	r.json(t, &mine)
	if mine.Stats.BestScore != 90_000 || mine.Stats.SubmissionCount != 2 || mine.Standing.Rank != 2 || mine.Standing.Score != 90_000 {
		t.Fatalf("alice: %+v", mine)
	}

	// Around-me decodes neighbour values too.
	r = h.do("GET", gamePath+"/around-me?radius=1", carol.AccessToken, nil)
	expectStatus(t, r, http.StatusOK)
	var st struct {
		Rank       int64   `json:"rank"`
		Score      int64   `json:"score"`
		Percentile float64 `json:"percentile"`
		Neighbors  []struct {
			Score int64 `json:"score"`
		} `json:"neighbors"`
	}
	r.json(t, &st)
	if st.Rank != 3 || st.Score != 90_000 || st.Percentile != 33.33 || len(st.Neighbors) != 2 || st.Neighbors[0].Score != 90_000 {
		t.Fatalf("carol standing: %+v", st)
	}

	// Global points use the distance below max_score:
	// bob (600000-80000)*100*100/600000 = 8666, alice and carol 8500 (alice first).
	g := h.board("/api/v1/leaderboards/global")
	if g.Total != 3 || g.Entries[0].UserID != bob.UserID || g.Entries[0].Score != 8_666 ||
		g.Entries[1].UserID != alice.UserID || g.Entries[1].Score != 8_500 || g.Entries[2].Score != 8_500 {
		t.Fatalf("global: %+v", g)
	}

	// Game stats report the best (minimum) value as the top value.
	r = h.do("GET", "/api/v1/games/"+game.ID.String()+"/stats", "", nil)
	expectStatus(t, r, http.StatusOK)
	var stats struct {
		TopValue int64 `json:"top_value"`
	}
	r.json(t, &stats)
	if stats.TopValue != 80_000 {
		t.Fatalf("top_value %d want 80000", stats.TopValue)
	}

	// Redis and PostgreSQL agree, and a rebuild from scratch reproduces the board.
	h.assertNoDrift()
	ctx := context.Background()
	if err := h.app.Redis.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	if err := h.app.Store.LoadScripts(ctx); err != nil {
		t.Fatal(err)
	}
	if err := h.app.Reconciler.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	h.assertNoDrift()
	checkBoard("after rebuild", h.board(gamePath))

	// After the week closes, the archive and reports keep the same ordering.
	clock.Set(day.AddDate(0, 0, 7).Add(2 * time.Minute))
	admin = h.login(admin, "admin")
	if err := h.app.Archiver.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if err := h.app.Redis.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	p := h.board("/api/v1/leaderboards/weekly?game_id=" + game.ID.String() + "&date=2026-12-14")
	if p.Source != "archive" {
		t.Fatalf("expected archive, got %s", p.Source)
	}
	checkBoard("archived week", p)

	r = h.do("GET", "/api/v1/reports/games/"+game.ID.String()+"/top-players?period=weekly&date=2026-12-14", admin.AccessToken, nil)
	expectStatus(t, r, http.StatusOK)
	var rep struct {
		Rows []struct {
			UserID uuid.UUID `json:"user_id"`
			Score  int64     `json:"score"`
		} `json:"rows"`
	}
	r.json(t, &rep)
	if len(rep.Rows) != 3 {
		t.Fatalf("report rows: %+v", rep.Rows)
	}
	for i, w := range wantOrder {
		if rep.Rows[i].UserID != w.user || rep.Rows[i].Score != w.score {
			t.Fatalf("report rank %d: %+v", i+1, rep.Rows[i])
		}
	}
}
