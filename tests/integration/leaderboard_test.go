package integration

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

func TestSubmissionRankingAndTieBreak(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC))
	h := newHarness(t, clock)
	admin := h.admin()
	gameID := h.createGame(admin, "ranked", "best", 1000, 100)

	alice, bob, carol := h.register("alice"), h.register("bob"), h.register("carol")

	// bob reaches 500 first, carol reaches 500 one minute later: bob must rank above carol.
	expectStatus(t, h.submit(bob, gameID, 500, ""), http.StatusCreated)
	clock.Set(clock.Now().Add(time.Minute))
	expectStatus(t, h.submit(carol, gameID, 500, ""), http.StatusCreated)
	clock.Set(clock.Now().Add(time.Minute))
	r := h.submit(alice, gameID, 900, "")
	expectStatus(t, r, http.StatusCreated)

	var sub struct {
		Leaderboard struct {
			Status string `json:"status"`
			Rank   int64  `json:"rank"`
			Total  int64  `json:"total"`
		} `json:"leaderboard"`
	}
	r.json(t, &sub)
	if sub.Leaderboard.Status != "applied" || sub.Leaderboard.Rank != 1 || sub.Leaderboard.Total != 3 {
		t.Fatalf("fast path should report live rank 1/3: %+v", sub.Leaderboard)
	}

	// A lower score never overwrites a best score.
	expectStatus(t, h.submit(alice, gameID, 100, ""), http.StatusCreated)

	page := h.board("/api/v1/leaderboards/games/" + gameID.String())
	want := []struct {
		user  uuid.UUID
		score int64
	}{{alice.UserID, 900}, {bob.UserID, 500}, {carol.UserID, 500}}
	if page.Total != 3 || len(page.Entries) != 3 {
		t.Fatalf("unexpected page: %+v", page)
	}
	for i, w := range want {
		e := page.Entries[i]
		if e.UserID != w.user || e.Score != w.score || e.Rank != int64(i+1) {
			t.Fatalf("rank %d: got %+v want user %s score %d", i+1, e, w.user, w.score)
		}
	}
	if page.Entries[0].Username != "alice" {
		t.Fatal("entries must be decorated with usernames")
	}

	// Pagination.
	p2 := h.board("/api/v1/leaderboards/games/" + gameID.String() + "?offset=1&limit=1")
	if len(p2.Entries) != 1 || p2.Entries[0].UserID != bob.UserID || p2.Entries[0].Rank != 2 {
		t.Fatalf("page 2: %+v", p2)
	}

	// Rank, percentile and neighbours for carol (last of 3).
	r = h.do("GET", "/api/v1/leaderboards/games/"+gameID.String()+"/around-me?radius=1", carol.AccessToken, nil)
	expectStatus(t, r, http.StatusOK)
	var st struct {
		Rank       int64   `json:"rank"`
		Score      int64   `json:"score"`
		Percentile float64 `json:"percentile"`
		Neighbors  []struct {
			Rank   int64     `json:"rank"`
			UserID uuid.UUID `json:"user_id"`
		} `json:"neighbors"`
	}
	r.json(t, &st)
	if st.Rank != 3 || st.Score != 500 || st.Percentile != 33.33 {
		t.Fatalf("standing: %+v", st)
	}
	if len(st.Neighbors) != 2 || st.Neighbors[0].UserID != bob.UserID || st.Neighbors[1].UserID != carol.UserID {
		t.Fatalf("neighbours: %+v", st.Neighbors)
	}

	// Period boards exist for today, this week and this month.
	for _, path := range []string{"/api/v1/leaderboards/daily", "/api/v1/leaderboards/weekly", "/api/v1/leaderboards/monthly"} {
		p := h.board(path + "?game_id=" + gameID.String())
		if p.Total != 3 || p.Entries[0].UserID != alice.UserID {
			t.Fatalf("%s: %+v", path, p)
		}
	}
	h.assertNoDrift()
}

func TestGlobalAggregationAcrossGames(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC))
	tick := func() { clock.Set(clock.Now().Add(time.Second)) }
	h := newHarness(t, clock)
	admin := h.admin()
	big := h.createGame(admin, "big-scale", "best", 1_000_000, 100) // perfect = 10,000 pts
	small := h.createGame(admin, "small-scale", "best", 100, 200)   // perfect = 20,000 pts
	grind := h.createGame(admin, "grind", "cumulative", 10, 100)    // 10,000 pts per 10 points
	ignored := h.createGame(admin, "unranked", "best", 100, 0)      // excluded from global
	alice, bob := h.register("alice"), h.register("bob")

	steps := []struct {
		s     session
		game  uuid.UUID
		score int64
	}{
		{alice, big, 500_000}, // alice: 5,000
		{alice, small, 50},    // alice: +10,000 = 15,000 (reached at step 2)
		{alice, small, 25},    // lower: no change
		{bob, grind, 10},      // bob: 10,000
		{bob, grind, 5},       // cumulative 15 -> bob 15,000 (reached at step 5)
		{bob, ignored, 100},   // weight 0: contributes nothing
	}
	for _, st := range steps {
		tick()
		expectStatus(t, h.submit(st.s, st.game, st.score, ""), http.StatusCreated)
	}

	page := h.board("/api/v1/leaderboards/global")
	// Both have 15,000 points; alice reached hers first, so she ranks higher.
	if page.Total != 2 ||
		page.Entries[0].UserID != alice.UserID || page.Entries[0].Score != 15_000 ||
		page.Entries[1].UserID != bob.UserID || page.Entries[1].Score != 15_000 {
		t.Fatalf("global ranking wrong: %+v", page)
	}

	// Changing a weight enqueues a global rebuild; after the worker runs,
	// global points reflect the new weight (alice: 5,000 + 5,000).
	r := h.do("PATCH", "/api/v1/games/"+small.String(), admin.AccessToken, map[string]any{"global_weight": 100})
	expectStatus(t, r, http.StatusOK)
	h.drainOutbox()
	page = h.board("/api/v1/leaderboards/global")
	if page.Entries[0].UserID != bob.UserID || page.Entries[0].Score != 15_000 ||
		page.Entries[1].UserID != alice.UserID || page.Entries[1].Score != 10_000 {
		t.Fatalf("after weight change: %+v", page.Entries)
	}
	h.assertNoDrift()
}

func TestIdempotentSubmission(t *testing.T) {
	h := newHarness(t, nil)
	admin := h.admin()
	gameID := h.createGame(admin, "idem", "cumulative", 100, 100)
	u := h.register("ivan")

	first := h.submit(u, gameID, 40, "retry-key-1")
	expectStatus(t, first, http.StatusCreated)
	replay := h.submit(u, gameID, 40, "retry-key-1")
	expectStatus(t, replay, http.StatusOK)
	if replay.header.Get("Idempotent-Replayed") != "true" {
		t.Fatal("missing Idempotent-Replayed header")
	}
	var a, b struct {
		Submission struct {
			ID uuid.UUID `json:"id"`
		} `json:"submission"`
		Stats struct {
			TotalScore int64 `json:"total_score"`
		} `json:"stats"`
	}
	first.json(t, &a)
	replay.json(t, &b)
	if a.Submission.ID != b.Submission.ID || b.Stats.TotalScore != 40 {
		t.Fatalf("replay must return the original submission and not double count: %+v %+v", a, b)
	}

	// Same key, different payload.
	r := h.submit(u, gameID, 41, "retry-key-1")
	expectStatus(t, r, http.StatusUnprocessableEntity)
	if r.errCode(t) != "idempotency_key_reused" {
		t.Fatalf("code %s", r.errCode(t))
	}

	// Keys are scoped per user: another user may use the same key.
	expectStatus(t, h.submit(h.register("judy"), gameID, 40, "retry-key-1"), http.StatusCreated)

	var count int
	if err := h.app.Pool.QueryRow(context.Background(), "SELECT count(*) FROM score_submissions").Scan(&count); err != nil || count != 2 {
		t.Fatalf("submissions=%d err=%v", count, err)
	}
}

func TestInactiveGameRejectsScoresButReplaysStillWork(t *testing.T) {
	h := newHarness(t, nil)
	admin := h.admin()
	gameID := h.createGame(admin, "closing", "best", 100, 100)
	u := h.register("kim")
	expectStatus(t, h.submit(u, gameID, 10, "before-close"), http.StatusCreated)

	expectStatus(t, h.do("PATCH", "/api/v1/games/"+gameID.String(), admin.AccessToken, map[string]any{"status": "inactive"}), http.StatusOK)
	r := h.submit(u, gameID, 20, "")
	expectStatus(t, r, http.StatusConflict)
	if r.errCode(t) != "game_inactive" {
		t.Fatalf("code %s", r.errCode(t))
	}
	expectStatus(t, h.submit(u, gameID, 10, "before-close"), http.StatusOK) // replay still succeeds

	// A game with submissions cannot be deleted (history is preserved).
	expectStatus(t, h.do("DELETE", "/api/v1/games/"+gameID.String(), admin.AccessToken, nil), http.StatusConflict)
	empty := h.createGame(admin, "empty-game", "best", 100, 100)
	expectStatus(t, h.do("DELETE", "/api/v1/games/"+empty.String(), admin.AccessToken, nil), http.StatusNoContent)
}

// Many goroutines submit for the same user and game at once. Row locks in
// the stats upsert must serialise them: no lost updates, the best score is
// the true maximum, and Redis agrees with PostgreSQL.
func TestConcurrentSubmissionsSameUser(t *testing.T) {
	h := newHarness(t, nil)
	admin := h.admin()
	best := h.createGame(admin, "conc-best", "best", 1_000_000, 100)
	cum := h.createGame(admin, "conc-cum", "cumulative", 1_000, 100)
	u := h.register("racer")

	const n = 60
	scores := make([]int64, n)
	var maxScore, sum int64
	for i := range scores {
		scores[i] = rand.Int64N(1000) + 1
		maxScore = max(maxScore, scores[i])
		sum += scores[i]
	}
	var wg sync.WaitGroup
	errs := make(chan string, 2*n)
	for i := range n {
		for _, g := range []uuid.UUID{best, cum} {
			wg.Go(func() {
				if r := h.submit(u, g, scores[i], ""); r.status != http.StatusCreated {
					errs <- fmt.Sprintf("status %d: %s", r.status, r.body)
				}
			})
		}
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
	h.drainOutbox()

	ctx := context.Background()
	var cnt int
	var bestScore, total int64
	if err := h.app.Pool.QueryRow(ctx, `SELECT submission_count, best_score FROM user_game_stats
		WHERE game_id=$1 AND period_type='all' AND user_id=$2`, best, u.UserID).Scan(&cnt, &bestScore); err != nil {
		t.Fatal(err)
	}
	if cnt != n || bestScore != maxScore {
		t.Fatalf("best game: count=%d best=%d want %d/%d", cnt, bestScore, n, maxScore)
	}
	if err := h.app.Pool.QueryRow(ctx, `SELECT total_score FROM user_game_stats
		WHERE game_id=$1 AND period_type='all' AND user_id=$2`, cum, u.UserID).Scan(&total); err != nil {
		t.Fatal(err)
	}
	if total != sum {
		t.Fatalf("cumulative total %d want %d (lost update)", total, sum)
	}
	if p := h.board("/api/v1/leaderboards/games/" + best.String()); p.Entries[0].Score != maxScore {
		t.Fatalf("redis best %d want %d", p.Entries[0].Score, maxScore)
	}
	if p := h.board("/api/v1/leaderboards/games/" + cum.String()); p.Entries[0].Score != sum {
		t.Fatalf("redis total %d want %d", p.Entries[0].Score, sum)
	}
	h.assertNoDrift()
}

// The same Idempotency-Key fired concurrently must create exactly one
// submission; every request gets either 201 (the winner) or 200 (replay).
func TestConcurrentDuplicateRequests(t *testing.T) {
	h := newHarness(t, nil)
	admin := h.admin()
	gameID := h.createGame(admin, "dupes", "cumulative", 100, 100)
	u := h.register("dupe")

	var wg sync.WaitGroup
	statuses := make(chan int, 25)
	for range 25 {
		wg.Go(func() { statuses <- h.submit(u, gameID, 7, "same-key").status })
	}
	wg.Wait()
	close(statuses)
	created := 0
	for s := range statuses {
		switch s {
		case http.StatusCreated:
			created++
		case http.StatusOK:
		default:
			t.Fatalf("unexpected status %d", s)
		}
	}
	if created != 1 {
		t.Fatalf("%d requests created a submission, want exactly 1", created)
	}
	h.drainOutbox()
	if p := h.board("/api/v1/leaderboards/games/" + gameID.String()); p.Entries[0].Score != 7 {
		t.Fatalf("cumulative total must be 7, got %d", p.Entries[0].Score)
	}
}

// Many users submit concurrently across several games while rank queries
// run; the final Redis state must match PostgreSQL exactly.
func TestConcurrentUsersAndReads(t *testing.T) {
	h := newHarness(t, nil)
	admin := h.admin()
	games := []uuid.UUID{
		h.createGame(admin, "multi-a", "best", 10_000, 100),
		h.createGame(admin, "multi-b", "cumulative", 100, 50),
	}
	users := make([]session, 20)
	for i := range users {
		users[i] = h.register(fmt.Sprintf("user%02d", i))
	}
	ctx, cancel := context.WithCancel(context.Background())
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for ctx.Err() == nil {
				_, _, _ = h.app.Store.Top(ctx, domain.GlobalBoard(h.app.Calendar.AllTime()), 0, 10)
			}
		})
	}
	var wg sync.WaitGroup
	for _, u := range users {
		for range 5 {
			wg.Go(func() {
				g := games[rand.IntN(len(games))]
				if r := h.submit(u, g, rand.Int64N(100)+1, ""); r.status != http.StatusCreated {
					t.Errorf("status %d", r.status)
				}
			})
		}
	}
	wg.Wait()
	cancel()
	readers.Wait()
	h.drainOutbox()
	h.assertNoDrift()
}
