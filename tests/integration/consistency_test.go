package integration

import (
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
	"github.com/n0man-ch0wdhury/scoresync/internal/worker"
)

// With the fast path disabled, Redis is updated only through the outbox.
func TestOutboxDeliversAndEventsAreIdempotent(t *testing.T) {
	h := newHarness(t, nil, withSyncApply(false))
	admin := h.admin()
	gameID := h.createGame(admin, "outbox", "best", 1000, 100)
	u := h.register("olivia")

	r := h.submit(u, gameID, 300, "")
	expectStatus(t, r, http.StatusCreated)
	var sub struct {
		Leaderboard struct {
			Status string `json:"status"`
		} `json:"leaderboard"`
	}
	r.json(t, &sub)
	if sub.Leaderboard.Status != "pending" {
		t.Fatalf("status %q, want pending", sub.Leaderboard.Status)
	}
	if p := h.board("/api/v1/leaderboards/games/" + gameID.String()); p.Total != 0 {
		t.Fatal("redis must not be updated before the outbox is processed")
	}
	h.drainOutbox()
	if p := h.board("/api/v1/leaderboards/games/" + gameID.String()); p.Total != 1 || p.Entries[0].Score != 300 {
		t.Fatalf("after relay: %+v", p)
	}

	// Re-applying an already processed event (duplicate delivery) and
	// applying an older event after a newer one (reordering) are no-ops.
	ctx := context.Background()
	expectStatus(t, h.submit(u, gameID, 800, ""), http.StatusCreated)
	var payloads [][]byte
	rows, err := h.app.Pool.Query(ctx, "SELECT payload FROM outbox_events ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var p []byte
		if err := rows.Scan(&p); err != nil {
			t.Fatal(err)
		}
		payloads = append(payloads, p)
	}
	rows.Close()
	h.drainOutbox()
	applyRaw := func(raw []byte) {
		var ev domain.ScoreRecorded
		if err := json.Unmarshal(raw, &ev); err != nil {
			t.Fatal(err)
		}
		ups, err := ev.BoardUpdates(h.app.Calendar, h.app.Retention)
		if err != nil {
			t.Fatal(err)
		}
		if err := h.app.Store.Apply(ctx, ups); err != nil {
			t.Fatal(err)
		}
	}
	for range 3 {
		for _, p := range payloads { // includes the stale score=300 event
			applyRaw(p)
		}
	}
	p := h.board("/api/v1/leaderboards/games/" + gameID.String())
	g := h.board("/api/v1/leaderboards/global")
	if p.Entries[0].Score != 800 || g.Entries[0].Score != 8000 {
		t.Fatalf("duplicates/reordering changed state: game=%d global=%d", p.Entries[0].Score, g.Entries[0].Score)
	}
	h.assertNoDrift()
}

// failingStore makes Redis writes fail to exercise retries and dead-lettering.
type failingStore struct {
	application.LeaderboardStore
	failing atomic.Bool
}

func (f *failingStore) ApplyGroups(ctx context.Context, groups [][]domain.BoardUpdate) []error {
	if f.failing.Load() {
		errs := make([]error, len(groups))
		for i := range errs {
			errs[i] = errors.New("simulated redis outage")
		}
		return errs
	}
	return f.LeaderboardStore.ApplyGroups(ctx, groups)
}

func TestOutboxRetryDeadLetterAndManualRetry(t *testing.T) {
	h := newHarness(t, nil, withSyncApply(false))
	admin := h.admin()
	gameID := h.createGame(admin, "flaky", "best", 1000, 100)
	u := h.register("pat")
	expectStatus(t, h.submit(u, gameID, 42, ""), http.StatusCreated)

	store := &failingStore{LeaderboardStore: h.app.Store}
	store.failing.Store(true)
	cfg := worker.RelayConfig{BatchSize: 10, Lease: time.Second, MaxAttempts: 3,
		BaseBackoff: time.Millisecond, MaxBackoff: 2 * time.Millisecond, PollInterval: 10 * time.Millisecond}
	relay := worker.NewRelay(h.app.Outbox, store, h.app.Users, h.app.Scores, h.app.Games, h.app.Rebuilder,
		h.app.Calendar, h.app.Retention, h.app.Clock, cfg, h.app.Log, h.app.Metrics)

	ctx := context.Background()
	status := func() (string, int, string) {
		var s, e string
		var a int
		if err := h.app.Pool.QueryRow(ctx, "SELECT status, attempts, COALESCE(last_error,'') FROM outbox_events WHERE event_type='score.recorded'").Scan(&s, &a, &e); err != nil {
			t.Fatal(err)
		}
		return s, a, e
	}
	for i := 0; i < 50; i++ {
		if _, err := relay.ProcessBatch(ctx); err != nil {
			t.Fatal(err)
		}
		if s, _, _ := status(); s == "dead" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	s, attempts, lastErr := status()
	if s != "dead" || attempts != 3 || !strings.Contains(lastErr, "simulated redis outage") {
		t.Fatalf("want dead after 3 attempts, got %s/%d/%q", s, attempts, lastErr)
	}
	if p := h.board("/api/v1/leaderboards/games/" + gameID.String()); p.Total != 0 {
		t.Fatal("failed event must not reach redis")
	}

	// The admin API exposes and re-queues dead letters.
	r := h.do("GET", "/api/v1/admin/outbox?status=dead", admin.AccessToken, nil)
	expectStatus(t, r, http.StatusOK)
	var list struct {
		Items []struct {
			ID int64 `json:"id"`
		} `json:"items"`
	}
	r.json(t, &list)
	if len(list.Items) != 1 {
		t.Fatalf("dead letters: %s", r.body)
	}
	expectStatus(t, h.do("POST", "/api/v1/admin/outbox/"+itoa(list.Items[0].ID)+"/retry", admin.AccessToken, nil), http.StatusNoContent)

	store.failing.Store(false) // Redis is back
	if _, err := relay.ProcessBatch(ctx); err != nil {
		t.Fatal(err)
	}
	if s, _, _ := status(); s != "processed" {
		t.Fatalf("status after recovery: %s", s)
	}
	if p := h.board("/api/v1/leaderboards/games/" + gameID.String()); p.Total != 1 || p.Entries[0].Score != 42 {
		t.Fatalf("after recovery: %+v", p)
	}
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

// Redis loses everything; the reconciler notices and rebuilds every board
// from PostgreSQL, matching rank-for-rank.
func TestReconcilerRebuildsAfterRedisDataLoss(t *testing.T) {
	h := newHarness(t, nil)
	admin := h.admin()
	games := []uuid.UUID{h.createGame(admin, "recon-a", "best", 1000, 100), h.createGame(admin, "recon-b", "cumulative", 50, 300)}
	for i := range 15 {
		u := h.register("rec" + itoa(int64(i)))
		for _, g := range games {
			expectStatus(t, h.submit(u, g, int64((i*37)%50), ""), http.StatusCreated)
		}
	}
	before := h.board("/api/v1/leaderboards/global?limit=100")

	ctx := context.Background()
	if err := h.app.Redis.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	b := domain.GlobalBoard(h.app.Calendar.AllTime())
	if reason, err := h.app.Reconciler.Drift(ctx, b); err != nil || reason == "" {
		t.Fatalf("drift not detected: %q %v", reason, err)
	}
	if err := h.app.Store.LoadScripts(ctx); err != nil {
		t.Fatal(err)
	}
	if err := h.app.Reconciler.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	h.assertNoDrift()
	after := h.board("/api/v1/leaderboards/global?limit=100")
	if len(after.Entries) != len(before.Entries) {
		t.Fatalf("rebuild lost entries: %d vs %d", len(after.Entries), len(before.Entries))
	}
	for i := range before.Entries {
		if before.Entries[i].UserID != after.Entries[i].UserID || before.Entries[i].Score != after.Entries[i].Score {
			t.Fatalf("rank %d differs after rebuild", i+1)
		}
	}
}

// A rebuild racing with live writes must not lose any of them (the replay
// step re-applies events not processed before the snapshot).
func TestRebuildConcurrentWithWrites(t *testing.T) {
	h := newHarness(t, nil)
	admin := h.admin()
	gameID := h.createGame(admin, "race", "cumulative", 100, 100)
	users := make([]session, 10)
	for i := range users {
		users[i] = h.register("race" + itoa(int64(i)))
	}
	ctx := context.Background()
	stop := make(chan struct{})
	var writers sync.WaitGroup
	for _, u := range users {
		writers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				if r := h.submit(u, gameID, 3, ""); r.status != http.StatusCreated {
					t.Errorf("submit: %d", r.status)
					return
				}
			}
		})
	}
	for range 5 {
		if err := h.app.Rebuilder.RebuildScope(ctx, domain.RebuildGame, gameID); err != nil {
			t.Fatal(err)
		}
		if err := h.app.Rebuilder.RebuildScope(ctx, domain.RebuildGlobal, uuid.Nil); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	writers.Wait()
	h.drainOutbox()
	h.assertNoDrift()
}

func TestSuspensionRemovesUserFromBoards(t *testing.T) {
	h := newHarness(t, nil)
	admin := h.admin()
	gameID := h.createGame(admin, "moderated", "best", 100, 100)
	cheater, honest := h.register("cheater"), h.register("honest")
	expectStatus(t, h.submit(cheater, gameID, 100, ""), http.StatusCreated)
	expectStatus(t, h.submit(honest, gameID, 60, ""), http.StatusCreated)

	r := h.do("PATCH", "/api/v1/admin/users/"+cheater.UserID.String(), admin.AccessToken, map[string]any{"status": "suspended"})
	expectStatus(t, r, http.StatusOK)
	// Sessions are revoked immediately.
	expectStatus(t, h.do("GET", "/api/v1/users/me", cheater.AccessToken, nil), http.StatusUnauthorized)
	h.drainOutbox()
	for _, path := range []string{"/api/v1/leaderboards/games/" + gameID.String(), "/api/v1/leaderboards/global", "/api/v1/leaderboards/daily"} {
		p := h.board(path)
		if p.Total != 1 || p.Entries[0].UserID != honest.UserID {
			t.Fatalf("%s still lists suspended user: %+v", path, p)
		}
	}
	h.assertNoDrift() // rebuild sources exclude suspended users too

	expectStatus(t, h.do("PATCH", "/api/v1/admin/users/"+cheater.UserID.String(), admin.AccessToken, map[string]any{"status": "active"}), http.StatusOK)
	h.drainOutbox()
	if p := h.board("/api/v1/leaderboards/games/" + gameID.String()); p.Total != 2 || p.Entries[0].UserID != cheater.UserID {
		t.Fatalf("reactivated user not restored: %+v", p)
	}
	h.assertNoDrift()
}

func TestArchiveHistoryAndReports(t *testing.T) {
	clock := &fakeClock{}
	day1 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC) // Monday, week 2026-W50
	clock.Set(day1)
	h := newHarness(t, clock)
	admin := h.admin()
	gameID := h.createGame(admin, "archived", "best", 1000, 100)
	a, b := h.register("anna"), h.register("ben")
	// Display name starting with '=' exercises CSV formula-injection defence.
	expectStatus(t, h.do("PATCH", "/api/v1/users/me", b.AccessToken, map[string]any{"display_name": "=HYPERLINK(\"x\")"}), http.StatusOK)

	// Week 1: anna leads.
	expectStatus(t, h.submit(a, gameID, 900, ""), http.StatusCreated)
	expectStatus(t, h.submit(b, gameID, 400, ""), http.StatusCreated)
	// Week 2: ben overtakes. (Access tokens from week 1 have expired.)
	clock.Set(day1.AddDate(0, 0, 7))
	a, b, admin = h.login(a, "anna"), h.login(b, "ben"), h.login(admin, "admin")
	expectStatus(t, h.submit(b, gameID, 950, ""), http.StatusCreated)
	expectStatus(t, h.submit(a, gameID, 100, ""), http.StatusCreated)

	// Archive after week 2 closes (+ grace).
	clock.Set(day1.AddDate(0, 0, 14).Add(2 * time.Minute))
	b, admin = h.login(b, "ben"), h.login(admin, "admin")
	ctx := context.Background()
	if err := h.app.Archiver.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if err := h.app.Archiver.RunOnce(ctx); err != nil { // idempotent
		t.Fatal(err)
	}
	var snapshots int
	if err := h.app.Pool.QueryRow(ctx, "SELECT count(*) FROM leaderboard_snapshots WHERE period_type='weekly'").Scan(&snapshots); err != nil {
		t.Fatal(err)
	}
	// 2 closed weeks × (game board: 2 players + global board: 2 players).
	if snapshots != 8 {
		t.Fatalf("weekly snapshot rows = %d, want 8", snapshots)
	}

	// Live keys are gone (simulating expiry): history is served from the archive.
	if err := h.app.Redis.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	p := h.board("/api/v1/leaderboards/weekly?game_id=" + gameID.String() + "&date=2026-12-08")
	if p.Source != "archive" || p.Total != 2 || p.Entries[0].UserID != a.UserID || p.Entries[0].Score != 900 {
		t.Fatalf("archived week 1: %+v", p)
	}
	p = h.board("/api/v1/leaderboards/weekly?game_id=" + gameID.String() + "&date=2026-12-15")
	if p.Source != "archive" || p.Entries[0].UserID != b.UserID || p.Entries[0].Score != 950 {
		t.Fatalf("archived week 2: %+v", p)
	}

	// Report for week 2 compares with week 1: ben climbed from #2 to #1.
	r := h.do("GET", "/api/v1/reports/games/"+gameID.String()+"/top-players?period=weekly&date=2026-12-15", admin.AccessToken, nil)
	expectStatus(t, r, http.StatusOK)
	var rep struct {
		PeriodKey string `json:"period_key"`
		Rows      []struct {
			Rank         int64     `json:"rank"`
			UserID       uuid.UUID `json:"user_id"`
			Score        int64     `json:"score"`
			Submissions  int64     `json:"submissions"`
			GamesPlayed  int64     `json:"games_played"`
			PreviousRank *int64    `json:"previous_rank"`
			RankChange   *int64    `json:"rank_change"`
		} `json:"rows"`
	}
	r.json(t, &rep)
	if rep.PeriodKey != "2026-W51" || len(rep.Rows) != 2 {
		t.Fatalf("report: %s", r.body)
	}
	top := rep.Rows[0]
	if top.UserID != b.UserID || top.Score != 950 || top.PreviousRank == nil || *top.PreviousRank != 2 || *top.RankChange != 1 ||
		top.Submissions != 1 || top.GamesPlayed != 1 {
		t.Fatalf("report row: %+v", top)
	}

	// Custom range across both weeks: best score over the range.
	r = h.do("GET", "/api/v1/reports/top-players?from=2026-12-07&to=2026-12-20", admin.AccessToken, nil)
	expectStatus(t, r, http.StatusOK)
	r.json(t, &rep)
	if len(rep.Rows) != 2 || rep.Rows[0].UserID != b.UserID || rep.Rows[0].Score != 9500 || rep.Rows[0].Submissions != 2 {
		t.Fatalf("custom global report: %s", r.body)
	}

	// CSV export neutralises formula injection.
	r = h.do("GET", "/api/v1/reports/export/csv?period=weekly&date=2026-12-15&game_id="+gameID.String(), admin.AccessToken, nil)
	expectStatus(t, r, http.StatusOK)
	if !strings.HasPrefix(r.header.Get("Content-Type"), "text/csv") {
		t.Fatalf("content type %s", r.header.Get("Content-Type"))
	}
	recs, err := csv.NewReader(strings.NewReader(string(r.body))).ReadAll()
	if err != nil || len(recs) != 3 {
		t.Fatalf("csv: %v %q", err, r.body)
	}
	if recs[1][3] != `'=HYPERLINK("x")` {
		t.Fatalf("formula not neutralised: %q", recs[1][3])
	}

	// Rank history from daily all-time snapshots.
	r = h.do("GET", "/api/v1/leaderboards/me/history?game_id="+gameID.String()+"&from=2026-12-01&to=2026-12-31", b.AccessToken, nil)
	expectStatus(t, r, http.StatusOK)
	var hist struct {
		Items []struct {
			Rank int64 `json:"rank"`
		} `json:"items"`
	}
	r.json(t, &hist)
	if len(hist.Items) != 1 || hist.Items[0].Rank != 1 {
		t.Fatalf("history: %s", r.body)
	}
}

func TestServerSentEventsStream(t *testing.T) {
	h := newHarness(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go h.app.Hub.Run(ctx)

	admin := h.admin()
	gameID := h.createGame(admin, "live", "best", 1000, 100)
	u := h.register("streamer")

	req, err := http.NewRequestWithContext(ctx, "GET", h.srv.URL+"/api/v1/leaderboards/games/"+gameID.String()+"/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := h.srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("content type %s", res.Header.Get("Content-Type"))
	}

	events := make(chan string, 16)
	go func() {
		sc := bufio.NewScanner(res.Body)
		for sc.Scan() {
			if line := sc.Text(); strings.HasPrefix(line, "data: ") {
				events <- strings.TrimPrefix(line, "data: ")
			}
		}
		close(events)
	}()

	first := <-events // initial snapshot
	if !strings.Contains(first, `"total":0`) {
		t.Fatalf("initial snapshot: %s", first)
	}
	expectStatus(t, h.submit(u, gameID, 777, ""), http.StatusCreated)
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev, ok := <-events:
			if !ok {
				t.Fatal("stream closed")
			}
			if strings.Contains(ev, u.UserID.String()) && strings.Contains(ev, `"score":777`) {
				return
			}
		case <-deadline:
			t.Fatal("no live update received")
		}
	}
}
