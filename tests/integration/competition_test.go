package integration

import (
	"context"
	"encoding/csv"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

type competitionOut struct {
	ID    uuid.UUID `json:"id"`
	State string    `json:"state"`
}

func (h *harness) createCompetition(admin session, gameID uuid.UUID, slug string, start, end time.Time) competitionOut {
	h.t.Helper()
	r := h.do("POST", "/api/v1/competitions", admin.AccessToken, map[string]any{
		"game_id": gameID, "slug": slug, "name": strings.ToUpper(slug),
		"starts_at": start.Format(time.RFC3339Nano), "ends_at": end.Format(time.RFC3339Nano),
	})
	expectStatus(h.t, r, http.StatusCreated)
	var c competitionOut
	r.json(h.t, &c)
	return c
}

// us is an expected (user, score) row.
type us = struct {
	user  uuid.UUID
	score int64
}

func expectOrder(t *testing.T, label string, p pageOut, want ...us) {
	t.Helper()
	if int(p.Total) != len(want) || len(p.Entries) != len(want) {
		t.Fatalf("%s: total %d, entries %+v, want %d", label, p.Total, p.Entries, len(want))
	}
	for i, w := range want {
		if e := p.Entries[i]; e.UserID != w.user || e.Score != w.score || e.Rank != int64(i+1) {
			t.Fatalf("%s rank %d: got %+v want %s/%d", label, i+1, e, w.user, w.score)
		}
	}
}

func TestCompetitionLifecycle(t *testing.T) {
	clock := &fakeClock{}
	t0 := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	clock.Set(t0)
	h := newHarness(t, clock, withLongTokens())
	admin := h.admin()
	gameID := h.createGame(admin, "sprint", "best", 1000, 100)
	alice, bob, carol, dave := h.register("alice"), h.register("bob"), h.register("carol"), h.register("dave")

	// Before the window: does not count.
	expectStatus(t, h.submit(alice, gameID, 300, ""), http.StatusCreated)

	// RBAC and validation.
	r := h.do("POST", "/api/v1/competitions", bob.AccessToken, map[string]any{"game_id": gameID, "slug": "nope", "name": "Nope",
		"starts_at": t0.Format(time.RFC3339), "ends_at": t0.Add(time.Hour).Format(time.RFC3339)})
	expectStatus(t, r, http.StatusForbidden)
	r = h.do("POST", "/api/v1/competitions", admin.AccessToken, map[string]any{"game_id": gameID, "slug": "too-long", "name": "Too long",
		"starts_at": t0.Format(time.RFC3339), "ends_at": t0.Add(400 * 24 * time.Hour).Format(time.RFC3339)})
	expectStatus(t, r, http.StatusUnprocessableEntity)

	c1 := h.createCompetition(admin, gameID, "evening-cup", t0.Add(time.Hour), t0.Add(3*time.Hour))
	if c1.State != "scheduled" {
		t.Fatalf("state %s", c1.State)
	}
	h.drainOutbox()
	cupPath := "/api/v1/leaderboards/competitions/" + c1.ID.String()
	if p := h.board(cupPath); p.Total != 0 {
		t.Fatalf("scheduled competition must be empty: %+v", p)
	}

	// Inside the window.
	clock.Set(t0.Add(90 * time.Minute))
	r = h.submit(alice, gameID, 200, "")
	expectStatus(t, r, http.StatusCreated)
	var sub struct {
		Competitions []struct {
			ID uuid.UUID `json:"id"`
		} `json:"competitions"`
	}
	r.json(t, &sub)
	if len(sub.Competitions) != 1 || sub.Competitions[0].ID != c1.ID {
		t.Fatalf("submission should count toward the live competition: %s", r.body)
	}
	expectStatus(t, h.submit(bob, gameID, 500, ""), http.StatusCreated)
	expectStatus(t, h.submit(carol, gameID, 400, ""), http.StatusCreated)
	clock.Set(t0.Add(2 * time.Hour))
	expectStatus(t, h.submit(alice, gameID, 600, ""), http.StatusCreated)

	// After the window: does not count.
	clock.Set(t0.Add(3*time.Hour + time.Minute))
	r = h.submit(dave, gameID, 999, "")
	expectStatus(t, r, http.StatusCreated)
	r.json(t, &sub)
	if len(sub.Competitions) != 0 {
		t.Fatalf("submission after the end must not count: %s", r.body)
	}

	expectOrder(t, "evening cup", h.board(cupPath), us{alice.UserID, 600}, us{bob.UserID, 500}, us{carol.UserID, 400})
	// The all-time board is independent: dave leads with 999.
	if p := h.board("/api/v1/leaderboards/games/" + gameID.String()); p.Entries[0].UserID != dave.UserID {
		t.Fatalf("all-time board: %+v", p)
	}

	r = h.do("GET", cupPath+"/around-me?radius=1", bob.AccessToken, nil)
	expectStatus(t, r, http.StatusOK)
	var st struct {
		Rank      int64 `json:"rank"`
		Neighbors []any `json:"neighbors"`
	}
	r.json(t, &st)
	if st.Rank != 2 || len(st.Neighbors) != 3 {
		t.Fatalf("bob standing: %s", r.body)
	}

	// Retroactive competition: created after the fact (its window started
	// hours ago and is still open), backfilled from history.
	c2 := h.createCompetition(admin, gameID, "whole-day", t0, t0.Add(210*time.Minute))
	if c2.State != "live" {
		t.Fatalf("state %s", c2.State)
	}
	h.drainOutbox()
	dayPath := "/api/v1/leaderboards/competitions/" + c2.ID.String()
	expectOrder(t, "retroactive", h.board(dayPath),
		us{dave.UserID, 999}, us{alice.UserID, 600}, us{bob.UserID, 500}, us{carol.UserID, 400})

	// Shrinking the window recomputes entries and rebuilds the board.
	r = h.do("PATCH", "/api/v1/competitions/"+c2.ID.String(), admin.AccessToken,
		map[string]any{"ends_at": t0.Add(3 * time.Hour).Format(time.RFC3339)})
	expectStatus(t, r, http.StatusOK)
	h.drainOutbox()
	expectOrder(t, "re-windowed", h.board(dayPath), us{alice.UserID, 600}, us{bob.UserID, 500}, us{carol.UserID, 400})
	h.assertNoDrift()

	// Reports and CSV come from PostgreSQL.
	r = h.do("GET", "/api/v1/reports/competitions/"+c1.ID.String()+"/top-players", admin.AccessToken, nil)
	expectStatus(t, r, http.StatusOK)
	var rep struct {
		Scope string `json:"scope"`
		Rows  []struct {
			UserID      uuid.UUID `json:"user_id"`
			Score       int64     `json:"score"`
			Submissions int64     `json:"submissions"`
		} `json:"rows"`
	}
	r.json(t, &rep)
	if rep.Scope != "competition" || len(rep.Rows) != 3 || rep.Rows[0].UserID != alice.UserID || rep.Rows[0].Submissions != 2 {
		t.Fatalf("report: %s", r.body)
	}
	r = h.do("GET", "/api/v1/reports/export/csv?competition_id="+c1.ID.String(), admin.AccessToken, nil)
	expectStatus(t, r, http.StatusOK)
	if recs, err := csv.NewReader(strings.NewReader(string(r.body))).ReadAll(); err != nil || len(recs) != 4 {
		t.Fatalf("csv: %v %q", err, r.body)
	}

	// Suspension removes the player from competition boards too.
	expectStatus(t, h.do("PATCH", "/api/v1/admin/users/"+carol.UserID.String(), admin.AccessToken, map[string]any{"status": "suspended"}), http.StatusOK)
	h.drainOutbox()
	expectOrder(t, "after suspension", h.board(cupPath), us{alice.UserID, 600}, us{bob.UserID, 500})
	expectStatus(t, h.do("PATCH", "/api/v1/admin/users/"+carol.UserID.String(), admin.AccessToken, map[string]any{"status": "active"}), http.StatusOK)
	h.drainOutbox()
	expectOrder(t, "after reactivation", h.board(cupPath), us{alice.UserID, 600}, us{bob.UserID, 500}, us{carol.UserID, 400})

	// Listing by state.
	r = h.do("GET", "/api/v1/competitions?state=ended&game_id="+gameID.String(), "", nil)
	expectStatus(t, r, http.StatusOK)
	var list struct {
		Items []competitionOut `json:"items"`
	}
	r.json(t, &list)
	if len(list.Items) != 2 {
		t.Fatalf("ended competitions: %s", r.body)
	}

	// Long after the end, Redis keys are gone; final standings come from PostgreSQL.
	clock.Set(t0.Add(40 * 24 * time.Hour))
	if err := h.app.Redis.FlushDB(context.Background()).Err(); err != nil {
		t.Fatal(err)
	}
	p := h.board(cupPath)
	if p.Source != "archive" {
		t.Fatalf("expected archive source, got %s", p.Source)
	}
	expectOrder(t, "final standings", p, us{alice.UserID, 600}, us{bob.UserID, 500}, us{carol.UserID, 400})
	r = h.do("GET", cupPath+"/me", carol.AccessToken, nil)
	expectStatus(t, r, http.StatusOK)
	r.json(t, &st)
	if st.Rank != 3 {
		t.Fatalf("archived standing: %s", r.body)
	}

	// Deletion removes the competition and its board.
	expectStatus(t, h.do("DELETE", "/api/v1/competitions/"+c2.ID.String(), admin.AccessToken, nil), http.StatusNoContent)
	expectStatus(t, h.do("GET", "/api/v1/competitions/"+c2.ID.String(), "", nil), http.StatusNotFound)
	expectStatus(t, h.do("GET", dayPath, "", nil), http.StatusNotFound)
}

func TestLowerIsBetterCompetition(t *testing.T) {
	clock := &fakeClock{}
	t0 := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	clock.Set(t0)
	h := newHarness(t, clock, withLongTokens())
	admin := h.admin()
	r := h.do("POST", "/api/v1/games", admin.AccessToken, map[string]any{
		"slug": "lap-time", "name": "Lap Time", "sort_order": "asc", "max_score": 600_000})
	expectStatus(t, r, http.StatusCreated)
	var g struct {
		ID uuid.UUID `json:"id"`
	}
	r.json(t, &g)
	c := h.createCompetition(admin, g.ID, "time-trial", t0, t0.Add(time.Hour))
	h.drainOutbox()

	alice, bob := h.register("alice"), h.register("bob")
	for _, step := range []struct {
		s  session
		ms int64
	}{{alice, 80_000}, {bob, 75_000}, {alice, 90_000}, {alice, 70_000}} {
		clock.Set(clock.Now().Add(time.Second))
		expectStatus(t, h.submit(step.s, g.ID, step.ms, ""), http.StatusCreated)
	}
	expectOrder(t, "time trial", h.board("/api/v1/leaderboards/competitions/"+c.ID.String()),
		us{alice.UserID, 70_000}, us{bob.UserID, 75_000})
	h.assertNoDrift()
}

// Creating a competition whose window covers "now" while submissions are in
// flight must not lose any of them: the exclusive per-game lock makes the
// backfill wait for in-flight submissions, and later submissions see the
// competition. The final entries must equal an aggregate over history.
func TestCompetitionCreationRacesSubmissions(t *testing.T) {
	h := newHarness(t, nil)
	admin := h.admin()
	gameID := h.createGame(admin, "racey", "cumulative", 100, 100)
	users := make([]*application.Principal, 8)
	for i := range users {
		s := h.register("racer" + itoa(int64(i)))
		users[i] = &application.Principal{UserID: s.UserID, Role: domain.RoleUser}
	}
	ctx := context.Background()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for _, p := range users {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				_, err := h.app.Services.Scores.Submit(ctx, p, application.SubmitInput{
					GameID: gameID, Score: rand.Int64N(10) + 1, IdempotencyKey: uuid.NewString()})
				if err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	time.Sleep(50 * time.Millisecond)
	now := time.Now()
	v, err := h.app.Services.Competitions.Create(ctx, &application.Principal{UserID: admin.UserID, Role: domain.RoleAdmin},
		domain.NewCompetitionInput{GameID: gameID, Slug: "race-cup", Name: "Race Cup", StartsAt: now.Add(-time.Hour), EndsAt: now.Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	close(stop)
	wg.Wait()
	h.drainOutbox()

	var mismatches int
	if err := h.app.Pool.QueryRow(ctx, `
WITH expected AS (
    SELECT user_id, sum(score) AS total, count(*) AS n FROM score_submissions
    WHERE game_id = $1 AND submitted_at >= $2 AND submitted_at < $3 GROUP BY user_id),
actual AS (SELECT user_id, total_score, submission_count FROM competition_entries WHERE competition_id = $4)
SELECT count(*) FROM expected x FULL JOIN actual e ON e.user_id = x.user_id
WHERE e.total_score IS DISTINCT FROM x.total OR e.submission_count IS DISTINCT FROM x.n`,
		gameID, v.Competition.StartsAt, v.Competition.EndsAt, v.Competition.ID).Scan(&mismatches); err != nil {
		t.Fatal(err)
	}
	if mismatches != 0 {
		t.Fatalf("%d players' competition entries disagree with submission history", mismatches)
	}
	h.assertNoDrift()
}
