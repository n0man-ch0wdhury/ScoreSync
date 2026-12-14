// Package integration runs ScoreSync against real PostgreSQL and Redis
// containers (testcontainers-go). One container pair is shared by the whole
// package; every test starts from empty tables and an empty Redis.
//
// Tests in this package run sequentially (no t.Parallel) because they share
// the containers. Concurrency is exercised *inside* tests instead.
package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"

	"github.com/n0man-ch0wdhury/scoresync/internal/app"
	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/config"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
	"github.com/n0man-ch0wdhury/scoresync/internal/infrastructure/postgres"
	"github.com/n0man-ch0wdhury/scoresync/internal/observability"
	"github.com/n0man-ch0wdhury/scoresync/migrations"
)

var env struct {
	pgURL     string
	redisAddr string
}

func TestMain(m *testing.M) {
	os.Exit(runMain(m))
}

func runMain(m *testing.M) int {
	ctx := context.Background()
	if os.Getenv("SKIP_INTEGRATION") != "" {
		log.Print("integration tests skipped: SKIP_INTEGRATION is set")
		return 0
	}

	pg, err := tcpostgres.Run(ctx, "postgres:18-alpine",
		tcpostgres.WithDatabase("scoresync"),
		tcpostgres.WithUsername("scoresync"),
		tcpostgres.WithPassword("integration-test-only"),
		tcpostgres.BasicWaitStrategies(),
	)
	if err != nil {
		log.Printf("start postgres (is Docker running? set SKIP_INTEGRATION=1 to skip): %v", err)
		return 1
	}
	defer func() { _ = testcontainers.TerminateContainer(pg) }()

	rd, err := tcredis.Run(ctx, "redis:8-alpine")
	if err != nil {
		log.Printf("start redis: %v", err)
		return 1
	}
	defer func() { _ = testcontainers.TerminateContainer(rd) }()

	if env.pgURL, err = pg.ConnectionString(ctx, "sslmode=disable"); err != nil {
		log.Printf("postgres url: %v", err)
		return 1
	}
	redisURI, err := rd.ConnectionString(ctx)
	if err != nil {
		log.Printf("redis url: %v", err)
		return 1
	}
	env.redisAddr = strings.TrimPrefix(redisURI, "redis://")

	if err := migrateUp(ctx); err != nil {
		log.Printf("migrate: %v", err)
		return 1
	}
	return m.Run()
}

func migrateUp(ctx context.Context) error {
	pool, err := postgres.NewPool(ctx, postgres.PoolConfig{URL: env.pgURL, MaxConns: 2}, nil)
	if err != nil {
		return err
	}
	defer pool.Close()
	migs, err := postgres.LoadMigrations(migrations.FS)
	if err != nil {
		return err
	}
	_, err = postgres.NewMigrator(pool, migs, observability.DiscardLogger()).Up(ctx)
	return err
}

// --- Test harness -----------------------------------------------------------------

// fakeClock is a settable clock shared by every component of one test app.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Set(t time.Time) {
	c.mu.Lock()
	c.t = t
	c.mu.Unlock()
}

type harness struct {
	t   testing.TB
	app *app.App
	srv *httptest.Server
	cfg *config.Config
}

type harnessOpt func(*config.Config)

func withRateLimit(enabled bool) harnessOpt {
	return func(c *config.Config) { c.RateLimit.Enabled = enabled }
}

func withSyncApply(on bool) harnessOpt {
	return func(c *config.Config) { c.Leaderboard.SyncApply = on }
}

// withLongTokens keeps access tokens valid across large fake-clock jumps.
func withLongTokens() harnessOpt {
	return func(c *config.Config) {
		c.Auth.AccessTTL = 90 * 24 * time.Hour
		c.Auth.RefreshTTL = 180 * 24 * time.Hour
	}
}

func testConfig(tb testing.TB) *config.Config {
	tb.Helper()
	for k, v := range map[string]string{
		"APP_ENV":           "test",
		"DATABASE_URL":      env.pgURL,
		"REDIS_ADDR":        env.redisAddr,
		"JWT_SECRET":        "integration-test-secret-0123456789abcdef",
		"ARGON2_MEMORY_KIB": "8192", // cheap hashing keeps tests fast
		"ARGON2_ITERATIONS": "1",
		"LOG_LEVEL":         "error",
		"METRICS_ADDR":      "",
	} {
		if err := os.Setenv(k, v); err != nil {
			tb.Fatal(err)
		}
	}
	cfg, err := config.Load(true)
	if err != nil {
		tb.Fatal(err)
	}
	cfg.RateLimit.Enabled = false
	cfg.Outbox.BaseBackoff = time.Millisecond
	cfg.Outbox.MaxBackoff = 5 * time.Millisecond
	cfg.Outbox.LeaseDuration = 2 * time.Second
	cfg.Leaderboard.ArchiveGrace = time.Minute
	cfg.Worker.ReconcileSettle = 50 * time.Millisecond
	cfg.SSE.CoalesceInterval = 20 * time.Millisecond
	return cfg
}

// newHarness resets all state and builds the production wiring against the
// shared containers. clock may be nil for the real clock.
func newHarness(tb testing.TB, clock application.Clock, opts ...harnessOpt) *harness {
	tb.Helper()
	cfg := testConfig(tb)
	for _, o := range opts {
		o(cfg)
	}
	ctx := context.Background()
	a, err := app.New(ctx, cfg, observability.DiscardLogger(), app.Options{Clock: clock})
	if err != nil {
		tb.Fatal(err)
	}
	resetState(tb, a)
	if err := a.Store.LoadScripts(ctx); err != nil {
		tb.Fatal(err)
	}
	srv := httptest.NewServer(a.Server.Handler())
	tb.Cleanup(func() {
		srv.Close()
		a.Close()
	})
	return &harness{t: tb, app: a, srv: srv, cfg: cfg}
}

func resetState(tb testing.TB, a *app.App) {
	tb.Helper()
	ctx := context.Background()
	_, err := a.Pool.Exec(ctx, `TRUNCATE users, refresh_tokens, games, score_submissions, user_game_stats,
		outbox_events, leaderboard_snapshots, leaderboard_archive_runs, admin_audit_log RESTART IDENTITY CASCADE`)
	if err != nil {
		tb.Fatal(err)
	}
	if err := a.Redis.FlushDB(ctx).Err(); err != nil {
		tb.Fatal(err)
	}
}

// --- HTTP helpers ------------------------------------------------------------------

type resp struct {
	status int
	header http.Header
	body   []byte
}

func (r resp) json(tb testing.TB, v any) {
	tb.Helper()
	if err := json.Unmarshal(r.body, v); err != nil {
		tb.Fatalf("decode %s: %v", r.body, err)
	}
}

func (r resp) errCode(tb testing.TB) string {
	tb.Helper()
	var e struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	r.json(tb, &e)
	return e.Error.Code
}

func (h *harness) do(method, path, token string, body any, headers ...string) resp {
	h.t.Helper()
	var rdr io.Reader
	if body != nil {
		switch b := body.(type) {
		case string:
			rdr = strings.NewReader(b)
		default:
			buf, err := json.Marshal(b)
			if err != nil {
				h.t.Fatal(err)
			}
			rdr = bytes.NewReader(buf)
		}
	}
	req, err := http.NewRequest(method, h.srv.URL+path, rdr)
	if err != nil {
		h.t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	res, err := h.srv.Client().Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		h.t.Fatal(err)
	}
	return resp{status: res.StatusCode, header: res.Header, body: b}
}

func expectStatus(tb testing.TB, r resp, want int) {
	tb.Helper()
	if r.status != want {
		tb.Fatalf("status %d, want %d; body: %s", r.status, want, r.body)
	}
}

type session struct {
	UserID       uuid.UUID
	AccessToken  string
	RefreshToken string
}

func (h *harness) register(username string) session {
	h.t.Helper()
	r := h.do("POST", "/api/v1/auth/register", "", map[string]string{
		"email": username + "@example.com", "username": username, "password": "correct horse battery staple",
	})
	expectStatus(h.t, r, http.StatusCreated)
	var out struct {
		User struct {
			ID uuid.UUID `json:"id"`
		} `json:"user"`
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	r.json(h.t, &out)
	return session{UserID: out.User.ID, AccessToken: out.AccessToken, RefreshToken: out.RefreshToken}
}

// admin registers a user and promotes it directly in the database (the API
// intentionally offers no self-promotion), then logs in again so the new
// role is in the token.
func (h *harness) admin() session {
	h.t.Helper()
	s := h.register("admin")
	role := domain.RoleAdmin
	if _, err := h.app.Users.UpdateRoleStatus(context.Background(), s.UserID, &role, nil); err != nil {
		h.t.Fatal(err)
	}
	r := h.do("POST", "/api/v1/auth/login", "", map[string]string{"email": "admin@example.com", "password": "correct horse battery staple"})
	expectStatus(h.t, r, http.StatusOK)
	var out struct {
		AccessToken string `json:"access_token"`
	}
	r.json(h.t, &out)
	s.AccessToken = out.AccessToken
	return s
}

// login starts a fresh session (e.g. after a fake clock jump expired tokens).
func (h *harness) login(s session, username string) session {
	h.t.Helper()
	r := h.do("POST", "/api/v1/auth/login", "", map[string]string{"email": username + "@example.com", "password": "correct horse battery staple"})
	expectStatus(h.t, r, http.StatusOK)
	var out struct {
		AccessToken string `json:"access_token"`
	}
	r.json(h.t, &out)
	s.AccessToken = out.AccessToken
	return s
}

func (h *harness) createGame(admin session, slug, strategy string, maxScore int64, weight int) uuid.UUID {
	h.t.Helper()
	r := h.do("POST", "/api/v1/games", admin.AccessToken, map[string]any{
		"slug": slug, "name": strings.ToUpper(slug), "scoring_strategy": strategy, "max_score": maxScore, "global_weight": weight,
	})
	expectStatus(h.t, r, http.StatusCreated)
	var g struct {
		ID uuid.UUID `json:"id"`
	}
	r.json(h.t, &g)
	return g.ID
}

func (h *harness) submit(s session, gameID uuid.UUID, score int64, key string) resp {
	h.t.Helper()
	if key == "" {
		key = uuid.NewString()
	}
	return h.do("POST", fmt.Sprintf("/api/v1/games/%s/scores", gameID), s.AccessToken,
		map[string]any{"score": score}, "Idempotency-Key", key)
}

type pageOut struct {
	Source  string `json:"source"`
	Total   int64  `json:"total"`
	Entries []struct {
		Rank     int64     `json:"rank"`
		UserID   uuid.UUID `json:"user_id"`
		Username string    `json:"username"`
		Score    int64     `json:"score"`
	} `json:"entries"`
}

func (h *harness) board(path string) pageOut {
	h.t.Helper()
	r := h.do("GET", path, "", nil)
	expectStatus(h.t, r, http.StatusOK)
	var p pageOut
	r.json(h.t, &p)
	return p
}

// drainOutbox runs the relay until no due events remain.
func (h *harness) drainOutbox() {
	h.t.Helper()
	for range 100 {
		n, err := h.app.Relay.ProcessBatch(context.Background())
		if err != nil {
			h.t.Fatal(err)
		}
		if n == 0 {
			return
		}
	}
	h.t.Fatal("outbox did not drain")
}

// assertNoDrift checks Redis against PostgreSQL for every live board.
func (h *harness) assertNoDrift() {
	h.t.Helper()
	ctx := context.Background()
	boards, err := h.app.Rebuilder.LiveBoards(ctx, domain.RebuildAll, uuid.Nil)
	if err != nil {
		h.t.Fatal(err)
	}
	for _, b := range boards {
		reason, err := h.app.Reconciler.Drift(ctx, b)
		if err != nil {
			h.t.Fatal(err)
		}
		if reason != "" {
			h.t.Fatalf("board %s drifted: %s", b, reason)
		}
	}
}
