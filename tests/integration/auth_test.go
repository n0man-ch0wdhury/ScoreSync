package integration

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/n0man-ch0wdhury/scoresync/internal/infrastructure/postgres"
	"github.com/n0man-ch0wdhury/scoresync/internal/observability"
	"github.com/n0man-ch0wdhury/scoresync/migrations"
)

func TestMigrationsRoundTrip(t *testing.T) {
	ctx := context.Background()
	pool, err := postgres.NewPool(ctx, postgres.PoolConfig{URL: env.pgURL, MaxConns: 2}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	migs, err := postgres.LoadMigrations(migrations.FS)
	if err != nil {
		t.Fatal(err)
	}
	m := postgres.NewMigrator(pool, migs, observability.DiscardLogger())

	down, err := m.Down(ctx, len(migs))
	if err != nil || len(down) != len(migs) {
		t.Fatalf("down: %v %v", down, err)
	}
	var n int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM information_schema.tables WHERE table_name = 'users'").Scan(&n); err != nil || n != 0 {
		t.Fatalf("users table should be gone: n=%d err=%v", n, err)
	}
	up, err := m.Up(ctx)
	if err != nil || len(up) != len(migs) {
		t.Fatalf("up: %v %v", up, err)
	}
	again, err := m.Up(ctx)
	if err != nil || len(again) != 0 {
		t.Fatalf("second up must be a no-op: %v %v", again, err)
	}
}

func TestAuthLifecycle(t *testing.T) {
	h := newHarness(t, nil)
	s := h.register("alice")

	// Duplicate email/username are rejected with field-level conflicts.
	r := h.do("POST", "/api/v1/auth/register", "", map[string]string{
		"email": "ALICE@example.com", "username": "someone", "password": "correct horse battery staple"})
	expectStatus(t, r, http.StatusConflict)

	r = h.do("GET", "/api/v1/users/me", s.AccessToken, nil)
	expectStatus(t, r, http.StatusOK)
	if strings.Contains(string(r.body), "password") {
		t.Fatalf("user payload leaks password data: %s", r.body)
	}

	// Wrong password.
	r = h.do("POST", "/api/v1/auth/login", "", map[string]string{"email": "alice@example.com", "password": "wrong password here"})
	expectStatus(t, r, http.StatusUnauthorized)
	if r.errCode(t) != "invalid_credentials" {
		t.Fatalf("code %s", r.errCode(t))
	}

	// Refresh rotation: old token becomes unusable, new one works.
	r = h.do("POST", "/api/v1/auth/refresh", "", map[string]string{"refresh_token": s.RefreshToken})
	expectStatus(t, r, http.StatusOK)
	var rotated struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	r.json(t, &rotated)
	if rotated.RefreshToken == s.RefreshToken {
		t.Fatal("refresh token was not rotated")
	}

	// Reusing the old (rotated) token is treated as theft: the whole family
	// is revoked, including the legitimately rotated token and access token.
	r = h.do("POST", "/api/v1/auth/refresh", "", map[string]string{"refresh_token": s.RefreshToken})
	expectStatus(t, r, http.StatusUnauthorized)
	r = h.do("POST", "/api/v1/auth/refresh", "", map[string]string{"refresh_token": rotated.RefreshToken})
	expectStatus(t, r, http.StatusUnauthorized)
	r = h.do("GET", "/api/v1/users/me", rotated.AccessToken, nil)
	expectStatus(t, r, http.StatusUnauthorized)

	// Fresh login, then logout revokes the access token immediately.
	r = h.do("POST", "/api/v1/auth/login", "", map[string]string{"email": "alice@example.com", "password": "correct horse battery staple"})
	expectStatus(t, r, http.StatusOK)
	var fresh struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	r.json(t, &fresh)
	expectStatus(t, h.do("POST", "/api/v1/auth/logout", fresh.AccessToken, nil), http.StatusNoContent)
	expectStatus(t, h.do("GET", "/api/v1/users/me", fresh.AccessToken, nil), http.StatusUnauthorized)
	expectStatus(t, h.do("POST", "/api/v1/auth/refresh", "", map[string]string{"refresh_token": fresh.RefreshToken}), http.StatusUnauthorized)
}

func TestPasswordChangeRevokesOtherSessions(t *testing.T) {
	h := newHarness(t, nil)
	first := h.register("bob")
	r := h.do("POST", "/api/v1/auth/login", "", map[string]string{"email": "bob@example.com", "password": "correct horse battery staple"})
	expectStatus(t, r, http.StatusOK)
	var second struct {
		AccessToken string `json:"access_token"`
	}
	r.json(t, &second)

	r = h.do("POST", "/api/v1/users/me/password", first.AccessToken, map[string]string{
		"current_password": "wrong", "new_password": "an entirely new passphrase"})
	expectStatus(t, r, http.StatusUnauthorized)

	r = h.do("POST", "/api/v1/users/me/password", first.AccessToken, map[string]string{
		"current_password": "correct horse battery staple", "new_password": "an entirely new passphrase"})
	expectStatus(t, r, http.StatusOK)
	var newSession struct {
		AccessToken string `json:"access_token"`
	}
	r.json(t, &newSession)

	expectStatus(t, h.do("GET", "/api/v1/users/me", second.AccessToken, nil), http.StatusUnauthorized)
	expectStatus(t, h.do("GET", "/api/v1/users/me", newSession.AccessToken, nil), http.StatusOK)
	r = h.do("POST", "/api/v1/auth/login", "", map[string]string{"email": "bob@example.com", "password": "an entirely new passphrase"})
	expectStatus(t, r, http.StatusOK)
}

func TestBruteForceLockout(t *testing.T) {
	h := newHarness(t, nil)
	h.register("carol")
	for i := range h.cfg.Auth.LoginMaxFailures {
		r := h.do("POST", "/api/v1/auth/login", "", map[string]string{"email": "carol@example.com", "password": "not the password!"})
		expectStatus(t, r, http.StatusUnauthorized)
		_ = i
	}
	// Even the correct password is refused while locked.
	r := h.do("POST", "/api/v1/auth/login", "", map[string]string{"email": "carol@example.com", "password": "correct horse battery staple"})
	expectStatus(t, r, http.StatusTooManyRequests)
	if r.header.Get("Retry-After") == "" {
		t.Fatal("missing Retry-After")
	}
}

func TestRBACAndOwnership(t *testing.T) {
	h := newHarness(t, nil)
	admin := h.admin()
	user := h.register("dave")
	other := h.register("erin")

	game := map[string]any{"slug": "rbac-game", "name": "RBAC", "max_score": 100}
	expectStatus(t, h.do("POST", "/api/v1/games", "", game), http.StatusUnauthorized)
	expectStatus(t, h.do("POST", "/api/v1/games", user.AccessToken, game), http.StatusForbidden)
	gameID := h.createGame(admin, "rbac-game", "best", 100, 100)

	expectStatus(t, h.do("GET", "/api/v1/admin/users", user.AccessToken, nil), http.StatusForbidden)
	expectStatus(t, h.do("GET", "/api/v1/reports/top-players?period=daily", user.AccessToken, nil), http.StatusForbidden)
	expectStatus(t, h.do("GET", "/api/v1/admin/users", admin.AccessToken, nil), http.StatusOK)

	// A user cannot read another user's history; an admin can.
	expectStatus(t, h.submit(other, gameID, 10, ""), http.StatusCreated)
	path := "/api/v1/games/" + gameID.String() + "/scores/history?user_id=" + other.UserID.String()
	expectStatus(t, h.do("GET", path, user.AccessToken, nil), http.StatusForbidden)
	expectStatus(t, h.do("GET", path, admin.AccessToken, nil), http.StatusOK)

	// Mass assignment: role/status are not accepted by self-service updates.
	r := h.do("PATCH", "/api/v1/users/me", user.AccessToken, map[string]any{"role": "ADMIN"})
	expectStatus(t, r, http.StatusBadRequest)

	// Admins cannot lock themselves out.
	r = h.do("PATCH", "/api/v1/admin/users/"+admin.UserID.String(), admin.AccessToken, map[string]any{"role": "USER"})
	expectStatus(t, r, http.StatusForbidden)

	// A forged token is rejected rather than treated as anonymous.
	expectStatus(t, h.do("GET", "/api/v1/games", "not.a.jwt", nil), http.StatusUnauthorized)
}

func TestRequestHardening(t *testing.T) {
	h := newHarness(t, nil)
	admin := h.admin()
	user := h.register("frank")
	gameID := h.createGame(admin, "hardening", "best", 1000, 100)
	scorePath := "/api/v1/games/" + gameID.String() + "/scores"

	cases := []struct {
		name   string
		body   any
		hdrs   []string
		status int
		code   string
	}{
		{"malformed json", `{"score":`, []string{"Idempotency-Key", "k1"}, 400, "invalid_request"},
		{"unknown field (user_id spoofing)", `{"score":5,"user_id":"x"}`, []string{"Idempotency-Key", "k2"}, 400, "invalid_request"},
		{"fractional score", `{"score":12.5}`, []string{"Idempotency-Key", "k3"}, 422, "validation_failed"},
		{"negative score", `{"score":-1}`, []string{"Idempotency-Key", "k4"}, 422, "validation_failed"},
		{"above max", `{"score":1001}`, []string{"Idempotency-Key", "k5"}, 422, "validation_failed"},
		{"missing idempotency key", `{"score":5}`, nil, 422, "validation_failed"},
		{"trailing data", `{"score":5}{"score":6}`, []string{"Idempotency-Key", "k6"}, 400, "invalid_request"},
		{"oversized body", `{"score":5,"pad":"` + strings.Repeat("x", 70<<10) + `"}`, []string{"Idempotency-Key", "k7"}, 413, "payload_too_large"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := h.do("POST", scorePath, user.AccessToken, tc.body, tc.hdrs...)
			expectStatus(t, r, tc.status)
			if got := r.errCode(t); got != tc.code {
				t.Fatalf("code %q want %q", got, tc.code)
			}
		})
	}

	// Wrong content type.
	r := h.do("POST", scorePath, user.AccessToken, nil, "Content-Type", "text/plain", "Idempotency-Key", "k8")
	expectStatus(t, r, http.StatusUnsupportedMediaType)

	// Security headers and request id on every response.
	r = h.do("GET", "/health", "", nil)
	for _, hdr := range []string{"X-Content-Type-Options", "X-Frame-Options", "Content-Security-Policy", "X-Request-ID"} {
		if r.header.Get(hdr) == "" {
			t.Errorf("missing %s", hdr)
		}
	}
	// Errors carry the request id for support correlation.
	r = h.do("GET", "/api/v1/games/not-a-uuid", "", nil)
	expectStatus(t, r, http.StatusUnprocessableEntity)
	if !strings.Contains(string(r.body), r.header.Get("X-Request-ID")) {
		t.Fatal("error body should include request_id")
	}
}

func TestRateLimiting(t *testing.T) {
	h := newHarness(t, nil, withRateLimit(true))
	limited := 0
	for range h.cfg.RateLimit.AuthBurst + 3 {
		r := h.do("POST", "/api/v1/auth/login", "", map[string]string{"email": "nobody@example.com", "password": "whatever password"})
		if r.status == http.StatusTooManyRequests {
			limited++
			if r.header.Get("Retry-After") == "" {
				t.Fatal("429 without Retry-After")
			}
		}
	}
	if limited == 0 {
		t.Fatal("auth rate limit never triggered")
	}
}
