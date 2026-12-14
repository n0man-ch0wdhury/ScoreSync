package middleware

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
	"github.com/n0man-ch0wdhury/scoresync/internal/observability"
)

func plainErr(w http.ResponseWriter, _ *http.Request, status int, code, _ string) {
	w.WriteHeader(status)
	_, _ = w.Write([]byte(code))
}

func TestClientIPIgnoresSpoofedForwardedFor(t *testing.T) {
	trusted := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	var got netip.Addr
	h := ClientIP(trusted)(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { got = IPFrom(r.Context()) }))

	cases := []struct {
		name, remote, xff, want string
	}{
		{"direct client cannot spoof", "203.0.113.9:5000", "1.2.3.4", "203.0.113.9"},
		{"trusted proxy forwards client", "10.0.0.2:80", "198.51.100.7", "198.51.100.7"},
		{"left-most value is attacker controlled", "10.0.0.2:80", "1.2.3.4, 198.51.100.7", "198.51.100.7"},
		{"chain of trusted proxies", "10.0.0.2:80", "198.51.100.7, 10.0.0.3", "198.51.100.7"},
		{"garbage header ignored", "10.0.0.2:80", "not-an-ip", "10.0.0.2"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest("GET", "/", nil)
			r.RemoteAddr = tc.remote
			r.Header.Set("X-Forwarded-For", tc.xff)
			h.ServeHTTP(httptest.NewRecorder(), r)
			if got.String() != tc.want {
				t.Fatalf("got %s want %s", got, tc.want)
			}
		})
	}
}

func TestRequestIDSanitisesInboundValues(t *testing.T) {
	var seen string
	h := RequestContext(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { seen = RequestID(r.Context()) }))
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("X-Request-ID", "abc\nINJECTED log line")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if seen == "abc\nINJECTED log line" || len(seen) != 24 || w.Header().Get("X-Request-ID") != seen {
		t.Fatalf("unsafe request id accepted: %q", seen)
	}
	r.Header.Set("X-Request-ID", "client-trace-123")
	h.ServeHTTP(httptest.NewRecorder(), r)
	if seen != "client-trace-123" {
		t.Fatalf("valid inbound id should be kept, got %q", seen)
	}
}

func TestCORS(t *testing.T) {
	h := CORS([]string{"https://app.example.com"})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) }))

	pre := httptest.NewRequest("OPTIONS", "/", nil)
	pre.Header.Set("Origin", "https://app.example.com")
	pre.Header.Set("Access-Control-Request-Method", "POST")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, pre)
	if w.Code != http.StatusNoContent || w.Header().Get("Access-Control-Allow-Origin") != "https://app.example.com" {
		t.Fatalf("allowed preflight: %d %v", w.Code, w.Header())
	}
	if w.Header().Get("Access-Control-Allow-Credentials") != "" {
		t.Fatal("credentials must not be allowed")
	}

	pre.Header.Set("Origin", "https://evil.example.com")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, pre)
	if w.Code != http.StatusForbidden || w.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("disallowed preflight: %d %v", w.Code, w.Header())
	}
}

func TestLoadShedRejectsBeyondCapacity(t *testing.T) {
	m := observability.NewMetrics()
	release := make(chan struct{})
	entered := make(chan struct{}, 4)
	h := LoadShed(2, m, plainErr)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		entered <- struct{}{}
		<-release
		w.WriteHeader(200)
	}))
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() { h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil)) })
	}
	<-entered
	<-entered

	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	if w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") == "" {
		t.Fatalf("third concurrent request should be shed, got %d", w.Code)
	}

	close(release)
	wg.Wait()
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	if w.Code != 200 {
		t.Fatalf("capacity should be released after requests finish, got %d", w.Code)
	}
}

type fakeAuth struct{ p *application.Principal }

func (f fakeAuth) Authenticate(_ context.Context, tok string) (*application.Principal, error) {
	if tok == "good" {
		return f.p, nil
	}
	return nil, domain.ErrUnauthorized("bad token")
}

func TestAuthenticationAndRBAC(t *testing.T) {
	user := &application.Principal{UserID: uuid.New(), Role: domain.RoleUser}
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	chain := func(h http.Handler) http.Handler { return Authenticate(fakeAuth{user}, plainErr)(h) }

	run := func(h http.Handler, auth string) int {
		r := httptest.NewRequest("GET", "/", nil)
		if auth != "" {
			r.Header.Set("Authorization", auth)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r.WithContext(observability.WithRequestInfo(r.Context(), &observability.RequestInfo{})))
		return w.Code
	}

	if c := run(chain(ok), ""); c != 200 {
		t.Fatalf("anonymous request to public route: %d", c)
	}
	if c := run(chain(ok), "Bearer bad"); c != 401 {
		t.Fatalf("invalid token must be rejected, not downgraded to anonymous: %d", c)
	}
	if c := run(chain(ok), "Basic Zm9vOmJhcg=="); c != 401 {
		t.Fatalf("non-bearer scheme: %d", c)
	}
	if c := run(chain(RequireAuth(plainErr)(ok)), ""); c != 401 {
		t.Fatalf("RequireAuth anonymous: %d", c)
	}
	if c := run(chain(RequireRole(domain.RoleAdmin, plainErr)(ok)), "Bearer good"); c != 403 {
		t.Fatalf("USER on admin route: %d", c)
	}
	user.Role = domain.RoleAdmin
	if c := run(chain(RequireRole(domain.RoleAdmin, plainErr)(ok)), "Bearer good"); c != 200 {
		t.Fatalf("ADMIN on admin route: %d", c)
	}
}

type stubLimiter struct {
	d   Decision
	err error
}

func (s stubLimiter) Allow(context.Context, Policy, string) (Decision, error) { return s.d, s.err }

func TestRateLimitDecisionsAndFailOpen(t *testing.T) {
	m := observability.NewMetrics()
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	p := Policy{Name: "test", Rate: 1, Period: time.Second, Burst: 1}
	key := func(*http.Request) string { return "k" }

	deny := RateLimit(stubLimiter{d: Decision{Allowed: false, RetryAfter: 1500 * time.Millisecond, Limit: 1}}, p, key, observability.DiscardLogger(), m, plainErr)(ok)
	w := httptest.NewRecorder()
	deny.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	if w.Code != 429 || w.Header().Get("Retry-After") != "2" {
		t.Fatalf("deny: %d retry=%q", w.Code, w.Header().Get("Retry-After"))
	}

	down := RateLimit(stubLimiter{err: errors.New("redis down")}, p, key, observability.DiscardLogger(), m, plainErr)(ok)
	w = httptest.NewRecorder()
	down.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	if w.Code != 200 {
		t.Fatalf("limiter outage must fail open, got %d", w.Code)
	}
}

func TestBodyLimitRejectsDeclaredOversize(t *testing.T) {
	h := BodyLimit(10, plainErr)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) }))
	r := httptest.NewRequest("POST", "/", nil)
	r.ContentLength = 11
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("got %d", w.Code)
	}
}
