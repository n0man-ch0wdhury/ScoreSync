package middleware

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
	"github.com/n0man-ch0wdhury/scoresync/internal/observability"
)

// Authenticator verifies bearer tokens (implemented by AuthService).
type Authenticator interface {
	Authenticate(ctx context.Context, token string) (*application.Principal, error)
}

type principalKey struct{}

// PrincipalFrom returns the authenticated caller, or nil.
func PrincipalFrom(ctx context.Context) *application.Principal {
	p, _ := ctx.Value(principalKey{}).(*application.Principal)
	return p
}

// WithPrincipal stores p in ctx (used by tests and the auth middleware).
func WithPrincipal(ctx context.Context, p *application.Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

func bearer(r *http.Request) (string, bool) {
	h := r.Header.Get("Authorization")
	if h == "" {
		return "", false
	}
	scheme, tok, ok := strings.Cut(h, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || tok == "" {
		return "", true
	}
	return strings.TrimSpace(tok), true
}

// Authenticate verifies a bearer token when one is present. A missing
// header leaves the request anonymous; a present but invalid token is
// rejected (never silently downgraded to anonymous).
func Authenticate(auth Authenticator, writeErr ErrorWriter) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			tok, present := bearer(r)
			if !present {
				next.ServeHTTP(w, r)
				return
			}
			p, err := auth.Authenticate(r.Context(), tok)
			if err != nil {
				w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
				msg := "invalid or expired access token"
				var de *domain.Error
				if errors.As(err, &de) {
					msg = de.Message
				}
				writeErr(w, r, http.StatusUnauthorized, string(domain.CodeUnauthorized), msg)
				return
			}
			if info := observability.RequestInfoFrom(r.Context()); info != nil {
				info.SetUserID(p.UserID.String())
			}
			next.ServeHTTP(w, r.WithContext(WithPrincipal(r.Context(), p)))
		})
	}
}

// RequireAuth rejects anonymous requests.
func RequireAuth(writeErr ErrorWriter) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if PrincipalFrom(r.Context()) == nil {
				w.Header().Set("WWW-Authenticate", "Bearer")
				writeErr(w, r, http.StatusUnauthorized, string(domain.CodeUnauthorized), "authentication required")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// RequireRole enforces RBAC at the routing layer (services re-check).
func RequireRole(role domain.Role, writeErr ErrorWriter) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p := PrincipalFrom(r.Context())
			if p == nil {
				w.Header().Set("WWW-Authenticate", "Bearer")
				writeErr(w, r, http.StatusUnauthorized, string(domain.CodeUnauthorized), "authentication required")
				return
			}
			if p.Role != role {
				writeErr(w, r, http.StatusForbidden, string(domain.CodeForbidden), "insufficient role")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// --- Rate limiting -------------------------------------------------------------

// Policy and Decision mirror the limiter's types so this package does not
// depend on infrastructure.
type Policy struct {
	Name   string
	Rate   float64
	Period time.Duration
	Burst  int
}

type Decision struct {
	Allowed    bool
	Remaining  int64
	RetryAfter time.Duration
	Limit      int
}

type Limiter interface {
	Allow(ctx context.Context, p Policy, identity string) (Decision, error)
}

// KeyFunc derives the limited identity; "" skips limiting.
type KeyFunc func(r *http.Request) string

// ByIP limits per client address.
func ByIP(r *http.Request) string { return "ip:" + IPFrom(r.Context()).String() }

// ByUser limits per authenticated user, falling back to IP.
func ByUser(r *http.Request) string {
	if p := PrincipalFrom(r.Context()); p != nil {
		return "user:" + p.UserID.String()
	}
	return ByIP(r)
}

// RateLimit applies a distributed GCRA policy. It fails open (with a
// metric and a log line) if the limiter's backend is unavailable.
func RateLimit(l Limiter, p Policy, key KeyFunc, log *slog.Logger, m *observability.Metrics, writeErr ErrorWriter) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if l == nil || p.Rate <= 0 {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id := key(r)
			if id == "" {
				next.ServeHTTP(w, r)
				return
			}
			d, err := l.Allow(r.Context(), p, id)
			if err != nil {
				m.FailOpen.WithLabelValues("rate_limit_" + p.Name).Inc()
				log.WarnContext(r.Context(), "rate limiter unavailable, failing open", "policy", p.Name, "error", err)
				next.ServeHTTP(w, r)
				return
			}
			w.Header().Set("RateLimit-Limit", strconv.Itoa(d.Limit))
			w.Header().Set("RateLimit-Remaining", strconv.FormatInt(d.Remaining, 10))
			if !d.Allowed {
				m.RateLimited.WithLabelValues(p.Name).Inc()
				secs := int64((d.RetryAfter + time.Second - 1) / time.Second)
				w.Header().Set("Retry-After", strconv.FormatInt(max(secs, 1), 10))
				writeErr(w, r, http.StatusTooManyRequests, string(domain.CodeRateLimited), "rate limit exceeded")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
