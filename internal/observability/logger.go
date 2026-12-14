// Package observability provides structured logging, Prometheus metrics and
// OpenTelemetry tracing setup shared by the API and the worker.
package observability

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"sync"

	"go.opentelemetry.io/otel/trace"
)

// redactedKeys are attribute keys whose values must never reach logs.
// Matching is case-insensitive on the whole key or a suffix after '.'/'_'.
var redactedKeys = []string{
	"password", "new_password", "current_password", "password_hash",
	"token", "access_token", "refresh_token", "authorization", "cookie", "set-cookie",
	"secret", "jwt_secret", "api_key", "database_url", "redis_password", "idempotency_key",
}

const redacted = "[REDACTED]"

// IsSensitiveKey reports whether a log attribute key must be redacted.
func IsSensitiveKey(key string) bool {
	k := strings.ToLower(key)
	for _, s := range redactedKeys {
		if k == s || strings.HasSuffix(k, "."+s) || strings.HasSuffix(k, "_"+s) {
			return true
		}
	}
	return false
}

// NewLogger builds the process logger. format is "json" or "text".
func NewLogger(w io.Writer, level, format string) *slog.Logger {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		lvl = slog.LevelInfo
	}
	opts := &slog.HandlerOptions{
		Level: lvl,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if IsSensitiveKey(a.Key) {
				return slog.String(a.Key, redacted)
			}
			return a
		},
	}
	var h slog.Handler
	if format == "text" {
		h = slog.NewTextHandler(w, opts)
	} else {
		h = slog.NewJSONHandler(w, opts)
	}
	return slog.New(&contextHandler{Handler: h})
}

// RequestInfo is a per-request mutable holder. The request-logging middleware
// creates it; the auth middleware fills in the user once the token is verified,
// and every log line written with that context is enriched automatically.
type RequestInfo struct {
	RequestID string

	mu     sync.Mutex
	userID string
}

// SetUserID records the authenticated user.
func (r *RequestInfo) SetUserID(id string) {
	r.mu.Lock()
	r.userID = id
	r.mu.Unlock()
}

// UserID returns the authenticated user, if any.
func (r *RequestInfo) UserID() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.userID
}

type requestInfoKey struct{}

// WithRequestInfo attaches info to ctx.
func WithRequestInfo(ctx context.Context, info *RequestInfo) context.Context {
	return context.WithValue(ctx, requestInfoKey{}, info)
}

// RequestInfoFrom returns the request info in ctx, or nil.
func RequestInfoFrom(ctx context.Context) *RequestInfo {
	info, _ := ctx.Value(requestInfoKey{}).(*RequestInfo)
	return info
}

// contextHandler enriches records with request and trace identifiers.
type contextHandler struct {
	slog.Handler
}

func (h *contextHandler) Handle(ctx context.Context, r slog.Record) error {
	if info := RequestInfoFrom(ctx); info != nil {
		if info.RequestID != "" {
			r.AddAttrs(slog.String("request_id", info.RequestID))
		}
		if uid := info.UserID(); uid != "" {
			r.AddAttrs(slog.String("user_id", uid))
		}
	}
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		r.AddAttrs(slog.String("trace_id", sc.TraceID().String()))
	}
	return h.Handler.Handle(ctx, r)
}

func (h *contextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &contextHandler{Handler: h.Handler.WithAttrs(attrs)}
}

func (h *contextHandler) WithGroup(name string) slog.Handler {
	return &contextHandler{Handler: h.Handler.WithGroup(name)}
}

// DiscardLogger is a logger for tests that should stay quiet.
func DiscardLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }
