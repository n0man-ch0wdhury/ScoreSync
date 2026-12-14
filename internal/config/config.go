// Package config loads and validates runtime configuration from the
// environment. Secrets can also be read from files (VAR_FILE) so they work
// with Docker/Kubernetes secrets without ever appearing in the environment.
package config

import (
	"errors"
	"fmt"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config is the complete, validated runtime configuration.
type Config struct {
	Env         string // development | production | test
	ServiceName string

	HTTP        HTTPConfig
	Database    DatabaseConfig
	Redis       RedisConfig
	Auth        AuthConfig
	RateLimit   RateLimitConfig
	Leaderboard LeaderboardConfig
	Outbox      OutboxConfig
	Worker      WorkerConfig
	SSE         SSEConfig
	Log         LogConfig
	Tracing     TracingConfig
}

type HTTPConfig struct {
	Addr              string
	MetricsAddr       string // separate listener for /metrics; empty = serve on main router
	ReadHeaderTimeout time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
	ShutdownTimeout   time.Duration
	RequestTimeout    time.Duration
	MaxBodyBytes      int64
	MaxInFlight       int
	TrustedProxies    []netip.Prefix
	CORSOrigins       []string
	DocsEnabled       bool
}

type DatabaseConfig struct {
	URL              string
	MaxConns         int32
	MinConns         int32
	MaxConnLifetime  time.Duration
	MaxConnIdleTime  time.Duration
	StatementTimeout time.Duration
}

type RedisConfig struct {
	Addr         string
	Username     string
	Password     string
	DB           int
	TLS          bool
	PoolSize     int
	MinIdleConns int
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
}

type AuthConfig struct {
	JWTSecret        []byte
	Issuer           string
	Audience         string
	AccessTTL        time.Duration
	RefreshTTL       time.Duration
	ArgonMemoryKiB   uint32
	ArgonIterations  uint32
	ArgonParallelism uint8
	HashConcurrency  int
	LoginMaxFailures int
	LoginWindow      time.Duration
	LoginLockout     time.Duration
}

type RateLimitConfig struct {
	Enabled       bool
	IPPerSecond   float64
	IPBurst       int
	AuthPerMinute float64
	AuthBurst     int
	ScorePerMin   float64
	ScoreBurst    int
}

type LeaderboardConfig struct {
	Timezone      *time.Location
	MaxPageSize   int
	MaxRadius     int
	SyncApply     bool // fast-path Redis apply right after commit
	ArchiveTopN   int
	ArchiveGrace  time.Duration
	RetentionDay  time.Duration
	RetentionWeek time.Duration
	RetentionMon  time.Duration
	RetentionComp time.Duration
}

type OutboxConfig struct {
	BatchSize          int
	PollInterval       time.Duration
	LeaseDuration      time.Duration
	MaxAttempts        int
	BaseBackoff        time.Duration
	MaxBackoff         time.Duration
	ProcessedRetention time.Duration
}

type WorkerConfig struct {
	MetricsAddr       string
	ArchiveInterval   time.Duration
	ReconcileInterval time.Duration
	ReconcileTopK     int
	ReconcileSettle   time.Duration
	CleanupInterval   time.Duration
	BacklogInterval   time.Duration
}

type SSEConfig struct {
	MaxClients       int
	CoalesceInterval time.Duration
	TopN             int
	Heartbeat        time.Duration
}

type LogConfig struct {
	Level  string
	Format string // json | text
}

type TracingConfig struct {
	OTLPEndpoint string // e.g. http://jaeger:4318 ; empty disables tracing
	SampleRatio  float64
}

// IsProduction reports whether strict production checks apply.
func (c *Config) IsProduction() bool { return c.Env == "production" }

// Load reads the environment. requireAuth enforces the JWT secret; commands
// such as `migrate` do not need it.
func Load(requireAuth bool) (*Config, error) {
	r := &reader{}
	c := &Config{
		Env:         r.str("APP_ENV", "development"),
		ServiceName: r.str("SERVICE_NAME", "scoresync"),
	}

	c.HTTP = HTTPConfig{
		Addr:              r.str("HTTP_ADDR", ":8080"),
		MetricsAddr:       r.str("METRICS_ADDR", ":9090"),
		ReadHeaderTimeout: r.dur("HTTP_READ_HEADER_TIMEOUT", 5*time.Second),
		ReadTimeout:       r.dur("HTTP_READ_TIMEOUT", 15*time.Second),
		WriteTimeout:      r.dur("HTTP_WRITE_TIMEOUT", 30*time.Second),
		IdleTimeout:       r.dur("HTTP_IDLE_TIMEOUT", 120*time.Second),
		ShutdownTimeout:   r.dur("SHUTDOWN_TIMEOUT", 25*time.Second),
		RequestTimeout:    r.dur("HTTP_REQUEST_TIMEOUT", 10*time.Second),
		MaxBodyBytes:      r.int64("HTTP_MAX_BODY_BYTES", 64<<10),
		MaxInFlight:       r.int("HTTP_MAX_IN_FLIGHT", 2000),
		TrustedProxies:    r.prefixes("TRUSTED_PROXIES"),
		CORSOrigins:       r.list("CORS_ALLOWED_ORIGINS"),
		DocsEnabled:       r.bool("DOCS_ENABLED", true),
	}

	c.Database = DatabaseConfig{
		URL:              r.secret("DATABASE_URL"),
		MaxConns:         int32(r.int("DB_MAX_CONNS", 25)),
		MinConns:         int32(r.int("DB_MIN_CONNS", 2)),
		MaxConnLifetime:  r.dur("DB_MAX_CONN_LIFETIME", 30*time.Minute),
		MaxConnIdleTime:  r.dur("DB_MAX_CONN_IDLE_TIME", 5*time.Minute),
		StatementTimeout: r.dur("DB_STATEMENT_TIMEOUT", 10*time.Second),
	}

	c.Redis = RedisConfig{
		Addr:         r.str("REDIS_ADDR", "localhost:6379"),
		Username:     r.str("REDIS_USERNAME", ""),
		Password:     r.secret("REDIS_PASSWORD"),
		DB:           r.int("REDIS_DB", 0),
		TLS:          r.bool("REDIS_TLS", false),
		PoolSize:     r.int("REDIS_POOL_SIZE", 100),
		MinIdleConns: r.int("REDIS_MIN_IDLE_CONNS", 10),
		DialTimeout:  r.dur("REDIS_DIAL_TIMEOUT", 2*time.Second),
		ReadTimeout:  r.dur("REDIS_READ_TIMEOUT", time.Second),
		WriteTimeout: r.dur("REDIS_WRITE_TIMEOUT", time.Second),
	}

	c.Auth = AuthConfig{
		JWTSecret:        []byte(r.secret("JWT_SECRET")),
		Issuer:           r.str("JWT_ISSUER", "scoresync"),
		Audience:         r.str("JWT_AUDIENCE", "scoresync-api"),
		AccessTTL:        r.dur("JWT_ACCESS_TTL", 15*time.Minute),
		RefreshTTL:       r.dur("JWT_REFRESH_TTL", 30*24*time.Hour),
		ArgonMemoryKiB:   uint32(r.int("ARGON2_MEMORY_KIB", 19*1024)),
		ArgonIterations:  uint32(r.int("ARGON2_ITERATIONS", 2)),
		ArgonParallelism: uint8(r.int("ARGON2_PARALLELISM", 1)),
		HashConcurrency:  r.int("PASSWORD_HASH_CONCURRENCY", 8),
		LoginMaxFailures: r.int("LOGIN_MAX_FAILURES", 5),
		LoginWindow:      r.dur("LOGIN_FAILURE_WINDOW", 15*time.Minute),
		LoginLockout:     r.dur("LOGIN_LOCKOUT", 15*time.Minute),
	}

	c.RateLimit = RateLimitConfig{
		Enabled:       r.bool("RATE_LIMIT_ENABLED", true),
		IPPerSecond:   r.float("RATE_LIMIT_IP_PER_SECOND", 20),
		IPBurst:       r.int("RATE_LIMIT_IP_BURST", 40),
		AuthPerMinute: r.float("RATE_LIMIT_AUTH_PER_MINUTE", 10),
		AuthBurst:     r.int("RATE_LIMIT_AUTH_BURST", 5),
		ScorePerMin:   r.float("RATE_LIMIT_SCORE_PER_MINUTE", 60),
		ScoreBurst:    r.int("RATE_LIMIT_SCORE_BURST", 10),
	}

	c.Leaderboard = LeaderboardConfig{
		Timezone:      r.location("LEADERBOARD_TIMEZONE", "UTC"),
		MaxPageSize:   r.int("LEADERBOARD_MAX_PAGE_SIZE", 100),
		MaxRadius:     r.int("LEADERBOARD_MAX_RADIUS", 25),
		SyncApply:     r.bool("LEADERBOARD_SYNC_APPLY", true),
		ArchiveTopN:   r.int("ARCHIVE_TOP_N", 10000),
		ArchiveGrace:  r.dur("ARCHIVE_GRACE", 5*time.Minute),
		RetentionDay:  r.dur("RETENTION_DAILY", 7*24*time.Hour),
		RetentionWeek: r.dur("RETENTION_WEEKLY", 28*24*time.Hour),
		RetentionMon:  r.dur("RETENTION_MONTHLY", 90*24*time.Hour),
		RetentionComp: r.dur("RETENTION_COMPETITION", 30*24*time.Hour),
	}

	c.Outbox = OutboxConfig{
		BatchSize:          r.int("OUTBOX_BATCH_SIZE", 200),
		PollInterval:       r.dur("OUTBOX_POLL_INTERVAL", time.Second),
		LeaseDuration:      r.dur("OUTBOX_LEASE", 30*time.Second),
		MaxAttempts:        r.int("OUTBOX_MAX_ATTEMPTS", 10),
		BaseBackoff:        r.dur("OUTBOX_BASE_BACKOFF", time.Second),
		MaxBackoff:         r.dur("OUTBOX_MAX_BACKOFF", 5*time.Minute),
		ProcessedRetention: r.dur("OUTBOX_PROCESSED_RETENTION", 7*24*time.Hour),
	}

	c.Worker = WorkerConfig{
		MetricsAddr:       r.str("WORKER_METRICS_ADDR", ":9091"),
		ArchiveInterval:   r.dur("ARCHIVE_INTERVAL", time.Minute),
		ReconcileInterval: r.dur("RECONCILE_INTERVAL", 15*time.Minute),
		ReconcileTopK:     r.int("RECONCILE_TOP_K", 100),
		ReconcileSettle:   r.dur("RECONCILE_SETTLE", 5*time.Second),
		CleanupInterval:   r.dur("CLEANUP_INTERVAL", time.Hour),
		BacklogInterval:   r.dur("BACKLOG_METRICS_INTERVAL", 10*time.Second),
	}

	c.SSE = SSEConfig{
		MaxClients:       r.int("SSE_MAX_CLIENTS", 5000),
		CoalesceInterval: r.dur("SSE_COALESCE_INTERVAL", 500*time.Millisecond),
		TopN:             r.int("SSE_TOP_N", 10),
		Heartbeat:        r.dur("SSE_HEARTBEAT", 20*time.Second),
	}

	c.Log = LogConfig{
		Level:  r.str("LOG_LEVEL", "info"),
		Format: r.str("LOG_FORMAT", "json"),
	}

	c.Tracing = TracingConfig{
		OTLPEndpoint: r.str("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
		SampleRatio:  r.float("OTEL_TRACES_SAMPLE_RATIO", 0.1),
	}

	if err := errors.Join(append(r.errs, c.validate(requireAuth))...); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Config) validate(requireAuth bool) error {
	var errs []error
	check := func(ok bool, msg string) {
		if !ok {
			errs = append(errs, errors.New(msg))
		}
	}
	check(c.Env == "development" || c.Env == "production" || c.Env == "test", "APP_ENV must be development, production or test")
	check(c.Database.URL != "", "DATABASE_URL (or DATABASE_URL_FILE) is required")
	check(c.Database.MaxConns >= 1 && c.Database.MinConns >= 0 && c.Database.MinConns <= c.Database.MaxConns, "DB_MIN_CONNS/DB_MAX_CONNS invalid")
	check(c.Redis.Addr != "", "REDIS_ADDR is required")
	check(c.Redis.PoolSize >= 1, "REDIS_POOL_SIZE must be >= 1")
	check(c.HTTP.MaxBodyBytes >= 1024, "HTTP_MAX_BODY_BYTES must be >= 1024")
	check(c.HTTP.MaxInFlight >= 1, "HTTP_MAX_IN_FLIGHT must be >= 1")
	check(c.HTTP.ShutdownTimeout > 0, "SHUTDOWN_TIMEOUT must be > 0")
	check(c.Leaderboard.MaxPageSize >= 1 && c.Leaderboard.MaxPageSize <= 1000, "LEADERBOARD_MAX_PAGE_SIZE must be 1..1000")
	check(c.Leaderboard.MaxRadius >= 1 && c.Leaderboard.MaxRadius <= 100, "LEADERBOARD_MAX_RADIUS must be 1..100")
	check(c.Leaderboard.ArchiveTopN >= 1, "ARCHIVE_TOP_N must be >= 1")
	check(c.Outbox.BatchSize >= 1 && c.Outbox.BatchSize <= 5000, "OUTBOX_BATCH_SIZE must be 1..5000")
	check(c.Outbox.MaxAttempts >= 1, "OUTBOX_MAX_ATTEMPTS must be >= 1")
	check(c.Outbox.LeaseDuration >= time.Second, "OUTBOX_LEASE must be >= 1s")
	check(c.Outbox.PollInterval >= 10*time.Millisecond, "OUTBOX_POLL_INTERVAL must be >= 10ms")
	check(c.Auth.HashConcurrency >= 1, "PASSWORD_HASH_CONCURRENCY must be >= 1")
	check(c.Auth.ArgonMemoryKiB >= 8*1024 && c.Auth.ArgonIterations >= 1 && c.Auth.ArgonParallelism >= 1, "Argon2 parameters below safe minimum (memory >= 8 MiB)")
	check(c.Auth.AccessTTL >= time.Minute && c.Auth.AccessTTL <= time.Hour, "JWT_ACCESS_TTL must be between 1m and 1h")
	check(c.Auth.RefreshTTL > c.Auth.AccessTTL, "JWT_REFRESH_TTL must exceed JWT_ACCESS_TTL")
	check(c.Auth.LoginMaxFailures >= 1, "LOGIN_MAX_FAILURES must be >= 1")
	check(c.SSE.MaxClients >= 0 && c.SSE.TopN >= 1 && c.SSE.TopN <= 100, "SSE_MAX_CLIENTS/SSE_TOP_N invalid")
	check(c.Tracing.SampleRatio >= 0 && c.Tracing.SampleRatio <= 1, "OTEL_TRACES_SAMPLE_RATIO must be 0..1")
	if requireAuth {
		check(len(c.Auth.JWTSecret) >= 32, "JWT_SECRET (or JWT_SECRET_FILE) must be at least 32 bytes")
	}
	if c.IsProduction() {
		for _, o := range c.HTTP.CORSOrigins {
			check(o != "*", "CORS_ALLOWED_ORIGINS must not be '*' in production")
		}
		check(c.Log.Level != "debug", "LOG_LEVEL=debug is not allowed in production")
	}
	return errors.Join(errs...)
}

// reader collects parse errors instead of failing on the first one.
type reader struct{ errs []error }

func (r *reader) raw(key string) (string, bool) {
	v := strings.TrimSpace(os.Getenv(key))
	return v, v != ""
}

func (r *reader) str(key, def string) string {
	if v, ok := r.raw(key); ok {
		return v
	}
	return def
}

// secret reads KEY_FILE (preferred) or KEY. Values are never logged.
func (r *reader) secret(key string) string {
	if path, ok := r.raw(key + "_FILE"); ok {
		b, err := os.ReadFile(path) //nolint:gosec // G304: operator-supplied secret file path (VAR_FILE)
		if err != nil {
			r.errs = append(r.errs, fmt.Errorf("%s_FILE: %w", key, err))
			return ""
		}
		return strings.TrimRight(string(b), "\r\n")
	}
	return os.Getenv(key)
}

func (r *reader) int(key string, def int) int {
	v, ok := r.raw(key)
	if !ok {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		r.errs = append(r.errs, fmt.Errorf("%s: invalid integer %q", key, v))
		return def
	}
	return n
}

func (r *reader) int64(key string, def int64) int64 {
	v, ok := r.raw(key)
	if !ok {
		return def
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		r.errs = append(r.errs, fmt.Errorf("%s: invalid integer %q", key, v))
		return def
	}
	return n
}

func (r *reader) float(key string, def float64) float64 {
	v, ok := r.raw(key)
	if !ok {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		r.errs = append(r.errs, fmt.Errorf("%s: invalid number %q", key, v))
		return def
	}
	return f
}

func (r *reader) bool(key string, def bool) bool {
	v, ok := r.raw(key)
	if !ok {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		r.errs = append(r.errs, fmt.Errorf("%s: invalid boolean %q", key, v))
		return def
	}
	return b
}

func (r *reader) dur(key string, def time.Duration) time.Duration {
	v, ok := r.raw(key)
	if !ok {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		r.errs = append(r.errs, fmt.Errorf("%s: invalid duration %q", key, v))
		return def
	}
	return d
}

func (r *reader) list(key string) []string {
	v, ok := r.raw(key)
	if !ok {
		return nil
	}
	var out []string
	for _, p := range strings.Split(v, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func (r *reader) prefixes(key string) []netip.Prefix {
	items := r.list(key)
	out := make([]netip.Prefix, 0, len(items))
	for _, s := range items {
		p, err := netip.ParsePrefix(s)
		if err != nil {
			a, aerr := netip.ParseAddr(s)
			if aerr != nil {
				r.errs = append(r.errs, fmt.Errorf("%s: invalid CIDR or IP %q", key, s))
				continue
			}
			p = netip.PrefixFrom(a, a.BitLen())
		}
		out = append(out, p.Masked())
	}
	return out
}

func (r *reader) location(key, def string) *time.Location {
	name := r.str(key, def)
	loc, err := time.LoadLocation(name)
	if err != nil {
		r.errs = append(r.errs, fmt.Errorf("%s: unknown timezone %q", key, name))
		return time.UTC
	}
	return loc
}
