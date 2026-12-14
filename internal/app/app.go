// Package app is the composition root: it wires configuration,
// infrastructure adapters, services and delivery with explicit constructors.
// Both cmd/scoresync and the integration tests build the system through it,
// so tests exercise exactly the production wiring.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	goredis "github.com/redis/go-redis/v9"

	"github.com/n0man-ch0wdhury/scoresync/api"
	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/config"
	httpd "github.com/n0man-ch0wdhury/scoresync/internal/delivery/http"
	mw "github.com/n0man-ch0wdhury/scoresync/internal/delivery/http/middleware"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
	"github.com/n0man-ch0wdhury/scoresync/internal/infrastructure/postgres"
	rds "github.com/n0man-ch0wdhury/scoresync/internal/infrastructure/redis"
	"github.com/n0man-ch0wdhury/scoresync/internal/infrastructure/security"
	"github.com/n0man-ch0wdhury/scoresync/internal/observability"
	"github.com/n0man-ch0wdhury/scoresync/internal/worker"
)

// Options carries test seams.
type Options struct {
	Clock   application.Clock
	Version string
	// DrainDelay is how long /ready reports "draining" before the HTTP
	// server stops accepting connections (lets load balancers react).
	DrainDelay time.Duration
}

// App is the fully wired system.
type App struct {
	Cfg     *config.Config
	Log     *slog.Logger
	Metrics *observability.Metrics
	Clock   application.Clock

	Pool  *pgxpool.Pool
	DB    *postgres.DB
	Redis *goredis.Client

	Users   *postgres.UserRepo
	Tokens  *postgres.TokenRepo
	Games   *postgres.GameRepo
	Scores  *postgres.ScoreRepo
	Outbox  *postgres.OutboxRepo
	Boards  *postgres.BoardRepo
	Archive *postgres.ArchiveRepo
	Comps   *postgres.CompetitionRepo
	Locker  *postgres.Locker
	Store   *rds.LeaderboardStore
	Limiter *rds.RateLimiter

	Calendar  domain.Calendar
	Retention domain.Retention
	Services  httpd.Services

	Hub         *httpd.Hub
	Server      *httpd.Server
	Rebuilder   *worker.Rebuilder
	Relay       *worker.Relay
	Archiver    *worker.Archiver
	Reconciler  *worker.Reconciler
	Maintenance *worker.Maintenance

	opts      Options
	closeOnce sync.Once
}

// New connects to PostgreSQL and Redis and wires every component.
func New(ctx context.Context, cfg *config.Config, log *slog.Logger, opts Options) (*App, error) {
	if opts.Clock == nil {
		opts.Clock = application.SystemClock{}
	}
	if opts.Version == "" {
		opts.Version = "dev"
	}
	a := &App{Cfg: cfg, Log: log, Metrics: observability.NewMetrics(), Clock: opts.Clock, opts: opts}

	pool, err := postgres.NewPool(ctx, postgres.PoolConfig{
		URL: cfg.Database.URL, MaxConns: cfg.Database.MaxConns, MinConns: cfg.Database.MinConns,
		MaxConnLifetime: cfg.Database.MaxConnLifetime, MaxConnIdleTime: cfg.Database.MaxConnIdleTime,
		StatementTimeout: cfg.Database.StatementTimeout, ApplicationName: cfg.ServiceName,
	}, a.Metrics)
	if err != nil {
		return nil, err
	}
	a.Pool, a.DB = pool, postgres.NewDB(pool)

	rdb, err := rds.NewClient(ctx, rds.Options{
		Addr: cfg.Redis.Addr, Username: cfg.Redis.Username, Password: cfg.Redis.Password, DB: cfg.Redis.DB,
		TLS: cfg.Redis.TLS, PoolSize: cfg.Redis.PoolSize, MinIdleConns: cfg.Redis.MinIdleConns,
		DialTimeout: cfg.Redis.DialTimeout, ReadTimeout: cfg.Redis.ReadTimeout, WriteTimeout: cfg.Redis.WriteTimeout,
	}, a.Metrics)
	if err != nil {
		pool.Close()
		return nil, err
	}
	a.Redis = rdb
	a.Metrics.Registry.MustRegister(postgres.NewPoolCollector(pool), rds.NewPoolCollector(rdb))

	if err := a.wire(ctx); err != nil {
		a.Close()
		return nil, err
	}
	return a, nil
}

func (a *App) wire(ctx context.Context) error {
	cfg, log, m, clock := a.Cfg, a.Log, a.Metrics, a.Clock

	a.Users, a.Tokens = postgres.NewUserRepo(a.DB), postgres.NewTokenRepo(a.DB)
	a.Games, a.Scores = postgres.NewGameRepo(a.DB), postgres.NewScoreRepo(a.DB)
	a.Outbox, a.Boards = postgres.NewOutboxRepo(a.DB), postgres.NewBoardRepo(a.DB)
	a.Archive, a.Locker = postgres.NewArchiveRepo(a.DB), postgres.NewLocker(a.Pool, log)
	audit, reports := postgres.NewAuditRepo(a.DB), postgres.NewReportRepo(a.DB)
	a.Comps = postgres.NewCompetitionRepo(a.DB)

	a.Store = rds.NewLeaderboardStore(a.Redis)
	if err := a.Store.LoadScripts(ctx); err != nil {
		return err
	}
	a.Limiter = rds.NewRateLimiter(a.Redis)
	denylist := rds.NewDenylist(a.Redis)
	guard := rds.NewLoginGuard(a.Redis, cfg.Auth.LoginMaxFailures, cfg.Auth.LoginWindow, cfg.Auth.LoginLockout)

	a.Calendar = domain.NewCalendar(cfg.Leaderboard.Timezone)
	a.Retention = domain.Retention{
		domain.PeriodDaily:       cfg.Leaderboard.RetentionDay,
		domain.PeriodWeekly:      cfg.Leaderboard.RetentionWeek,
		domain.PeriodMonthly:     cfg.Leaderboard.RetentionMon,
		domain.PeriodCompetition: cfg.Leaderboard.RetentionComp,
	}

	hasher, err := security.NewArgon2Hasher(security.ArgonParams{
		MemoryKiB: cfg.Auth.ArgonMemoryKiB, Iterations: cfg.Auth.ArgonIterations, Parallelism: cfg.Auth.ArgonParallelism,
	}, cfg.Auth.HashConcurrency, m)
	if err != nil {
		return err
	}
	// Commands such as `migrate` or `rebuild` run without a JWT secret; the
	// auth service (and therefore the HTTP server) is only built when set.
	var auth *application.AuthService
	if len(cfg.Auth.JWTSecret) > 0 {
		issuer, err := security.NewJWTIssuer(cfg.Auth.JWTSecret, cfg.Auth.Issuer, cfg.Auth.Audience, cfg.Auth.AccessTTL, clock.Now)
		if err != nil {
			return err
		}
		auth = application.NewAuthService(a.DB, a.Users, a.Tokens, hasher, issuer, denylist, guard, clock,
			application.AuthConfig{AccessTTL: cfg.Auth.AccessTTL, RefreshTTL: cfg.Auth.RefreshTTL}, log, m)
	}

	leaderboards := application.NewLeaderboardService(a.Store, a.Users, a.Scores, a.Games, a.Archive, a.Comps, a.Calendar, clock,
		application.LeaderboardConfig{MaxPageSize: cfg.Leaderboard.MaxPageSize, MaxRadius: cfg.Leaderboard.MaxRadius}, log, m)
	a.Services = httpd.Services{
		Auth:  auth,
		Users: application.NewUserService(a.Users, a.Scores),
		Games: application.NewGameService(a.DB, a.Games, a.Outbox, a.Store, audit, a.Calendar, clock, log),
		Scores: application.NewScoreService(a.DB, a.Users, a.Games, a.Comps, a.Scores, a.Outbox, a.Store, a.Calendar, clock,
			application.ScoreConfig{SyncApply: cfg.Leaderboard.SyncApply, Retention: a.Retention}, log, m),
		Leaderboards: leaderboards,
		Reports:      application.NewReportService(reports, a.Games, a.Comps, a.Calendar, clock),
		Competitions: application.NewCompetitionService(a.DB, a.Comps, a.Games, a.Outbox, a.Store, audit, clock, log),
		Admin: application.NewAdminService(a.DB, a.Users, a.Tokens, denylist, a.Outbox, a.Games, audit,
			cfg.Auth.AccessTTL, log, m),
	}

	a.Hub = httpd.NewHub(leaderboards.Page,
		func(ctx context.Context, fn func([]string)) { rds.SubscribeUpdates(ctx, a.Redis, log, fn) },
		httpd.HubConfig{MaxClients: cfg.SSE.MaxClients, CoalesceInterval: cfg.SSE.CoalesceInterval,
			TopN: cfg.SSE.TopN, Heartbeat: cfg.SSE.Heartbeat}, log, m)

	if auth != nil {
		var metricsHandler http.Handler
		if cfg.HTTP.MetricsAddr == "" {
			metricsHandler = a.MetricsHandler()
		}
		var limiter mw.Limiter
		if cfg.RateLimit.Enabled {
			limiter = limiterAdapter{a.Limiter}
		}
		perMinute := func(name string, rate float64, burst int) mw.Policy {
			return mw.Policy{Name: name, Rate: rate, Period: time.Minute, Burst: burst}
		}
		a.Server = httpd.NewServer(a.Services, httpd.Config{
			MaxBodyBytes: cfg.HTTP.MaxBodyBytes, MaxInFlight: cfg.HTTP.MaxInFlight, RequestTimeout: cfg.HTTP.RequestTimeout,
			TrustedProxies: cfg.HTTP.TrustedProxies, CORSOrigins: cfg.HTTP.CORSOrigins, HSTS: cfg.IsProduction(),
			MaxPageSize: cfg.Leaderboard.MaxPageSize, MaxRadius: cfg.Leaderboard.MaxRadius,
			IPPolicy:       mw.Policy{Name: "ip", Rate: cfg.RateLimit.IPPerSecond, Period: time.Second, Burst: cfg.RateLimit.IPBurst},
			AuthPolicy:     perMinute("auth", cfg.RateLimit.AuthPerMinute, cfg.RateLimit.AuthBurst),
			ScorePolicy:    perMinute("score", cfg.RateLimit.ScorePerMin, cfg.RateLimit.ScoreBurst),
			MetricsHandler: metricsHandler, OpenAPISpec: api.OpenAPI, DocsEnabled: cfg.HTTP.DocsEnabled,
		}, limiter, a.Hub, httpd.Readiness{"postgres": a.DB.Ping, "redis": a.pingRedis}, log, m)
	}

	a.Rebuilder = worker.NewRebuilder(a.Boards, a.Store, a.Outbox, a.Games, a.Comps, a.Locker, a.Calendar, a.Retention, clock, log, m)
	a.Relay = worker.NewRelay(a.Outbox, a.Store, a.Users, a.Scores, a.Games, a.Rebuilder, a.Calendar, a.Retention, clock,
		worker.RelayConfig{BatchSize: cfg.Outbox.BatchSize, Lease: cfg.Outbox.LeaseDuration, MaxAttempts: cfg.Outbox.MaxAttempts,
			BaseBackoff: cfg.Outbox.BaseBackoff, MaxBackoff: cfg.Outbox.MaxBackoff, PollInterval: cfg.Outbox.PollInterval}, log, m)
	a.Archiver = worker.NewArchiver(a.Archive, a.Locker, a.Calendar, clock, cfg.Leaderboard.ArchiveTopN, cfg.Leaderboard.ArchiveGrace, log)
	a.Reconciler = worker.NewReconciler(a.Boards, a.Store, a.Rebuilder, a.Locker, cfg.Worker.ReconcileTopK, cfg.Worker.ReconcileSettle, log, m)
	a.Maintenance = worker.NewMaintenance(a.Outbox, a.Tokens, clock, cfg.Outbox.ProcessedRetention, log, m)
	return nil
}

func (a *App) pingRedis(ctx context.Context) error { return a.Redis.Ping(ctx).Err() }

// MetricsHandler serves the app's Prometheus registry.
func (a *App) MetricsHandler() http.Handler {
	return promhttp.HandlerFor(a.Metrics.Registry, promhttp.HandlerOpts{Registry: a.Metrics.Registry})
}

// Close releases connections. Safe to call more than once.
func (a *App) Close() {
	a.closeOnce.Do(func() {
		if a.Redis != nil {
			_ = a.Redis.Close()
		}
		if a.Pool != nil {
			a.Pool.Close()
		}
	})
}

func (a *App) newHTTPServer(addr string, h http.Handler) *http.Server {
	c := a.Cfg.HTTP
	return &http.Server{
		Addr: addr, Handler: h,
		ReadHeaderTimeout: c.ReadHeaderTimeout, ReadTimeout: c.ReadTimeout, WriteTimeout: c.WriteTimeout,
		IdleTimeout: c.IdleTimeout, MaxHeaderBytes: 64 << 10,
		ErrorLog: slog.NewLogLogger(a.Log.Handler(), slog.LevelWarn),
	}
}

// RunAPI serves HTTP until ctx is cancelled, then shuts down gracefully:
// readiness flips to "draining", the listener stops after DrainDelay,
// in-flight requests finish within SHUTDOWN_TIMEOUT, SSE streams are closed.
func (a *App) RunAPI(ctx context.Context) error {
	if a.Server == nil {
		return errors.New("api requires JWT_SECRET")
	}
	hubCtx, stopHub := context.WithCancel(context.Background())
	defer stopHub()
	go a.Hub.Run(hubCtx)

	srv := a.newHTTPServer(a.Cfg.HTTP.Addr, a.Server.Handler())
	srv.RegisterOnShutdown(a.Hub.CloseAll)
	servers := []*http.Server{srv}
	if a.Cfg.HTTP.MetricsAddr != "" {
		servers = append(servers, a.newHTTPServer(a.Cfg.HTTP.MetricsAddr, a.MetricsHandler()))
	}

	errCh := make(chan error, len(servers))
	for _, s := range servers {
		go func() {
			a.Log.Info("http listener started", "addr", s.Addr)
			if err := s.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- fmt.Errorf("listen %s: %w", s.Addr, err)
			}
		}()
	}

	var runErr error
	select {
	case <-ctx.Done():
	case runErr = <-errCh:
	}
	a.Log.Info("shutting down api")
	a.Server.SetDraining()
	if a.opts.DrainDelay > 0 {
		time.Sleep(a.opts.DrainDelay)
	}
	sctx, cancel := context.WithTimeout(context.Background(), a.Cfg.HTTP.ShutdownTimeout)
	defer cancel()
	for _, s := range servers {
		if err := s.Shutdown(sctx); err != nil {
			a.Log.Error("http shutdown", "addr", s.Addr, "error", err)
			runErr = errors.Join(runErr, err)
		}
	}
	stopHub()
	a.Log.Info("api stopped")
	return runErr
}

// RunWorker runs the outbox relay and periodic jobs until ctx is cancelled,
// then waits for in-flight work to finish.
func (a *App) RunWorker(ctx context.Context) error {
	cfg := a.Cfg
	wake := make(chan struct{}, 1)
	listener := postgres.NewListener(a.Pool, "outbox_events", a.Log)

	var wg sync.WaitGroup
	wg.Go(func() { listener.Run(ctx, wake) })
	wg.Go(func() { a.Relay.Run(ctx, wake) })
	jobs := []worker.Job{
		{Name: "archiver", Interval: cfg.Worker.ArchiveInterval, Timeout: 10 * time.Minute, Run: a.Archiver.RunOnce},
		{Name: "reconciler", Interval: cfg.Worker.ReconcileInterval, Timeout: cfg.Worker.ReconcileInterval, Run: a.Reconciler.RunOnce},
		{Name: "cleanup", Interval: cfg.Worker.CleanupInterval, Timeout: 10 * time.Minute, Run: a.Maintenance.Cleanup},
		{Name: "backlog_metrics", Interval: cfg.Worker.BacklogInterval, Timeout: 10 * time.Second, Run: a.Maintenance.Backlog},
	}
	for _, j := range jobs {
		wg.Go(func() { worker.RunPeriodic(ctx, j, a.Log, a.Metrics) })
	}

	mux := http.NewServeMux()
	mux.Handle("GET /metrics", a.MetricsHandler())
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"status":"ok"}`)) })
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, r *http.Request) {
		rctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := errors.Join(a.DB.Ping(rctx), a.pingRedis(rctx)); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"status":"not_ready"}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"ready"}`))
	})
	var msrv *http.Server
	if cfg.Worker.MetricsAddr != "" {
		msrv = a.newHTTPServer(cfg.Worker.MetricsAddr, mux)
		go func() {
			if err := msrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				a.Log.Error("worker metrics listener", "error", err)
			}
		}()
	}
	a.Log.Info("worker started")
	<-ctx.Done()
	a.Log.Info("shutting down worker; finishing in-flight work")
	wg.Wait()
	if msrv != nil {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = msrv.Shutdown(sctx)
	}
	a.Log.Info("worker stopped")
	return nil
}

// limiterAdapter maps the Redis limiter onto the middleware's port.
type limiterAdapter struct{ l *rds.RateLimiter }

func (a limiterAdapter) Allow(ctx context.Context, p mw.Policy, id string) (mw.Decision, error) {
	d, err := a.l.Allow(ctx, rds.Policy{Name: p.Name, Rate: p.Rate, Period: p.Period, Burst: p.Burst}, id)
	if err != nil {
		return mw.Decision{}, err
	}
	return mw.Decision{Allowed: d.Allowed, Remaining: d.Remaining, RetryAfter: d.RetryAfter, Limit: d.Limit}, nil
}
