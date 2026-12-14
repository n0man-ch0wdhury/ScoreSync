package http

import (
	"context"
	"log/slog"
	"net/http"
	"net/netip"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	mw "github.com/n0man-ch0wdhury/scoresync/internal/delivery/http/middleware"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
	"github.com/n0man-ch0wdhury/scoresync/internal/observability"
)

// Services groups the use cases the API exposes.
type Services struct {
	Auth         *application.AuthService
	Users        *application.UserService
	Games        *application.GameService
	Scores       *application.ScoreService
	Leaderboards *application.LeaderboardService
	Reports      *application.ReportService
	Admin        *application.AdminService
	Competitions *application.CompetitionService
}

// Config holds delivery-level settings.
type Config struct {
	MaxBodyBytes   int64
	MaxInFlight    int
	RequestTimeout time.Duration
	TrustedProxies []netip.Prefix
	CORSOrigins    []string
	HSTS           bool
	MaxPageSize    int
	MaxRadius      int
	IPPolicy       mw.Policy
	AuthPolicy     mw.Policy
	ScorePolicy    mw.Policy
	// MetricsHandler is mounted at /metrics when non-nil (otherwise metrics
	// are served on a separate internal listener).
	MetricsHandler http.Handler
	OpenAPISpec    []byte
	// DocsEnabled serves Swagger UI at /docs.
	DocsEnabled bool
}

// Readiness checks named dependencies.
type Readiness map[string]func(context.Context) error

// Server holds the HTTP layer's dependencies.
type Server struct {
	svc      Services
	cfg      Config
	limiter  mw.Limiter
	hub      *Hub
	ready    Readiness
	log      *slog.Logger
	metrics  *observability.Metrics
	draining atomic.Bool
}

func NewServer(svc Services, cfg Config, limiter mw.Limiter, hub *Hub, ready Readiness,
	log *slog.Logger, metrics *observability.Metrics) *Server {
	if cfg.MaxPageSize <= 0 {
		cfg.MaxPageSize = 100
	}
	if cfg.MaxRadius <= 0 {
		cfg.MaxRadius = 25
	}
	return &Server{svc: svc, cfg: cfg, limiter: limiter, hub: hub, ready: ready, log: log, metrics: metrics}
}

// SetDraining makes /ready fail so load balancers stop routing new traffic
// before shutdown begins.
func (s *Server) SetDraining() { s.draining.Store(true) }

// Handler builds the routing tree.
func (s *Server) Handler() http.Handler {
	r := chi.NewRouter()
	r.Use(mw.RequestContext, mw.ClientIP(s.cfg.TrustedProxies), mw.Observe(s.log, s.metrics),
		mw.Recover(s.log, writeError), mw.SecurityHeaders(s.cfg.HSTS))
	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		writeError(w, r, http.StatusNotFound, "not_found", "route not found")
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		writeError(w, r, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	})

	// Operational endpoints: never rate-limited or shed.
	r.Get("/health", s.health)
	r.Get("/ready", s.readiness)
	if s.cfg.MetricsHandler != nil {
		r.Handle("/metrics", s.cfg.MetricsHandler)
	}
	if len(s.cfg.OpenAPISpec) > 0 {
		r.Get("/openapi.yaml", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/yaml")
			w.Header().Set("Cache-Control", "public, max-age=300")
			_, _ = w.Write(s.cfg.OpenAPISpec)
		})
		if s.cfg.DocsEnabled {
			r.Get("/docs", serveDocsPage)
			r.Get("/docs/init.js", serveDocsInit)
		}
	}

	auth := mw.RequireAuth(writeError)
	admin := mw.RequireRole(domain.RoleAdmin, writeError)
	limit := func(p mw.Policy, key mw.KeyFunc) func(http.Handler) http.Handler {
		return mw.RateLimit(s.limiter, p, key, s.log, s.metrics, writeError)
	}

	r.Group(func(r chi.Router) {
		r.Use(mw.CORS(s.cfg.CORSOrigins), mw.LoadShed(s.cfg.MaxInFlight, s.metrics, writeError))
		r.Route("/api/v1", func(r chi.Router) {
			r.Use(mw.BodyLimit(s.cfg.MaxBodyBytes, writeError), limit(s.cfg.IPPolicy, mw.ByIP),
				mw.Authenticate(s.svc.Auth, writeError))

			// Long-lived streams: no request timeout.
			r.Get("/leaderboards/global/stream", s.globalStream)
			r.Get("/leaderboards/games/{id}/stream", s.gameStream)
			r.Get("/leaderboards/competitions/{id}/stream", s.competitionStream)

			r.Group(func(r chi.Router) {
				r.Use(mw.Timeout(s.cfg.RequestTimeout))

				r.Route("/auth", func(r chi.Router) {
					r.With(limit(s.cfg.AuthPolicy, mw.ByIP)).Post("/register", s.register)
					r.With(limit(s.cfg.AuthPolicy, mw.ByIP)).Post("/login", s.login)
					r.With(limit(s.cfg.AuthPolicy, mw.ByIP)).Post("/refresh", s.refresh)
					r.With(auth).Post("/logout", s.logout)
					r.With(auth).Post("/logout-all", s.logoutAll)
				})

				r.Route("/users", func(r chi.Router) {
					r.With(auth).Get("/me", s.getMe)
					r.With(auth).Patch("/me", s.updateMe)
					r.With(auth, limit(s.cfg.AuthPolicy, mw.ByUser)).Post("/me/password", s.changePassword)
					r.With(auth).Get("/me/games", s.myGames)
					r.Get("/{id}/profile", s.userProfile)
				})

				r.Route("/games", func(r chi.Router) {
					r.Get("/", s.listGames)
					r.With(auth, admin).Post("/", s.createGame)
					r.Get("/{id}", s.getGame)
					r.With(auth, admin).Patch("/{id}", s.updateGame)
					r.With(auth, admin).Delete("/{id}", s.deleteGame)
					r.Get("/{id}/stats", s.gameStats)
					r.With(auth, limit(s.cfg.ScorePolicy, mw.ByUser)).Post("/{id}/scores", s.submitScore)
					r.With(auth).Get("/{id}/scores/me", s.myScore)
					r.With(auth).Get("/{id}/scores/history", s.scoreHistory)
				})

				r.Route("/competitions", func(r chi.Router) {
					r.Get("/", s.listCompetitions)
					r.With(auth, admin).Post("/", s.createCompetition)
					r.Get("/{id}", s.getCompetition)
					r.With(auth, admin).Patch("/{id}", s.updateCompetition)
					r.With(auth, admin).Delete("/{id}", s.deleteCompetition)
				})

				r.Route("/leaderboards", func(r chi.Router) {
					r.Get("/global", s.globalBoard)
					r.With(auth).Get("/global/around-me", s.globalAroundMe)
					r.Get("/games/{id}", s.gameBoard)
					r.With(auth).Get("/games/{id}/me", s.gameMe)
					r.With(auth).Get("/games/{id}/around-me", s.gameAroundMe)
					r.Get("/daily", s.periodBoard(domain.PeriodDaily))
					r.Get("/weekly", s.periodBoard(domain.PeriodWeekly))
					r.Get("/monthly", s.periodBoard(domain.PeriodMonthly))
					r.Get("/competitions/{id}", s.competitionLeaderboard)
					r.With(auth).Get("/competitions/{id}/me", s.competitionMe)
					r.With(auth).Get("/competitions/{id}/around-me", s.competitionAroundMe)
					r.With(auth).Get("/me", s.mySummary)
					r.With(auth).Get("/me/history", s.myHistory)
				})

				r.Route("/reports", func(r chi.Router) {
					r.Use(auth, admin)
					r.Get("/top-players", s.topPlayersReport)
					r.Get("/games/{id}/top-players", s.gameTopPlayersReport)
					r.Get("/competitions/{id}/top-players", s.competitionReport)
					r.Get("/export/csv", s.exportCSV)
				})

				r.Route("/admin", func(r chi.Router) {
					r.Use(auth, admin)
					r.Get("/users", s.adminListUsers)
					r.Patch("/users/{id}", s.adminUpdateUser)
					r.Post("/leaderboards/rebuild", s.adminRebuild)
					r.Get("/outbox", s.adminListOutbox)
					r.Get("/outbox/stats", s.adminOutboxStats)
					r.Post("/outbox/{id}/retry", s.adminRetryOutbox)
				})
			})
		})
	})
	return r
}

func (s *Server) globalStream(w http.ResponseWriter, r *http.Request) {
	s.serveStream(w, r, domain.GlobalBoard(s.svc.Leaderboards.Calendar().AllTime()))
}

func (s *Server) gameStream(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "id")
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	b, err := s.boardFromRequest(r, id, domain.PeriodAll)
	if err != nil {
		s.handlerError(w, r, err)
		return
	}
	s.serveStream(w, r, b)
}

// health is a liveness probe: the process is up and serving.
func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// readiness verifies dependencies; it fails while draining.
func (s *Server) readiness(w http.ResponseWriter, r *http.Request) {
	if s.draining.Load() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "draining"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	checks := map[string]string{}
	ok := true
	for name, check := range s.ready {
		if err := check(ctx); err != nil {
			checks[name] = "unavailable"
			ok = false
			s.log.WarnContext(ctx, "readiness check failed", "dependency", name, "error", err)
		} else {
			checks[name] = "ok"
		}
	}
	status := http.StatusOK
	if !ok {
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, map[string]any{"status": map[bool]string{true: "ready", false: "not_ready"}[ok], "checks": checks})
}
