// Command scoresync is the single binary for every ScoreSync role:
//
//	scoresync api                       run the HTTP API
//	scoresync worker                    run the outbox relay and background jobs
//	scoresync migrate up|down [N]|status
//	scoresync rebuild [-scope all|global|game] [-game-id ID]
//	scoresync create-admin -email E -username U   (password from ADMIN_PASSWORD or stdin)
//	scoresync seed                      load demo data
//	scoresync healthcheck [URL]         probe an HTTP endpoint (container health checks)
//	scoresync version
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
	_ "time/tzdata" // embed the zone database: LEADERBOARD_TIMEZONE works in minimal images

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/app"
	"github.com/n0man-ch0wdhury/scoresync/internal/config"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
	"github.com/n0man-ch0wdhury/scoresync/internal/infrastructure/postgres"
	"github.com/n0man-ch0wdhury/scoresync/internal/observability"
	"github.com/n0man-ch0wdhury/scoresync/migrations"
)

// version is set at build time: -ldflags "-X main.version=..."
var version = "dev"

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd, args := os.Args[1], os.Args[2:]
	switch cmd {
	case "version":
		fmt.Println(version)
		return
	case "-h", "--help", "help":
		usage()
		return
	case "healthcheck":
		os.Exit(healthcheck(args))
	}

	// SIGTERM/SIGINT cancel the root context; every component shuts down
	// gracefully from there.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cmd, args); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage: scoresync <command> [flags]

commands:
  api            run the HTTP API
  worker         run the outbox relay and background jobs
  migrate        up | down [N] | status
  rebuild        rebuild Redis leaderboards from PostgreSQL (-scope all|global|game|competition, -game-id, -competition-id)
  create-admin   create or promote an administrator (-email, -username; password via ADMIN_PASSWORD or stdin)
  seed           load demo games, users and scores
  healthcheck    GET a URL (default http://127.0.0.1:8080/health); exit 0 on 2xx
  version        print the build version`)
}

func run(ctx context.Context, cmd string, args []string) error {
	switch cmd {
	case "api", "worker", "migrate", "rebuild", "create-admin", "seed":
	default:
		usage()
		return fmt.Errorf("unknown command %q", cmd)
	}
	needsAuth := cmd == "api" || cmd == "seed" || cmd == "create-admin"
	cfg, err := config.Load(needsAuth)
	if err != nil {
		return fmt.Errorf("configuration: %w", err)
	}
	log := observability.NewLogger(os.Stdout, cfg.Log.Level, cfg.Log.Format).With(
		"service", cfg.ServiceName, "version", version, "component", cmd)
	slog.SetDefault(log)

	if cmd == "migrate" {
		return runMigrate(ctx, cfg, log, args)
	}
	if cmd == "api" || cmd == "worker" {
		shutdown, err := observability.SetupTracing(ctx, cfg.Tracing.OTLPEndpoint, cfg.ServiceName+"-"+cmd, version, cfg.Tracing.SampleRatio)
		if err != nil {
			return err
		}
		defer func() {
			sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := shutdown(sctx); err != nil {
				log.Warn("tracer shutdown", "error", err)
			}
		}()
	}

	a, err := app.New(ctx, cfg, log, app.Options{Version: version, DrainDelay: drainDelay()})
	if err != nil {
		return err
	}
	defer a.Close()

	switch cmd {
	case "api":
		return a.RunAPI(ctx)
	case "worker":
		return a.RunWorker(ctx)
	case "rebuild":
		return runRebuild(ctx, a, args)
	case "create-admin":
		return runCreateAdmin(ctx, a, args)
	default: // seed
		return runSeed(ctx, a)
	}
}

// healthcheck lets distroless containers (no shell, no curl) report health.
func healthcheck(args []string) int {
	url := "http://127.0.0.1:8080/health"
	if len(args) > 0 {
		url = args[0]
	}
	client := &http.Client{Timeout: 3 * time.Second}
	res, err := client.Get(url) //nolint:gosec // G704: URL is the operator's own CLI argument (container health probe)
	if err != nil {
		fmt.Fprintln(os.Stderr, "unhealthy:", err)
		return 1
	}
	_ = res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		fmt.Fprintln(os.Stderr, "unhealthy: status", res.StatusCode)
		return 1
	}
	return 0
}

// drainDelay gives load balancers time to observe /ready failing.
func drainDelay() time.Duration {
	if v := os.Getenv("SHUTDOWN_DRAIN_DELAY"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d >= 0 {
			return d
		}
	}
	return 3 * time.Second
}

func runMigrate(ctx context.Context, cfg *config.Config, log *slog.Logger, args []string) error {
	pool, err := postgres.NewPool(ctx, postgres.PoolConfig{URL: cfg.Database.URL, MaxConns: 2, ApplicationName: "scoresync-migrate"}, nil)
	if err != nil {
		return err
	}
	defer pool.Close()
	migs, err := postgres.LoadMigrations(migrations.FS)
	if err != nil {
		return err
	}
	m := postgres.NewMigrator(pool, migs, log)
	sub := "up"
	if len(args) > 0 {
		sub = args[0]
	}
	switch sub {
	case "up":
		done, err := m.Up(ctx)
		if err != nil {
			return err
		}
		fmt.Printf("applied %d migration(s)\n", len(done))
	case "down":
		steps := 1
		if len(args) > 1 {
			if steps, err = strconv.Atoi(args[1]); err != nil || steps < 1 {
				return errors.New("down: steps must be a positive integer")
			}
		}
		done, err := m.Down(ctx, steps)
		if err != nil {
			return err
		}
		fmt.Printf("rolled back %d migration(s)\n", len(done))
	case "status":
		st, err := m.Status(ctx)
		if err != nil {
			return err
		}
		for _, s := range st {
			applied := "pending"
			if s.AppliedAt != nil {
				applied = s.AppliedAt.Format(time.RFC3339)
			}
			fmt.Printf("%04d  %-30s %s\n", s.Version, s.Name, applied)
		}
	default:
		return fmt.Errorf("migrate: unknown subcommand %q", sub)
	}
	return nil
}

func runRebuild(ctx context.Context, a *app.App, args []string) error {
	fs := flag.NewFlagSet("rebuild", flag.ContinueOnError)
	scope := fs.String("scope", "all", "all | global | game | competition")
	gameID := fs.String("game-id", "", "game id (scope=game)")
	compID := fs.String("competition-id", "", "competition id (scope=competition)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	s := domain.RebuildScope(*scope)
	if !s.Valid() {
		return fmt.Errorf("invalid scope %q", *scope)
	}
	start := time.Now()
	if s == domain.RebuildCompetition {
		id, err := uuid.Parse(*compID)
		if err != nil {
			return errors.New("-competition-id must be a UUID")
		}
		if err := a.Rebuilder.RebuildCompetition(ctx, id); err != nil {
			return err
		}
		fmt.Printf("rebuild (competition %s) complete in %s\n", id, time.Since(start).Round(time.Millisecond))
		return nil
	}
	id := uuid.Nil
	if s == domain.RebuildGame {
		var err error
		if id, err = uuid.Parse(*gameID); err != nil {
			return errors.New("-game-id must be a UUID")
		}
	}
	if err := a.Rebuilder.RebuildScope(ctx, s, id); err != nil {
		return err
	}
	fmt.Printf("rebuild (%s) complete in %s\n", s, time.Since(start).Round(time.Millisecond))
	return nil
}

func runCreateAdmin(ctx context.Context, a *app.App, args []string) error {
	fs := flag.NewFlagSet("create-admin", flag.ContinueOnError)
	email := fs.String("email", "", "admin email")
	username := fs.String("username", "admin", "admin username")
	if err := fs.Parse(args); err != nil {
		return err
	}
	password := os.Getenv("ADMIN_PASSWORD")
	if password == "" {
		fmt.Fprint(os.Stderr, "admin password: ")
		line, err := bufio.NewReader(os.Stdin).ReadString('\n')
		if err != nil && line == "" {
			return fmt.Errorf("read password: %w", err)
		}
		password = strings.TrimRight(line, "\r\n")
	}
	id, created, err := ensureAdmin(ctx, a, *email, *username, password)
	if err != nil {
		return err
	}
	if created {
		fmt.Printf("created admin %s (%s)\n", *email, id)
	} else {
		fmt.Printf("granted ADMIN to existing user %s (%s)\n", *email, id)
	}
	return nil
}

// ensureAdmin registers the account if missing and grants ADMIN directly in
// the repository: there is deliberately no API path to self-promote.
func ensureAdmin(ctx context.Context, a *app.App, email, username, password string) (uuid.UUID, bool, error) {
	email = domain.NormalizeEmail(email)
	if err := domain.ValidateEmail(email); err != nil {
		return uuid.Nil, false, err
	}
	created := false
	u, err := a.Users.GetByEmail(ctx, email)
	if domain.IsCode(err, domain.CodeNotFound) {
		res, err := a.Services.Auth.Register(ctx, registerInput(email, username, password), clientMetaCLI())
		if err != nil {
			return uuid.Nil, false, err
		}
		u, created = res.User, true
	} else if err != nil {
		return uuid.Nil, false, err
	}
	role := domain.RoleAdmin
	if _, err := a.Users.UpdateRoleStatus(ctx, u.ID, &role, nil); err != nil {
		return uuid.Nil, false, err
	}
	return u.ID, created, nil
}
