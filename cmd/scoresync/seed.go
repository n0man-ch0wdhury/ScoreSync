package main

import (
	"context"
	crand "crypto/rand"
	"encoding/base64"
	"fmt"
	"math/rand/v2"
	"net/netip"
	"os"

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/app"
	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

func registerInput(email, username, password string) application.RegisterInput {
	return application.RegisterInput{Email: email, Username: username, Password: password}
}

func clientMetaCLI() application.ClientMeta {
	return application.ClientMeta{IP: netip.MustParseAddr("127.0.0.1"), UserAgent: "scoresync-cli"}
}

func randomPassword() string {
	var b [18]byte
	_, _ = crand.Read(b[:])
	return base64.RawURLEncoding.EncodeToString(b[:])
}

type seedGame struct {
	slug, name, desc string
	strategy         domain.ScoringStrategy
	maxScore         int64
	weight           int
}

var seedGames = []seedGame{
	{"space-runner", "Space Runner", "Endless runner. Highest distance wins.", domain.StrategyBest, 1_000_000, 100},
	{"puzzle-blitz", "Puzzle Blitz", "Timed puzzles. Best round counts.", domain.StrategyBest, 10_000, 150},
	{"daily-quests", "Daily Quests", "Points accumulate across every quest.", domain.StrategyCumulative, 500, 50},
}

// runSeed creates an admin, demo games and players, and submits scores
// through the real ScoreService so stats, outbox events and leaderboards are
// all consistent. Passwords come from SEED_ADMIN_PASSWORD / SEED_USER_PASSWORD
// or are generated and printed once; nothing is hard-coded.
func runSeed(ctx context.Context, a *app.App) error {
	adminPass := os.Getenv("SEED_ADMIN_PASSWORD")
	if adminPass == "" {
		adminPass = randomPassword()
		fmt.Printf("generated admin password: %s\n", adminPass)
	}
	userPass := os.Getenv("SEED_USER_PASSWORD")
	if userPass == "" {
		userPass = randomPassword()
		fmt.Printf("generated player password: %s\n", userPass)
	}

	adminID, _, err := ensureAdmin(ctx, a, "admin@scoresync.local", "admin", adminPass)
	if err != nil {
		return fmt.Errorf("seed admin: %w", err)
	}
	admin := &application.Principal{UserID: adminID, Role: domain.RoleAdmin}

	var games []*domain.Game
	for _, sg := range seedGames {
		w := sg.weight
		g, err := a.Services.Games.Create(ctx, admin, domain.NewGameInput{
			Slug: sg.slug, Name: sg.name, Description: sg.desc, ScoringStrategy: sg.strategy, MaxScore: sg.maxScore, GlobalWeight: &w,
		})
		if domain.IsCode(err, domain.CodeConflict) {
			fmt.Printf("game %s already exists, skipping seed data\n", sg.slug)
			return nil
		}
		if err != nil {
			return fmt.Errorf("seed game %s: %w", sg.slug, err)
		}
		games = append(games, g)
	}

	const players = 60
	rng := rand.New(rand.NewPCG(42, 2026)) //nolint:gosec // G404: deterministic demo data, not security-sensitive
	submitted := 0
	for i := 1; i <= players; i++ {
		username := fmt.Sprintf("player%02d", i)
		res, err := a.Services.Auth.Register(ctx, registerInput(username+"@scoresync.local", username, userPass), clientMetaCLI())
		if err != nil {
			return fmt.Errorf("seed user %s: %w", username, err)
		}
		p := &application.Principal{UserID: res.User.ID, Role: domain.RoleUser}
		for _, g := range games {
			if rng.IntN(4) == 0 {
				continue // not everyone plays everything
			}
			for range 1 + rng.IntN(4) {
				score := rng.Int64N(g.MaxScore + 1)
				_, err := a.Services.Scores.Submit(ctx, p, application.SubmitInput{
					GameID: g.ID, Score: score, IdempotencyKey: uuid.NewString(), ClientIP: netip.MustParseAddr("127.0.0.1"),
				})
				if err != nil {
					return fmt.Errorf("seed score: %w", err)
				}
				submitted++
			}
		}
	}
	fmt.Printf("seeded %d games, %d players, %d submissions\n", len(games), players, submitted)
	fmt.Println("admin login: admin@scoresync.local ; players: player01@scoresync.local .. player60@scoresync.local")
	return nil
}
