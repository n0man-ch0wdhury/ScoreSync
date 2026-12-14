package integration

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

// Benchmarks run against the same real PostgreSQL 18 / Redis 8 containers
// (loopback networking, default container resources). Numbers therefore
// include genuine network round trips and Lua execution, but not production
// hardware; see docs/benchmarks.md for recorded results and caveats.

const benchBoardSize = 100_000

type benchFixture struct {
	h     *harness
	board domain.Board
	users []uuid.UUID
}

// seedBoard builds a 100k-player board through the rebuild path (pipelined),
// which is far faster than 100k individual submissions.
func seedBoard(b *testing.B) *benchFixture {
	b.Helper()
	h := newHarness(b, nil)
	ctx := context.Background()
	board := domain.GameBoard(uuid.New(), h.app.Calendar.AllTime())
	builder, err := h.app.Store.NewBuilder(ctx, board, time.Time{})
	if err != nil {
		b.Fatal(err)
	}
	users := make([]uuid.UUID, benchBoardSize)
	base := time.Now().Add(-time.Hour)
	for i := range users {
		users[i] = uuid.New()
		if err := builder.Add(ctx, application.SeedRow{UserID: users[i], Value: rand.Int64N(1_000_000),
			AchievedAt: base.Add(time.Duration(i) * time.Millisecond)}); err != nil {
			b.Fatal(err)
		}
	}
	if err := builder.Commit(ctx); err != nil {
		b.Fatal(err)
	}
	return &benchFixture{h: h, board: board, users: users}
}

func BenchmarkRedisApplyUpdate(b *testing.B) {
	f := seedBoard(b)
	ctx := context.Background()
	global := domain.GlobalBoard(f.h.app.Calendar.AllTime())
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		u := f.users[i%len(f.users)]
		v := int64(1_000_000 + i) // always an improvement: exercises the full write path
		err := f.h.app.Store.Apply(ctx, []domain.BoardUpdate{
			{Board: f.board, UserID: u, Value: v, AchievedAt: time.Now()},
			{Board: global, UserID: u, Value: v, AchievedAt: time.Now(), GameID: f.board.GameID, Contribution: v / 100},
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRedisApplyConcurrent(b *testing.B) {
	f := seedBoard(b)
	ctx := context.Background()
	var seq atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			i := seq.Add(1)
			u := f.users[i%int64(len(f.users))]
			if err := f.h.app.Store.Apply(ctx, []domain.BoardUpdate{
				{Board: f.board, UserID: u, Value: 2_000_000 + i, AchievedAt: time.Now()},
			}); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkRedisTop100(b *testing.B) {
	f := seedBoard(b)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, _, err := f.h.app.Store.Top(ctx, f.board, 0, 100); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRedisDeepPage(b *testing.B) {
	f := seedBoard(b)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, _, err := f.h.app.Store.Top(ctx, f.board, 90_000, 25); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRedisRankLookup(b *testing.B) {
	f := seedBoard(b)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		st, err := f.h.app.Store.Standing(ctx, f.board, f.users[(i*7919)%len(f.users)], 0)
		if err != nil || st == nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRedisAroundMe(b *testing.B) {
	f := seedBoard(b)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		if _, err := f.h.app.Store.Standing(ctx, f.board, f.users[(i*7919)%len(f.users)], 5); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRedisRankLookupConcurrent(b *testing.B) {
	f := seedBoard(b)
	ctx := context.Background()
	var seq atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			i := seq.Add(1)
			if _, err := f.h.app.Store.Standing(ctx, f.board, f.users[(i*7919)%int64(len(f.users))], 0); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// BenchmarkScoreSubmission measures the full write path through the service:
// PostgreSQL transaction (idempotent insert, 4-row stats upsert, outbox
// insert) plus the fast-path Redis apply of 8 board updates.
func BenchmarkScoreSubmission(b *testing.B) {
	h := newHarness(b, nil)
	ctx := context.Background()
	admin := h.admin()
	gameID := h.createGame(admin, "bench-game", "best", 1_000_000, 100)
	const players = 64
	principals := make([]*application.Principal, players)
	for i := range principals {
		s := h.register(fmt.Sprintf("bench%02d", i))
		principals[i] = &application.Principal{UserID: s.UserID, Role: domain.RoleUser}
	}
	ip := netip.MustParseAddr("127.0.0.1")
	var seq atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			i := seq.Add(1)
			_, err := h.app.Services.Scores.Submit(ctx, principals[i%players], application.SubmitInput{
				GameID: gameID, Score: rand.Int64N(1_000_000), IdempotencyKey: uuid.NewString(), ClientIP: ip,
			})
			if err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// BenchmarkHTTPLeaderboardPage measures a public top-25 read end to end
// through the router, middleware, Redis and the username lookup in PostgreSQL.
func BenchmarkHTTPLeaderboardPage(b *testing.B) {
	h := newHarness(b, nil)
	admin := h.admin()
	gameID := h.createGame(admin, "bench-read", "best", 1000, 100)
	for i := range 30 {
		s := h.register(fmt.Sprintf("reader%02d", i))
		expectStatus(b, h.submit(s, gameID, int64(i*10), ""), http.StatusCreated)
	}
	url := h.srv.URL + "/api/v1/leaderboards/games/" + gameID.String() + "?limit=25"
	client := h.srv.Client()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			res, err := client.Get(url)
			if err != nil {
				b.Error(err)
				return
			}
			_ = res.Body.Close()
			if res.StatusCode != http.StatusOK {
				b.Errorf("status %d", res.StatusCode)
				return
			}
		}
	})
}
