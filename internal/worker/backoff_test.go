package worker

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/n0man-ch0wdhury/scoresync/internal/observability"
)

func TestBackoffGrowsAndIsCapped(t *testing.T) {
	base, maxDelay := time.Second, 30*time.Second
	for attempt := 1; attempt <= 12; attempt++ {
		want := base << (attempt - 1)
		if want > maxDelay || want <= 0 {
			want = maxDelay
		}
		for range 50 {
			d := Backoff(attempt, base, maxDelay)
			if d < want/2 || d > want {
				t.Fatalf("attempt %d: %v outside [%v, %v]", attempt, d, want/2, want)
			}
		}
	}
}

func TestBackoffHasJitter(t *testing.T) {
	seen := map[time.Duration]bool{}
	for range 100 {
		seen[Backoff(5, time.Second, time.Minute)] = true
	}
	if len(seen) < 10 {
		t.Fatalf("expected jittered delays, got %d distinct values", len(seen))
	}
}

func TestRunPeriodicSurvivesPanicsAndErrors(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var runs atomic.Int32
	job := Job{Name: "flaky", Interval: 5 * time.Millisecond, Run: func(context.Context) error {
		switch runs.Add(1) {
		case 1:
			panic("boom")
		case 2:
			return errors.New("transient")
		case 4:
			cancel()
		}
		return nil
	}}
	done := make(chan struct{})
	go func() {
		RunPeriodic(ctx, job, observability.DiscardLogger(), observability.NewMetrics())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("runner did not stop after cancellation")
	}
	if runs.Load() < 4 {
		t.Fatalf("runner stopped early after %d runs", runs.Load())
	}
}
