package relevo_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ranta2025/relevo"
)

// publishMany stores n events in one transaction.
func publishMany(t *testing.T, n int) {
	t.Helper()
	ctx := context.Background()
	tx, err := testPool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if _, err := relevo.Publish(ctx, tx, relevo.Event{
			Topic: "bulk", Payload: json.RawMessage(fmt.Sprintf(`{"i":%d}`, i))}); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatal(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func countStatus(t *testing.T, status string) int {
	t.Helper()
	var n int
	if err := testPool.QueryRow(context.Background(),
		`SELECT count(*) FROM relevo_outbox WHERE status = $1`, status).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// inflight tracks how many deliveries overlap in time.
type inflight struct{ cur, max int32 }

func (f *inflight) enter() {
	c := atomic.AddInt32(&f.cur, 1)
	for {
		m := atomic.LoadInt32(&f.max)
		if c <= m || atomic.CompareAndSwapInt32(&f.max, m, c) {
			return
		}
	}
}
func (f *inflight) leave() { atomic.AddInt32(&f.cur, -1) }

func TestPollWorkersDeliverEveryEventExactlyOnce(t *testing.T) {
	freshTable(t)
	const total = 400
	publishMany(t, total)

	var mu sync.Mutex
	seen := map[string]int{}
	r := newRelay(t, deliverFunc(func(_ context.Context, d relevo.Delivery) error {
		time.Sleep(time.Millisecond) // widen the window where workers overlap
		mu.Lock()
		seen[d.ID]++
		mu.Unlock()
		return nil
	}), relevo.WithStrategy(relevo.PollWorkers(4, 10*time.Millisecond)), relevo.WithBatchSize(10))

	r.Start(context.Background())
	waitFor(t, "all events SENT", func() bool { return countStatus(t, "SENT") == total })
	stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := r.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seen) != total {
		t.Fatalf("delivered %d distinct events, want %d", len(seen), total)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("event %s delivered %d times", id, n)
		}
	}
	var badAttempts int
	if err := testPool.QueryRow(context.Background(),
		`SELECT count(*) FROM relevo_outbox WHERE attempts <> 1`).Scan(&badAttempts); err != nil || badAttempts != 0 {
		t.Fatalf("rows with attempts <> 1: %d (%v)", badAttempts, err)
	}
}

func TestWorkersRunDeliveriesInParallelAndPollDoesNot(t *testing.T) {
	cases := []struct {
		name         string
		strategy     relevo.Strategy
		wantParallel bool
	}{
		{"Poll is one worker", relevo.Poll(10 * time.Millisecond), false},
		{"PollWorkers(4) overlaps", relevo.PollWorkers(4, 10*time.Millisecond), true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			freshTable(t)
			publishMany(t, 40)
			var f inflight
			r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
				f.enter()
				time.Sleep(15 * time.Millisecond)
				f.leave()
				return nil
			}), relevo.WithStrategy(c.strategy), relevo.WithBatchSize(5))

			r.Start(context.Background())
			waitFor(t, "all SENT", func() bool { return countStatus(t, "SENT") == 40 })
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := r.Stop(ctx); err != nil {
				t.Fatalf("Stop: %v", err)
			}
			max := atomic.LoadInt32(&f.max)
			if c.wantParallel && (max < 2 || max > 4) {
				t.Fatalf("max in flight = %d, want 2..4", max)
			}
			if !c.wantParallel && max != 1 {
				t.Fatalf("max in flight = %d, want 1", max)
			}
		})
	}
}

func TestStopWaitsForEveryWorker(t *testing.T) {
	freshTable(t)
	publishMany(t, 8)
	var started int32
	release := make(chan struct{})
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		atomic.AddInt32(&started, 1)
		<-release
		return nil
	}), relevo.WithStrategy(relevo.PollWorkers(4, 10*time.Millisecond)), relevo.WithBatchSize(1))

	r.Start(context.Background())
	waitFor(t, "4 deliveries in flight", func() bool { return atomic.LoadInt32(&started) == 4 })

	go func() { time.Sleep(100 * time.Millisecond); close(release) }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := r.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if n := countStatus(t, "SENT"); int32(n) != atomic.LoadInt32(&started) {
		t.Fatalf("SENT = %d but %d deliveries started: Stop returned before every worker finished", n, started)
	}
}

func TestNewRelayRejectsInvalidWorkerCount(t *testing.T) {
	d := deliverFunc(func(context.Context, relevo.Delivery) error { return nil })
	for _, n := range []int{0, -1} {
		if _, err := relevo.NewRelay(testPool, d, relevo.WithStrategy(relevo.PollWorkers(n, time.Second))); err == nil {
			t.Fatalf("PollWorkers(%d) accepted", n)
		}
	}
}

// Review follow-up (L9, R4-refund): refunding an attempt must not let a late write from an
// older claim match the row again.
func TestLateOutcomeOfAnOlderClaimIsDiscardedAfterAnUnavailableRefund(t *testing.T) {
	freshTable(t)
	id := publishOne(t)

	started := make(chan struct{})
	release := make(chan struct{})
	slow := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		close(started)
		<-release
		return errBoom // late failure of claim #1
	}))
	done := make(chan struct{})
	go func() { defer close(done); _, _ = slow.RunOnce(context.Background()) }()
	<-started

	makeDue(t) // claim #1's lease "expires" while its delivery is still in the air
	other := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		return fmt.Errorf("down: %w", relevo.ErrUnavailable) // claim #2 refunds its attempt
	}))
	runOnce(t, other)
	if s := state(t, id); s.Attempts != 1 || s.LastError != nil {
		t.Fatalf("setup: state = %+v, want attempts 1 (claim #2 refunded) and no error", s)
	}

	close(release)
	<-done
	if s := state(t, id); s.LastError != nil || s.Attempts != 1 || s.Status != "PENDING" {
		t.Fatalf("late write of claim #1 was applied: %+v", s)
	}
}

// Review finding R3-001: with a single worker (Poll) a Deliverer written for one-at-a-time use
// must keep getting one-at-a-time calls, even if the host also calls RunOnce by hand.
func TestPollKeepsDeliveriesSerialEvenWithConcurrentRunOnce(t *testing.T) {
	freshTable(t)
	publishMany(t, 30)
	var f inflight
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		f.enter()
		time.Sleep(5 * time.Millisecond)
		f.leave()
		return nil
	}), relevo.WithStrategy(relevo.Poll(5*time.Millisecond)), relevo.WithBatchSize(3))

	r.Start(context.Background())
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				_, _ = r.RunOnce(context.Background())
			}
		}()
	}
	wg.Wait()
	waitFor(t, "all SENT", func() bool { return countStatus(t, "SENT") == 30 })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := r.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if m := atomic.LoadInt32(&f.max); m != 1 {
		t.Fatalf("max in flight = %d, want 1 for a single-worker relay", m)
	}
}
