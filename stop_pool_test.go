package relevo_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ranta2025/relevo"
)

// Known limit closed here: a worker waiting for a connection from a saturated pool used to ignore
// Stop, because the wait used the Start context.
func TestStopInterruptsAWorkerWaitingForAPoolConnection(t *testing.T) {
	freshTable(t)
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(testPool.Config().ConnString())
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 1
	small, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer small.Close()
	held, err := small.Acquire(ctx) // the only connection is taken by someone else
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release()

	r, err := relevo.NewRelay(small, deliverFunc(func(context.Context, relevo.Delivery) error { return nil }),
		relevo.WithStrategy(relevo.PollWorkers(2, 10*time.Millisecond)))
	if err != nil {
		t.Fatal(err)
	}
	r.Start(context.Background()) // never cancelled: only Stop can free the workers
	time.Sleep(300 * time.Millisecond)

	sctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	start := time.Now()
	if err := r.Stop(sctx); err != nil {
		t.Fatalf("Stop did not return while the pool was saturated: %v", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Stop took %v", d)
	}
}

// A claim that already reached the database is not abandoned by Stop: the event it took must still
// be delivered and recorded before Stop returns (the earlier Stop tests cover the in-flight
// delivery; this one pins the claim itself).
func TestStopDoesNotLoseAnEventAlreadyClaimed(t *testing.T) {
	freshTable(t)
	id := publishOne(t)
	started := make(chan struct{})
	release := make(chan struct{})
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		close(started)
		<-release
		return nil
	}), relevo.WithStrategy(relevo.Poll(10*time.Millisecond)))
	r.Start(context.Background())
	<-started // claimed and inside Deliver

	go func() { time.Sleep(100 * time.Millisecond); close(release) }()
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.Stop(sctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if s := state(t, id); s.Status != "SENT" {
		t.Fatalf("state = %+v, want SENT before Stop returned", s)
	}
}
