package relevo_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ranta2025/relevo"
)

type recorder struct {
	mu  sync.Mutex
	obs []relevo.Observation
}

func (r *recorder) Observe(o relevo.Observation) {
	r.mu.Lock()
	r.obs = append(r.obs, o)
	r.mu.Unlock()
}

func (r *recorder) all() []relevo.Observation {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]relevo.Observation(nil), r.obs...)
}

func (r *recorder) kinds() []relevo.Kind {
	var out []relevo.Kind
	for _, o := range r.all() {
		out = append(out, o.Kind)
	}
	return out
}

func (r *recorder) one(t *testing.T, k relevo.Kind) relevo.Observation {
	t.Helper()
	var found []relevo.Observation
	for _, o := range r.all() {
		if o.Kind == k {
			found = append(found, o)
		}
	}
	if len(found) != 1 {
		t.Fatalf("want exactly one %q observation, got %d (all kinds: %v)", k, len(found), r.kinds())
	}
	return found[0]
}

func sameKinds(t *testing.T, got []relevo.Kind, want ...relevo.Kind) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("kinds = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("kinds = %v, want %v", got, want)
		}
	}
}

func TestObserverSeesAClaimAndADeliveredEventWithItsDuration(t *testing.T) {
	freshTable(t)
	publishOne(t)
	rec := &recorder{}
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		time.Sleep(30 * time.Millisecond)
		return nil
	}), relevo.WithObserver(rec))
	runOnce(t, r)

	sameKinds(t, rec.kinds(), relevo.KindClaimed, relevo.KindSent)
	if c := rec.one(t, relevo.KindClaimed); c.Count != 1 {
		t.Fatalf("claimed count = %d, want 1", c.Count)
	}
	s := rec.one(t, relevo.KindSent)
	if s.Topic != "order.created" || s.Attempt != 1 || s.Duration < 30*time.Millisecond || s.Duration > 5*time.Second {
		t.Fatalf("sent observation = %+v", s)
	}
}

func TestObserverSeesARetryThenTheSuccess(t *testing.T) {
	freshTable(t)
	publishOne(t)
	rec := &recorder{}
	var n int32
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		if atomic.AddInt32(&n, 1) == 1 {
			return errBoom
		}
		return nil
	}), relevo.WithObserver(rec))
	runOnce(t, r)
	makeDue(t)
	runOnce(t, r)

	sameKinds(t, rec.kinds(), relevo.KindClaimed, relevo.KindRetry, relevo.KindClaimed, relevo.KindSent)
	if o := rec.all()[1]; o.Attempt != 1 || o.Topic != "order.created" {
		t.Fatalf("retry observation = %+v", o)
	}
	if o := rec.all()[3]; o.Attempt != 2 {
		t.Fatalf("sent observation = %+v, want attempt 2", o)
	}
}

func TestObserverSeesWhyAnEventWentDead(t *testing.T) {
	freshTable(t)
	publishOne(t)
	rec := &recorder{}
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error { return relevo.ErrPermanent }),
		relevo.WithObserver(rec))
	runOnce(t, r)
	if d := rec.one(t, relevo.KindDead); d.Reason != relevo.ReasonPermanent || d.Topic != "order.created" {
		t.Fatalf("dead (permanent) = %+v", d)
	}

	freshTable(t)
	publishOne(t)
	rec = &recorder{}
	r = newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error { return errBoom }),
		relevo.WithRetry(10*time.Second, time.Hour, 1), relevo.WithObserver(rec))
	runOnce(t, r)
	if d := rec.one(t, relevo.KindDead); d.Reason != relevo.ReasonAttemptsExhausted {
		t.Fatalf("dead (attempts) = %+v", d)
	}
}

func TestObserverSeesAnUnavailableDestination(t *testing.T) {
	freshTable(t)
	publishOne(t)
	rec := &recorder{}
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error { return relevo.ErrUnavailable }),
		relevo.WithObserver(rec))
	runOnce(t, r)
	sameKinds(t, rec.kinds(), relevo.KindClaimed, relevo.KindUnavailable)
	if o := rec.one(t, relevo.KindUnavailable); o.Topic != "order.created" || o.Attempt != 1 {
		t.Fatalf("unavailable = %+v", o)
	}
}

func TestObserverSeesAnOutcomeDiscardedByTheFencingToken(t *testing.T) {
	freshTable(t)
	id := publishOne(t)
	rec := &recorder{}
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		requeue(t, id)
		return nil
	}), relevo.WithObserver(rec))
	runOnce(t, r)
	sameKinds(t, rec.kinds(), relevo.KindClaimed, relevo.KindDiscarded)
	if o := rec.one(t, relevo.KindDiscarded); o.Reason != relevo.ReasonSent {
		t.Fatalf("discarded = %+v, want reason %q", o, relevo.ReasonSent)
	}
}

func TestObserverSeesADeliveredEventWhoseConfirmationCouldNotBeWritten(t *testing.T) {
	freshTable(t)
	publishOne(t)
	ctx := context.Background()
	if _, err := testPool.Exec(ctx, `
		CREATE OR REPLACE FUNCTION relevo_test_block_sent() RETURNS trigger AS $$
		BEGIN RAISE EXCEPTION 'simulated write failure'; END $$ LANGUAGE plpgsql;
		CREATE TRIGGER relevo_test_block BEFORE UPDATE ON relevo_outbox
		  FOR EACH ROW WHEN (NEW.status = 'SENT') EXECUTE FUNCTION relevo_test_block_sent();`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = testPool.Exec(ctx, `DROP TRIGGER IF EXISTS relevo_test_block ON relevo_outbox`) })

	rec := &recorder{}
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error { return nil }), relevo.WithObserver(rec))
	runOnce(t, r)
	sameKinds(t, rec.kinds(), relevo.KindClaimed, relevo.KindWriteFailed)
	if o := rec.one(t, relevo.KindWriteFailed); o.Reason != relevo.ReasonSent {
		t.Fatalf("write failed = %+v, want reason %q", o, relevo.ReasonSent)
	}
}

func TestAnObserverThatPanicsNeverStopsDelivery(t *testing.T) {
	freshTable(t)
	id := publishOne(t)
	var calls int32
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error { return nil }),
		relevo.WithObserver(relevo.ObserverFunc(func(relevo.Observation) {
			atomic.AddInt32(&calls, 1)
			panic("observer bug")
		})))
	if n := runOnce(t, r); n != 1 {
		t.Fatalf("delivered %d, want 1 despite the panicking observer", n)
	}
	if s := state(t, id); s.Status != "SENT" {
		t.Fatalf("state = %+v", s)
	}
	if atomic.LoadInt32(&calls) < 2 {
		t.Fatalf("observer called %d times: a panic must not stop later notifications", calls)
	}
}

func TestObserverSeesTheListenerBeingLost(t *testing.T) {
	freshTable(t)
	rec := &recorder{}
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error { return nil }),
		relevo.WithStrategy(relevo.ListenNotify(1, 30*time.Second)), relevo.WithObserver(rec))
	r.Start(context.Background())
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = r.Stop(ctx)
	}()
	waitFor(t, "the listener to connect", func() bool { return len(listenerPIDs(t)) > 0 })
	for pid := range listenerPIDs(t) {
		if _, err := testPool.Exec(context.Background(), `SELECT pg_terminate_backend($1)`, pid); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "a listener-lost observation", func() bool {
		for _, k := range rec.kinds() {
			if k == relevo.KindListenerLost {
				return true
			}
		}
		return false
	})
}

func TestObserverSeesAFailedClaim(t *testing.T) {
	freshTable(t)
	ctx := context.Background()
	if _, err := testPool.Exec(ctx, `ALTER TABLE relevo_outbox RENAME TO relevo_outbox_away`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = testPool.Exec(ctx, `ALTER TABLE IF EXISTS relevo_outbox_away RENAME TO relevo_outbox`) })

	rec := &recorder{}
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error { return nil }), relevo.WithObserver(rec))
	if _, err := r.RunOnce(ctx); err == nil {
		t.Fatal("RunOnce should fail while the table is missing")
	}
	sameKinds(t, rec.kinds(), relevo.KindClaimFailed)
}

// Review R3-001: a claim that fails because the CALLER's deadline expired is a real failure and
// must be visible; only a cancellation (Stop) is silent.
func TestObserverSeesAClaimThatFailedBecauseOfTheCallersDeadline(t *testing.T) {
	freshTable(t)
	ctx := context.Background()
	rec := &recorder{}
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error { return nil }), relevo.WithObserver(rec))
	dctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	// The claim statement runs detached from the caller's context (it has its own 30 s deadline), so
	// to make the caller's deadline the failure we cancel the wait for a connection instead:
	// exhaust the pool so Acquire blocks until dctx expires.
	var held []interface{ Release() }
	for i := 0; i < int(testPool.Config().MaxConns); i++ {
		c, err := testPool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, c)
	}
	defer func() {
		for _, c := range held {
			c.Release()
		}
	}()
	if _, err := r.RunOnce(dctx); err == nil {
		t.Fatal("RunOnce should fail when the caller's deadline expires while waiting for a connection")
	}
	sameKinds(t, rec.kinds(), relevo.KindClaimFailed)
}

func TestObserverStaysSilentWhenTheClaimIsCancelled(t *testing.T) {
	freshTable(t)
	ctx := context.Background()
	rec := &recorder{}
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error { return nil }), relevo.WithObserver(rec))
	var held []interface{ Release() }
	for i := 0; i < int(testPool.Config().MaxConns); i++ {
		c, err := testPool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, c)
	}
	defer func() {
		for _, c := range held {
			c.Release()
		}
	}()
	cctx, cancel := context.WithCancel(ctx)
	go func() { time.Sleep(200 * time.Millisecond); cancel() }()
	if _, err := r.RunOnce(cctx); err == nil {
		t.Fatal("RunOnce should fail when cancelled while waiting for a connection")
	}
	if len(rec.kinds()) != 0 {
		t.Fatalf("a cancelled claim (Stop) is not a failure: observed %v", rec.kinds())
	}
}

// Review R3-002: a listener that never managed to connect is not a lost connection.
func TestObserverDoesNotReportListenerLostWhenItNeverConnected(t *testing.T) {
	ctx := context.Background()
	cfg := testPool.Config().Copy()
	deadPool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	deadPool.Close() // Acquire on a closed pool fails at once: the listener cannot connect
	rec := &recorder{}
	r, err := relevo.NewRelay(deadPool, deliverFunc(func(context.Context, relevo.Delivery) error { return nil }),
		relevo.WithStrategy(relevo.ListenNotify(1, time.Hour)), relevo.WithObserver(rec))
	if err != nil {
		t.Fatal(err)
	}
	r.Start(ctx)
	time.Sleep(1200 * time.Millisecond) // at least two failed connection attempts (0.5 s backoff)
	sctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_ = r.Stop(sctx)
	for _, k := range rec.kinds() {
		if k == relevo.KindListenerLost {
			t.Fatalf("listener_lost reported although no LISTEN connection was ever held: %v", rec.kinds())
		}
	}
}

// Review R3-003: the discarded and write-failed paths of the shared helper, for every outcome.
func TestObserverSeesADiscardedOutcomeForEveryKindOfResult(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result error
		opts   []relevo.Option
		reason string
	}{
		{"retry", errBoom, nil, relevo.ReasonRetry},
		{"dead", relevo.ErrPermanent, nil, relevo.ReasonDead},
		{"unavailable", relevo.ErrUnavailable, nil, relevo.ReasonUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			freshTable(t)
			id := publishOne(t)
			rec := &recorder{}
			r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
				requeue(t, id)
				return tc.result
			}), append(tc.opts, relevo.WithObserver(rec))...)
			runOnce(t, r)
			sameKinds(t, rec.kinds(), relevo.KindClaimed, relevo.KindDiscarded)
			if o := rec.one(t, relevo.KindDiscarded); o.Reason != tc.reason {
				t.Fatalf("discarded = %+v, want reason %q", o, tc.reason)
			}
		})
	}
}

func TestObserverSeesADeadOutcomeThatCouldNotBeWritten(t *testing.T) {
	freshTable(t)
	publishOne(t)
	ctx := context.Background()
	if _, err := testPool.Exec(ctx, `
		CREATE OR REPLACE FUNCTION relevo_test_block_dead() RETURNS trigger AS $$
		BEGIN RAISE EXCEPTION 'simulated write failure'; END $$ LANGUAGE plpgsql;
		CREATE TRIGGER relevo_test_block_d BEFORE UPDATE ON relevo_outbox
		  FOR EACH ROW WHEN (NEW.status = 'DEAD') EXECUTE FUNCTION relevo_test_block_dead();`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = testPool.Exec(ctx, `DROP TRIGGER IF EXISTS relevo_test_block_d ON relevo_outbox`) })
	rec := &recorder{}
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error { return relevo.ErrPermanent }), relevo.WithObserver(rec))
	runOnce(t, r)
	sameKinds(t, rec.kinds(), relevo.KindClaimed, relevo.KindWriteFailed)
	if o := rec.one(t, relevo.KindWriteFailed); o.Reason != relevo.ReasonDead {
		t.Fatalf("write failed = %+v, want reason %q", o, relevo.ReasonDead)
	}
}
