package relevo_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ranta2025/relevo"
)

type deliverFunc func(ctx context.Context, d relevo.Delivery) error

func (f deliverFunc) Deliver(ctx context.Context, d relevo.Delivery) error { return f(ctx, d) }

type rowState struct {
	Status    string
	Attempts  int
	LastError *string
	SentAt    *time.Time
}

func publishOne(t *testing.T) string {
	t.Helper()
	id, err := publishIn(t, relevo.Event{Topic: "order.created", Payload: json.RawMessage(`{"order":1}`)}, true)
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	return id
}

func state(t *testing.T, id string) rowState {
	t.Helper()
	var s rowState
	err := testPool.QueryRow(context.Background(),
		`SELECT status, attempts, last_error, sent_at FROM relevo_outbox WHERE id = $1`, id).
		Scan(&s.Status, &s.Attempts, &s.LastError, &s.SentAt)
	if err != nil {
		t.Fatalf("state: %v", err)
	}
	return s
}

func makeDue(t *testing.T) {
	t.Helper()
	if _, err := testPool.Exec(context.Background(),
		`UPDATE relevo_outbox SET next_attempt_at = now() - interval '1 second' WHERE status = 'PENDING'`); err != nil {
		t.Fatalf("makeDue: %v", err)
	}
}

// secondsUntilNext reports how far in the future the next attempt is scheduled.
func secondsUntilNext(t *testing.T, id string) float64 {
	t.Helper()
	var s float64
	err := testPool.QueryRow(context.Background(),
		`SELECT extract(epoch FROM next_attempt_at - now()) FROM relevo_outbox WHERE id = $1`, id).Scan(&s)
	if err != nil {
		t.Fatalf("secondsUntilNext: %v", err)
	}
	return s
}

func newRelay(t *testing.T, d relevo.Deliverer, opts ...relevo.Option) *relevo.Relay {
	t.Helper()
	base := []relevo.Option{
		relevo.WithRetry(10*time.Second, time.Hour, 3),
		relevo.WithUnavailableWait(5 * time.Second),
		relevo.WithConfirmDelays(0, 0),
	}
	r, err := relevo.NewRelay(testPool, d, append(base, opts...)...)
	if err != nil {
		t.Fatalf("NewRelay: %v", err)
	}
	return r
}

func runOnce(t *testing.T, r *relevo.Relay) int {
	t.Helper()
	n, err := r.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	return n
}

var errBoom = errors.New("boom")

func TestDeliversPendingEventAndMarksSent(t *testing.T) {
	freshTable(t)
	id := publishOne(t)

	var got relevo.Delivery
	r := newRelay(t, deliverFunc(func(_ context.Context, d relevo.Delivery) error { got = d; return nil }))

	if n := runOnce(t, r); n != 1 {
		t.Fatalf("delivered = %d, want 1", n)
	}
	s := state(t, id)
	if s.Status != "SENT" || s.Attempts != 1 || s.SentAt == nil || s.LastError != nil {
		t.Fatalf("state = %+v", s)
	}
	if got.ID != id || got.Topic != "order.created" || got.Attempt != 1 || string(got.Payload) != `{"order": 1}` {
		t.Fatalf("delivery = %+v (payload %s)", got, got.Payload)
	}
	if n := runOnce(t, r); n != 0 {
		t.Fatalf("a SENT event was delivered again (%d)", n)
	}
}

func TestFailsTwiceThenSucceedsWithBackoff(t *testing.T) {
	freshTable(t)
	id := publishOne(t)
	var calls int32
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		if atomic.AddInt32(&calls, 1) <= 2 {
			return errBoom
		}
		return nil
	}))

	runOnce(t, r)
	s := state(t, id)
	if s.Status != "PENDING" || s.Attempts != 1 || s.LastError == nil || !strings.Contains(*s.LastError, "boom") {
		t.Fatalf("after 1st failure: %+v", s)
	}
	if w := secondsUntilNext(t, id); w < 8 || w > 11 {
		t.Fatalf("1st backoff = %.1fs, want ~10s", w)
	}
	if n := runOnce(t, r); n != 0 { // not due yet: backoff holds it back
		t.Fatalf("event delivered before its backoff elapsed")
	}

	makeDue(t)
	runOnce(t, r)
	if w := secondsUntilNext(t, id); w < 18 || w > 21 {
		t.Fatalf("2nd backoff = %.1fs, want ~20s", w)
	}

	makeDue(t)
	if n := runOnce(t, r); n != 1 {
		t.Fatalf("3rd attempt delivered = %d", n)
	}
	s = state(t, id)
	if s.Status != "SENT" || s.Attempts != 3 || s.LastError != nil {
		t.Fatalf("final state = %+v", s)
	}
}

func TestBackoffIsCappedAtMax(t *testing.T) {
	freshTable(t)
	id := publishOne(t)
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error { return errBoom }),
		relevo.WithRetry(10*time.Second, 15*time.Second, 5))

	runOnce(t, r)
	makeDue(t)
	runOnce(t, r) // would be 20s uncapped
	if w := secondsUntilNext(t, id); w < 13 || w > 16 {
		t.Fatalf("capped backoff = %.1fs, want ~15s", w)
	}
}

func TestAlwaysFailingEndsDeadAtMaxAttempts(t *testing.T) {
	freshTable(t)
	id := publishOne(t)
	var calls int32
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		atomic.AddInt32(&calls, 1)
		return errBoom
	}))

	for i := 0; i < 5; i++ {
		makeDue(t)
		runOnce(t, r)
	}
	s := state(t, id)
	if s.Status != "DEAD" || s.Attempts != 3 || s.LastError == nil || !strings.Contains(*s.LastError, "boom") {
		t.Fatalf("state = %+v", s)
	}
	if calls != 3 {
		t.Fatalf("deliverer called %d times, want 3", calls)
	}
}

func TestPermanentErrorGoesDeadImmediately(t *testing.T) {
	freshTable(t)
	id := publishOne(t)
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		return fmt.Errorf("bad recipient: %w", relevo.ErrPermanent)
	}))

	runOnce(t, r)
	s := state(t, id)
	if s.Status != "DEAD" || s.Attempts != 1 || s.LastError == nil || !strings.Contains(*s.LastError, "bad recipient") {
		t.Fatalf("state = %+v", s)
	}
}

func TestUnavailableNeverSpendsAttempts(t *testing.T) {
	freshTable(t)
	id := publishOne(t)
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		return fmt.Errorf("not connected: %w", relevo.ErrUnavailable)
	}))

	for i := 0; i < 6; i++ { // twice the attempt budget
		makeDue(t)
		runOnce(t, r)
	}
	s := state(t, id)
	if s.Status != "PENDING" || s.Attempts != 0 {
		t.Fatalf("state = %+v, want PENDING with attempts 0", s)
	}
	if w := secondsUntilNext(t, id); w < 3 || w > 6 {
		t.Fatalf("unavailable wait = %.1fs, want ~5s", w)
	}
}

func TestAttemptCapIsCheckedBeforeDelivering(t *testing.T) {
	freshTable(t)
	id := publishOne(t)
	// A previous run spent every attempt but could not record the result.
	if _, err := testPool.Exec(context.Background(),
		`UPDATE relevo_outbox SET attempts = 3 WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	var calls int32
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		atomic.AddInt32(&calls, 1)
		return nil
	}))

	runOnce(t, r)
	s := state(t, id)
	if calls != 0 {
		t.Fatalf("deliverer called %d times for an exhausted event", calls)
	}
	if s.Status != "DEAD" || s.LastError == nil || *s.LastError != "max_attempts_exceeded" {
		t.Fatalf("state = %+v", s)
	}
}

func TestLeasedEventIsNotClaimedAgainUntilLeaseExpires(t *testing.T) {
	freshTable(t)
	id := publishOne(t)
	// State a crashed worker leaves behind: claimed (attempts 1), lease still running.
	if _, err := testPool.Exec(context.Background(),
		`UPDATE relevo_outbox SET attempts = 1, next_attempt_at = now() + interval '10 minutes' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	var calls int32
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		atomic.AddInt32(&calls, 1)
		return nil
	}))

	if n := runOnce(t, r); n != 0 || calls != 0 {
		t.Fatalf("leased event was claimed (n=%d calls=%d)", n, calls)
	}
	makeDue(t) // lease expires
	if n := runOnce(t, r); n != 1 {
		t.Fatalf("event not redelivered after lease expiry (n=%d)", n)
	}
	if s := state(t, id); s.Status != "SENT" || s.Attempts != 2 {
		t.Fatalf("state = %+v", s)
	}
}

func requeue(t *testing.T, id string) {
	t.Helper()
	if _, err := testPool.Exec(context.Background(),
		`UPDATE relevo_outbox SET attempts = 0, claims = claims + 1, last_error = NULL, next_attempt_at = now() WHERE id = $1`, id); err != nil {
		t.Fatalf("requeue: %v", err)
	}
}

func TestLateFailureOfAnOldAttemptIsDiscarded(t *testing.T) {
	freshTable(t)
	id := publishOne(t)
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		requeue(t, id) // the row changes while the delivery is in the air
		return errBoom
	}))

	runOnce(t, r)
	s := state(t, id)
	if s.Status != "PENDING" || s.Attempts != 0 || s.LastError != nil {
		t.Fatalf("late failure overwrote the requeued row: %+v", s)
	}
}

func TestLateSuccessOfAnOldAttemptIsDiscarded(t *testing.T) {
	freshTable(t)
	id := publishOne(t)
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		requeue(t, id)
		return nil
	}))

	if n := runOnce(t, r); n != 0 {
		t.Fatalf("discarded confirmation counted as delivered (%d)", n)
	}
	s := state(t, id)
	if s.Status != "PENDING" || s.Attempts != 0 || s.SentAt != nil {
		t.Fatalf("late success overwrote the requeued row: %+v", s)
	}
}

func TestConfirmationWriteFailureIsNotDeadAndRedeliversAfterLease(t *testing.T) {
	freshTable(t)
	id := publishOne(t)
	ctx := context.Background()
	if _, err := testPool.Exec(ctx, `
		CREATE OR REPLACE FUNCTION relevo_test_block_sent() RETURNS trigger AS $$
		BEGIN RAISE EXCEPTION 'simulated write failure'; END $$ LANGUAGE plpgsql;
		CREATE TRIGGER relevo_test_block BEFORE UPDATE ON relevo_outbox
		  FOR EACH ROW WHEN (NEW.status = 'SENT') EXECUTE FUNCTION relevo_test_block_sent();`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = testPool.Exec(ctx, `DROP TRIGGER IF EXISTS relevo_test_block ON relevo_outbox`)
	})

	var calls int32
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		atomic.AddInt32(&calls, 1)
		return nil
	}))

	runOnce(t, r)
	s := state(t, id)
	if calls != 1 {
		t.Fatalf("delivery repeated while only the write failed (%d calls)", calls)
	}
	if s.Status != "PENDING" || s.Attempts != 1 {
		t.Fatalf("delivered-but-unrecorded event must stay PENDING under its lease: %+v", s)
	}
	if w := secondsUntilNext(t, id); w < 60 {
		t.Fatalf("lease = %.0fs, want it to hold the row", w)
	}

	if _, err := testPool.Exec(ctx, `DROP TRIGGER relevo_test_block ON relevo_outbox`); err != nil {
		t.Fatal(err)
	}
	makeDue(t) // lease expires: at-least-once redelivery
	runOnce(t, r)
	if calls != 2 {
		t.Fatalf("expected one redelivery, got %d calls", calls)
	}
	if s := state(t, id); s.Status != "SENT" {
		t.Fatalf("state = %+v", s)
	}
}

func TestRedactorCleansLastError(t *testing.T) {
	freshTable(t)
	id := publishOne(t)
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		return errors.New("send to +5355501234 failed")
	}), relevo.WithRedactor(func(s string) string { return strings.ReplaceAll(s, "+5355501234", "[phone]") }))

	runOnce(t, r)
	s := state(t, id)
	if s.LastError == nil || strings.Contains(*s.LastError, "5355501234") || !strings.Contains(*s.LastError, "[phone]") {
		t.Fatalf("last_error = %v", s.LastError)
	}
}

func TestDelivererPanicCountsAsFailure(t *testing.T) {
	freshTable(t)
	id := publishOne(t)
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error { panic("kaboom") }))

	runOnce(t, r)
	s := state(t, id)
	if s.Status != "PENDING" || s.Attempts != 1 || s.LastError == nil || !strings.Contains(*s.LastError, "kaboom") {
		t.Fatalf("state = %+v", s)
	}
}

func TestNewRelayRejectsLeaseShorterThanBatchWork(t *testing.T) {
	d := deliverFunc(func(context.Context, relevo.Delivery) error { return nil })
	// 10 events x 30s per delivery can take 300s, but the lease is only 60s: rows would be
	// claimed again while still waiting their turn (the original project audit 4, S3).
	_, err := relevo.NewRelay(testPool, d,
		relevo.WithBatchSize(10), relevo.WithDeliverTimeout(30*time.Second), relevo.WithLease(time.Minute))
	if err == nil {
		t.Fatal("expected an error for lease < batch x timeout")
	}
	if _, err := relevo.NewRelay(testPool, d, relevo.WithBatchSize(0)); err == nil {
		t.Fatal("expected an error for batch size 0")
	}
	if _, err := relevo.NewRelay(testPool, nil); err == nil {
		t.Fatal("expected an error for a nil deliverer")
	}
}

func TestStartDeliversInBackgroundAndStopWaitsForInFlight(t *testing.T) {
	freshTable(t)
	id := publishOne(t)
	started := make(chan struct{})
	release := make(chan struct{})
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		close(started)
		<-release
		return nil
	}), relevo.WithStrategy(relevo.Poll(20*time.Millisecond)))

	r.Start(context.Background())
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("relay never picked the event up")
	}

	// A deadline shorter than the delivery: Stop reports it instead of hanging.
	short, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := r.Stop(short); err == nil {
		t.Fatal("Stop returned nil while a delivery was still running")
	}

	go func() { time.Sleep(100 * time.Millisecond); close(release) }()
	long, cancel2 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel2()
	if err := r.Stop(long); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if s := state(t, id); s.Status != "SENT" {
		t.Fatalf("in-flight delivery was not recorded before Stop returned: %+v", s)
	}
}

func TestConcurrentStopDoesNotPanic(t *testing.T) {
	freshTable(t)
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error { return nil }),
		relevo.WithStrategy(relevo.Poll(5*time.Millisecond)))
	r.Start(context.Background())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	errs := make(chan error, 16)
	for i := 0; i < 16; i++ {
		go func() { errs <- r.Stop(ctx) }() // a double close would panic and fail the whole run
	}
	for i := 0; i < 16; i++ {
		if err := <-errs; err != nil {
			t.Fatalf("Stop: %v", err)
		}
	}
}

// Once Stop is requested the relay must not start another run, even when the poll ticker is
// already ready (a select picks among ready cases at random).
func TestStopPreventsNewClaimsWhileARunIsInFlight(t *testing.T) {
	for i := 0; i < 12; i++ {
		freshTable(t)
		first := publishOne(t)
		started := make(chan struct{})
		release := make(chan struct{})
		r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
			select {
			case <-started:
			default:
				close(started)
			}
			<-release
			return nil
		}), relevo.WithStrategy(relevo.Poll(5*time.Millisecond)), relevo.WithBatchSize(1))

		r.Start(context.Background())
		<-started
		second := publishOne(t)           // arrives after the first claim; only a new run could take it
		time.Sleep(20 * time.Millisecond) // let the ticker become ready
		stopped := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			stopped <- r.Stop(ctx)
		}()
		time.Sleep(20 * time.Millisecond) // Stop has closed the channel by now
		close(release)
		if err := <-stopped; err != nil {
			t.Fatalf("Stop: %v", err)
		}

		if s := state(t, first); s.Status != "SENT" {
			t.Fatalf("iteration %d: in-flight event not recorded: %+v", i, s)
		}
		if s := state(t, second); s.Attempts != 0 || s.Status != "PENDING" {
			t.Fatalf("iteration %d: relay claimed work after Stop was requested: %+v", i, s)
		}
	}
}
