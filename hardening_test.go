package relevo_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Ranta2025/relevo"
)

// Review L14: processed_at must be the insert time, not the transaction start, or a long receiver
// transaction can have its fresh mark purged.
func TestProcessedAtIsTheInsertTimeNotTheTransactionStart(t *testing.T) {
	freshConsumerTables(t)
	ctx := context.Background()
	tx, err := testPool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var start time.Time
	if err := tx.QueryRow(ctx, `SELECT now()`).Scan(&start); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `SELECT pg_sleep(1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := relevo.ProcessOnce(ctx, tx, "mailer", "evt-1"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	var at time.Time
	if err := testPool.QueryRow(ctx, `SELECT processed_at FROM relevo_processed`).Scan(&at); err != nil {
		t.Fatal(err)
	}
	if d := at.Sub(start); d < 900*time.Millisecond {
		t.Fatalf("processed_at is %v after the transaction start, want >= 1s (it carries the start time)", d)
	}
}

// Review L9 / R3-002: the lease must cover the outcome writes too, not only the deliveries.
func TestNewRelayLeaseCoversOutcomeWritesAndDefaultsStayValid(t *testing.T) {
	d := deliverFunc(func(context.Context, relevo.Delivery) error { return nil })
	// 10 x 30s of delivery fits 310s, but the outcome writes of 10 events do not.
	if _, err := relevo.NewRelay(testPool, d, relevo.WithBatchSize(10),
		relevo.WithDeliverTimeout(30*time.Second), relevo.WithLease(310*time.Second)); err == nil {
		t.Fatal("a lease that ignores outcome-write time was accepted")
	}
	if _, err := relevo.NewRelay(testPool, d); err != nil {
		t.Fatalf("default configuration rejected: %v", err)
	}
}

// Review L13: many producers publishing the same dedup key at once store one row and all get its id.
func TestConcurrentPublishOfTheSameDedupKeyStoresOneRow(t *testing.T) {
	freshTable(t)
	const n = 12
	ids := make([]string, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx := context.Background()
			tx, err := testPool.Begin(ctx)
			if err != nil {
				errs[i] = err
				return
			}
			defer func() { _ = tx.Rollback(ctx) }()
			id, err := relevo.Publish(ctx, tx, relevo.Event{Topic: "t", DedupKey: "k", Payload: json.RawMessage(`{}`)})
			if err != nil {
				errs[i] = err
				return
			}
			ids[i], errs[i] = id, tx.Commit(ctx)
		}(i)
	}
	wg.Wait()
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("publisher %d: %v", i, errs[i])
		}
		if ids[i] != ids[0] {
			t.Fatalf("publisher %d got id %s, want %s", i, ids[i], ids[0])
		}
	}
	if c := count(t); c != 1 {
		t.Fatalf("rows = %d, want 1", c)
	}
}

// Review L13 (R3-002 claimed a generic "no rows" error; observed behaviour is a retryable 40001).
// Under REPEATABLE READ, a dedup key committed by someone else after this transaction took its
// snapshot makes Publish fail with a serialization failure.
func TestPublishUnderRepeatableReadWithAConcurrentDuplicate(t *testing.T) {
	freshTable(t)
	ctx := context.Background()
	txA, err := testPool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = txA.Rollback(ctx) }()
	var c int
	if err := txA.QueryRow(ctx, `SELECT count(*) FROM relevo_outbox`).Scan(&c); err != nil { // snapshot taken
		t.Fatal(err)
	}
	first, err := publishIn(t, relevo.Event{Topic: "t", DedupKey: "k", Payload: json.RawMessage(`{}`)}, true)
	if err != nil {
		t.Fatal(err)
	}

	_, err = relevo.Publish(ctx, txA, relevo.Event{Topic: "t", DedupKey: "k", Payload: json.RawMessage(`{}`)})
	_ = first
	// Postgres refuses the insert with a serialization failure (40001): the standard "retry the
	// transaction" signal. Publish passes it through (wrapped) so callers can use their usual retry.
	var pg interface{ SQLState() string }
	if !errors.As(err, &pg) || pg.SQLState() != "40001" {
		t.Fatalf("err = %v, want a wrapped serialization failure (40001)", err)
	}
}

// Review L13 / R4: Migrate must not wait forever for the migration lock.
func TestMigrateGivesUpWaitingForTheLock(t *testing.T) {
	ctx := context.Background()
	if err := relevo.Migrate(ctx, testPool); err != nil {
		t.Fatal(err)
	}
	holder, err := testPool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Release()
	const key = 7261_0001 // the migration advisory lock
	if _, err := holder.Exec(ctx, `SELECT pg_advisory_lock($1)`, key); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = holder.Exec(ctx, `SELECT pg_advisory_unlock($1)`, key) }()

	restore := relevo.SetMigrateLockWait(300 * time.Millisecond)
	defer restore()

	done := make(chan error, 1)
	go func() { done <- relevo.Migrate(context.Background(), testPool) }() // no deadline of its own
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Migrate succeeded while another session held the lock")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Migrate is still waiting for the lock after 5s")
	}
}

// requeueDeadSQL is the statement docs/decisions.md gives operators to retry a DEAD event. It must
// bump claims (the fencing token) so a late write of the old delivery cannot apply to the new life.
const requeueDeadSQL = `UPDATE relevo_outbox
   SET status = 'PENDING', attempts = 0, claims = claims + 1,
       last_error = NULL, next_attempt_at = now(), updated_at = now()
 WHERE id = $1 AND status = 'DEAD'`

func TestDocumentedRequeueOfADeadEventDeliversItAgain(t *testing.T) {
	freshTable(t)
	id := publishOne(t)

	failing := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		return errors.Join(relevo.ErrPermanent, errBoom)
	}))
	runOnce(t, failing)
	if s := state(t, id); s.Status != "DEAD" {
		t.Fatalf("setup: state = %+v, want DEAD", s)
	}

	tag, err := testPool.Exec(context.Background(), requeueDeadSQL, id)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("documented requeue: rows=%d err=%v", tag.RowsAffected(), err)
	}
	if s := state(t, id); s.Status != "PENDING" || s.Attempts != 0 || s.LastError != nil {
		t.Fatalf("after requeue: %+v", s)
	}

	ok := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error { return nil }))
	if n := runOnce(t, ok); n != 1 {
		t.Fatalf("requeued event delivered %d times, want 1", n)
	}
	if s := state(t, id); s.Status != "SENT" {
		t.Fatalf("final state = %+v", s)
	}

	// The statement only touches DEAD events: a SENT one is left alone.
	if tag, err := testPool.Exec(context.Background(), requeueDeadSQL, id); err != nil || tag.RowsAffected() != 0 {
		t.Fatalf("requeue of a SENT event: rows=%d err=%v, want 0", tag.RowsAffected(), err)
	}
}
