package relevo_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/Ranta2025/relevo"
)

func killEvent(t *testing.T, id, reason string) {
	t.Helper()
	if _, err := testPool.Exec(context.Background(),
		`UPDATE relevo_outbox SET status = 'DEAD', attempts = 3, claims = 3, last_error = $2 WHERE id = $1`, id, reason); err != nil {
		t.Fatal(err)
	}
}

func TestRequeuePutsADeadEventBackAndItIsDelivered(t *testing.T) {
	freshTable(t)
	id := publishOne(t)
	killEvent(t, id, "destination said no")
	ctx := context.Background()

	n, err := relevo.Requeue(ctx, testPool, id)
	if err != nil || n != 1 {
		t.Fatalf("Requeue = %d, %v; want 1, nil", n, err)
	}
	s := state(t, id)
	if s.Status != "PENDING" || s.Attempts != 0 || s.LastError != nil {
		t.Fatalf("after Requeue: %+v, want PENDING, attempts 0, no last error", s)
	}
	var claims int
	if err := testPool.QueryRow(ctx, `SELECT claims FROM relevo_outbox WHERE id = $1`, id).Scan(&claims); err != nil || claims != 4 {
		t.Fatalf("claims = %d (err %v), want 4: the fencing token must move so a late old outcome is discarded", claims, err)
	}
	if w := secondsUntilNext(t, id); w > 1 {
		t.Fatalf("next attempt in %.1fs, want it due now", w)
	}

	var delivered int
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error { delivered++; return nil }))
	runOnce(t, r)
	if delivered != 1 || state(t, id).Status != "SENT" {
		t.Fatalf("delivered %d times, state %+v: a requeued event must be delivered and recorded as SENT", delivered, state(t, id))
	}
}

func TestRequeueIgnoresEventsThatAreNotDead(t *testing.T) {
	freshTable(t)
	ctx := context.Background()
	pending, sent := publishOne(t), publishOne(t)
	if _, err := testPool.Exec(ctx, `UPDATE relevo_outbox SET status='SENT', sent_at=now() WHERE id=$1`, sent); err != nil {
		t.Fatal(err)
	}
	var before [2]string
	snap := func() (out [2]string) {
		for i, id := range []string{pending, sent} {
			if err := testPool.QueryRow(ctx,
				`SELECT concat_ws('|', status, attempts, claims, coalesce(last_error,''), next_attempt_at, updated_at) FROM relevo_outbox WHERE id=$1`, id).Scan(&out[i]); err != nil {
				t.Fatal(err)
			}
		}
		return
	}
	before = snap()

	n, err := relevo.Requeue(ctx, testPool, pending, sent, "00000000-0000-0000-0000-000000000000")
	if err != nil || n != 0 {
		t.Fatalf("Requeue = %d, %v; want 0, nil for PENDING, SENT and unknown ids", n, err)
	}
	if after := snap(); after != before {
		t.Fatalf("rows changed:\nbefore %v\nafter  %v", before, after)
	}
}

func TestRequeueWithNoIDsOrABadIDDoesNothing(t *testing.T) {
	freshTable(t)
	id := publishOne(t)
	killEvent(t, id, "x")
	ctx := context.Background()

	if n, err := relevo.Requeue(ctx, testPool); err != nil || n != 0 {
		t.Fatalf("Requeue() = %d, %v; want 0, nil", n, err)
	}
	if n, err := relevo.Requeue(ctx, testPool, id, "not-a-uuid"); err == nil || n != 0 {
		t.Fatalf("Requeue with a malformed id = %d, %v; want 0 and an error", n, err)
	}
	if s := state(t, id); s.Status != "DEAD" {
		t.Fatalf("a failed Requeue must leave every event as it was: %+v", s)
	}
}

func TestRequeueJoinsATransaction(t *testing.T) {
	freshTable(t)
	id := publishOne(t)
	killEvent(t, id, "x")
	ctx := context.Background()

	tx, err := testPool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := relevo.Requeue(ctx, tx, id); err != nil || n != 1 {
		t.Fatalf("Requeue in tx = %d, %v", n, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if s := state(t, id); s.Status != "DEAD" {
		t.Fatalf("rolled-back Requeue must not apply: %+v", s)
	}
}

func TestRequeueWakesAListenNotifyRelayAtOnce(t *testing.T) {
	freshTable(t)
	id := publishOne(t)
	killEvent(t, id, "x")
	delivered := make(chan struct{}, 1)
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error {
		select {
		case delivered <- struct{}{}:
		default:
		}
		return nil
	}), relevo.WithStrategy(relevo.ListenNotify(1, time.Hour))) // the fallback poll would take an hour
	r.Start(context.Background())
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = r.Stop(sctx)
	}()
	waitFor(t, "the listener to connect", func() bool { return len(listenerPIDs(t)) > 0 })

	if n, err := relevo.Requeue(context.Background(), testPool, id); err != nil || n != 1 {
		t.Fatalf("Requeue = %d, %v", n, err)
	}
	select {
	case <-delivered:
	case <-time.After(5 * time.Second):
		t.Fatal("a ListenNotify relay did not wake up for the requeued event")
	}
}

func TestListDeadReturnsOnlyDeadEventsOldestFirstWithinTheLimit(t *testing.T) {
	freshTable(t)
	ctx := context.Background()
	first, second, third, alive := publishOne(t), publishOne(t), publishOne(t), publishOne(t)
	for i, id := range []string{first, second, third} {
		killEvent(t, id, "reason "+id[:4])
		if _, err := testPool.Exec(ctx,
			`UPDATE relevo_outbox SET created_at = now() - make_interval(mins => $2) WHERE id = $1`, id, 30-i*10); err != nil {
			t.Fatal(err)
		}
	}
	_ = alive

	got, err := relevo.ListDead(ctx, testPool, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].ID != first || got[1].ID != second {
		t.Fatalf("ListDead(limit 2) = %+v, want [%s %s] oldest first, without the PENDING one", got, first, second)
	}
	d := got[0]
	if d.Topic != "order.created" || d.Attempts != 3 || d.LastError != "reason "+first[:4] || d.CreatedAt.IsZero() || d.DiedAt.IsZero() {
		t.Fatalf("dead event fields: %+v", d)
	}
	var p map[string]int
	if err := json.Unmarshal(d.Payload, &p); err != nil || p["order"] != 1 {
		t.Fatalf("payload = %s (%v)", d.Payload, err)
	}

	all, err := relevo.ListDead(ctx, testPool, 0)
	if err != nil || len(all) != 3 {
		t.Fatalf("ListDead(limit 0) = %d events, %v; want all 3 (0 means no limit)", len(all), err)
	}
}

func TestListDeadOnAnOutboxWithNoDeadEvents(t *testing.T) {
	freshTable(t)
	publishOne(t)
	got, err := relevo.ListDead(context.Background(), testPool, 10)
	if err != nil || len(got) != 0 {
		t.Fatalf("ListDead = %v, %v; want empty", got, err)
	}
}

// Review R3-001: the variadic contract. Several DEAD ids in one call, a repeated id, and a mix
// with a live event: only the distinct DEAD rows are requeued and counted.
func TestRequeueHandlesABatchWithDuplicatesAndMixedStates(t *testing.T) {
	freshTable(t)
	a, b, c, alive := publishOne(t), publishOne(t), publishOne(t), publishOne(t)
	for _, id := range []string{a, b, c} {
		killEvent(t, id, "x")
	}
	n, err := relevo.Requeue(context.Background(), testPool, a, b, a, alive, c)
	if err != nil || n != 3 {
		t.Fatalf("Requeue = %d, %v; want 3 (a, b, c once each; the live event ignored)", n, err)
	}
	for _, id := range []string{a, b, c} {
		if s := state(t, id); s.Status != "PENDING" || s.Attempts != 0 || s.LastError != nil {
			t.Fatalf("%s: %+v", id, s)
		}
	}
	var claims int
	if err := testPool.QueryRow(context.Background(), `SELECT claims FROM relevo_outbox WHERE id = $1`, a).Scan(&claims); err != nil || claims != 4 {
		t.Fatalf("a repeated id must be bumped once: claims = %d (err %v), want 4", claims, err)
	}
}
