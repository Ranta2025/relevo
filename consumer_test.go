package relevo_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ranta2025/relevo"
)

// freshConsumerTables migrates and empties the dedup table and a test "effect" table that stands
// in for the receiver's business write.
func freshConsumerTables(t *testing.T) {
	t.Helper()
	freshTable(t)
	ctx := context.Background()
	if _, err := testPool.Exec(ctx,
		`CREATE TABLE IF NOT EXISTS relevo_test_effect (n serial PRIMARY KEY, note text NOT NULL)`); err != nil {
		t.Fatalf("effect table: %v", err)
	}
	if _, err := testPool.Exec(ctx, `TRUNCATE relevo_processed, relevo_test_effect`); err != nil {
		t.Fatalf("truncate: %v", err)
	}
}

func countOf(t *testing.T, table string) int {
	t.Helper()
	var n int
	if err := testPool.QueryRow(context.Background(), `SELECT count(*) FROM `+table).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}

// receive runs one "receiver transaction": dedup mark plus effect, committed or rolled back.
func receive(t *testing.T, consumer, id string, commit bool) (applied bool, err error) {
	t.Helper()
	ctx := context.Background()
	tx, err := testPool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	first, err := relevo.ProcessOnce(ctx, tx, consumer, id)
	if err != nil {
		_ = tx.Rollback(ctx)
		return false, err
	}
	if first {
		if _, err := tx.Exec(ctx, `INSERT INTO relevo_test_effect (note) VALUES ($1)`, id); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("effect: %v", err)
		}
	}
	if !commit {
		_ = tx.Rollback(ctx)
		return first, nil
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	return first, nil
}

func TestProcessOnceAppliesTheEffectOnlyOnce(t *testing.T) {
	freshConsumerTables(t)

	first, err := receive(t, "mailer", "evt-1", true)
	if err != nil || !first {
		t.Fatalf("first call: first=%v err=%v", first, err)
	}
	second, err := receive(t, "mailer", "evt-1", true)
	if err != nil || second {
		t.Fatalf("duplicate: first=%v err=%v", second, err)
	}
	if n := countOf(t, "relevo_test_effect"); n != 1 {
		t.Fatalf("effects = %d, want 1", n)
	}
	if n := countOf(t, "relevo_processed"); n != 1 {
		t.Fatalf("marks = %d, want 1", n)
	}
}

func TestProcessOnceMarkAndEffectRollBackTogether(t *testing.T) {
	freshConsumerTables(t)

	if applied, err := receive(t, "mailer", "evt-1", false); err != nil || !applied {
		t.Fatalf("rolled-back call: applied=%v err=%v", applied, err)
	}
	if countOf(t, "relevo_processed") != 0 || countOf(t, "relevo_test_effect") != 0 {
		t.Fatal("rollback left a mark or an effect behind")
	}
	// The retry must still apply the effect, because the failed attempt left no mark.
	if applied, err := receive(t, "mailer", "evt-1", true); err != nil || !applied {
		t.Fatalf("retry: applied=%v err=%v", applied, err)
	}
	if n := countOf(t, "relevo_test_effect"); n != 1 {
		t.Fatalf("effects = %d, want 1", n)
	}
}

func TestProcessOnceConsumersAreIndependent(t *testing.T) {
	freshConsumerTables(t)

	for _, c := range []string{"mailer", "billing"} {
		if applied, err := receive(t, c, "evt-1", true); err != nil || !applied {
			t.Fatalf("%s: applied=%v err=%v", c, applied, err)
		}
	}
	if n := countOf(t, "relevo_test_effect"); n != 2 {
		t.Fatalf("effects = %d, want 2", n)
	}
}

func TestProcessOnceRejectsBlankInputAndLeavesTableUnchanged(t *testing.T) {
	cases := map[string][2]string{
		"blank consumer": {" ", "evt-1"},
		"blank id":       {"mailer", ""},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			freshConsumerTables(t)
			_, err := receive(t, c[0], c[1], true)
			if !errors.Is(err, relevo.ErrInvalidEvent) {
				t.Fatalf("err = %v, want ErrInvalidEvent", err)
			}
			if n := countOf(t, "relevo_processed"); n != 0 {
				t.Fatalf("rejected input left %d marks", n)
			}
		})
	}
}

func TestPurgeProcessedRemovesOnlyOldMarks(t *testing.T) {
	freshConsumerTables(t)
	ctx := context.Background()
	for _, id := range []string{"old", "fresh"} {
		if _, err := receive(t, "mailer", id, true); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := testPool.Exec(ctx,
		`UPDATE relevo_processed SET processed_at = now() - interval '2 days' WHERE event_id = 'old'`); err != nil {
		t.Fatal(err)
	}

	n, err := relevo.PurgeProcessed(ctx, testPool, 24*time.Hour)
	if err != nil || n != 1 {
		t.Fatalf("purged %d, err %v; want 1", n, err)
	}
	var left string
	if err := testPool.QueryRow(ctx, `SELECT event_id FROM relevo_processed`).Scan(&left); err != nil || left != "fresh" {
		t.Fatalf("remaining = %q (%v), want fresh", left, err)
	}
}

func TestPurgeProcessedRejectsNonPositiveDuration(t *testing.T) {
	freshConsumerTables(t)
	if _, err := receive(t, "mailer", "evt-1", true); err != nil {
		t.Fatal(err)
	}
	for _, d := range []time.Duration{0, -time.Hour} {
		if _, err := relevo.PurgeProcessed(context.Background(), testPool, d); err == nil {
			t.Fatalf("duration %s accepted", d)
		}
	}
	if n := countOf(t, "relevo_processed"); n != 1 {
		t.Fatalf("marks = %d, want 1", n)
	}
}

// The whole point: the relay may deliver twice (delivered but SENT not recorded), the receiver
// still applies the effect once.
func TestRedeliveryAfterLostConfirmationAppliesEffectOnce(t *testing.T) {
	freshConsumerTables(t)
	ctx := context.Background()
	id := publishOne(t)

	if _, err := testPool.Exec(ctx, `
		CREATE OR REPLACE FUNCTION relevo_test_block_sent() RETURNS trigger AS $$
		BEGIN RAISE EXCEPTION 'simulated write failure'; END $$ LANGUAGE plpgsql;
		CREATE TRIGGER relevo_test_block BEFORE UPDATE ON relevo_outbox
		  FOR EACH ROW WHEN (NEW.status = 'SENT') EXECUTE FUNCTION relevo_test_block_sent();`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = testPool.Exec(ctx, `DROP TRIGGER IF EXISTS relevo_test_block ON relevo_outbox`) })

	var calls int32
	r := newRelay(t, deliverFunc(func(ctx context.Context, d relevo.Delivery) error {
		atomic.AddInt32(&calls, 1)
		tx, err := testPool.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		first, err := relevo.ProcessOnce(ctx, tx, "mailer", d.ID)
		if err != nil {
			return err
		}
		if first {
			if _, err := tx.Exec(ctx, `INSERT INTO relevo_test_effect (note) VALUES ($1)`, d.ID); err != nil {
				return err
			}
		}
		return tx.Commit(ctx)
	}))

	runOnce(t, r)
	if s := state(t, id); s.Status != "PENDING" {
		t.Fatalf("setup: state = %+v", s)
	}
	if _, err := testPool.Exec(ctx, `DROP TRIGGER relevo_test_block ON relevo_outbox`); err != nil {
		t.Fatal(err)
	}
	makeDue(t)
	runOnce(t, r)

	if calls != 2 {
		t.Fatalf("deliverer calls = %d, want 2 (at-least-once)", calls)
	}
	if n := countOf(t, "relevo_test_effect"); n != 1 {
		t.Fatalf("effects = %d, want exactly 1 despite redelivery", n)
	}
	if s := state(t, id); s.Status != "SENT" {
		t.Fatalf("state = %+v", s)
	}
}
