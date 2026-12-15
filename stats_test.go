package relevo_test

import (
	"context"
	"testing"
	"time"

	"github.com/Ranta2025/relevo"
)

func TestStatsOnAnEmptyOutbox(t *testing.T) {
	freshTable(t)
	s, err := relevo.Stats(context.Background(), testPool)
	if err != nil {
		t.Fatal(err)
	}
	if s != (relevo.OutboxStats{}) {
		t.Fatalf("empty outbox: got %+v, want all zero (and a zero age, not an error)", s)
	}
}

func TestStatsCountsEveryStateAndTheOldestPendingAge(t *testing.T) {
	freshTable(t)
	ctx := context.Background()
	due1, due2, later, sent, dead := publishOne(t), publishOne(t), publishOne(t), publishOne(t), publishOne(t)
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := testPool.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`UPDATE relevo_outbox SET next_attempt_at = now() - interval '1 second' WHERE id IN ($1, $2)`, due1, due2)
	exec(`UPDATE relevo_outbox SET next_attempt_at = now() + interval '1 hour' WHERE id = $1`, later)
	exec(`UPDATE relevo_outbox SET status = 'SENT', sent_at = now() WHERE id = $1`, sent)
	exec(`UPDATE relevo_outbox SET status = 'DEAD', last_error = 'x' WHERE id = $1`, dead)
	// The oldest pending event is 10 minutes old; the SENT and DEAD ones are older and must not count.
	exec(`UPDATE relevo_outbox SET created_at = now() - interval '10 minutes' WHERE id = $1`, due1)
	exec(`UPDATE relevo_outbox SET created_at = now() - interval '2 hours' WHERE id IN ($1, $2)`, sent, dead)

	s, err := relevo.Stats(ctx, testPool)
	if err != nil {
		t.Fatal(err)
	}
	if s.Pending != 3 || s.Due != 2 || s.Dead != 1 {
		t.Fatalf("counts: got %+v, want Pending=3 Due=2 Dead=1", s)
	}
	if s.OldestPendingAge < 10*time.Minute || s.OldestPendingAge > 11*time.Minute {
		t.Fatalf("OldestPendingAge = %v, want about 10m (SENT and DEAD rows must not count)", s.OldestPendingAge)
	}
}

func TestMigrateCreatesTheDeadIndexSoStatsDoesNotScanTheTable(t *testing.T) {
	var n int
	err := testPool.QueryRow(context.Background(),
		`SELECT count(*) FROM pg_indexes WHERE tablename = 'relevo_outbox' AND indexname = 'relevo_outbox_dead'`).Scan(&n)
	if err != nil || n != 1 {
		t.Fatalf("relevo_outbox_dead index: count=%d err=%v", n, err)
	}
}
