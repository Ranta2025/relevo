package relevo_test

import (
	"context"
	"strings"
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
	// The SENT and DEAD ones are older and must not count.
	exec(`UPDATE relevo_outbox SET created_at = now() - interval '10 minutes' WHERE id = $1`, due1)
	// A retry waiting for its backoff is pending and counts for the age even though it is not due.
	exec(`UPDATE relevo_outbox SET created_at = now() - interval '25 minutes' WHERE id = $1`, later)
	exec(`UPDATE relevo_outbox SET created_at = now() - interval '2 hours' WHERE id IN ($1, $2)`, sent, dead)

	s, err := relevo.Stats(ctx, testPool)
	if err != nil {
		t.Fatal(err)
	}
	if s.Pending != 3 || s.Due != 2 || s.Dead != 1 {
		t.Fatalf("counts: got %+v, want Pending=3 Due=2 Dead=1", s)
	}
	if s.OldestPendingAge < 25*time.Minute || s.OldestPendingAge > 26*time.Minute {
		t.Fatalf("OldestPendingAge = %v, want about 25m: the oldest pending row is a retry that is not due yet, and SENT/DEAD rows must not count", s.OldestPendingAge)
	}
}

func TestMigrateCreatesAPartialDeadIndexSoStatsDoesNotScanTheTable(t *testing.T) {
	var def string
	err := testPool.QueryRow(context.Background(),
		`SELECT indexdef FROM pg_indexes WHERE tablename = 'relevo_outbox' AND indexname = 'relevo_outbox_dead'`).Scan(&def)
	if err != nil {
		t.Fatalf("relevo_outbox_dead index: %v", err)
	}
	if !strings.Contains(def, "(created_at)") || !strings.Contains(def, "'DEAD'") {
		t.Fatalf("index must be partial on status = 'DEAD' over created_at, got: %s", def)
	}
}
