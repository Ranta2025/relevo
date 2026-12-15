package relevo_test

import (
	"context"
	"testing"
	"time"

	"github.com/Ranta2025/relevo"
)

func TestListenDelayDoublesFromHalfASecondAndStopsAtThirtySeconds(t *testing.T) {
	want := map[int]time.Duration{
		0: 500 * time.Millisecond, 1: time.Second, 2: 2 * time.Second, 3: 4 * time.Second,
		4: 8 * time.Second, 5: 16 * time.Second, 6: 30 * time.Second, 7: 30 * time.Second,
		63: 30 * time.Second, 1000: 30 * time.Second, // no overflow on a long outage
		-1: 500 * time.Millisecond, // a nonsense attempt number falls back to the first wait
	}
	for n, d := range want {
		if got := relevo.ListenDelay(n); got != d {
			t.Errorf("ListenDelay(%d) = %v, want %v", n, got, d)
		}
	}
}

func TestJitterStaysWithinPlusMinusTwentyPercent(t *testing.T) {
	d := 10 * time.Second
	if got := relevo.Jittered(d, 0); got != 8*time.Second {
		t.Errorf("Jittered(r=0) = %v, want 8s", got)
	}
	if got := relevo.Jittered(d, 0.5); got != d {
		t.Errorf("Jittered(r=0.5) = %v, want 10s", got)
	}
	prev := time.Duration(0)
	for i := 0; i < 1000; i++ {
		got := relevo.Jittered(d, float64(i)/1000)
		if got < 8*time.Second || got >= 12*time.Second {
			t.Fatalf("Jittered(r=%v) = %v, outside [8s, 12s)", float64(i)/1000, got)
		}
		if got < prev {
			t.Fatalf("jitter is not monotonic in r at %d", i)
		}
		prev = got
	}
}

// listenerPIDs returns the backends currently holding the relay's LISTEN.
func listenerPIDs(t *testing.T) map[int]bool {
	t.Helper()
	rows, err := testPool.Query(context.Background(),
		`SELECT pid FROM pg_stat_activity WHERE query ILIKE 'LISTEN relevo_outbox%' AND pid <> pg_backend_pid()`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[int]bool{}
	for rows.Next() {
		var pid int
		if err := rows.Scan(&pid); err != nil {
			t.Fatal(err)
		}
		out[pid] = true
	}
	return out
}

// Wiring check: after every good reconnection the schedule starts again from the first wait. If it
// did not, the fourth kill below would wait about 4 s instead of about 0.5 s. The test follows the
// listener by backend pid (kill that pid, wait for a different one) instead of sleeping and counting.
func TestListenerBackoffResetsAfterEachSuccessfulReconnection(t *testing.T) {
	freshTable(t)
	_, stop := startListening(t, 30*time.Second, 1)
	defer stop()
	waitFor(t, "the listener to connect", func() bool { return len(listenerPIDs(t)) > 0 })

	for i := 1; i <= 4; i++ {
		before := listenerPIDs(t)
		if len(before) == 0 {
			t.Fatalf("kill #%d: no listening backend", i)
		}
		for pid := range before {
			var ok bool
			if err := testPool.QueryRow(context.Background(), `SELECT pg_terminate_backend($1)`, pid).Scan(&ok); err != nil || !ok {
				t.Fatalf("kill #%d: could not terminate backend %d (ok=%v err=%v)", i, pid, ok, err)
			}
		}
		start := time.Now()
		waitFor(t, "a new listening backend", func() bool {
			for pid := range listenerPIDs(t) {
				if !before[pid] {
					return true
				}
			}
			return false
		})
		if d := time.Since(start); d > 2500*time.Millisecond {
			t.Fatalf("reconnection #%d took %v: the backoff did not reset after the previous good connection", i, d)
		}
	}
}

// Review P2a (R4-jitter-exceeds-cap): jitter on top of the capped delay could reach 36 s.
func TestReconnectWaitNeverExceedsTheCapEvenWithJitter(t *testing.T) {
	for n := 0; n < 70; n++ {
		for _, r := range []float64{0, 0.25, 0.5, 0.75, 0.999999} {
			if got := relevo.ReconnectWait(n, r); got > 30*time.Second || got <= 0 {
				t.Fatalf("ReconnectWait(%d, %v) = %v, want within (0, 30s]", n, r, got)
			}
		}
	}
	if got := relevo.ReconnectWait(100, 0.999999); got != 30*time.Second {
		t.Fatalf("a long outage must wait exactly the cap at most: got %v", got)
	}
	if got := relevo.ReconnectWait(0, 0.5); got != 500*time.Millisecond {
		t.Fatalf("first wait with no jitter offset = %v, want 500ms", got)
	}
	if lo, hi := relevo.ReconnectWait(0, 0), relevo.ReconnectWait(0, 0.999999); lo >= hi {
		t.Fatalf("jitter must still spread the early waits: %v vs %v", lo, hi)
	}
}
