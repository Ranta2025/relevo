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

// Wiring check: after every good reconnection the schedule starts again from the first wait. If it
// did not, the fourth kill below would wait about 4 s instead of about 0.5 s.
func TestListenerBackoffResetsAfterEachSuccessfulReconnection(t *testing.T) {
	freshTable(t)
	_, stop := startListening(t, 30*time.Second, 1)
	defer stop()
	time.Sleep(500 * time.Millisecond)

	for i := 1; i <= 4; i++ {
		var killed int
		if err := testPool.QueryRow(context.Background(),
			`SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
			  WHERE query ILIKE 'LISTEN relevo_outbox%' AND pid <> pg_backend_pid()`).Scan(&killed); err != nil || killed == 0 {
			t.Fatalf("kill #%d: could not find the listening backend (killed=%d err=%v)", i, killed, err)
		}
		start := time.Now()
		waitFor(t, "the listener to reconnect", func() bool {
			var n int
			_ = testPool.QueryRow(context.Background(),
				`SELECT count(*) FROM pg_stat_activity WHERE query ILIKE 'LISTEN relevo_outbox%' AND pid <> pg_backend_pid()`).Scan(&n)
			return n > 0
		})
		if d := time.Since(start); d > 2500*time.Millisecond {
			t.Fatalf("reconnection #%d took %v: the backoff did not reset after the previous good connection", i, d)
		}
		time.Sleep(200 * time.Millisecond)
	}
}
