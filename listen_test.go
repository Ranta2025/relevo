package relevo_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Ranta2025/relevo"
)

func listenConn(t *testing.T) *pgx.Conn {
	t.Helper()
	ctx := context.Background()
	c, err := pgx.Connect(ctx, testPool.Config().ConnString())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	if _, err := c.Exec(ctx, `LISTEN relevo_outbox`); err != nil {
		t.Fatalf("listen: %v", err)
	}
	return c
}

// waitNotify returns the payload of the next notification, or ok=false after d.
func waitNotify(c *pgx.Conn, d time.Duration) (string, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	n, err := c.WaitForNotification(ctx)
	if err != nil {
		return "", false
	}
	return n.Payload, true
}

func TestPublishNotifiesOnCommitOnly(t *testing.T) {
	freshTable(t)
	c := listenConn(t)

	if _, err := publishIn(t, relevo.Event{Topic: "rolled.back", Payload: json.RawMessage(`{}`)}, false); err != nil {
		t.Fatal(err)
	}
	if p, ok := waitNotify(c, 400*time.Millisecond); ok {
		t.Fatalf("a rolled-back publish notified (%q)", p)
	}

	if _, err := publishIn(t, relevo.Event{Topic: "order.created", DedupKey: "k", Payload: json.RawMessage(`{}`)}, true); err != nil {
		t.Fatal(err)
	}
	// The notification is only a wake-up: it carries no payload, so it leaks no topic to other
	// sessions and cannot hit Postgres' payload size limit.
	if p, ok := waitNotify(c, 3*time.Second); !ok || p != "" {
		t.Fatalf("committed publish: payload %q ok=%v, want an empty-payload notification", p, ok)
	}

	// A duplicate dedup key stores nothing new, so it has nothing to announce.
	if _, err := publishIn(t, relevo.Event{Topic: "order.created", DedupKey: "k", Payload: json.RawMessage(`{}`)}, true); err != nil {
		t.Fatal(err)
	}
	if p, ok := waitNotify(c, 400*time.Millisecond); ok {
		t.Fatalf("a duplicate publish notified (%q)", p)
	}
}

func startListening(t *testing.T, fallback time.Duration, workers int) (*relevo.Relay, func()) {
	t.Helper()
	r := newRelay(t, deliverFunc(func(context.Context, relevo.Delivery) error { return nil }),
		relevo.WithStrategy(relevo.ListenNotify(workers, fallback)), relevo.WithBatchSize(10))
	r.Start(context.Background())
	stop := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := r.Stop(ctx); err != nil {
			t.Fatalf("Stop: %v", err)
		}
	}
	return r, stop
}

func TestListenNotifyDeliversFarSoonerThanTheFallbackInterval(t *testing.T) {
	freshTable(t)
	_, stop := startListening(t, 30*time.Second, 1)
	defer stop()

	time.Sleep(300 * time.Millisecond) // let it start listening
	id := publishOne(t)
	start := time.Now()
	waitFor(t, "event SENT", func() bool { return state(t, id).Status == "SENT" })
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("delivery took %v with a 30s fallback: the notification did not wake the worker", d)
	}
}

func TestListenNotifyCatchesUpOnEventsPublishedBeforeItStarted(t *testing.T) {
	freshTable(t)
	id := publishOne(t) // published (and notified) while nobody listened
	_, stop := startListening(t, 30*time.Second, 1)
	defer stop()
	waitFor(t, "event SENT", func() bool { return state(t, id).Status == "SENT" })
}

func TestFallbackPollCatchesAnEventWhoseNotificationWasLost(t *testing.T) {
	freshTable(t)
	_, stop := startListening(t, 300*time.Millisecond, 1)
	defer stop()

	// Raw insert: no NOTIFY at all, as if the notification had been dropped.
	var id string
	if err := testPool.QueryRow(context.Background(),
		`INSERT INTO relevo_outbox (topic, payload) VALUES ('raw', '{}') RETURNING id`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "event SENT by the fallback poll", func() bool { return state(t, id).Status == "SENT" })
}

func TestListenNotifyDrainsABurstWithoutWaitingForTheFallback(t *testing.T) {
	freshTable(t)
	_, stop := startListening(t, 30*time.Second, 2)
	defer stop()

	time.Sleep(300 * time.Millisecond)
	publishMany(t, 200) // one transaction: a single notification, far more than one batch
	start := time.Now()
	waitFor(t, "200 events SENT", func() bool { return countStatus(t, "SENT") == 200 })
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("draining took %v: the relay processed one batch per wake-up", d)
	}
}

func TestListenNotifyReconnectsAfterTheListeningConnectionDies(t *testing.T) {
	freshTable(t)
	_, stop := startListening(t, 30*time.Second, 1)
	defer stop()
	time.Sleep(500 * time.Millisecond)

	var killed int
	if err := testPool.QueryRow(context.Background(),
		`SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
		  WHERE query ILIKE 'LISTEN relevo_outbox%' AND pid <> pg_backend_pid()`).Scan(&killed); err != nil || killed == 0 {
		t.Fatalf("could not find the listening backend (killed=%d err=%v)", killed, err)
	}

	id := publishOne(t) // fallback is 30s: only a reconnect can deliver this in time
	waitFor(t, "event SENT after reconnect", func() bool { return state(t, id).Status == "SENT" })
}

func TestStopReleasesTheListeningConnection(t *testing.T) {
	freshTable(t)
	_, stop := startListening(t, time.Second, 2)
	time.Sleep(300 * time.Millisecond)
	stop()
	waitFor(t, "no pool connection held", func() bool { return testPool.Stat().AcquiredConns() == 0 })
	var listeners int
	if err := testPool.QueryRow(context.Background(),
		`SELECT count(*) FROM pg_stat_activity WHERE query ILIKE 'LISTEN relevo_outbox%' AND pid <> pg_backend_pid()`).
		Scan(&listeners); err != nil || listeners != 0 {
		t.Fatalf("listening backends left after Stop: %d (%v)", listeners, err)
	}
}

func TestNewRelayRejectsInvalidListenNotify(t *testing.T) {
	d := deliverFunc(func(context.Context, relevo.Delivery) error { return nil })
	for _, s := range []relevo.Strategy{
		relevo.ListenNotify(0, time.Second),
		relevo.ListenNotify(1, 0),
	} {
		if _, err := relevo.NewRelay(testPool, d, relevo.WithStrategy(s)); err == nil {
			t.Fatal("invalid ListenNotify accepted")
		}
	}
}

// Review T6 (R1-001): a long topic used to make Publish fail because it was the NOTIFY payload.
func TestPublishAcceptsALongTopic(t *testing.T) {
	freshTable(t)
	long := strings.Repeat("t", 9000)
	if _, err := publishIn(t, relevo.Event{Topic: long, Payload: json.RawMessage(`{}`)}, true); err != nil {
		t.Fatalf("publish with a 9000-byte topic: %v", err)
	}
	if n := count(t); n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}
}
