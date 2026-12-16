package relevo_test

import (
	"context"
	"encoding/json"
	"log"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Ranta2025/relevo"
	"github.com/Ranta2025/relevo/natsdeliver"
	"github.com/Ranta2025/relevo/promobs"
)

// emailSender stands in for whatever the event must reach: an HTTP API, a broker, a function.
type emailSender struct{}

func (emailSender) Deliver(ctx context.Context, d relevo.Delivery) error {
	// d.ID is stable across retries: use it as the receiver's idempotency key.
	// Wrap relevo.ErrUnavailable when the destination is down (the attempt is refunded) and
	// relevo.ErrPermanent when retrying cannot help (the event goes straight to DEAD).
	// Any other error is retried with backoff.
	return nil
}

// This example is compiled by `go test` (it has no Output comment, so it is not run); it is the
// quickstart in README.md and docs/getting-started.md.
func Example() {
	ctx := context.Background()
	pool, _ := pgxpool.New(ctx, "postgres://user:pass@localhost/app")
	defer pool.Close()

	// 1. Create the outbox tables once per start (idempotent).
	_ = relevo.Migrate(ctx, pool)

	// 2. Publish inside the same transaction as your business change.
	tx, _ := pool.Begin(ctx)
	defer tx.Rollback(ctx)
	// ... INSERT INTO orders ...
	_, _ = relevo.Publish(ctx, tx, relevo.Event{
		Topic:    "order.created",
		DedupKey: "order-42", // optional: publishing the same key twice stores one event
		Payload:  json.RawMessage(`{"order": 42}`),
	})
	_ = tx.Commit(ctx)

	// 3. Run a relay that delivers committed events.
	relay, _ := relevo.NewRelay(pool, emailSender{},
		relevo.WithStrategy(relevo.ListenNotify(4, 5*time.Second)), // or Poll(5*time.Second), PollWorkers(4, time.Second)
		relevo.WithRetry(30*time.Second, 30*time.Minute, 8),        // backoff base, cap, attempts before DEAD
	)
	relay.Start(ctx)

	// 4. On shutdown, wait for the deliveries in flight before closing the pool.
	stop, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	_ = relay.Stop(stop)
}

// ExampleMigrate shows the one-time-per-start setup: Migrate creates the outbox tables if they
// do not exist and is safe to call on every process start.
func ExampleMigrate() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, "postgres://user:pass@localhost/app")
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	if err := relevo.Migrate(ctx, pool); err != nil {
		log.Fatal(err)
	}
}

// ExamplePublish shows the event row commits or rolls back with the business change.
func ExamplePublish() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, "postgres://user:pass@localhost/app")
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	tx, err := pool.Begin(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer tx.Rollback(ctx) // no-op after a successful Commit

	// ... INSERT INTO orders ... in the same transaction.
	if _, err := tx.Exec(ctx, `INSERT INTO orders (id) VALUES ($1)`, 42); err != nil {
		log.Fatal(err)
	}

	id, err := relevo.Publish(ctx, tx, relevo.Event{
		Topic:    "order.created",
		DedupKey: "order-42", // optional: the same (Topic, DedupKey) stores one event
		Payload:  json.RawMessage(`{"order": 42}`),
	})
	if err != nil {
		log.Fatal(err)
	}
	_ = id // the event id; also Delivery.ID on the receiver side

	if err := tx.Commit(ctx); err != nil {
		log.Fatal(err)
	}
}

// ExampleNewRelay shows constructing, starting and stopping a relay.
func ExampleNewRelay() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, "postgres://user:pass@localhost/app")
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	relay, err := relevo.NewRelay(pool, emailSender{},
		relevo.WithStrategy(relevo.ListenNotify(4, 5*time.Second)),
		relevo.WithRetry(30*time.Second, 30*time.Minute, 8),
		relevo.WithBatchSize(10),
	)
	if err != nil {
		log.Fatal(err)
	}
	relay.Start(ctx)

	stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := relay.Stop(stopCtx); err != nil {
		log.Fatal(err)
	}
}

// orderReceiver is a Deliverer that applies its effect once per event id, in the same transaction
// as the dedup mark.
type orderReceiver struct{ pool *pgxpool.Pool }

func (r orderReceiver) Deliver(ctx context.Context, d relevo.Delivery) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	first, err := relevo.ProcessOnce(ctx, tx, "mailer", d.ID)
	if err != nil {
		return err
	}
	if first {
		if _, err := tx.Exec(ctx, `INSERT INTO sent_emails (event_id) VALUES ($1)`, d.ID); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// ExampleProcessOnce shows receiver-side deduplication: the mark and the effect commit or roll
// back together, so a redelivery finds the mark and skips the effect.
func ExampleProcessOnce() {
	pool, err := pgxpool.New(context.Background(), "postgres://user:pass@localhost/app")
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	var _ relevo.Deliverer = orderReceiver{pool: pool}
}

// ExamplePurgeProcessed shows trimming old dedup marks. Keep olderThan well above the longest
// time an event can still be redelivered (lease plus retry window).
func ExamplePurgeProcessed() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, "postgres://user:pass@localhost/app")
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	deleted, err := relevo.PurgeProcessed(ctx, pool, 7*24*time.Hour)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("purged %d processed marks", deleted)
}

// ExampleNewRelay_nats shows delivering to NATS JetStream through natsdeliver.
func ExampleNewRelay_nats() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, "postgres://user:pass@localhost/app")
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	nc, err := nats.Connect(nats.DefaultURL)
	if err != nil {
		log.Fatal(err)
	}
	defer nc.Close()

	js, err := jetstream.New(nc)
	if err != nil {
		log.Fatal(err)
	}

	// The stream that captures the mapped subjects must exist in JetStream; create it with the
	// JetStream API. Its Duplicates window must be longer than the relay's lease plus backoff.
	deliverer := natsdeliver.New(js,
		natsdeliver.WithSubject(func(topic string) string { return "events." + topic }),
		natsdeliver.WithPublishTimeout(5*time.Second),
	)

	relay, err := relevo.NewRelay(pool, deliverer,
		relevo.WithStrategy(relevo.ListenNotify(4, 5*time.Second)),
	)
	if err != nil {
		log.Fatal(err)
	}
	relay.Start(ctx)

	stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := relay.Stop(stopCtx); err != nil {
		log.Fatal(err)
	}
}

// ExampleStats reads a snapshot of the outbox from the database.
func ExampleStats() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, "postgres://user:pass@localhost/app")
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	st, err := relevo.Stats(ctx, pool)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("pending=%d due=%d dead=%d oldest=%s", st.Pending, st.Due, st.Dead, st.OldestPendingAge)
}

// ExampleListDead lists DEAD events, oldest first, for inspection before requeueing.
func ExampleListDead() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, "postgres://user:pass@localhost/app")
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	dead, err := relevo.ListDead(ctx, pool, 50)
	if err != nil {
		log.Fatal(err)
	}
	for _, d := range dead {
		log.Printf("%s %s attempts=%d error=%q died=%s", d.ID, d.Topic, d.Attempts, d.LastError, d.DiedAt)
	}
}

// ExampleRequeue puts a DEAD event back in the queue. Check the receiver first: DEAD can mean
// "delivered but never recorded".
func ExampleRequeue() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, "postgres://user:pass@localhost/app")
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	dead, err := relevo.ListDead(ctx, pool, 1)
	if err != nil {
		log.Fatal(err)
	}
	if len(dead) == 0 {
		return
	}
	n, err := relevo.Requeue(ctx, pool, dead[0].ID)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("requeued %d events", n)
}

// ExampleObserverFunc shows a lightweight observer. It runs on the delivery path, so it must be
// fast and must not block.
func ExampleObserverFunc() {
	obs := relevo.ObserverFunc(func(o relevo.Observation) {
		log.Printf("kind=%s topic=%s attempt=%d reason=%s", o.Kind, o.Topic, o.Attempt, o.Reason)
	})
	// Pass it with relevo.WithObserver(obs).
	_ = obs
}

// ExampleWithRedactor shows cleaning error text before it reaches last_error or the log.
func ExampleWithRedactor() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, "postgres://user:pass@localhost/app")
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	relay, err := relevo.NewRelay(pool, emailSender{},
		relevo.WithRedactor(func(s string) string {
			return strings.ReplaceAll(s, "+5355501234", "[phone]")
		}),
	)
	if err != nil {
		log.Fatal(err)
	}
	_ = relay
}

// ExampleNewRelay_prometheus shows the optional promobs adapter: observer counters and latency
// plus the outbox gauges read from the database on each scrape.
func ExampleNewRelay_prometheus() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, "postgres://user:pass@localhost/app")
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	reg := prometheus.DefaultRegisterer
	obs, err := promobs.New(reg)
	if err != nil {
		log.Fatal(err)
	}
	if err := promobs.RegisterStats(reg, pool); err != nil {
		log.Fatal(err)
	}

	relay, err := relevo.NewRelay(pool, emailSender{}, relevo.WithObserver(obs))
	if err != nil {
		log.Fatal(err)
	}
	_ = relay
}
