package relevo_test

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ranta2025/relevo"
)

// emailSender stands in for whatever the event must reach: an HTTP API, a broker, a function.
type emailSender struct{}

func (emailSender) Deliver(ctx context.Context, d relevo.Delivery) error {
	// d.ID is stable across retries: use it as the receiver's idempotency key.
	// Wrap relevo.ErrUnavailable when the destination is down (the attempt is refunded) and
	// relevo.ErrPermanent when retrying cannot help (the event goes straight to DEAD).
	return nil
}

// This example is compiled by `go test` (it has no Output comment, so it is not run); the README
// quickstart is a copy of it.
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
