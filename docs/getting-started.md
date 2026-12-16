# Getting started

This guide starts from zero: it explains the problem Relevo solves, then builds a small working
setup one step at a time. Every Go snippet in this guide is compiled as an `Example` function in
[`example_test.go`](../example_test.go) (examples that need a database have no `Output` comment, so
they are compiled but not run). The snippets omit `package` and `import` declarations.

## The problem: two writes cannot be atomic

Your code changes its own data in Postgres and must also tell something else (send an email, call
an API, publish to a broker). Those are two separate systems, so there is no transaction covering
both:

- If the process crashes after committing, the change exists and the notification is lost.
- If the notification is sent before the transaction commits and the transaction rolls back,
  something is announced that never happened.
- If delivery fails, a naive retry loop either loses the event or hammers a broken destination.

The **outbox pattern** removes the second write from the request path. You store the event as a
row in the *same* Postgres transaction as the business change. A separate loop, the **relay**,
reads committed rows and delivers them. The row and the data commit or roll back together.

Relevo is a Go library that provides that outbox table, the relay, retries with backoff, a `DEAD`
state for events that cannot be delivered, and an idempotency helper for receivers. The host
application supplies the database transaction and a `Deliverer` (the code that sends the event).

The guarantee is **at-least-once delivery, never silent loss**: a committed event is delivered, or
it ends in `DEAD` with its error. Delivery is **not exactly-once**; the receiver must be ready for
a duplicate (this guide shows how with `ProcessOnce`). There is no ordering guarantee.

## Before you start

You need a Go module and a PostgreSQL database. Add the module to your project:

```bash
go get github.com/Ranta2025/relevo
```

The module path is `github.com/Ranta2025/relevo`. The optional packages are:

- `github.com/Ranta2025/relevo/natsdeliver` — a `Deliverer` for NATS JetStream.
- `github.com/Ranta2025/relevo/promobs` — Prometheus metrics.

Relevo creates its own tables (`relevo_outbox` and `relevo_processed`). The tests and demo use
PostgreSQL 16; the code relies on `jsonb`, `gen_random_uuid()`, `pg_notify`, and
`FOR UPDATE SKIP LOCKED`.

## Step 1: create the tables with `Migrate`

Call `Migrate` once on startup. It is idempotent (safe to call on every process start) and
serializes concurrent callers with a PostgreSQL advisory lock.

```go
ctx := context.Background()
pool, err := pgxpool.New(ctx, "postgres://user:pass@localhost/app")
if err != nil {
	log.Fatal(err)
}
defer pool.Close()

if err := relevo.Migrate(ctx, pool); err != nil {
	log.Fatal(err)
}
```

`Migrate` creates the outbox table, its indexes, and the receiver deduplication table if they do
not exist. It also adds the `claims` column to an outbox created by an older version. See
[Migrations](operations.md#migrations) for the upgrade note on large outboxes.

## Step 2: publish the event inside your business transaction

`Publish` takes your `pgx.Tx` and writes the event row inside it. If the transaction rolls back,
no event exists; if it commits, the event is durable with your data.

```go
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
```

Things to know about `Publish`:

- `Topic` is required and must not be blank. `Payload` is required, must be valid JSON, and is
  stored as `jsonb`. Payloads may not contain a NUL character (Postgres `jsonb` cannot store it):
  `Publish` returns `ErrInvalidEvent` and leaves your transaction usable.
- `DedupKey` is optional. Publishing the same `(Topic, DedupKey)` twice stores one row and returns
  the same event id. A repeated key keeps the **first** payload and ignores the new one, so use a
  key that identifies the content if the payload can change.
- When it inserts a new row, `Publish` is a wake-up hint for relays using `ListenNotify`: it sends
  a Postgres `NOTIFY` that fires only when the transaction commits (and is dropped on rollback). A
  duplicate dedup key inserts nothing and sends no notification.

## Step 3: implement a `Deliverer`

A `Deliverer` is one method: where the event goes. This stand-in represents an email sender or
any other destination.

```go
// emailSender stands in for whatever the event must reach: an HTTP API, a broker, a function.
type emailSender struct{}

func (emailSender) Deliver(ctx context.Context, d relevo.Delivery) error {
	// d.ID is stable across retries: use it as the receiver's idempotency key.
	// Wrap relevo.ErrUnavailable when the destination is down (the attempt is refunded) and
	// relevo.ErrPermanent when retrying cannot help (the event goes straight to DEAD).
	// Any other error is retried with backoff.
	return nil
}
```

What the relay does with the returned error:

| Returned error | Relay behaviour |
| --- | --- |
| `nil` | Marks the event `SENT`. |
| wraps `relevo.ErrPermanent` | Marks it `DEAD` immediately with `last_error` set (redacted). No retry. |
| wraps `relevo.ErrUnavailable` | Refunds the attempt, keeps it `PENDING`, schedules it after a fixed wait (default 30s). An outage does not burn the retry budget. |
| any other error (including a panic) | Schedules a retry with exponential backoff; after the attempt cap it becomes `DEAD`. |

`Delivery` carries `ID` (stable across retries; the event UUID), `Topic`, `Payload` (the stored
JSON) and `Attempt` (the attempt number of this delivery). A `Deliverer` must be safe for
concurrent use when you run more than one worker. One `Deliver` call is bounded by
`WithDeliverTimeout` (default 30s).

## Step 4: start and stop a relay

The relay claims due events from Postgres and calls your `Deliverer` one event at a time per
worker. `ListenNotify(4, 5*time.Second)` runs four workers and wakes them with the `NOTIFY` from
`Publish`, with a 5-second fallback poll underneath. `Poll` and `PollWorkers` are the other
strategies; see [Choosing a strategy](decisions.md#1-choosing-a-strategy).

```go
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
```

Defaults, in short: batch size 10, lease 10 minutes, delivery timeout 30s, retry base 30s with a
30-minute cap and 8 attempts before `DEAD`, unavailable wait 30s, strategy `Poll(5s)`, confirmation
write waits 100ms/300ms/900ms. `NewRelay` refuses configurations where
`batch size x per-event budget` would exceed the lease; [Operations](operations.md#configuration)
has the full table and the exact formula.

On shutdown, call `Stop` and wait for it before closing the pool; it stops claiming and waits for
the deliveries already in flight. See [Graceful shutdown](operations.md#graceful-shutdown).

## Step 5: handle duplicates on the receiver with `ProcessOnce`

Some duplicates are possible with at-least-once delivery: for example, the event was delivered but
the database write that marks it `SENT` failed, so the event waits out its lease and is delivered
again. The receiver's defence is `ProcessOnce`: call it in the same transaction as the receiver's
effect, and apply the effect only when it returns `first == true`.

```go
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
```

`consumer` (`"mailer"` above) names this receiver: two different consumers can each handle the
same event independently. If the transaction rolls back, the mark rolls back with the effect, so
the retry applies the effect. Dedup marks live in `relevo_processed`; trim old ones with
`PurgeProcessed`, keeping the age well above the longest redelivery window (lease plus retry
window):

```go
deleted, err := relevo.PurgeProcessed(ctx, pool, 7*24*time.Hour)
if err != nil {
	log.Fatal(err)
}
log.Printf("purged %d processed marks", deleted)
```

## Step 6: deliver to NATS JetStream with `natsdeliver`

`natsdeliver.New` wraps a `jetstream.JetStream` client as a `relevo.Deliverer`. It publishes each
event with the event id as `Nats-Msg-Id`, so a redelivered duplicate inside the stream's
`Duplicates` window is acknowledged and dropped. The library does not create the stream; create a
stream that captures your mapped subjects before starting the relay.

```go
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
```

The default subject is the topic itself; the default publish timeout is 5s. Error mapping is
deliberate: an unreachable broker is wrapped in `relevo.ErrUnavailable` (the attempt is refunded);
an oversized payload or bad subject is wrapped in `relevo.ErrPermanent` (straight to `DEAD`);
anything else, such as no stream capturing the subject, is a plain retryable error. The stream's
`Duplicates` window (2 minutes by default in NATS) must be longer than the relay's lease plus its
retry backoff, or make the receiver idempotent too with `ProcessOnce`; see the package reference in
[`docs/api.md`](api.md#package-natsdeliver).

## Next steps

- [API reference](api.md) — every exported identifier in `relevo`, `natsdeliver`, and `promobs`.
- [Operations guide](operations.md) — configuration, lease and pool sizing, running several
  processes, graceful shutdown, observability, dead events, migrations, security, troubleshooting.
- [Design](design.md) — data model and claim protocol.
- [Decisions](decisions.md) — how to choose a strategy and the failure catalogue.
- [Measured results](results.md) — benchmark numbers from one laptop with simulated delivery.
