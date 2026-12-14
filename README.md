# Relevo

Reliable event delivery for Go services that already use Postgres: publish an event **in the same
transaction as your data**, and Relevo delivers it later without losing it and without delivering it
twice by accident.

It started as the outbox that a private Node.js project runs for WhatsApp
messages, rewritten in Go and made generic: any destination sits behind a small `Deliverer`
interface.

> Status: built and tested, not yet used in production. Six slices of the library went through a
> native multi-lens code review that found and fixed five real defects; see
> [`odd/tasks/relevo-core.md`](odd/tasks/relevo-core.md), Log L8 to L18.

## Why

Two writes to two systems cannot be atomic. Save an order, then call an API: if the process dies in
between, the order exists and nobody was told. Call the API first, and a rollback announces an order
that never happened. The outbox pattern turns the second write into a row in your own transaction;
everything after that is the relay's job: claim, deliver, retry with backoff, give up into a visible
`DEAD` state, and never let two workers take the same event.

## Quickstart

```go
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
	relevo.WithStrategy(relevo.ListenNotify(4, 5*time.Second)),
	relevo.WithRetry(30*time.Second, 30*time.Minute, 8),
)
relay.Start(ctx)

// 4. On shutdown, wait for the deliveries in flight before closing the pool.
stop, cancel := context.WithTimeout(ctx, 30*time.Second)
defer cancel()
_ = relay.Stop(stop)
```

`emailSender` implements `Deliverer`; wrap `relevo.ErrUnavailable` when the destination is down (the
attempt is refunded) and `relevo.ErrPermanent` when retrying cannot help (straight to `DEAD`). The
snippet above is compiled by `go test` (`example_test.go`).

## Choosing a strategy

| You need | Use |
| --- | --- |
| A few events, seconds of latency are fine | `Poll(interval)` |
| More throughput than one worker | `PollWorkers(n, interval)` |
| Delivery faster than the poll interval | `ListenNotify(n, fallback)` |
| Fan-out to several services, replay, burst buffering | a broker `Deliverer`, e.g. `natsdeliver` (JetStream) |

On a laptop with a simulated 2 ms delivery: one worker saturates near 300 events/s, four near 1,100,
sixteen near 3,300; `ListenNotify` brings p50 latency from about 0.5 s (1 s poll) to 10 to 15 ms
without raising capacity; a broker did not raise throughput. Capacity is roughly `workers / (delivery
time + ~2 ms)`, so volume alone does not pick the strategy. Details, the limits of these numbers and
how to measure your own: [`docs/results.md`](docs/results.md) and [`docs/decisions.md`](docs/decisions.md).

## Guarantees

- **At-least-once, never silent loss.** A committed event is delivered or ends `DEAD` with its error.
- **Not exactly-once.** The receiver dedups: `relevo.ProcessOnce` in its own transaction, or the
  `Nats-Msg-Id` header on JetStream.
- **No ordering** between events.
- Every guarantee is a test: [`docs/decisions.md`](docs/decisions.md) lists each failure and the test
  that pins it (broker down, worker dies mid-delivery, confirmation lost, duplicate publish, ...).

## Non-goals

Not a broker, not a replacement for Kafka or RabbitMQ, no automatic strategy switching, no business
logic, no ordering, no exactly-once. It does not decide where events go or what they mean.

## Layout

| Path | What |
| --- | --- |
| `publish.go`, `migrate.go`, `event.go` | the outbox table and `Publish` |
| `relay.go` | claim, deliver, retry, `DEAD`, strategies, `Start`/`Stop` |
| `consumer.go` | `ProcessOnce` and `PurgeProcessed` for receivers |
| `natsdeliver/` | JetStream `Deliverer` |
| `cmd/relevo-bench/` | load ramp that produced `docs/results.md` |
| `docs/` | `design.md` (how it works), `decisions.md`, `results.md` |

## Development

The tests start Postgres 16 (and NATS) in Docker with Testcontainers, so they need Docker and nothing
else:

```bash
go test -race ./...
```

Set `RELEVO_TEST_DSN` to use your own database; the tests `TRUNCATE` the outbox, so they refuse a
database whose name does not contain `test` unless `RELEVO_TEST_ALLOW_TRUNCATE=1`.
