# Relevo

[![ci](https://github.com/Ranta2025/relevo/actions/workflows/ci.yml/badge.svg)](https://github.com/Ranta2025/relevo/actions/workflows/ci.yml)

Reliable event delivery for Go services that already use PostgreSQL. Publish an event **in the same
transaction as your data**, and Relevo delivers it later without losing it: at-least-once, with
retries and backoff, a visible `DEAD` state for events that need a human, and no two workers taking
the same event.

The alternative is two writes to two systems: save an order, then call an API, and a crash in
between loses the notification or announces a change that rolled back. Relevo turns the second write
into an outbox row in your transaction; the relay claims committed rows, delivers them, records the
outcome and gives up into `DEAD` when delivery cannot succeed.

Status: built and tested, not yet used in production. Review history is in
[`odd/tasks/relevo-core.md`](odd/tasks/relevo-core.md).

## Install

```bash
go get github.com/Ranta2025/relevo
```

The optional packages are `github.com/Ranta2025/relevo/natsdeliver` (NATS JetStream `Deliverer`) and
`github.com/Ranta2025/relevo/promobs` (Prometheus metrics). You need a Go module and a PostgreSQL
database; `Migrate` creates the tables it uses (`jsonb`, `gen_random_uuid()`, `pg_notify` and
`FOR UPDATE SKIP LOCKED`). The tests and demo use PostgreSQL 16 (and NATS 2.10 for the NATS tests).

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
	relevo.WithStrategy(relevo.ListenNotify(4, 5*time.Second)), // or Poll(5*time.Second), PollWorkers(4, time.Second)
	relevo.WithRetry(30*time.Second, 30*time.Minute, 8),        // backoff base, cap, attempts before DEAD
)
relay.Start(ctx)

// 4. On shutdown, wait for the deliveries in flight before closing the pool.
stop, cancel := context.WithTimeout(ctx, 30*time.Second)
defer cancel()
_ = relay.Stop(stop)
```

`emailSender` implements `Deliverer` (`Deliver(ctx, relevo.Delivery) error`). Wrap
`relevo.ErrUnavailable` when the destination is down (the attempt is refunded, so an outage does not
burn the retry budget) and `relevo.ErrPermanent` when retrying cannot help (straight to `DEAD`). Any
other error is retried with backoff. The snippet is compiled by `go test` as `Example` in
[`example_test.go`](example_test.go). The full tutorial is
[`docs/getting-started.md`](docs/getting-started.md).

## Documentation map

| Document | What it covers |
| --- | --- |
| [`docs/getting-started.md`](docs/getting-started.md) | Tutorial from zero: `Migrate`, `Publish` inside the transaction, a `Deliverer`, `Relay` start/stop, receiver deduplication with `ProcessOnce`, and NATS JetStream with `natsdeliver`. |
| [`docs/api.md`](docs/api.md) | Reference of every exported identifier of `relevo`, `natsdeliver` and `promobs`: signatures, defaults, errors, concurrency and when to use it. |
| [`docs/operations.md`](docs/operations.md) | Running in production: every option and default, the lease rule, pool sizing, several processes, graceful shutdown, `Stats`/`Observer`/Prometheus metrics and alerts, the dead-event runbook, migrations, security and troubleshooting. |
| [`docs/design.md`](docs/design.md) | Why the design is this way: problem, data model, claim protocol, state machine and the rules the audits taught. |
| [`docs/decisions.md`](docs/decisions.md) | How to choose a strategy, what each piece prevents, the failure catalogue with the test that pins each row, guarantees and known limits. |
| [`docs/results.md`](docs/results.md) | Measured benchmark results from one laptop with simulated delivery, and what those numbers do not show. |

## Guarantees and non-goals

- **At-least-once, never silent loss.** An event committed with your transaction is delivered, or
  ends `DEAD` with its error. Delivery is **not exactly-once**: make the receiver idempotent with
  `ProcessOnce` in its own transaction, or use the `Nats-Msg-Id` duplicate window on JetStream.
- **No ordering.** With several workers events are not delivered in publish order, and even with one
  worker a retried event goes behind newer ones.
- **`DEAD` needs a human.** A dead event may mean "never delivered" or "delivered but never
  recorded"; inspect it with `ListDead` and check the receiver before `Requeue` (see
  [`docs/operations.md`](docs/operations.md#dead-event-runbook)).
- **Every guarantee is a test.** The failure catalogue in
  [`docs/decisions.md`](docs/decisions.md#3-failure-catalogue) lists each failure mode and the test
  that pins it.
- **Not a broker and not a replacement for Kafka or RabbitMQ.** It does not do fan-out, replay or
  burst buffering by itself (a broker `Deliverer` such as `natsdeliver` can); it does not switch
  strategy automatically at runtime, does not contain business logic, and does not claim ordering or
  exactly-once delivery.

## Layout

| Path | What |
| --- | --- |
| `publish.go`, `migrate.go`, `event.go` | the outbox table and `Publish` |
| `relay.go` | claim, deliver, retry, `DEAD`, strategies, `Start`/`Stop` |
| `consumer.go` | `ProcessOnce` and `PurgeProcessed` for receivers |
| `requeue.go` | `ListDead` and `Requeue` for dead events |
| `observer.go`, `stats.go` | `Observer` hooks and the `Stats` snapshot |
| `natsdeliver/` | JetStream `Deliverer` |
| `promobs/` | Prometheus metrics for the observer and the outbox gauges |
| `cmd/relevo-bench/` | load ramp that produced `docs/results.md` |
| `cmd/relevo-demo/` | failure demo against a real Postgres |
| `example_test.go` | compiled examples mirrored in the documentation |
| `docs/` | getting started, API reference, operations, design, decisions, measured results |

## Development

The tests start PostgreSQL 16 (and NATS) in Docker with Testcontainers, so they need Docker and
nothing else:

```bash
go test -race ./...
```

Set `RELEVO_TEST_DSN` to use your own database; the tests `TRUNCATE` the outbox, so they refuse a
database whose name does not contain `test` unless `RELEVO_TEST_ALLOW_TRUNCATE=1`. The demo runs four
failure scenarios against a real Postgres and checks each one against the database:

```bash
go run ./cmd/relevo-demo     # needs Docker; about 20 seconds
```

## License

[MIT](LICENSE).
