# Relevo

[![ci](https://github.com/Ranta2025/relevo/actions/workflows/ci.yml/badge.svg)](https://github.com/Ranta2025/relevo/actions/workflows/ci.yml)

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

## Demo

```bash
go run ./cmd/relevo-demo     # needs Docker; about 20 seconds
```

It runs four failures against a real Postgres and prints what the library decides. Every line is read
back from the database and a scenario whose guarantee does not hold ends the program with an error.
This is its recorded output (event ids and the pid vary per run; two consecutive runs matched after
normalising them):

```text
Relevo demo: four failures, a real Postgres, and what the library decides.

setup     database    Postgres 16.16, outbox tables migrated
setup     relay       lease 6s, delivery timeout 1s, retry backoff 1s (event ids vary per run)

[1] the destination goes away: events wait, nothing is lost, no attempt is spent

app       publish     3 orders, committed with their data
link      cut         every delivery is refused (ErrUnavailable)
relay     tried       697a6b35  PENDING  attempts=0
relay     tried       6448c31b  PENDING  attempts=0
relay     tried       0bc6e391  PENDING  attempts=0
relay     result      0 delivered; an outage does not use up the retry budget
link      restored    waiting for the 1s wait after "unavailable" to pass
relay     retry       3 of 3 events SENT
check     ok          each event reached the destination exactly once

[2] delivered, but the database fails when recording it: redelivery, one effect

db        fault       writes that mark an event SENT now fail
receiver  delivery 1  first time: effect applied (email sent)
relay     recorded?   no: PENDING attempts=1, held by its lease (6s left), not marked DEAD
db        recovered   waiting 6s for the lease to expire (a real wait)
receiver  delivery 2  ProcessOnce: already handled, effect skipped
result    summary     2 deliveries, 1 effect, event SENT
check     ok          at-least-once delivery, exactly-once effect

[3] a worker process is killed (SIGKILL) while delivering: the lease returns the event

app       publish     1 order
worker    started     separate process, pid 2365161
worker    delivering  claimed the event and is inside Deliver
worker    killed      SIGKILL, no chance to record anything
db        event       PENDING attempts=1, leased for 6s more: nobody else may take it yet
relay B   right away  0 claimed: the lease still holds
relay B   after lease delivered after 6s: SENT attempts=2
check     ok          the event survived the death of its worker

[4] four workers share one table: every event goes out once

app       publish     200 orders in one transaction
relay     4 workers   200 distinct events delivered, most deliveries of one event: 1
check     ok          SKIP LOCKED: no event taken twice

all four guarantees held
```

What is real and what is simulated: the **SIGKILL** of a separate worker process, the **lease
waits** (6 seconds each), Postgres and the `FOR UPDATE SKIP LOCKED` claims are real. The destination
in scenario 1 is an in-process stand-in that refuses deliveries, and the database fault in scenario 2
is a trigger that makes the `SENT` update fail; neither is a real network or disk failure.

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

## Observability

Three pieces, all optional:

```go
// 1. A snapshot read from the database (correct with any number of relay processes).
st, _ := relevo.Stats(ctx, pool) // Pending, Due, Dead, OldestPendingAge

// 2. Hooks for every decision of the relay: claimed, sent, retry, dead, unavailable,
//    discarded by the fencing token, outcome write failed, claim failed, listener lost.
relay, _ := relevo.NewRelay(pool, d, relevo.WithObserver(myObserver))

// 3. Prometheus, in its own package so the core does not import it.
obs, _ := promobs.New(prometheus.DefaultRegisterer)
_ = promobs.RegisterStats(prometheus.DefaultRegisterer, pool)
relay, _ := relevo.NewRelay(pool, d, relevo.WithObserver(obs))
```

If you alert on one thing, alert on `relevo_outbox_oldest_pending_age_seconds`: it grows whether the
relay is down, slow or stuck on a failing destination. `relevo_outbox_dead > 0` means an event needs a
human. The observer runs on the delivery path, so it must be fast; a panic in it is caught and
never stops a delivery. Labels are `topic`, `outcome` and `reason`, never the event id.

## Dead events

An event that gives up ends `DEAD` with its last error. Look at them, then put back the ones that are
safe to resend (a `DEAD` event can mean "delivered but never recorded": check the receiver first):

```go
dead, _ := relevo.ListDead(ctx, pool, 50)     // oldest first; ID, Topic, Payload, LastError, Attempts
n, _ := relevo.Requeue(ctx, pool, dead[0].ID) // PENDING again, due now; returns how many it requeued
```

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
| `requeue.go` | `ListDead` and `Requeue` for dead events |
| `observer.go`, `stats.go` | `Observer` hooks and the `Stats` snapshot |
| `natsdeliver/` | JetStream `Deliverer` |
| `promobs/` | Prometheus metrics for the observer and the outbox gauges |
| `cmd/relevo-bench/` | load ramp that produced `docs/results.md` |
| `cmd/relevo-demo/` | the failure demo recorded above |
| `docs/` | `design.md` (how it works), `decisions.md`, `results.md` |

## Development

The tests start Postgres 16 (and NATS) in Docker with Testcontainers, so they need Docker and nothing
else:

```bash
go test -race ./...
```

Set `RELEVO_TEST_DSN` to use your own database; the tests `TRUNCATE` the outbox, so they refuse a
database whose name does not contain `test` unless `RELEVO_TEST_ALLOW_TRUNCATE=1`.

## License

[MIT](LICENSE).
