# API reference

This reference covers every exported identifier of the three library packages:

- `github.com/Ranta2025/relevo` (the root package)
- `github.com/Ranta2025/relevo/natsdeliver`
- `github.com/Ranta2025/relevo/promobs`

The source of truth is the Go code; `go doc -all .`, `go doc -all ./natsdeliver` and
`go doc -all ./promobs` show the same signatures. Code examples are compiled in
[`example_test.go`](../example_test.go). Operational guidance (defaults in one table, lease rule,
pool sizing, metrics, runbook) is in [`operations.md`](operations.md).

## Package `relevo`

`relevo` stores events in the caller's Postgres transaction and delivers them reliably. The caller
runs `Migrate`, calls `Publish` inside its business transaction, and runs one or more `Relay`
instances with a `Deliverer`.

### Errors

```go
var ErrUnavailable = errors.New("relevo: destination unavailable")
var ErrPermanent = errors.New("relevo: permanent delivery failure")
var ErrInvalidEvent = errors.New("relevo: invalid event")
```

- **`ErrUnavailable`** — the destination cannot be reached right now. A `Deliverer` wraps it to
  tell the relay to refund the attempt and retry after a fixed wait (`WithUnavailableWait`,
  default 30s), so an outage does not burn the retry budget. Check with `errors.Is`.
- **`ErrPermanent`** — retrying cannot help. A `Deliverer` wraps it to send the event straight to
  `DEAD` on the current attempt, with `last_error` set. Check with `errors.Is`.
- **`ErrInvalidEvent`** — returned (wrapped) by `Publish` when the event cannot be stored, and by
  `ProcessOnce` for a blank consumer or delivery id. Check with `errors.Is`.

### Event and publishing

#### `type Event`

```go
type Event struct {
	Topic    string
	DedupKey string
	Payload  json.RawMessage
}
```

One fact to deliver.

- `Topic` is required and must not be blank after trimming spaces. It is the routing name passed
  to the `Deliverer`; `natsdeliver` maps it to a NATS subject.
- `DedupKey` is optional. Two publishes with the same `(Topic, DedupKey)` store a single event
  and return the same id. A repeated key keeps the **first** payload and silently ignores the new
  one: use a key that identifies the content, not just the entity, if the payload can change.
- `Payload` must be non-empty valid JSON and is stored as Postgres `jsonb`. It may not contain a
  NUL character anywhere in a string or object key (including nested values), because `jsonb`
  cannot store it; a literal escaped backslash followed by `u0000` is plain text and is accepted.

Under `REPEATABLE READ` or `SERIALIZABLE`, publishing a `DedupKey` that another transaction
committed after this transaction took its snapshot fails with a serialization failure (SQLSTATE
`40001`): retry the whole transaction, as for any other serialization failure. The error is
passed through wrapped so normal PostgreSQL retry handling works.

#### `func Publish`

```go
func Publish(ctx context.Context, tx pgx.Tx, e Event) (string, error)
```

Stores `e` in the caller's transaction and returns the event id (a UUID string). The row commits
or rolls back with the business change, so an event never exists for a change that did not happen
and is never lost for one that did. When `e.DedupKey` was already published on the same topic,
nothing new is stored and the existing event id is returned.

When a new row is inserted, `Publish` sends a Postgres `NOTIFY` on the `relevo_outbox` channel
with an empty payload. The notification fires only when the transaction commits and is dropped
on rollback; it leaks no topic and is only a wake-up hint for `ListenNotify` relays. A duplicate
dedup key stores nothing new and sends no notification.

Validation happens before the insert, so a refused event leaves the caller's transaction usable
and the table unchanged. Validation errors wrap `ErrInvalidEvent` with one of:

- `relevo: invalid event: topic is required`
- `relevo: invalid event: payload is required`
- `relevo: invalid event: payload is not valid JSON`
- `relevo: invalid event: payload contains a NUL character, which Postgres jsonb cannot store`
- `relevo: invalid event: dedup key is blank`

Database errors are wrapped as `relevo: publish: %w`; a failed notification is wrapped as
`relevo: publish: notify: %w`. `Publish` is safe to call from concurrent transactions; it uses
only the provided `pgx.Tx`.

#### `func Migrate`

```go
func Migrate(ctx context.Context, pool *pgxpool.Pool) error
```

Creates the outbox table if it does not exist; safe and idempotent to call on every start and
from several processes at once. It takes a PostgreSQL advisory lock (`7261_0001`) to serialize
concurrent migrations. If `ctx` has no deadline, `Migrate` applies a 30-second default wait for
the lock; a caller deadline is honoured. The unlock runs under its own 5-second deadline.

It creates `relevo_outbox` with its constraints and indexes (unique partial dedup index, partial
`PENDING` due index, partial `DEAD` index on `created_at`), adds the `claims` column if an older
outbox lacks it, and creates `relevo_processed` with its index. Errors are wrapped as
`relevo: migrate: %w`; a lock failure as `relevo: migrate lock: %w`. See
[Migrations](operations.md#migrations) for the `CREATE INDEX CONCURRENTLY` upgrade recipe on large
outboxes.

### Delivery

#### `type Delivery`

```go
type Delivery struct {
	ID      string
	Topic   string
	Payload []byte
	Attempt int
}
```

What a `Deliverer` receives.

- `ID` is the event id; it is stable across retries and is the receiver's idempotency key.
- `Topic` is the event topic.
- `Payload` is the stored JSON (`jsonb` text from Postgres).
- `Attempt` is the attempt number of this delivery (1 on the first claim). Parts of the retry
  schedule can be refunded by `ErrUnavailable`, so this is the current attempts counter, not a
  strictly increasing per-delivery sequence.

#### `type Deliverer`

```go
type Deliverer interface {
	Deliver(ctx context.Context, d Delivery) error
}
```

Sends one event to its destination. Wrap `ErrUnavailable` or `ErrPermanent` to steer retry
policy; any other error is treated as transient and retried with backoff. A panic in `Deliver` is
recovered and treated as an error (`deliverer panicked: <value>`). The call is bounded by
`WithDeliverTimeout` and its context is detached from shutdown cancellation, so `Stop` waits for
the delivery instead of aborting it. A `Deliverer` must be safe for concurrent use when the relay
runs more than one worker.

### Relay and configuration

#### `type Relay`

```go
type Relay struct {
	// Has unexported fields.
}
```

Moves events from the outbox to a `Deliverer`. Create one with `NewRelay`; run it in the
background with `Start`, or call `RunOnce` yourself.

#### `func NewRelay`

```go
func NewRelay(pool *pgxpool.Pool, d Deliverer, opts ...Option) (*Relay, error)
```

Validates the configuration and returns a relay. Defaults: batch size 10, lease 10 minutes,
delivery timeout 30s, retry base 30s, retry max 30 minutes, 8 attempts, unavailable wait 30s,
confirmation write delays 100ms/300ms/900ms, strategy `Poll(5s)`, logger `slog.Default()`, no
observer, identity redactor.

Validation errors, in the order checked:

- `pool == nil`: `relevo: pool is required`
- `d == nil`: `relevo: deliverer is required`
- `WithBatchSize(n)` with `n < 1`: `relevo: batch size must be at least 1`
- `WithRetry` with `attempts < 1`: `relevo: max attempts must be at least 1`
- `WithDeliverTimeout <= 0`, `WithLease <= 0`, `WithRetry` base `<= 0`, or max `< base`:
  `relevo: durations must be positive and retry max >= base`
- strategy interval `<= 0`: `relevo: poll interval must be positive`
- strategy workers `< 1`: `relevo: workers must be at least 1`
- `batchSize * perEventBudget > lease`:

  ```text
  relevo: lease <lease> is shorter than batch <batch> x per-event budget <budget> (delivery timeout <timeout> plus outcome writes): events would be claimed again while still queued
  ```

`perEventBudget` is `deliverTimeout + (len(confirmDelays)+1)*5s + sum(confirmDelays)`; see the
[lease rule](operations.md#the-lease-rule). `WithUnavailableWait`, `WithConfirmDelays`,
`WithLogger`, `WithObserver`, and `WithRedactor` values are not validated by `NewRelay`.

#### `func (*Relay) RunOnce`

```go
func (r *Relay) RunOnce(ctx context.Context) (int, error)
```

Claims the due events (with `FOR UPDATE SKIP LOCKED`, in one statement per batch) and delivers
them one after another, returning how many were delivered and recorded `SENT`. Safe to call from
several goroutines: no event is claimed twice. With a single-worker strategy the relay additionally
serializes entire runs, so a `Deliverer` written for one-at-a-time use keeps seeing one call at a
time even with concurrent `RunOnce` callers. Claim errors are wrapped (`relevo: claim: %w`; a scan
failure as `relevo: claim scan: %w`); outcome writes use their own 5-second context and still run if
`ctx` is cancelled during a delivery. Does not start background workers.

#### `func (*Relay) Start`

```go
func (r *Relay) Start(ctx context.Context)
```

Runs the relay in the background until `Stop` (or until `ctx` is cancelled). Calling `Start`
twice is a no-op. A relay cannot be restarted after it was started/stopped; callers create a new
`Relay` if they need another one. Every worker and the optional listener are waited on by `Stop`.
A full claimed batch is processed again immediately without waiting for the ticker or a wake-up.

#### `func (*Relay) Stop`

```go
func (r *Relay) Stop(ctx context.Context) error
```

Stops claiming and waits for the deliveries in flight, up to `ctx`. It is safe to call from
several goroutines at once and to call again after a timeout to keep waiting. Calling `Stop` on
a relay that was never started returns `nil`. If `ctx` expires first, it returns an error wrapping
`ctx.Err()` (`relevo: stop: deliveries still in flight: %w`) without abandoning the workers; the
caller can call `Stop` again with a longer deadline.

`Stop` closes the listening connection and waits for every worker. It releases a worker waiting
for a pooled connection, but does not abandon a claim statement the server may already be running
(that statement has its own 30-second deadline). Close the pool only after `Stop` returns.

#### `type Option`

```go
type Option func(*Relay)
```

Configures a `Relay`; pass options to `NewRelay`. Use the `With...` functions below. The default
values are the ones listed in `NewRelay`.

| Option | Default | Effect |
| --- | --- | --- |
| `WithStrategy(s Strategy) Option` | `Poll(5*time.Second)` | Selects how the relay finds work (`Poll`, `PollWorkers`, `ListenNotify`). |
| `WithRetry(base, max time.Duration, attempts int) Option` | base `30s`, max `30m`, attempts `8` | Backoff base, backoff cap, and delivery attempts before `DEAD`. Backoff is `min(max, base * 2^(attempts-1))`. Requires `attempts >= 1`, `base > 0`, `max >= base`. |
| `WithUnavailableWait(d time.Duration) Option` | `30s` | Fixed wait after `ErrUnavailable` before the event is due again. Not validated by `NewRelay`. |
| `WithConfirmDelays(d ...time.Duration) Option` | `100ms, 300ms, 900ms` | Waits between retries of the "mark as `SENT`" write. The write is tried `len(d)+1` times; with no arguments it is tried once with no retry. Only the write is retried, never the delivery. Not validated by `NewRelay`. |
| `WithRedactor(f func(string) string) Option` | identity (`s -> s`) | Cleans error text once, before it reaches `last_error` or the log. Not applied to payloads or topics. |
| `WithBatchSize(n int) Option` | `10` | How many events one claim takes (and one run works through). Requires `n >= 1`. |
| `WithDeliverTimeout(d time.Duration) Option` | `30s` | Bounds one `Deliverer.Deliver` call. Requires `d > 0`. |
| `WithLease(d time.Duration) Option` | `10m` | How long a claimed event is held for its worker. Requires `d > 0` and `batchSize * perEventBudget <= d`. |
| `WithLogger(l *slog.Logger) Option` | `slog.Default()` | Logger used for relay warnings and errors. |
| `WithObserver(o Observer) Option` | `nil` (observes nothing) | Receives every relay decision. Called on the delivery path; must be fast and not block. |

#### `type Strategy`

```go
type Strategy struct {
	// Has unexported fields.
}
```

Decides how the relay finds work. Construct with one of:

##### `func Poll`

```go
func Poll(interval time.Duration) Strategy
```

Claims due events every `interval` with one worker. Equivalent to `PollWorkers(1, interval)`.
Requires `interval > 0` (`NewRelay` rejects otherwise). No extra connection. Delivery order is
not guaranteed (a retried event goes behind newer ones).

##### `func PollWorkers`

```go
func PollWorkers(n int, interval time.Duration) Strategy
```

Runs `n` independent claim loops over the same table. They never take the same row
(`FOR UPDATE SKIP LOCKED`) and each works through its own batch, so the lease rule holds per
worker. Ordering across workers is not guaranteed. Requires `n >= 1` and `interval > 0`; keep
`n` below the pool size.

##### `func ListenNotify`

```go
func ListenNotify(n int, fallback time.Duration) Strategy
```

`PollWorkers` plus a wake-up: `Publish` sends a Postgres `NOTIFY` on commit and a dedicated
connection (`LISTEN relevo_outbox`) wakes every worker at once, so delivery does not wait for a
poll tick. `fallback` is the polling interval that still runs underneath: it catches lost
notifications, events a backoff or lease makes due later, and everything while the listening
connection is down. The listener holds one connection outside the pool for the relay's lifetime
(it is hijacked from the pool); `Stop` closes it. Reconnection waits grow exponentially from
500ms doubling up to 30s with ±20% jitter, starting over after any connection that reached
`LISTEN`. Requires `n >= 1` and `fallback > 0`.

### Observability

#### `type Observer`

```go
type Observer interface {
	Observe(Observation)
}
```

Receives the decisions of the relay. Called on the delivery path: it must be fast and must not
block, or it slows deliveries down. A panic in it is caught and ignored; it never affects
delivery. Calls can come from several goroutines at once.

#### `type ObserverFunc`

```go
type ObserverFunc func(Observation)

func (f ObserverFunc) Observe(o Observation)
```

Adapts a function to an `Observer`; `Observe` calls `f`.

#### `type Observation`

```go
type Observation struct {
	Kind     Kind
	Topic    string
	Attempt  int           // attempt number of the delivery (Sent, Retry, Dead, Unavailable)
	Duration time.Duration // time spent in the Deliverer (Sent, Retry, Dead, Unavailable)
	Count    int           // events claimed (Claimed)
	Reason   string
}
```

One decision of the relay. Fields not meaningful for a `Kind` are zero. It never carries the
event id or payload, so it is safe to turn into metric labels (the topic is the only label-like
field, and topics are chosen by the application).

#### `type Kind`

```go
type Kind string
```

Says what happened in an `Observation`. The constants:

| Constant | Value | Meaning and fields |
| --- | --- | --- |
| `KindClaimed` | `"claimed"` | Events taken from the outbox; `Count` is how many. Emitted once per non-empty claim. |
| `KindSent` | `"sent"` | Delivered and recorded as `SENT`; `Topic`, `Attempt`, `Duration`. |
| `KindRetry` | `"retry"` | Delivery failed, another attempt is scheduled; `Topic`, `Attempt`, `Duration`. `Reason` is empty. |
| `KindDead` | `"dead"` | Gave up; `Topic`, `Attempt`, `Duration`, and `Reason` says why (`ReasonPermanent`, `ReasonAttemptsExhausted`, or `ReasonMaxAttemptsExceeded`). |
| `KindUnavailable` | `"unavailable"` | Destination down: the attempt is refunded; `Topic`, `Attempt`, `Duration`. |
| `KindDiscarded` | `"discarded"` | The row changed during the delivery; `Topic`, and `Reason` names the lost outcome (`ReasonSent`, `ReasonRetry`, `ReasonDead`, `ReasonUnavailable`). |
| `KindWriteFailed` | `"write_failed"` | The outcome could not be recorded and stays under its lease; `Topic`, and `Reason` names the outcome that was lost (`ReasonSent`, `ReasonRetry`, `ReasonDead`, `ReasonUnavailable`). |
| `KindClaimFailed` | `"claim_failed"` | The claim query failed (database unreachable, for example). Not emitted for a cancellation from `Stop`; a caller deadline that expires while waiting for a connection is reported. |
| `KindListenerLost` | `"listener_lost"` | An established `LISTEN` connection dropped; it will reconnect. Never reported for a failed first connect. |

Every claimed event ends in exactly one of `Sent`, `Retry`, `Dead`, `Unavailable`, `Discarded`,
or `WriteFailed`.

#### Reason constants

```go
const (
	ReasonPermanent           = "permanent"             // the deliverer returned ErrPermanent
	ReasonAttemptsExhausted   = "attempts_exhausted"    // the last allowed attempt failed
	ReasonMaxAttemptsExceeded = "max_attempts_exceeded" // attempts were spent without ever recording a result

	ReasonSent        = "sent"
	ReasonRetry       = "retry"
	ReasonDead        = "dead"
	ReasonUnavailable = "unavailable"
)
```

For `KindDead` they say why the event gave up; for `KindDiscarded` and `KindWriteFailed` they
name the outcome that was lost.

#### `type OutboxStats`

```go
type OutboxStats struct {
	Pending          int64
	Due              int64
	Dead             int64
	OldestPendingAge time.Duration
}
```

A snapshot of the outbox, read from the database.

- `Pending` counts events not yet delivered, including those waiting for a retry or leased by a
  worker.
- `Due` counts pending events ready to be claimed now. A `Due` value that keeps growing means the
  relay is not keeping up (or is not running).
- `Dead` counts events that gave up; they need a human.
- `OldestPendingAge` is how long the oldest pending event has been waiting since it was published,
  retries included. Zero when nothing is pending. It is the best single signal of lag.

#### `func Stats`

```go
func Stats(ctx context.Context, pool *pgxpool.Pool) (OutboxStats, error)
```

Reads a snapshot of the outbox from the database. It reads the source of truth, so it is correct
with any number of relay processes. It touches only `PENDING` and `DEAD` rows (both partially
indexed), never the `SENT` history. A database error is wrapped as `relevo: stats: %w`.

### Receivers

#### `func ProcessOnce`

```go
func ProcessOnce(ctx context.Context, tx pgx.Tx, consumer, deliveryID string) (first bool, err error)
```

Records that `consumer` has handled the event with this `deliveryID` (`Delivery.ID`) and reports
whether this call was the first to do so. Call it inside the same transaction as the receiver's
effect and apply the effect only when `first` is true. The mark and the effect then commit or roll
back together: a repeated delivery (the relay is at-least-once) finds the mark and is skipped, and
a failed attempt leaves no mark, so its retry still applies the effect. `consumer` names the
receiver, so several receivers can handle the same event independently. Blank `consumer` or
`deliveryID` (after trimming spaces) returns an error wrapping `ErrInvalidEvent`:
`relevo: invalid event: consumer and delivery id are required`. Database errors are wrapped as
`relevo: process once: %w`.

#### `func PurgeProcessed`

```go
func PurgeProcessed(ctx context.Context, pool *pgxpool.Pool, olderThan time.Duration) (int64, error)
```

Deletes dedup marks older than `olderThan` (by `processed_at`, which records insert time via
`clock_timestamp()`, not transaction start) and returns how many were removed. A non-positive
`olderThan` returns the error `relevo: purge age must be positive`. Keep `olderThan` well above the
longest time an event can still be redelivered (lease plus retry window), otherwise a late
duplicate would be applied again. Database errors are wrapped as `relevo: purge processed: %w`.

### Dead events

#### `type Querier`

```go
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}
```

What `ListDead` and `Requeue` need: a `*pgxpool.Pool`, a `pgx.Conn`, or a `pgx.Tx`.

#### `type DeadEvent`

```go
type DeadEvent struct {
	ID        string
	Topic     string
	Payload   json.RawMessage
	LastError string
	Attempts  int
	CreatedAt time.Time
	// DiedAt is when the row was last written, which for a DEAD event is when it gave up.
	DiedAt time.Time
}
```

An event that gave up, as `ListDead` reports it.

#### `func ListDead`

```go
func ListDead(ctx context.Context, db Querier, limit int) ([]DeadEvent, error)
```

Returns the `DEAD` events, oldest first (`created_at`, then `id`), at most `limit` of them. `limit`
of 0 means no limit (the SQL condition is `$1 > 0`, so a non-positive limit also imposes no
limit). Errors are wrapped as `relevo: list dead: %w`.

Look before you requeue: `DEAD` can mean "never delivered" or, when it happened on the last
attempt after a lost confirmation, "delivered but never recorded". Check the receiver first.

#### `func Requeue`

```go
func Requeue(ctx context.Context, db Querier, ids ...string) (int64, error)
```

Puts `DEAD` events back in the queue and returns how many it requeued. With no ids it returns
`0, nil`. Each requeued event becomes `PENDING` with `attempts` reset to 0, `last_error` cleared,
`next_attempt_at` set to now, and `updated_at` set to now. Events that are not `DEAD`, and ids
that do not exist, are ignored and left untouched; repeated ids in the same call are counted and
bumped once. A malformed id fails the whole call with a wrapped `relevo: requeue: %w` error and
requeues nothing.

`Requeue` bumps the `claims` counter (the fencing token), so the outcome of any delivery of an
older claim that is still in flight is discarded instead of overwriting the requeued event. It
also sends a `pg_notify` on `relevo_outbox`, waking a relay listening with `ListenNotify`. Pass a
`pgx.Tx` to make the requeue part of a larger transaction; the wake-up is then sent on commit.

## Package `natsdeliver`

`package natsdeliver` delivers relevo events to NATS JetStream. Its exported identifiers are
`natsdeliver.New`, `natsdeliver.Deliverer`, `(*natsdeliver.Deliverer).Deliver`,
`natsdeliver.Option`, `natsdeliver.WithSubject` and `natsdeliver.WithPublishTimeout`.

**Duplicate window.** Redelivery safety rests on the stream dropping a repeated `Nats-Msg-Id`.
The stream's `Duplicates` window (2 minutes by default in NATS) must be longer than the longest
time the relay can take to redeliver an event: its lease plus its retry backoff. A shorter window
lets a redelivered event be stored twice while the outbox shows a single `SENT` row; make the
receiver idempotent too (`relevo.ProcessOnce`) if the window cannot be guaranteed.

### `func New`

```go
func New(js jetstream.JetStream, opts ...Option) *Deliverer
```

Returns a `Deliverer` on `js`. Defaults: subject mapping is the topic itself, publish timeout 5s.
It does not create streams or capture subjects.

### `type Deliverer`

```go
type Deliverer struct {
	// Has unexported fields.
}
```

Publishes each event to JetStream with the event id as `Nats-Msg-Id`, so the stream drops a
redelivered duplicate inside its duplicate window. It implements `relevo.Deliverer`; a duplicate
inside the window is acknowledged and treated as success.

### `func (*Deliverer) Deliver`

```go
func (d *Deliverer) Deliver(ctx context.Context, dl relevo.Delivery) error
```

Publishes `dl` to the mapped subject with `Nats-Msg-Id` set to `dl.ID` and waits for the stream's
acknowledgement, bounded by `WithPublishTimeout` (or the caller's earlier deadline). Error
mapping, so the relay applies the right retry policy:

- the broker cannot be reached (closed or draining connection, disconnected/reconnecting, no
  servers, timeout, reconnect buffer exceeded, or context deadline exceeded): wrapped
  `relevo.ErrUnavailable`, so the attempt is refunded and an outage does not burn the budget;
- the payload or subject can never be accepted (over the server limit `nats.ErrMaxPayload`, or
  `nats.ErrBadSubject`): wrapped `relevo.ErrPermanent`, so the event goes straight to `DEAD`;
- anything else (for example no stream captures the subject, which an operator can fix by
  creating it) is returned as a plain, retryable error.

The errors are wrapped as `natsdeliver: ...` with the relevant sentinel(s), so `errors.Is` works
for `relevo.ErrUnavailable` and `relevo.ErrPermanent`.

### `type Option`

```go
type Option func(*Deliverer)
```

Configures a `Deliverer`; pass options to `New`.

#### `func WithSubject`

```go
func WithSubject(f func(topic string) string) Option
```

Maps an event topic to a NATS subject. Default: the topic itself. `f` is called for each delivery.
The mapped subject must be captured by a stream.

#### `func WithPublishTimeout`

```go
func WithPublishTimeout(t time.Duration) Option
```

Bounds one publish (connect, send and wait for the stream's ack). Default 5s. A non-positive value
is ignored: it would expire every publish at once, which reads as "broker unavailable" and would
stall delivery without ever spending an attempt.

## Package `promobs`

`package promobs` exposes Relevo as Prometheus metrics. It lives apart from the core so that only
programs that want Prometheus import its dependency. Labels are limited to `topic`, `outcome` and
`reason`; the event id never becomes a label. Its exported identifiers are `promobs.New`,
`promobs.Observer`, `(*promobs.Observer).Observe`, `promobs.RegisterStats` and
`promobs.RegisterStatsFunc`.

### `type Observer`

```go
type Observer struct {
	// Has unexported fields.
}
```

Turns relay observations into Prometheus metrics. It implements `relevo.Observer`.

### `func New`

```go
func New(reg prometheus.Registerer) (*Observer, error)
```

Creates the metrics and registers them on `reg`. It returns an error (it does not panic) when they
are already registered on `reg`. The metrics are:

| Metric | Type | Labels |
| --- | --- | --- |
| `relevo_events_claimed_total` | counter | none |
| `relevo_deliveries_total` | counter | `topic`, `outcome` |
| `relevo_delivery_duration_seconds` | histogram | `topic`, `outcome` |
| `relevo_dead_events_total` | counter | `topic`, `reason` |
| `relevo_outcomes_discarded_total` | counter | `outcome` |
| `relevo_outcome_write_failures_total` | counter | `outcome` |
| `relevo_claim_failures_total` | counter | none |
| `relevo_listener_disconnects_total` | counter | none |

The duration histogram uses `prometheus.ExponentialBuckets(0.005, 2.5, 10)`. The meaning of every
metric and label value is detailed in [Observability](operations.md#observability).

### `func (*Observer) Observe`

```go
func (o *Observer) Observe(ob relevo.Observation)
```

Implements `relevo.Observer`. It maps `KindClaimed` to `relevo_events_claimed_total` (adding
`Count`), `KindSent`/`KindRetry`/`KindDead`/`KindUnavailable` to `relevo_deliveries_total` and
`relevo_delivery_duration_seconds` with `outcome` equal to the kind string (`sent`, `retry`,
`dead`, `unavailable`), `KindDead` additionally to `relevo_dead_events_total` with `reason`,
`KindDiscarded` to `relevo_outcomes_discarded_total` (label `outcome` is the lost outcome),
`KindWriteFailed` to `relevo_outcome_write_failures_total` (label `outcome` is the lost outcome),
`KindClaimFailed` to `relevo_claim_failures_total`, and `KindListenerLost` to
`relevo_listener_disconnects_total`.

### `func RegisterStats`

```go
func RegisterStats(reg prometheus.Registerer, pool *pgxpool.Pool) error
```

Registers the outbox gauges, read from the database with `relevo.Stats` on every scrape. The read
is bounded by a 5-second timeout. A failed read makes that scrape report an error (an invalid
metric carrying the error) instead of fake zeros. Returns a registration error if the collector
is already registered on `reg`. The gauges are `relevo_outbox_pending`, `relevo_outbox_due`,
`relevo_outbox_dead`, and `relevo_outbox_oldest_pending_age_seconds` (all gauges, no labels).

### `func RegisterStatsFunc`

```go
func RegisterStatsFunc(reg prometheus.Registerer, source func() (relevo.OutboxStats, error)) error
```

`RegisterStats` with any source of snapshots. `source` is called on every scrape; its error is
reported as a scrape error, not as zeros.
