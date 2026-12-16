# Operations guide

This guide covers running Relevo in production: configuration defaults, the lease rule, pool
sizing, several processes, graceful shutdown, observability, dead events, migrations, security and
troubleshooting. For the full API reference see [api.md](api.md); for the tutorial see
[getting-started.md](getting-started.md). Every default and error string below matches `relay.go`,
`natsdeliver/natsdeliver.go` and `promobs/promobs.go`.

## Configuration

### Relay options (`relevo`)

`relevo.NewRelay(pool, deliverer, opts...)` starts from the defaults below, applies every `Option`,
then validates the result. The defaults are the values in `NewRelay`.

| Option | Default | Validation and effect |
| --- | --- | --- |
| `WithStrategy(s Strategy)` | `Poll(5*time.Second)` | Selects how the relay finds work: `Poll`, `PollWorkers` or `ListenNotify`. The strategy interval must be positive and its worker count at least 1. |
| `WithRetry(base, max time.Duration, attempts int)` | base `30s`, max `30m`, attempts `8` | Backoff base, backoff cap and delivery attempts before `DEAD`. Requires `base > 0`, `max >= base`, `attempts >= 1`. Backoff is `min(max, base * 2^(attempts-1))`. The hard cap is checked before delivering: a claimed row whose `attempts` counter is greater than the configured maximum is marked `DEAD` with `last_error = max_attempts_exceeded` without calling the `Deliverer`. |
| `WithUnavailableWait(d time.Duration)` | `30s` | Fixed wait after a `Deliverer` returns `ErrUnavailable`; the attempt is refunded (`attempts = GREATEST(attempts - 1, 0)`). Not validated by `NewRelay`. |
| `WithConfirmDelays(d ...time.Duration)` | `100ms`, `300ms`, `900ms` | Waits between retries of the "mark as `SENT`" write. The write is tried `len(d)+1` times; with no arguments it is tried once with no retry. Only the write is retried, never the delivery. Not validated by `NewRelay`, but the delays count in the lease budget. |
| `WithRedactor(f func(string) string)` | identity (`s -> s`) | Cleans error text once before it reaches `last_error` or the log. Not applied to payloads or topics. Not validated by `NewRelay`. |
| `WithBatchSize(n int)` | `10` | How many events one claim takes and one run works through. Requires `n >= 1`. |
| `WithDeliverTimeout(d time.Duration)` | `30s` | Bounds one `Deliverer.Deliver` call. Requires `d > 0`. The call runs with `context.WithoutCancel` plus this timeout, so shutdown waits for it instead of aborting it. |
| `WithLease(d time.Duration)` | `10m` | How long a claimed event is held for its worker. Requires `d > 0` and `batchSize * perEventBudget <= d` (see [the lease rule](#the-lease-rule)). |
| `WithLogger(l *slog.Logger)` | `slog.Default()` | Logger used for relay warnings and errors. Not validated by `NewRelay`. |
| `WithObserver(o Observer)` | `nil` (observes nothing) | Receives every relay decision. Called on the delivery path; must be fast and must not block. A panic in the observer is recovered and ignored. Not validated by `NewRelay`. |

`NewRelay` rejects, in this order: a nil pool (`relevo: pool is required`), a nil deliverer
(`relevo: deliverer is required`), batch size below 1 (`relevo: batch size must be at least 1`),
attempts below 1 (`relevo: max attempts must be at least 1`), a non-positive deliver timeout, lease
or retry base or a retry max below base (`relevo: durations must be positive and retry max >= base`),
a non-positive poll interval (`relevo: poll interval must be positive`), fewer than one worker
(`relevo: workers must be at least 1`), and the lease rule below. The validation list with the exact
messages is in [api.md](api.md#func-newrelay).

### `natsdeliver` options

`natsdeliver.New(js, opts...)` does not create streams or capture subjects; the operator creates a
JetStream stream whose subjects match the mapped topics.

| Option | Default | Validation and effect |
| --- | --- | --- |
| `WithSubject(f func(topic string) string)` | the topic itself | Maps an event topic to a NATS subject. `f` is called for each delivery; the mapped subject must be captured by a stream. |
| `WithPublishTimeout(t time.Duration)` | `5s` | Bounds one publish (connect, send and wait for the stream acknowledgement). A non-positive value is ignored, so the existing default stays in place; a non-positive timeout would otherwise expire every publish at once and read as "broker unavailable". |

`promobs` has no options: `promobs.New(reg)` registers the observer counters and histogram, and
`promobs.RegisterStats(reg, pool)` or `promobs.RegisterStatsFunc(reg, source)` registers the outbox
gauges. Register each once per registry.

## The lease rule

A claim sets `next_attempt_at = now() + lease` on every row it takes, so `next_attempt_at` is both
the retry time and the claim lease. A worker claims up to `batchSize` rows in one statement and then
delivers them one after another. If the worst-case time of a whole run exceeded the lease, a row
still waiting its turn could become due, be claimed by another worker and be delivered twice.

`NewRelay` therefore rejects a configuration where:

```text
batchSize * perEventBudget > lease
```

where:

```text
perEventBudget = deliverTimeout
               + (len(confirmDelays) + 1) * 5s
               + sum(confirmDelays)
```

The terms are the delivery timeout, every try of the `SENT` confirmation write (`writeTimeout` is
5s, and the write is tried `len(confirmDelays)+1` times) and the waits between confirmation tries.
Non-`SENT` outcomes use one outcome write with the same 5s timeout, which is covered by the same
budget. The claim statement itself has its own 30s deadline once a connection is acquired.

With the defaults: `30s + (3+1)*5s + (100ms+300ms+900ms) = 51.3s` per event, and
`10 * 51.3s = 513s` (8m33s), which fits the 10-minute lease. Changing batch size, delivery timeout,
confirmation delays or lease changes the check.

The exact error is:

```text
relevo: lease <lease> is shorter than batch <batch> x per-event budget <budget> (delivery timeout <timeout> plus outcome writes): events would be claimed again while still queued
```

Durations are formatted as Go `time.Duration` strings (for example `relevo: lease 1m0s is shorter
than batch 10 x per-event budget 51.3s (delivery timeout 30s plus outcome writes): events would be
claimed again while still queued`). The rule applies per worker: each worker in `PollWorkers` or
`ListenNotify` claims its own batch and works through it sequentially.

## Pool sizing

Relevo uses the `*pgxpool.Pool` you pass to `NewRelay`, `Migrate`, `Stats` and `PurgeProcessed`; it
does not create a pool of its own. The relay takes connections from that pool with `Acquire` and
returns them with `Release`:

- A claim calls `pool.Acquire(ctx)`, runs the claim `UPDATE ... FOR UPDATE SKIP LOCKED`, and releases
  the connection before delivering anything. While the `Deliverer` is running, the relay holds no
  pooled connection for that worker.
- Outcome writes (`markSent`, `markRetry`, `markDead`, `markUnavailable`) use short `pool.Exec` calls,
  each bounded by a 5-second `writeTimeout`.
- `Migrate` acquires one connection to hold its advisory lock and releases it when done.
- `Stats` and the `promobs` stats collector run short read queries; the collector bounds a scrape read
  with a 5-second timeout.

Keep the number of workers below the pool size. The library's guidance for `PollWorkers` is "keep n
below the pool size", because workers may contend for connections at the same time as the rest of
your application. If the pool is saturated, a worker waits in `pool.Acquire(ctx)`; a caller deadline
or `Stop` releases that wait (the relay's `Stop` cancels the wait for a connection), but the worker
cannot claim until a connection is free.

`ListenNotify` needs one additional PostgreSQL connection for its `LISTEN` connection. The listener
calls `pool.Acquire(ctx)` and immediately calls `Hijack()` on the pool connection, so the connection
leaves the pool's accounting and stays open for the relay's lifetime; `Stop` closes it. The pool may
open a replacement for its own working set. Account for one extra backend connection per process
using `ListenNotify` when sizing PostgreSQL `max_connections`.

A reasonable starting point is `MaxConns` at least equal to the number of relay workers plus
headroom for your application queries, migrations and a scrape, and enough server-side connection
slots for every process's pool plus one hijacked listener per `ListenNotify` relay.

## Running several processes

Any number of relay processes (or several `Relay` values in one process) can share the same
PostgreSQL outbox. Each claim runs one `UPDATE ... WHERE id IN (SELECT ... FOR UPDATE SKIP LOCKED)`
statement, so two workers never claim the same row and workers do not wait behind each other's row
locks. A test drives four workers over 400 events and asserts every event is delivered exactly once
while the workers are alive.

Operational consequences:

- **Migrations**: every process may call `relevo.Migrate` on startup. The advisory lock serializes
  concurrent migrations; a process whose context (or default 30-second wait) expires fails with a
  wrapped `relevo: migrate lock` error.
- **`ListenNotify`**: every process with `ListenNotify` opens its own hijacked `LISTEN` connection.
  Each `NOTIFY` from `Publish` wakes every worker in every listening process (coalesced per worker),
  so a high publish rate multiplies claim queries by the total number of workers. The fallback poll
  still catches missed notifications, retries that become due later, and periods while a listener is
  reconnecting.
- **Ordering**: there is no global ordering between events, across workers or across processes. Even
  with one worker a retried event goes behind newer ones.
- **`Deliverer` concurrency**: a `Deliverer` must be safe for concurrent use whenever the relay has
  more than one worker, in one process or across processes.
- **Observability**: `Stats` reads the database, so its snapshot is correct with any number of
  processes. The Prometheus counters and histogram from `promobs.New` are per process (each process
  has its own `Observer`); the outbox gauges from `RegisterStats` are read from the shared database
  on every scrape, so all processes report the same snapshot.
- **Shutdown and requeue**: `Stop` only stops that process. `Requeue` updates the shared row and
  sends `pg_notify`, so any listening process can pick the requeued event up.

## Graceful shutdown

`Start(ctx)` runs background workers until `Stop` is called or `ctx` is cancelled. Always call
`Stop(ctx)` with a deadline before closing the pool:

```go
stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
defer cancel()
if err := relay.Stop(stopCtx); err != nil {
	log.Fatal(err)
}
```

`Stop` can be called again with a longer deadline if this one expires.

What `Stop` does:

- Stops claiming: no new run starts after the stop request, even when the ticker is already ready.
  Calling `Start` twice is a no-op; a started relay cannot be restarted, so create a new `Relay`.
- Cancels the run context so a worker waiting for a pooled connection is released.
- Waits for every worker, including the listening loop, to finish.
- Lets deliveries that were already claimed finish. `Deliverer.Deliver` runs under
  `context.WithoutCancel` plus `WithDeliverTimeout`, and outcome writes use their own 5-second
  context, so shutdown does not abort an in-flight delivery or lose its result.
- Does not abandon a claim statement that is already running in the database. That statement runs
  with its own 30-second deadline (`claimTimeout`); `Stop` waits for it to finish.
- Closes the `ListenNotify` connection (with a 5-second close timeout) before returning.

`Stop` is safe to call from several goroutines at once and safe to call again after a timeout. If
the deadline expires first it returns an error wrapping `ctx.Err()`:

```text
relevo: stop: deliveries still in flight: <ctx error>
```

Workers are not abandoned in that case; call `Stop` again with a longer deadline. Calling `Stop` on a
relay that was never started returns `nil`. Close the `pgxpool.Pool` only after `Stop` returns `nil`.
A shutdown context longer than `WithDeliverTimeout` gives in-flight deliveries room to complete; the
default delivery timeout is 30s.

## Observability

There are three independent pieces: `Stats` (a database snapshot), `Observer` (per-decision hooks)
and the optional `promobs` Prometheus adapter.

### `Stats`

`relevo.Stats(ctx, pool) (OutboxStats, error)` reads the source of truth from PostgreSQL, so it is
correct with any number of relay
processes. It touches only `PENDING` and `DEAD` rows (both have partial indexes and the `SENT`
history is not read) and returns:

| Field | Meaning |
| --- | --- |
| `Pending` | Events not yet delivered, including those waiting for a retry or leased by a worker. |
| `Due` | Pending events ready to be claimed now (`next_attempt_at <= now()`). A `Due` value that keeps growing means the relay is not keeping up (or is not running). |
| `Dead` | Events that gave up. They need a human. |
| `OldestPendingAge` | Age of the oldest pending event since it was published, retries included; zero when nothing is pending. This is the best single signal of lag. |

A database error is wrapped as `relevo: stats: %w`.

### `Observer`

`relevo.Observer` has one method, `Observe(Observation)`, and is attached with `WithObserver`
(`relevo.ObserverFunc` adapts a function). The default observer is `nil` and observes nothing. The
observer runs synchronously on the delivery path: it must be fast and must not block, or it slows
deliveries down. Calls can come from several goroutines at once. A panic in it is recovered and
logged as `relevo: observer panicked; ignored`; it never stops a delivery.

`Observation` carries `Kind`, `Topic`, `Attempt` (attempt number of the delivery), `Duration` (time
spent in the `Deliverer`), `Count` (events claimed) and `Reason`. It never carries the event id or
payload, so it is safe to turn into metric labels; the topic is the only label-like field and topics
are chosen by the application.

The kinds and reasons are:

| Kind | Meaning | Fields |
| --- | --- | --- |
| `KindClaimed` (`claimed`) | Events taken from the outbox; emitted once per non-empty claim. | `Count` |
| `KindSent` (`sent`) | Delivered and recorded as `SENT`. | `Topic`, `Attempt`, `Duration` |
| `KindRetry` (`retry`) | Delivery failed, another attempt is scheduled. | `Topic`, `Attempt`, `Duration` |
| `KindDead` (`dead`) | Gave up. `Reason` is `ReasonPermanent` (`permanent`), `ReasonAttemptsExhausted` (`attempts_exhausted`) or `ReasonMaxAttemptsExceeded` (`max_attempts_exceeded`). | `Topic`, `Attempt`, `Duration`, `Reason` |
| `KindUnavailable` (`unavailable`) | Destination down; the attempt is refunded. | `Topic`, `Attempt`, `Duration` |
| `KindDiscarded` (`discarded`) | The row changed while the delivery was in flight; the outcome was dropped. `Reason` names the lost outcome: `sent`, `retry`, `dead` or `unavailable`. | `Topic`, `Reason` |
| `KindWriteFailed` (`write_failed`) | The outcome could not be recorded and the row stays under its lease. `Reason` names the lost outcome: `sent`, `retry`, `dead` or `unavailable`. | `Topic`, `Reason` |
| `KindClaimFailed` (`claim_failed`) | The claim query failed (database unreachable, missing table, caller deadline while waiting for a connection). Not emitted for a cancellation from `Stop`. | none |
| `KindListenerLost` (`listener_lost`) | An established `LISTEN` connection dropped; it will reconnect. Never emitted for a failed first connect. | none |

Every claimed event ends in exactly one of `sent`, `retry`, `dead`, `unavailable`, `discarded` or
`write_failed`.

### Prometheus metrics

`promobs` is a separate package so the core does not depend on Prometheus:

- `promobs.New(reg)` creates and registers a `*promobs.Observer` (it implements `relevo.Observer`;
  pass it with `relevo.WithObserver(obs)`). It returns an error, not a panic, if the metrics are
  already registered on `reg`.
- `promobs.RegisterStats(reg, pool)` registers the outbox gauges, read from the database with
  `relevo.Stats` on every scrape and bounded by a 5-second timeout. `promobs.RegisterStatsFunc(reg,
  source)` is the same with any snapshot source.
- A failed `Stats` read makes that scrape report an error (an invalid metric carrying the error)
  instead of fake zeros.

The metrics are:

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `relevo_events_claimed_total` | counter | none | Events taken from the outbox (`KindClaimed` `Count`). |
| `relevo_deliveries_total` | counter | `topic`, `outcome` | Delivery decisions by topic and outcome; `outcome` is `sent`, `retry`, `dead` or `unavailable`. |
| `relevo_delivery_duration_seconds` | histogram | `topic`, `outcome` | Time spent in the `Deliverer`, by topic and outcome. Buckets are `prometheus.ExponentialBuckets(0.005, 2.5, 10)`: 0.005, 0.0125, 0.03125, 0.078125, 0.1953125, 0.48828125, 1.220703125, 3.0517578125, 7.62939453125, 19.073486328125 seconds, plus `+Inf`. |
| `relevo_dead_events_total` | counter | `topic`, `reason` | Events that gave up, by topic and reason: `permanent`, `attempts_exhausted` or `max_attempts_exceeded`. |
| `relevo_outcomes_discarded_total` | counter | `outcome` | Outcomes dropped because the row changed during the delivery, by the lost outcome: `sent`, `retry`, `dead` or `unavailable`. |
| `relevo_outcome_write_failures_total` | counter | `outcome` | Outcomes that could not be recorded and stay under their lease, by the lost outcome: `sent`, `retry`, `dead` or `unavailable`. |
| `relevo_claim_failures_total` | counter | none | Claim queries that failed (database unreachable, missing table, caller deadline while waiting for a connection). Not incremented for a cancellation from `Stop`. |
| `relevo_listener_disconnects_total` | counter | none | Times an established `LISTEN` connection dropped. A listener that never managed to connect does not increment this. |
| `relevo_outbox_pending` | gauge | none | Events not yet delivered, retries and leased ones included (`Stats.Pending`). |
| `relevo_outbox_due` | gauge | none | Pending events ready to be claimed now (`Stats.Due`). |
| `relevo_outbox_dead` | gauge | none | Events that gave up and need a human (`Stats.Dead`). |
| `relevo_outbox_oldest_pending_age_seconds` | gauge | none | Age of the oldest pending event in seconds, 0 when none (`Stats.OldestPendingAge`). |

Labels are limited to `topic`, `outcome` and `reason`; the event id and payload never become labels.
`topic` comes from your application, so keep the number of distinct topics bounded if Prometheus
cardinality matters.

### Suggested alerts (PromQL)

Thresholds below are examples; choose them from your delivery latency expectations. The relay
counters are per process, so sum or rate them across instances. The outbox gauges are read from the
shared database by every process, so `max(...)` (or `avg(...)`) collapses duplicate scrapes of the
same snapshot.

| Alert | Example PromQL | Why |
| --- | --- | --- |
| Oldest pending event is old | `max(relevo_outbox_oldest_pending_age_seconds) > 300` for 5m | This gauge grows whether the relay is down, slow, or stuck on a failing destination; it is the best single lag signal. |
| Dead events exist | `max(relevo_outbox_dead) > 0` | An event gave up and needs a human decision (see [Dead-event runbook](#dead-event-runbook)). |
| Due backlog is growing | `max(relevo_outbox_due) - max(relevo_outbox_due offset 10m) > 100` for 10m | The relay is not keeping up or is not running; combine with queue arrival rate. |
| Claim failures | `sum(increase(relevo_claim_failures_total[5m])) > 0` | Claims cannot reach the database, the table is missing, or a caller deadline is expiring while waiting for a connection. |
| Listener disconnects | `sum(increase(relevo_listener_disconnects_total[15m])) > 3` | The `LISTEN` connection is repeatedly dropping; delivery still continues through the fallback poll, but latency returns to the fallback interval while it is down. |

The outcome-write-failure and discarded counters are also worth watching if you need to explain
delivered-but-unrecorded events or duplicates: `relevo_outcome_write_failures_total{outcome="sent"}`
increasing means deliveries are succeeding while the `SENT` write is failing.

## Dead-event runbook

An event that gives up ends with `status = 'DEAD'`. The database requires `last_error` to be non-null
for `DEAD` events. `DEAD` is a decision for a human: it can mean "never delivered" or, when the last
attempt succeeded and the `SENT` confirmation write was lost, "delivered but never recorded". When
the latter happens on the last allowed attempt, the next claim finds `attempts > maxAttempts` and
marks the row `DEAD` with `last_error = max_attempts_exceeded` without delivering again. Always check
the receiver for the event id before requeueing.

1. **Inspect.** Call `relevo.ListDead(ctx, db, limit)`; `db` can be a `*pgxpool.Pool`, `pgx.Conn` or
   `pgx.Tx`. It returns `DEAD` events oldest first (`created_at`, then `id`), at most `limit` of them;
   `limit <= 0` means no limit. Each `DeadEvent` carries `ID`, `Topic`, `Payload`, `LastError`,
   `Attempts`, `CreatedAt` and `DiedAt` (`updated_at`, when it gave up).

2. **Decide.** Read `LastError` and the event's `Topic` and `Payload`. A redacted delivery error means
   the destination rejected or failed every attempt (or returned `ErrPermanent` on the first
   attempt); fix the destination or configuration before requeueing. `max_attempts_exceeded` means
   the attempts were spent without a result ever being recorded; the receiver may already have
   applied the event. Look up the event by `ID` (`Delivery.ID`; `Nats-Msg-Id` for JetStream) in the
   receiver, and if it was already applied, skip the requeue or make the receiver idempotent with
   `ProcessOnce` before requeueing. Requeueing does not edit the payload or topic; a malformed event
   must be fixed with a new publish instead of a requeue.

3. **Requeue.** Call `relevo.Requeue(ctx, db, ids...)`. It returns how many events it requeued. With
   no ids it returns `0, nil`. Each requeued event becomes `PENDING` with `attempts = 0`,
   `last_error = NULL`, `next_attempt_at = now()`, `updated_at = now()` and `claims = claims + 1`;
   it also sends `pg_notify` on `relevo_outbox` so a `ListenNotify` relay wakes up. Events that are
   not `DEAD` and ids that do not exist are ignored and left untouched; repeated ids are counted once
   and bumped once. A malformed id fails the whole call with a wrapped `relevo: requeue` error and
   requeues nothing. Pass a `pgx.Tx` to make the requeue part of a larger transaction; the wake-up is
   sent on commit. Requeue clears `attempts` and `last_error` but does not change `created_at`, so a
   requeued old event still counts its full age in `OldestPendingAge`.

For an operator using SQL instead of the Go API, the equivalent statement is:

```sql
UPDATE relevo_outbox
   SET status = 'PENDING', attempts = 0, claims = claims + 1,
       last_error = NULL, next_attempt_at = now(), updated_at = now()
 WHERE id = $1 AND status = 'DEAD';
```

The `claims = claims + 1` bump is required: `claims` is the fencing token that makes any outcome
write from a delivery of the old claim discard its result instead of overwriting the requeued row.
The `WHERE id = $1 AND status = 'DEAD'` condition leaves live rows untouched. This statement is
pinned by a test (`TestDocumentedRequeueOfADeadEventDeliversItAgain`). There is no automatic requeue
and no CLI; requeueing is by id only, with no topic filter.

## Migrations

Call `relevo.Migrate(ctx, pool)` once on startup; it is idempotent and safe to call from every
process. It takes a PostgreSQL advisory lock (`7261_0001`) to serialize concurrent migrations. If
`ctx` has no deadline, `Migrate` applies a 30-second default wait for the lock; a caller deadline is
honoured. The unlock runs under its own 5-second deadline. Errors are wrapped as
`relevo: migrate: %w`; a lock failure is wrapped as `relevo: migrate lock: %w`.

What `Migrate` creates or updates:

- `relevo_outbox` with columns (`id`, `topic`, `dedup_key`, `payload`, `status`, `attempts`, `claims`,
  `next_attempt_at`, `last_error`, `sent_at`, `created_at`, `updated_at`), its `CHECK` constraints
  (`status` in `PENDING`/`SENT`/`DEAD`, non-negative attempts and claims, `SENT` requires `sent_at`,
  `DEAD` requires `last_error`) and `ALTER TABLE ... ADD COLUMN IF NOT EXISTS claims` for an outbox
  created by an older version.
- Indexes: unique partial `relevo_outbox_dedup` on `(topic, dedup_key) WHERE dedup_key IS NOT NULL`;
  partial `relevo_outbox_due` on `(next_attempt_at) WHERE status = 'PENDING'`; partial
  `relevo_outbox_dead` on `(created_at) WHERE status = 'DEAD'`.
- `relevo_processed` with primary key `(consumer, event_id)`, `processed_at` defaulting to
  `clock_timestamp()`, the default update for upgraded tables, and index `relevo_processed_at` on
  `(processed_at)`.

### Upgrade note: the `DEAD` index on a large outbox

`Migrate` creates `relevo_outbox_dead` with a plain `CREATE INDEX IF NOT EXISTS ... WHERE status =
'DEAD'`. A plain `CREATE INDEX` scans the table while holding a lock that blocks writes; even though
the index is partial, PostgreSQL must scan the existing rows to find the `DEAD` ones. On a fresh
outbox this is instant, but on an outbox with a large `SENT` history it can stall `Publish` and relay
updates for the duration of the scan. In that case build the index first, in a maintenance window,
with:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS relevo_outbox_dead
  ON relevo_outbox (created_at) WHERE status = 'DEAD';
```

Run it outside a transaction block (for example in `psql` with autocommit); `Migrate` uses
`CREATE INDEX IF NOT EXISTS` and will skip an index that already exists. If a concurrent build fails
and leaves an invalid index, check `pg_index.indisvalid` and drop the invalid index before retrying.
`relevo_outbox` `SENT` rows are not pruned automatically; if you need a retention policy for the
`SENT` history or its payloads, plan your own periodic deletion. `PurgeProcessed` only trims
`relevo_processed`.

## Security

- **Redactor (`WithRedactor`).** The default is the identity function, so by default any error text
  from your `Deliverer` is stored in `last_error` and logged verbatim. `WithRedactor(f)` runs once on
  error text before it reaches `last_error` and before the relay logs it; all copies use the redacted
  text. It is not applied to payloads, topics or dedup keys, so do not put secrets in those fields
  expecting the redactor to remove them. `NewRelay` does not validate the redactor; pass a real
  function. The relay's own log lines include event ids and error text, not payloads; a custom
  `Observer` receives topics and controls what it logs or exports.
- **Payloads and the NUL character.** Payloads are stored as PostgreSQL `jsonb`. A JSON payload may
  not contain a NUL character (`\u0000`) anywhere in a string or an object key, including nested
  values, because `jsonb` cannot store it. `Publish` validates before the insert and returns an error
  wrapping `ErrInvalidEvent` with `relevo: invalid event: payload contains a NUL character, which
  Postgres jsonb cannot store`; the caller's transaction remains usable and the outbox table is
  unchanged. A literal escaped backslash followed by `u0000` (raw JSON `{"a":"\\u0000"}`) is plain
  text and is accepted. Payloads and topics are stored in plaintext in `relevo_outbox`; protect
  database access and any backups accordingly, and note that `ListDead` returns payloads and
  `Delivery` hands the stored `jsonb` text to the `Deliverer`.
- **What is stored in `last_error`.** A new row starts with `last_error = NULL`. On a transient retry
  or a permanent failure, the relay stores `r.redact(err.Error())`: the redactor-transformed error
  text from the `Deliverer` (including `deliverer panicked: <value>` if the `Deliverer` panicked).
  On the hard cap (`attempts > maxAttempts`), the relay stores the literal
  `max_attempts_exceeded`, which is a fixed marker, not deliverer error text. On success (`SENT`)
  `last_error` is set to `NULL`; on `ErrUnavailable` it is left unchanged; `Requeue` clears it to
  `NULL`. `DEAD` rows are required by the database constraint to have a non-null `last_error`.
- **Delivery destinations.** `natsdeliver` publishes the stored payload to the mapped NATS subject
  with the event id as `Nats-Msg-Id`; your own `Deliverer` receives `ID`, `Topic`, `Payload` and
  `Attempt`, and its returned error text is the text the redactor and `last_error` see.

## Troubleshooting

Each row is grounded in behavior pinned by the test suite; the full failure catalogue and its test
names are in [decisions.md](decisions.md#3-failure-catalogue).

| Symptom | Likely cause | What to do |
| --- | --- | --- |
| Events stay `PENDING` and `Due` keeps growing; nothing is delivered | No relay running, database unreachable or `relevo_outbox` missing, pool saturated so workers wait in `Acquire`, or poll interval/listener fallback is long and the listener is down. | Check `Stats` and logs (`relevo: run failed`), `relevo_claim_failures_total`, DSN and pool size; run `Migrate`; check the worker/listener state. The fallback poll catches lost notifications. |
| `PENDING` events keep `attempts = 0` while the destination is down | `Deliverer` returned `ErrUnavailable`; the attempt is refunded and the fixed `WithUnavailableWait` (default 30s) applies. | Restore the destination; check `relevo_deliveries_total{outcome="unavailable"}`. This is intended: an outage never spends the retry budget and never dead-letters the event. |
| Receiver sees the same event twice or a duplicate side effect | At-least-once redelivery after a worker died and its lease expired, after the `SENT` confirmation write failed, after a JetStream duplicate window shorter than lease plus backoff, or a producer published twice without `DedupKey`. | Make the receiver idempotent with `ProcessOnce` in the same transaction as its effect; check `relevo_outcome_write_failures_total{outcome="sent"}` and logs; make the stream `Duplicates` window longer than lease plus backoff; use a content-based `DedupKey` on publish. |
| Event is `DEAD` with `last_error = max_attempts_exceeded` | Attempts were spent without any result ever being recorded; it may have been delivered on the last attempt with a lost confirmation (delivered-but-unrecorded) or never delivered. | Check the receiver by event id (`Delivery.ID` / `Nats-Msg-Id`) first; fix the database write problem; then `Requeue` only if it is safe (Requeue bumps `claims`). Do not blindly requeue. |
| Event is `DEAD` with a redacted error in `last_error` | `Deliverer` returned `ErrPermanent` (DEAD on the first attempt) or failed every attempt up to the cap. | Inspect `ListDead` (`Topic`, `Payload`, `LastError`, `Attempts`); fix the destination/payload/configuration (for NATS: oversized payload or bad subject); then `Requeue` if appropriate. |
| Event reached the destination but stays `PENDING` and is redelivered after the lease | Delivered, but the `SENT` write failed after its confirmation retries; the log says `delivered but could not record SENT; left to its lease` and the observer reports `KindWriteFailed` with reason `sent`. It is not marked `DEAD` for that unless attempts are already exhausted. | Fix the database write failure/locks; rely on receiver deduplication (`ProcessOnce`); the event is redelivered after the lease expires. Do not hand-mark `SENT` unless you have verified the receiver. |
| `NewRelay` returns `relevo: lease ... is shorter than batch ... x per-event budget ...` | The configured lease does not cover `batchSize * perEventBudget`; rows could be re-claimed while still queued. | Lower `WithBatchSize`, `WithDeliverTimeout` or `WithConfirmDelays`, or raise `WithLease`; see [the lease rule](#the-lease-rule). The defaults are valid. |
| `NewRelay` returns pool/deliverer/batch/attempts/duration/interval/worker validation error | An option or argument is outside its allowed range (nil pool or deliverer, batch or attempts below 1, non-positive durations, retry max below base, non-positive poll interval, fewer than one worker). | Pass a non-nil pool and `Deliverer` and valid options from the configuration table; exact messages are in [api.md](api.md#func-newrelay). |
| `Stop` returns `relevo: stop: deliveries still in flight: context deadline exceeded` | A `Deliver` call is still running (bounded by `WithDeliverTimeout`) or a claim statement is still running in the database (its own 30s deadline). | Wait longer and call `Stop` again with a longer context; do not close the pool until `Stop` returns `nil`. `Stop` is safe to call repeatedly and concurrently. |
| `ListenNotify` delivery latency is the fallback interval, not milliseconds | The `LISTEN` connection is down or lost, or a notification was missed. Check `relevo_listener_disconnects_total` and the log `listener lost; polling continues and it will reconnect`. | The fallback poll keeps delivering and the listener reconnects with waits from 500ms doubling to 30s (jittered, reset after a connection that reached `LISTEN`). Check database connectivity/proxies; if a server accepts `LISTEN` and immediately drops it, the reconnect wait can stay near the short end (known limit) but polling still delivers. |
| `RunOnce`/loop logs `relevo: run failed` with a claim error and `relevo_claim_failures_total` rises | Database unreachable, `relevo_outbox` missing/renamed, or a caller deadline expired while waiting for a connection. A cancellation from `Stop` is silent and does not count as a failure. | Check connectivity/migrations and pool capacity; pass a context with an appropriate deadline. |
| `Migrate` fails or waits about 30 seconds then returns `relevo: migrate lock: ...` | Another session holds the migration advisory lock, or a context without a deadline waited the default 30 seconds. | Check for a running migration; wait for it to finish or pass a context with a longer deadline, then retry. |
| `Publish` returns an error wrapping `relevo: invalid event` | Blank/empty `Topic`, missing or invalid JSON `Payload`, NUL character in the payload (any nesting or key), or a blank `DedupKey`. Validation happens before insert, so the transaction stays usable and the table is unchanged. | Fix the event fields; remove/encode the NUL; ensure payload is non-empty valid JSON and topic/dedup key are not blank. A literal `\\u0000` is accepted as text. |
| `Publish` fails with SQLSTATE `40001` under `REPEATABLE READ`/`SERIALIZABLE` | Another transaction committed the same `(Topic, DedupKey)` after this transaction took its snapshot. | Retry the whole transaction, as for any PostgreSQL serialization failure; `Publish` passes the wrapped error through. |
| `Publish` with a repeated `DedupKey` does not store the new payload | A repeated `(Topic, DedupKey)` keeps the **first** payload and silently ignores the new one. | Use a key that identifies the content, not just the entity, if the payload can change. |
| Throughput is lower than expected or the backlog grows | Capacity is roughly `workers / (delivery time + ~2 ms)` in the benchmark; `ListenNotify` buys latency, not capacity. Too few workers, slow deliveries, a small pool, or waiting on a broker acknowledgement can all limit it. | Measure with your real delivery time (see [results.md](results.md)); increase workers while keeping them below the pool and database connection limits, or reduce delivery time. |
| `relevo_deliveries_total{outcome="unavailable"}` keeps growing and NATS events stay pending | `natsdeliver` could not reach the broker (closed/draining connection, no servers, timeout); it wraps `relevo.ErrUnavailable`, so attempts are refunded. | Restore broker reachability; check the NATS connection/network. Events wait and do not spend attempts. |
| NATS event retries until `DEAD` or fails immediately | No stream captures the mapped subject (plain retryable error until attempts are exhausted), or payload is over the server's max payload / the subject is invalid (`ErrPermanent`, straight to `DEAD`). | Create a stream whose subjects match `WithSubject` and the topics; fix the payload or subject mapping; `natsdeliver` does not create streams. |
| An event's outcome is discarded (`relevo_outcomes_discarded_total`) | The row changed while the delivery was in flight (requeued, re-claimed after lease, or otherwise updated); the old outcome is discarded by the `claims` fencing token. | This is expected protection against old writes overwriting newer state. If it is frequent, check for deliveries longer than the lease, manual requeues, or worker pauses; keep the lease rule satisfied. |
| `PurgeProcessed` returns `relevo: purge age must be positive`, or old duplicates reappear | A non-positive `olderThan` was passed, or marks were purged while an event could still be redelivered. | Pass a positive age well above the longest redelivery window (lease plus retry window); see [getting-started.md](getting-started.md#step-5-handle-duplicates-on-the-receiver-with-processonce). |
| `ProcessOnce` returns an error wrapping `relevo: invalid event` | Blank `consumer` or `deliveryID` after trimming spaces. | Pass a non-blank consumer name and the delivery's event id. |
| `promobs.New` or `RegisterStats` returns an error, or a scrape reports an error instead of zeros | The metrics/collector are already registered on that registry, or the `Stats` read failed (with `RegisterStats`, the scrape reports the error as an invalid metric). | Register each metric once per registry, and treat scrape errors as a database availability problem; check `relevo.Stats` and connectivity. |
| An observer slows deliveries or a panic appears in logs | The observer runs synchronously on the delivery path and must be fast and not block; a panic is recovered and logged as `relevo: observer panicked; ignored`, and delivery continues. | Keep `Observe` lightweight/non-blocking; aggregate or buffer in another goroutine if needed. The observer never carries the event id or payload. |
| A worker waits for a connection and does not claim | The pool is saturated by application queries or other workers; workers block in `pool.Acquire(ctx)`. | Increase pool capacity (and database connection limits, including one extra connection per `ListenNotify` process), reduce workers, or free connections; `Stop` still releases workers waiting for a connection. |
