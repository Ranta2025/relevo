# Relevo — decisions

What to choose, why each piece exists, and what breaks without it. Numbers come from
[`results.md`](results.md): one laptop, simulated delivery, read them as a comparison.

## 1. Choosing a strategy

Volume alone almost never decides. What decides is **how fast one delivery is**, **how many you run
in parallel** and **how much latency you can accept**.

| Your situation | Use | Why | Measured (2 ms delivery, 1 s poll) |
| --- | --- | --- | --- |
| A few events, seconds of latency are fine, one destination | `Poll(interval)` | One worker, no extra connection, the simplest thing that is correct. It is what the original project runs. | capacity about 300/s, p50 about 0.5 s |
| More events than one worker can deliver | `PollWorkers(n, interval)` | `n` loops share the table without waiting on each other (`FOR UPDATE SKIP LOCKED`). | about 1,100/s with 4, about 3,300/s with 16 |
| The poll interval is too slow for you | `ListenNotify(n, fallback)` | `Publish` sends a `NOTIFY` on commit and workers wake at once. The poll keeps running underneath. | p50 10 to 15 ms, p99 about 30 ms; same capacity as `PollWorkers` |
| Several services need the same event, you need to replay history, or you need a buffer for bursts | A broker `Deliverer` (`natsdeliver`) | These are properties of a broker. Volume is not one of them. | no throughput gain in the benchmark (per-event acknowledgement) |

Rules of thumb from the measurements, not laws:

- **Capacity is about `workers / (delivery time + ~2 ms)`.** The 2 ms is the claim and the outcome
  write against Postgres. With a 200 ms HTTP call you need about 100 times more workers for the same
  rate, so size from your real delivery time, not from an events-per-second threshold.
- **`ListenNotify` buys latency, not capacity.** Use it when a few seconds of delay is a problem, not
  when the backlog is growing; more workers fix that.
- **A broker is not a faster relay.** Add one for fan-out, replay or burst absorption.
- **Do not switch strategy automatically at runtime.** A live switch can duplicate or lose events,
  which is exactly what this library exists to prevent. Choose, configure, measure.

The first sketch of this project had thresholds: below 50 a poll, below 500 several workers, 5,000
a broker. The measurements do not support them. A single worker already saturates near 300/s with a
2 ms delivery, and 16 workers on a laptop still handled about 2,000/s with a sub-second p50. What this
benchmark cannot tell is where Postgres itself gives out; see the limits in `results.md`.

**Measure yours** with your delivery time and your hardware:

```bash
go build -o /tmp/relevo-bench ./cmd/relevo-bench
/tmp/relevo-bench -work 20ms -strategies poll,workers4,workers16,listen4 -rates 50,200,500,1000
```

## 2. What each piece solves, and what breaks without it

| Piece | Problem it solves | Without it |
| --- | --- | --- |
| **Outbox row written in your transaction** (`Publish`) | Two writes to two systems cannot be atomic. | A crash between "commit" and "send" loses the event; a rollback after sending announces something that never happened. |
| **Claim in one `UPDATE ... FOR UPDATE SKIP LOCKED`** | Two workers must never take the same event, and none should wait for another. | Duplicate deliveries, or workers serialised behind one lock. |
| **`next_attempt_at` as retry time and lease** | A worker that dies mid-delivery must not strand its event. | The event stays claimed forever, or a separate lock table has to be cleaned up. |
| **`claims`, a monotonic fencing token** | The result of an old delivery must not overwrite a newer state. | A late failure from claim #1 can be applied after the event was requeued or re-claimed. `attempts` cannot be the token because it is refunded on `ErrUnavailable`. |
| **Attempt cap checked before delivering** | A persistent database failure must not resend the same event forever. | An event whose result can never be recorded is delivered in a loop. |
| **Backoff with a cap** | A destination that is down must not be hammered. | A hot retry loop, or all events burned in the first minute of an outage. |
| **`DEAD` status** | An event that cannot be delivered needs a place to wait for a human. | It retries forever or disappears. |
| **`ErrUnavailable` refunds the attempt** | An outage is not the event's fault. | A long outage dead-letters every event. |
| **`ErrPermanent` goes straight to `DEAD`** | Retrying cannot fix a payload the destination will never accept. | Wasted attempts and noise before the same outcome. |
| **Retry only the "mark SENT" write** | The event already left; only the bookkeeping failed. | Re-sending an event just because the database hiccuped. |
| **`ProcessOnce` on the receiver side** | Delivery is at-least-once, so the receiver may see an event twice. | The side effect (an email, a charge) happens twice. |
| **`DedupKey` on `Publish`** | A producer that retries must not create two events. | Duplicate events in the outbox. |
| **`NOTIFY` on commit (`ListenNotify`)** | Waiting for the next poll tick adds latency. | Latency of half the poll interval. |
| **Fallback poll under `ListenNotify`** | A notification can be lost, and retries become due without any notification. | Events stuck until the next publish. |
| **`Stop` waits for deliveries in flight** | Closing the pool under a delivery loses its outcome write. | The event waits out its lease and is redelivered. |

## 3. Failure catalogue

Each row is a test. "Expected" is what the library guarantees; the test name is where to read it.

| Failure | Expected | Test |
| --- | --- | --- |
| Transaction rolls back after `Publish` | No row, nothing delivered | `TestPublishRollbackLeavesNoEvent` |
| Invalid event (blank topic, bad JSON, NUL character) | `ErrInvalidEvent`, table unchanged, caller's transaction still usable | `TestPublishRejectsInvalidEventsAndLeavesTableUnchanged` |
| Same `DedupKey` published twice, or by 12 publishers at once | One row, same id returned | `TestPublishSameDedupKeyStoresOnceAndReturnsSameID`, `TestConcurrentPublishOfTheSameDedupKeyStoresOneRow` |
| Deliverer fails twice, then works | Backoff between tries, ends `SENT` | `TestFailsTwiceThenSucceedsWithBackoff` |
| Deliverer always fails | `DEAD` at the attempt cap, error kept | `TestAlwaysFailingEndsDeadAtMaxAttempts` |
| Permanent error | `DEAD` on the first attempt | `TestPermanentErrorGoesDeadImmediately` |
| Destination unavailable for a long time | Attempts not spent, never `DEAD` | `TestUnavailableNeverSpendsAttempts` |
| Worker dies mid-delivery | Lease expires, event redelivered, never lost | `TestLeasedEventIsNotClaimedAgainUntilLeaseExpires` |
| Four workers, 400 events | Each delivered exactly once | `TestPollWorkersDeliverEveryEventExactlyOnce` |
| Event requeued while an old delivery is in flight | The old outcome is discarded | `TestLateFailureOfAnOldAttemptIsDiscarded`, `TestLateSuccessOfAnOldAttemptIsDiscarded` |
| Late write of an older claim after an `ErrUnavailable` refund | Discarded | `TestLateOutcomeOfAnOlderClaimIsDiscardedAfterAnUnavailableRefund` |
| Attempts spent but the result was never recorded | `DEAD` without delivering again | `TestAttemptCapIsCheckedBeforeDelivering` |
| Delivered, but the `SENT` write fails | Stays pending under its lease, redelivered later, not `DEAD` | `TestConfirmationWriteFailureIsNotDeadAndRedeliversAfterLease` |
| Same, with a receiver using `ProcessOnce` | The effect is applied once | `TestRedeliveryAfterLostConfirmationAppliesEffectOnce` |
| Same, with NATS JetStream | One message in the stream | `TestNATSRedeliveryAfterLostConfirmationStoresOneMessage` |
| NATS broker goes away | Events wait with attempts untouched, delivered when it returns | `TestNATSBrokerDownKeepsEventsAndSpendsNoAttempts` |
| `NOTIFY` lost | The fallback poll delivers it | `TestFallbackPollCatchesAnEventWhoseNotificationWasLost` |
| Listening connection killed | Reconnects and catches up | `TestListenNotifyReconnectsAfterTheListeningConnectionDies` |
| `Stop` called from several goroutines, or while a run is in flight | No panic, no new claims, waits for every worker | `TestConcurrentStopDoesNotPanic`, `TestStopPreventsNewClaimsWhileARunIsInFlight`, `TestStopWaitsForEveryWorker` |

## 4. Guarantees and non-guarantees

- **At-least-once, never silent loss.** An event that was committed is delivered, or ends `DEAD` with
  its error. Exactly-once is not promised: make the receiver idempotent (`ProcessOnce`, or the
  `Nats-Msg-Id` header on JetStream).
- **No ordering.** With `PollWorkers`/`ListenNotify` events are not delivered in publish order, and
  even with one worker a retried event goes behind newer ones. If you need ordering, this is not the
  tool without extra design.
- **A repeated `DedupKey` keeps the first payload** and ignores the new one. Use a key that identifies
  the content if the payload can change.
- **`DEAD` is a decision for a human.** It can mean "never delivered" or, when it happens on the last
  attempt after a lost confirmation, "delivered but never recorded". Check the receiver before
  requeueing. Inspect with `relevo.ListDead(ctx, pool, limit)` and requeue with
  `relevo.Requeue(ctx, pool, ids...)`: it resets the attempts, clears the error, makes the event due
  now, wakes a `ListenNotify` relay and ignores ids that are not `DEAD`. It bumps `claims`, which is
  not optional: it invalidates the outcome of any delivery still in flight. Both accept a `pgx.Tx`.
- **Under `REPEATABLE READ`/`SERIALIZABLE`**, publishing a `DedupKey` that another transaction
  committed after your snapshot fails with a serialization failure (`40001`): retry the transaction.
- **JetStream duplicate window.** The stream's `Duplicates` window must be longer than the relay's
  lease plus its backoff, or a redelivered event can be stored twice.
- **`Deliverer` must be safe for concurrent use** whenever you run more than one worker.

## 5. Known limits and open follow-ups

- `Stop` frees a worker that is waiting for a connection from a saturated pool, but a claim
  statement that already started is never abandoned (it runs under its own 30 s deadline), so a `Stop`
  can wait for it.
- **Observability.** `Observer` has one method taking an `Observation` with a `Kind`, so adding a
  kind later does not break implementers. It runs on the delivery path and its panics are recovered;
  a slow observer slows deliveries, which is documented rather than hidden behind a queue that could
  drop or reorder observations. `Stats` reads PENDING and DEAD rows only (both partially indexed; the
  DEAD index is created by `Migrate` with a plain `CREATE INDEX`, which blocks writes while it scans the table once: on an outbox with a large SENT history, build it first with `CREATE INDEX CONCURRENTLY IF NOT EXISTS relevo_outbox_dead ON relevo_outbox (created_at) WHERE status = 'DEAD'` and `Migrate` will skip it). The age of the
  oldest pending event counts time since publication, retries included. A failed `Stats` read makes a
  scrape fail instead of reporting zeros. OpenTelemetry is not included: the `Observer` is neutral, so
  an adapter is small.
- The `ListenNotify` listener reconnects with exponential backoff (0.5 s doubling to 30 s) and
  +/-20% jitter, starting over after any connection that reached `LISTEN`.
- Under `ListenNotify` each notification wakes every worker, so a high publish rate multiplies claim
  queries by the number of workers (coalesced per worker). It is the price of low latency.
- `relevo-bench` and the two PR #2 changes (listener backoff, stop-aware claim) went through the
  native review afterwards; see `odd/tasks/relevo-core.md`, Log L24. The bench orchestrator still has
  no unit tests beyond its pure helpers (percentiles, verdict, flag and DSN checks): it is verified
  by running it.
- The listener reconnect schedule resets after any connection that reached `LISTEN`. A server that
  accepts `LISTEN` and then drops the connection at once (a reaping proxy, for example) keeps the
  listener in a 0.5 s reconnect loop; the backoff never engages. The polling fallback keeps delivering.
- Some tests are timing-based: the saturated-pool `Stop` test waits a fixed 300 ms before calling
  `Stop`, and the listener-backoff test does not drive consecutive connection failures before
  `LISTEN`, so the growth of the wait in the live loop is covered by the pure schedule tests and not
  end to end.
- `Requeue` is by id only: no filter by topic, no automatic requeue, no CLI. Deciding that a dead event is
  safe to resend is a human's job (see the `DEAD` note in section 4).
