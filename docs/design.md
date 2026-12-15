# Relevo — design

A Go library that stores events in the same Postgres transaction as the business change and delivers them reliably, without losing or duplicating work. It is extracted from the outbox that the original project already runs in production.

## 1. The problem

An app changes its data and must tell something else (send a message, call an API, feed a service). Two writes to two systems cannot be atomic. The failure modes:

| Failure | What goes wrong without a design |
| --- | --- |
| App crashes after commit, before sending | Event lost |
| App sends, then the transaction rolls back | Event for something that never happened |
| Delivery fails (network, provider down) | Lost, or retried in a hot loop |
| Two workers pick the same event | Delivered twice |
| Worker dies mid-delivery | Stuck forever, or delivered twice |
| Same event arrives twice at the consumer | Duplicate side effect |

The outbox pattern fixes the first two: the event is a row written in the **same transaction** as the change. Everything else is the relay's job.

## 2. What this is and is not

**Is:** a library you embed. It owns the outbox table, the claim protocol, retries, the dead-letter set and the idempotency key. The host app supplies a transaction and a `Deliverer` (where events go).

**Is not:** a broker, a Kafka/RabbitMQ replacement, an auth system, a place for business logic, or something that switches strategy by itself at runtime (a live switch can duplicate or lose events).

**Guarantee: at-least-once, never silent loss.** Exactly-once delivery is not claimed. Duplicates are possible (see §6) and the idempotency key lets the receiver drop them. This is the same promise the original project makes in its lease comment.

## 3. Two axes, not one

Writing this design corrected an assumption in the first plan. "Poll / workers / ListenNotify / NATS" mix two independent choices:

| Axis | Question | Options |
| --- | --- | --- |
| **Claim strategy** | How does the relay find and take work from Postgres? | `Poll` (ticker, the original project today), `PollWorkers` (N claim loops with `SKIP LOCKED`), `ListenNotify` (a NOTIFY wakes the loop, ticker as fallback) |
| **Deliverer** | Where does a claimed event go? | in-process handler (queue mode, no broker), HTTP, NATS JetStream, later RabbitMQ/Kafka |

NATS is a destination, not a way to read the outbox: the relay always reads Postgres, then publishes to NATS. A broker earns its place for reasons other than volume (fan-out to several services, replay, burst buffering), which is why it sits on the delivery axis.

## 4. Data model

```sql
CREATE TABLE relevo_outbox (
  id              uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
  topic           text        NOT NULL,
  dedup_key       text,                       -- caller idempotency key, optional
  payload         jsonb       NOT NULL,
  status          text        NOT NULL DEFAULT 'PENDING'
                  CHECK (status IN ('PENDING', 'SENT', 'DEAD')),
  attempts        integer     NOT NULL DEFAULT 0 CHECK (attempts >= 0),  -- retry budget; ErrUnavailable refunds it
  claims          integer     NOT NULL DEFAULT 0 CHECK (claims >= 0),    -- fencing token: only goes up
  next_attempt_at timestamptz NOT NULL DEFAULT now(),   -- retry time AND claim lease
  last_error      text,
  sent_at         timestamptz,
  created_at      timestamptz NOT NULL DEFAULT now(),
  updated_at      timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT relevo_sent_has_time CHECK (status <> 'SENT' OR sent_at IS NOT NULL),
  CONSTRAINT relevo_dead_has_error CHECK (status <> 'DEAD' OR last_error IS NOT NULL)
);
CREATE UNIQUE INDEX relevo_outbox_dedup ON relevo_outbox (topic, dedup_key) WHERE dedup_key IS NOT NULL;
CREATE INDEX relevo_outbox_due ON relevo_outbox (next_attempt_at) WHERE status = 'PENDING';
```

Decisions inherited from the original project:

- **`next_attempt_at` is both the retry schedule and the lease.** Claiming pushes it forward; a crashed worker's row simply becomes due again. One column, no separate lock table.
- **Partial index on `PENDING`** keeps the due-scan small as history grows.
- **`dedup_key` makes `Publish` idempotent** (`ON CONFLICT DO NOTHING`), as `entry_id UNIQUE` does in the original project.
- **Invariants are CHECK constraints**, so the database rejects impossible states (`SENT` without a timestamp, `DEAD` without a reason). The original project added them with `NOT VALID` because it had old rows; a fresh install can validate them from day one.
- **The dead-letter set is the rows with `status = 'DEAD'`**, listed with `ListDead` and put back with `Requeue`. One table keeps `Publish`, claim and DLQ in one place and makes "requeue a dead event" a single `UPDATE`.

## 5. Claim protocol

```sql
UPDATE relevo_outbox AS m
   SET attempts = m.attempts + 1,
       claims = m.claims + 1,
       next_attempt_at = now() + make_interval(secs => $lease),
       updated_at = now()
 WHERE m.id IN (
   SELECT id FROM relevo_outbox
    WHERE status = 'PENDING' AND next_attempt_at <= now()
    ORDER BY next_attempt_at
    LIMIT $batch
    FOR UPDATE SKIP LOCKED)
RETURNING m.id, m.topic, m.payload, m.attempts, m.claims;
```

- Claim and `attempts + 1` are **one statement**: two workers cannot take the same row, and the attempt is counted before the work starts.
- `SKIP LOCKED` lets N workers share the table without waiting on each other.
- The returned `claims` is the **fencing token** for this claim. It is a separate monotonic counter because `attempts` can be refunded (`ErrUnavailable`): a token that can go back would let a late write of an older claim match again (found by the T3 review, fixed in T5).

### State machine

```text
 Publish ──► PENDING ──claim──► (leased) ──deliver ok──► SENT
                ▲                  │
                │                  ├─ transient error, attempts < max ─► PENDING (backoff)
                │                  ├─ ErrUnavailable ─► PENDING (short fixed wait, attempt refunded)
                │                  ├─ ErrPermanent, or attempts >= max ─► DEAD
                └──── lease expires (worker died) ───────┘
```

## 6. Rules the original project audits taught

Each rule is a bug the original project had and fixed; Relevo starts with them as requirements.

1. **Fenced outcome writes** (audit 4, S1). Every write after delivery carries `WHERE id = $1 AND status = 'PENDING' AND claims = $claimed`. If the row changed while the delivery was in the air (requeued, cancelled, re-claimed), the outcome is discarded and logged, never applied. Without this, a late failure from an old attempt overwrites a newer success.
2. **A hard attempt cap checked before delivering.** If a claim returns `attempts > max`, the row goes to `DEAD` without calling the deliverer. This stops a persistent DB failure from re-sending the same event forever.
3. **Delivered but not recorded is not a failure.** If the deliverer succeeds and the confirmation write fails, retry only the write (short delays), never the delivery. If it still fails, leave the row to its lease: it will be redelivered (at-least-once) and the receiver dedups by `Delivery.ID` (`ProcessOnce`). It is not marked `DEAD` for that **unless every attempt is already spent**: if this happened on the last attempt, the next claim finds `attempts > max` and closes the row as `DEAD` with `last_error = max_attempts_exceeded` without delivering again (rule 2). That state means "delivered, confirmation lost" as often as "never delivered": an operator must check the receiver before requeueing.
4. **"Unavailable" does not spend an attempt.** A deliverer that is not connected returns `ErrUnavailable`; the attempt is refunded and a short fixed wait applies, so an outage does not burn the retry budget.
5. **Bounded in-flight work vs the lease** (audit 4, S3). The original project claimed 25 rows into a single slow sender and the lease expired on rows still waiting, so they were claimed again and sent twice. Each worker claims a batch and works through it one event at a time, and `NewRelay` refuses a configuration where `batch x per-event budget` exceeds the lease. The per-event budget is the delivery timeout plus every try of the outcome write (5 s each) and the waits between tries, so a claimed row never waits longer than its lease.
6. **Graceful shutdown** (audit 4, S4). `Stop(ctx)` stops claiming, waits for in-flight deliveries up to a deadline, and only then lets the host close the pool.
7. **Backoff** `min(max, base * 2^(attempts-1))`, the original project defaults base 30 s, cap 30 min, 8 attempts, so roughly an hour of provider outage does not kill events.
8. **Secrets never reach logs or `last_error`.** The original project redacts phone numbers; Relevo takes a `Redactor` hook applied once, and all copies (row, log) use the redacted text.

## 7. Failure matrix (each row becomes a test, S4)

| Scenario | Expected |
| --- | --- |
| Rollback after `Publish` | No row, nothing delivered |
| Crash after commit, before delivery | Row stays `PENDING`, delivered after restart |
| Deliverer fails twice, then succeeds | Backoff between tries, ends `SENT`, attempts = 3 |
| Deliverer always fails | Ends `DEAD` at max attempts, `last_error` set |
| `ErrUnavailable` for a long time | Attempts unchanged, never `DEAD` |
| Worker dies mid-delivery | Lease expires, redelivered, never lost |
| Two workers, one row | Delivered once (concurrency test with N workers) |
| Row requeued while an old attempt is in flight | Old outcome discarded, new attempt unaffected |
| Confirmation write fails after success | Not `DEAD`; redelivered after lease; consumer dedups |
| Same `dedup_key` published twice | One row |
| Rejected input (bad topic, nil payload) | Error, table unchanged |

## 8. Public API (sketch, refined in T2/T3)

```go
// Publish inside the caller's transaction.
func Publish(ctx context.Context, tx pgx.Tx, e Event) error

type Deliverer interface {
    Deliver(ctx context.Context, e Event) error // wrap ErrUnavailable / ErrPermanent
}

relay := relevo.NewRelay(pool, deliverer,
    relevo.WithStrategy(relevo.Poll(5*time.Second)),       // or PollWorkers(4), ListenNotify()
    relevo.WithRetry(30*time.Second, 30*time.Minute, 8))
relay.Start(ctx)
defer relay.Stop(shutdownCtx)
```

`Event.ID` doubles as the idempotency key handed to the receiver (for NATS, the `Nats-Msg-Id` header, which JetStream uses to drop duplicates inside its window).

## 9. Open questions

- Consumer-side dedup: decided in T4. `ProcessOnce(tx, consumer, deliveryID)` writes a mark in the receiver's own transaction; `PurgeProcessed` trims old marks (keep the age above the longest redelivery window).
- Ordering: decided in T5. Ordering across events is **not guaranteed** under `PollWorkers` (and not strictly under `Poll` either, since a retried event goes behind newer ones). Documented as a non-guarantee; an ordering key is out of scope.
