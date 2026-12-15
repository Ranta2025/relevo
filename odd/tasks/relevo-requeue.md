# Relevo requeue
Feature: an API to inspect and requeue DEAD events instead of hand-written SQL.
Branch: feat/requeue. Approved by the user ("si sigue" after the observability close-out proposed Requeue as the next step).

## Specs
- S1. `ListDead(ctx, db, limit)` returns the DEAD events (id, topic, payload, last error, attempts, created/died time), oldest first, so a human can inspect them before requeueing (a DEAD event can mean "delivered but never recorded").
- S2. `Requeue(ctx, db, ids...)` puts DEAD events back in the queue and returns how many were requeued: status PENDING, attempts 0, last error cleared, due now, and `claims + 1` so the outcome of any delivery still in flight is discarded. Ids that are not DEAD (or do not exist) are ignored and untouched.
- S3. Requeue wakes a `ListenNotify` relay immediately (it notifies, like `Publish`).
- S4. `db` is anything with `Query`/`QueryRow` (a pool or a `pgx.Tx`), so a requeue can join a transaction.
- S5. Out of scope: requeue by topic or filter, automatic requeue, a CLI.

## Tasks
- T1 (S1) ListDead. Route: inline.
- T2 (S2, S3, S4) Requeue. Route: inline. Tests mutation-checked (no notify, no fencing bump).
- T3 docs (README, decisions: the SQL recipe becomes the API; design.md mentions a view that never existed). Commit: -

## Log
- L1 (user, verbatim): "si sigue" (answering "¿Seguimos con `Requeue`?").
- L2 (evidence). Native review (`review-584ef608e7a27d3f`, risk + reliability, high tier): approved, one suggestion: the tests only requeued a single id, so the batch contract was unproved. Added a test with duplicates and a live event in the same call (passes: it pins behavior). Mutations performed before the review: without `pg_notify` the wake-up test fails, without `claims + 1` the fencing assertion fails. Found while writing the docs: `docs/design.md` described a `relevo_dead_letters` view that was never created; corrected to describe `ListDead`.
