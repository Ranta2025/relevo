# Relevo observability
Feature: make the relay observable from the outside (Stats snapshot, Observer hooks, Prometheus adapter).
Branch: feat/observability. Prometheus chosen by the user (already used in another project); OpenTelemetry out of scope.

## Specs
- S1. `Stats(ctx, pool)` returns a snapshot read from the database: events pending, events due (ready to deliver now), age of the oldest pending event, and DEAD events. It works with several processes because it reads the source of truth.
- S2. An optional `Observer` on the relay with a hook per decision: event claimed, delivered, retry scheduled, moved to DEAD, attempt refunded for "unavailable", result discarded by the fencing token, confirmation lost, listener reconnecting. The default does nothing and costs nothing.
- S3. If the observer panics, the relay catches it and keeps delivering: observability must never break delivery.
- S4. A Prometheus adapter in a subpackage (`relevo/promobs`): counters, a latency histogram and the gauges from Stats. Separate so the core does not carry the dependency.
- S5. No high-cardinality labels: topic yes, event id never. The observer runs on the delivery path, so it must be fast and must not block; documented.
- S6. Out of scope: Requeue API, distributed traces, OpenTelemetry.

## Tasks
- T1 (S1) Stats + partial index for DEAD. Route: inline. Commit: 249bc25 (native review approved)
- T2 (S2, S3, S5) Observer in the relay. Route: inline. Commits: 90df65d, then the review follow-up (native review approved)
- T3 (S4, S5) promobs adapter. Route: inline. Commit: a7e5b15 (not natively reviewed: new package, no shared code; verified by tests and a mutation check)
- T4 (S1-S5) docs (README, decisions), CI, native review per slice. Route: inline. Commit: a7e5b15 and the follow-ups

## Log
- L1 (user, verbatim): "me parece perfecto usa prometheus que ya lo he usado en otro proyecto" (approving the plan: Stats, Observer, Prometheus adapter).
- L2 (evidence). **Native reviews.** T2 (`review-208fd678fc861887`, resilience + reliability): approved, 3 advisories, all applied. A claim that fails because the caller's deadline expired was silenced by `ctx.Err() == nil` (only cancellation should be silent); `listener_lost` was also reported for a listener that never connected. Both were seen failing first. The third asked for tests of the shared helper per outcome; they passed immediately (they pin existing behavior). T1 (`review-11bd2829a0a05cb8`, risk + reliability): approved. Its real finding: `Migrate` builds the DEAD index with a plain `CREATE INDEX`, which blocks writes while it scans an existing table; documented in `docs/decisions.md` with the `CREATE INDEX CONCURRENTLY IF NOT EXISTS` recipe to run first. The stats tests were strengthened (a not-due retry now drives the oldest age; the index test checks the partial predicate). My own mistake worth recording: a first version of one new test held a pooled connection while trying to exhaust the pool and hung for the full test timeout; and `pkill -f` matched its own shell. T3 was not natively reviewed (see T3); its test was verified with a mutation (routing `discarded` into the write-failure counter fails it). A first `go get` for the Prometheus client timed out at 180 s in the foreground and had to be run in the background.
- L3 (evidence). promobs was natively reviewed afterwards (`review-252e601b6a4748e8`, risk + readability + reliability, high tier): approved. Its one real warning (three lenses agreed): a failed `promobs.New` left the collectors it had already registered in the registry. Fixed test-first: a test registers a clashing metric for the sixth collector, expects `New` to fail, unregisters the clash and registers a collector with the first collector's exact descriptor (RED before the rollback loop, GREEN after; also verified by temporarily removing the rollback). While fixing it I learned and recorded that `prometheus.Registry.Unregister` does not release the name's help/labels for the process lifetime, so a name clash is fixed at the clashing metric; the code comment says so. Also applied: comment on the histogram bucket choice, dead variable in `promobs_e2e_test.go` removed. The README double-`relay` example the readability lens flagged was already gone after the docs rewrite.
