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
- T1 (S1) Stats + partial index for DEAD. Route: inline. Commit: -
- T2 (S2, S3, S5) Observer in the relay. Route: inline. Commit: -
- T3 (S4, S5) promobs adapter. Route: inline. Commit: -
- T4 (S1-S5) docs (README, decisions), CI, native review per slice. Route: inline. Commit: -

## Log
- L1 (user, verbatim): "me parece perfecto usa prometheus que ya lo he usado en otro proyecto" (approving the plan: Stats, Observer, Prometheus adapter).
