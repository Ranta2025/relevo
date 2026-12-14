# Relevo — reliable event delivery for Go

Feature: a reusable Go library that publishes and consumes events without losing or duplicating them, extracted from the outbox that the original project already runs. Delivery strategy is explicit and measured, not guessed. Phase 1 (this document): library, strategies, failure tests, measurements. Out of scope: RabbitMQ and Kafka adapters, automatic strategy switching.

## Specs

- **S1** Extracted from the original project. The user's words: «hacer lo que ya hice en [proyecto privado] en una libreria para no tener que repetir el codigo». The design starts from what the original project already solved, rewritten in Go and generic: no WhatsApp, any destination behind an adapter.

- **S2** Transactional publish. An event is stored in the same Postgres transaction as the business change. If the app dies after commit, the event is still delivered; if the transaction rolls back, no event exists. *(Derived from the outbox pattern, Log L3.)*

- **S3** Pluggable strategies, chosen explicitly. The user's words: «la libreria puede tener dependiendo la cantidad de flujo puede usar una via o otra mas robusta y optimizada». Same `Publish()` code, one line of configuration selects how the relay claims work: `Poll` (the original project behaviour), `PollWorkers` (several workers, `FOR UPDATE SKIP LOCKED`), `ListenNotify` (low latency without waiting for a poll tick). Where events go is a second, independent choice, a `Deliverer`: in-process handler, HTTP, or NATS JetStream (see `docs/design.md` §3). Strategy never switches by itself at runtime, because a live switch can duplicate or lose events. *(Log L3, L4.)*

- **S4** Reliability under failure. Failed delivery retries with exponential backoff up to a maximum, then becomes a dead event (`status = DEAD`, listed by a `relevo_dead_letters` view); the consumer ignores a duplicate (idempotency key); two workers never claim the same event. Each guarantee is asserted by a failure test (broker down, consumer crash, relay crash mid-batch, duplicate delivery) that checks nothing is lost, nothing is processed twice, and rejected input leaves stored data unchanged.

- **S5** Measured numbers. The user's words: «que volumen en la vida real me dice cambia y pon esta otra, para saber que metodo usar dependiendo el flujo de datos». A benchmark harness ramps load (50, 500, 5,000, 20,000 events/s) per strategy and records throughput, p50/p99 latency and the point where each one degrades. Results in `docs/results.md`, each with the command that produced it and the hardware. External figures (blogs) are context only, never the published numbers.

- **S6** Decision guide. `README.md` and `docs/decisions.md` explain when to use each strategy, driven by S5 plus the non-volume factors (transactional enqueue, fan-out to several consumers, replay, operational cost, bursts).

- **S7** Non-goals, stated in the README: not a broker, not a replacement for Kafka/RabbitMQ, no automatic strategy switching, no business logic, no WhatsApp.

- **S8** Failure demo. `go run ./cmd/relevo-demo` cuts the broker and kills a consumer mid-batch, then prints what the library decided. Its output is recorded in the README, as `cauce` does.

- **S9** Understood, not just generated. The user's words: «me gusta aprender lo que hago para guiar bien a la ia». Each strategy and each failure case gets a short note in `docs/decisions.md` saying what problem it solves and what breaks without it.

## Tasks

| ID | Spec | What | Route | Commit |
| --- | --- | --- | --- | --- |
| T1 | S1 | Read the original project's outbox, invariants migration and concurrency audit; write `docs/design.md` (problem, non-goals, data model, claim protocol) | inline | `adefc04` |
| T2 | S2 | Outbox table + `Publish(tx, event)` + SQL migration, with integration tests (Testcontainers) | inline | `863ce0a` |
| T3 | S3,S4 | `Poll` strategy: claim, deliver via adapter, retry with backoff, dead-letter | inline | `7e1b550`, `15cfe5b` (review fix) |
| T4 | S4 | Idempotent consumer + failure tests (relay crash, duplicate, adapter down) | inline | `74722ee` |
| T5 | S3 | `PollWorkers`: `SKIP LOCKED`, N workers, no double claim (concurrency test) | inline | `e32fc9a` |
| T6 | S3 | `ListenNotify` wake-up on top of the claim loop | inline | `5a991bd` |
| T7 | S3 | `NATS` JetStream `Deliverer` (dedup via `Nats-Msg-Id`) | inline | |
| T8 | S5 | Benchmark harness: load ramp, throughput and latency per strategy; `docs/results.md` | inline | |
| T9 | S6,S9 | `docs/decisions.md` and README decision guide from T8 numbers | inline | |
| T10 | S8 | `cmd/relevo-demo` failure demo; record output in README | inline | |
| T11 | S7 | CI (GitHub Actions), README polish, non-goals | inline | |

Risk notes: T3-T5 touch concurrency (claim races) and T2 touches stored data; each gets its own commit so a native review can take it alone.

## Log

- **L1** (user, original idea): «muchos de los proyectos que hacemos llevan lo mismo , login , roles, hash de claves, jwt, y consulta a bases de datos [...] se me ocurre un proyecto para el portafolio, hacer un motor, un sdk parecido a supabase, que nos ayude a automatizar esas funciones que son tan repetitivas y hacerlo en un lenguaje rapido como go»
- **L2** (user): «soy junior [...] me gusta aprender lo que hago para guiar bien a la ia ayer termine un proyecto en [proyecto privado] que maneja envios de mensajes y ya se como funciona esa concurrencia [...] ya porque la ia escribe el codigo es saber armar la solucion dependiendo el problema, y darle la mejor solucion»
- **L3** (user): «si el hacer lo que ya hice en [proyecto privado] en una libreria para no tener que repetir el codigo eso es lo que propones ??» — direction agreed: auth engine dropped, event-delivery library chosen (evidence: auth already built in several projects; `cauce` non-goals; gap is messaging).
- **L4** (user): «en [proyecto privado] como son pocos mensajes [...] un worker que se ejecuta cada cinco segundos [...] la libreria puede tener dependiendo la cantidad de flujo [...] menos de 50, el que tengo, menos de 500 varios worker que trabajan juntos, 5000 que usa rebbit o kafka, puede ser algo asi ??» — adjusted: strategies are explicit, thresholds come from measurement (S5), 5,000 events/s does not justify a broker on its own.
- **L5** (user): «me interesa aprender bien eso, que volumen en la vida real me dice cambia y pon esta otra» → S5, S6, S9. «dale empezemos con el plan».
- **L6** (agent, design finding while doing T1): NATS is a delivery destination, not a way to read the outbox; the relay always reads Postgres. S3 and T7 rewritten (two axes: claim strategy x deliverer). S4 wording: dead events are `status = DEAD` plus a view, one table instead of two. No user requirement changed.
- **L7** (agent, T4 decision, resolves design §9 first question): receiver-side dedup ships as a small helper, `relevo_processed(consumer, event_id)`, written in the receiver's own transaction: `ProcessOnce(ctx, tx, consumer, deliveryID) (first bool, err)`. The effect and the mark commit or roll back together, so at-least-once delivery becomes one effect. Includes `PurgeProcessed(ctx, pool, olderThan)` because the table grows. Ordering question (§9 second) stays open until T5.
- **L8** (evidence, native review of T3 `7e1b550`, lineage `review-e5841ba1f71ccbec`, tier high, lenses risk/resilience/reliability): 2 CRITICAL findings corroborated and fixed in `15cfe5b` (Stop closed the channel outside the mutex; loop could start a run after Stop because select picks a ready ticker at random). RED observed for the second (relay claimed work after Stop, iteration 5 of 12); the first race is narrow and its test does not fail every run. Review approved by the targeted validator and acknowledged (authority burned). First attempt over all of T2-T4 (1,702 lines, 82 KB prompt) timed out at ~16 min with no verdict; split into slices as the user chose. T2+T4 slice still to review (R1b).
- **L9** (advisory findings from that review, non-blocking, follow-ups, not corrections):
  - R3-004 / R4-dead: an event delivered but whose SENT write failed on its LAST attempt is later marked DEAD `max_attempts_exceeded` without redelivery. Same behaviour as the original project, but `docs/design.md` §6 rule 3 says "never DEAD". Fix the wording (or the behaviour) before T9.
  - R4-refund: `markUnavailable` decrements `attempts`, so the fencing token is not monotonic; a late write from an older claim could match a reused value. Matters once T5 runs several workers: revisit before or during T5.
  - R3-002: lease validation ignores outcome-write and confirmation time (refuter marked the CRITICAL version refuted; keep as hardening).
- **L10** (agent, T5): L9 follow-up R4-refund resolved in T5. The fencing token is now `claims` (monotonic, bumped by every claim, never refunded); `attempts` stays the retry budget. Reproduced first: a late write of claim #1 was applied after claim #2 refunded its attempt. Requeue must bump `claims` (test helper does). Ordering across workers is NOT guaranteed (state in README, T9).
- **L11** (evidence, native review of T5 slice `29a141a..e32fc9a`, lineage `review-683a871eaf8bc302`, tier high): 1 CRITICAL corroborated (R3-001): removing `runMu` let an external concurrent `RunOnce` overlap the `Poll` worker, so a Deliverer written for one call at a time could be called concurrently. RED observed (max in flight 5), fixed by serializing `RunOnce` when the strategy has a single worker (`PollWorkers(n>1)` stays concurrent and its Deliverer must be goroutine-safe). Approved by the targeted validator and acknowledged (authority burned). No non-blocking findings.
- **L12** (evidence, native review of T2 slice `d878166..863ce0a`, lineage `review-491534c0810dfc83`, tier high): 1 CRITICAL corroborated (R3-001): a payload with an escaped NUL (`\u0000`) passed validation but Postgres jsonb rejects it, so `Publish` returned a database error and left the caller's transaction aborted instead of returning `ErrInvalidEvent`. RED observed (4 cases), fixed by decoding the JSON and refusing a NUL in any string or key (an escaped backslash followed by `u0000` stays valid, pinned by a test). Approved by the targeted validator and acknowledged (authority burned). My first RED run hung because my own new test left a transaction open on failure: tests that begin a transaction now `defer Rollback`.
- **L13** (advisory findings from the T2 review, non-blocking, follow-ups): (a) under REPEATABLE READ a concurrent publish of the same dedup key can make `Publish` return a generic no-rows error (the fallback SELECT uses the old snapshot): document or handle; (b) `Migrate` waits on the advisory lock with no timeout and unlocks with `WithoutCancel`; (c) a repeated dedup key silently discards a changed payload: document in the `Event` comment; (d) tests TRUNCATE whatever `RELEVO_TEST_DSN` points at: guard it; (e) no concurrent same-dedup-key test yet. The lifecycle-writer finding (R4-no-outbox-lifecycle-writer) is an artifact of reviewing T2 alone: T3 supplies it.
- **L14** (evidence, native review of T4 slice `99806ae..74722ee`, lineage `review-dc8deff6ac1a6d83`, tier high): approved with no blocking findings, acknowledged (authority burned). One advisory (R3-001, follow-up): `processed_at DEFAULT now()` is the transaction START time, so a receiver transaction that commits after running longer than the purge age could have its fresh mark deleted by `PurgeProcessed`; use `clock_timestamp()`.
- **L15** (agent, hardening batch from L9/L13/L14, commits `fix: processed_at...` and `docs: sync design...`): done with RED first for processed_at (carried the tx start), lease budget (ignored outcome writes) and migration lock (waited forever without a deadline). The REPEATABLE READ advisory was WRONG about the symptom: Postgres raises a serialization failure (40001), the standard retryable error, not a generic no-rows; documented on `Event` and pinned by a test, no code change. Concurrent same-dedup-key publish already behaved (12 publishers, one row), pinned by a test. Test DSN guard added. `docs/design.md` synced with T5 (claims token) and the lease budget; open questions §9 answered. Left as documented: a repeated DedupKey keeps the first payload.
