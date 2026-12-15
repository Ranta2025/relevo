# Relevo complete documentation
Feature: complete, accurate documentation of the tool for people who have never seen it.
Branch: docs/complete-documentation. Requested by the user ("si hazlo una documentacion completa de la herramienta").

## Specs
- S1. `docs/getting-started.md`: a tutorial from zero. Install, run `Migrate`, `Publish` inside the business transaction, build a `Deliverer`, start and stop a `Relay`, handle duplicates on the receiver with `ProcessOnce`, deliver to NATS JetStream with `natsdeliver`. Every step has code that compiles.
- S2. `docs/api.md`: a reference of EVERY exported identifier of `relevo`, `relevo/natsdeliver` and `relevo/promobs` (signature, what it does, defaults, errors, concurrency, when to use it). Nothing exported is missing; nothing documented is missing from the code.
- S3. `docs/operations.md`: running it in production: every option with its real default, the lease rule, pool sizing, several processes, graceful shutdown, observability (`Stats`, `Observer`, every Prometheus metric, suggested alerts with PromQL), the dead-event runbook (`ListDead` / `Requeue`), migrations and the upgrade note for the DEAD index on large outboxes, security (redactor, payloads), and a troubleshooting table of symptom -> cause -> fix.
- S4. `README.md` becomes the entry point: what and why in a few lines, install, a short quickstart, a documentation map linking every doc, guarantees and non-goals. No duplicated long sections.
- S5. Code examples that appear in the docs are mirrored by compiled `Example` functions in `example_test.go` (no `// Output:` for the ones that need a database, so they are compiled but not run).
- S6. Accuracy: every identifier, default value, metric name, label, error and file path written in the docs is checked against the code. A claim that cannot be verified is not written.
- S7. Out of scope: changing library behavior or exported API; marketing language; documenting the private project the library came from; benchmark rerun (`docs/results.md` is not edited except for links).

## Tasks
- T1 (S1, S5) getting-started + examples. Route: worker. Commit: -
- T2 (S2, S5) api reference. Route: worker. Commit: -
- T3 (S3) operations guide. Route: worker. Commit: -
- T4 (S4) README entry point and links. Route: worker. Commit: -
- T5 (S6) verification script + verdict per S#. Route: parent. Commit: -

## Log
- L1 (user, verbatim): "si hazlo una documentacion completa de la herramienta"
