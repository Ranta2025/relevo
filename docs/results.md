# Relevo — measured results

Every number here comes from `cmd/relevo-bench` on one laptop. Read them as a **comparison between
strategies on the same machine**, not as the capacity of a production server.

## How to reproduce

```bash
go build -o /tmp/relevo-bench ./cmd/relevo-bench

# Table 1: simulated 2 ms delivery, five strategies, six load steps (~7 min)
/tmp/relevo-bench -strategies poll,workers4,workers16,listen4,listen16

# Table 2: real NATS JetStream deliverer, three strategies, four load steps (~3 min)
/tmp/relevo-bench -deliverer nats -rates 500,2000,5000,10000 -strategies workers4,listen4,listen16
```

Both start Postgres 16 (and NATS 2.10) in Docker with default settings, so they need Docker and
nothing else. Flags: `-rates`, `-duration`, `-drain`, `-work`, `-batch`, `-interval`, `-fallback`,
`-publishers`, `-dsn` (use your own database instead of the container).

## Environment

- go: go1.27.4 linux/amd64, GOMAXPROCS=8
- cpu: AMD Ryzen 3 7320U with Radeon Graphics
- memory: 7336040 kB
- postgres: PostgreSQL 16.16
- deliverer: noop (sleeps 2ms per event)
- batch: 10, publishers: 8, step: 8s + 5s drain, poll interval 1s, listen fallback 5s

Postgres, the relay, the load generator and Docker all share this one machine (4 cores, 8 threads).
That matters: see "What these numbers do not show".

## What is measured

- **Offered load**: 8 publisher goroutines call `relevo.Publish` (insert + NOTIFY) in small
  transactions at a fixed rate for 8 s (open loop: events due by now, not "one batch per tick").
- **Latency**: from the instant the publisher stamps the event to the instant the `Deliverer`
  returns (for NATS: after JetStream acknowledged it).
- **delivered/s**: everything delivered divided by the time until the last delivery.
- **backlog**: events still undelivered when the 5 s drain period ended.
- **Verdict**: `generator-limited` if the publishers could not offer 90% of the target (the step
  measures the load generator, not the relay); `saturated` if 1% or more was still undelivered after
  the drain, or the relay needed more than 25% extra time beyond the window to deliver it; else `ok`.

Strategies: `poll` = `Poll(1s)` (the original project behaviour, one worker); `workersN` = `PollWorkers(N, 1s)`;
`listenN` = `ListenNotify(N, 5s)`. Batch of 10 events per claim.

## Table 1: simulated 2 ms of delivery work per event

| strategy | target/s | published/s | delivered/s | backlog | p50 | p99 | verdict |
|---|---:|---:|---:|---:|---:|---:|---|
| poll | 50 | 49 | 48 | 0 | 468.7ms | 900.3ms | ok |
| poll | 500 | 499 | 301 | 52 | 3.19s | 5.14s | saturated |
| poll | 2000 | 1997 | 298 | 12086 | 6.2s | 11s | saturated |
| poll | 5000 | 4993 | 295 | 36094 | 6.83s | 12.18s | saturated |
| poll | 10000 | 9558 | 293 | 72161 | 7.83s | 14.09s | saturated |
| poll | 20000 | 13162 | 296 | 99790 | 9.62s | 17.87s | generator-limited |
| workers4 | 50 | 49 | 49 | 0 | 509.3ms | 985.6ms | ok |
| workers4 | 500 | 499 | 481 | 0 | 258.9ms | 955.1ms | ok |
| workers4 | 2000 | 1997 | 1076 | 1956 | 3.43s | 5.95s | saturated |
| workers4 | 5000 | 4987 | 1094 | 25556 | 5.64s | 10.13s | saturated |
| workers4 | 10000 | 8226 | 1109 | 49390 | 6.72s | 12.1s | generator-limited |
| workers4 | 20000 | 16659 | 1126 | 104905 | 11.73s | 22.08s | generator-limited |
| workers16 | 50 | 49 | 49 | 0 | 510.2ms | 987.4ms | ok |
| workers16 | 500 | 499 | 492 | 0 | 448.4ms | 931.6ms | ok |
| workers16 | 2000 | 1997 | 1960 | 0 | 154ms | 970.5ms | ok |
| workers16 | 5000 | 4636 | 3387 | 0 | 1.63s | 2.36s | saturated |
| workers16 | 10000 | 7315 | 3311 | 0 | 2.41s | 5.99s | generator-limited |
| workers16 | 20000 | 13319 | 2962 | 2260 | 5.96s | 16.06s | generator-limited |
| listen4 | 50 | 49 | 49 | 0 | 13.3ms | 27ms | ok |
| listen4 | 500 | 499 | 498 | 0 | 12.8ms | 27ms | ok |
| listen4 | 2000 | 1997 | 1213 | 116 | 2.54s | 5.05s | saturated |
| listen4 | 5000 | 4993 | 1222 | 23964 | 4.94s | 9.77s | saturated |
| listen4 | 10000 | 9244 | 1191 | 54818 | 6.76s | 13.5s | saturated |
| listen4 | 20000 | 13803 | 1149 | 82975 | 9.86s | 20.02s | generator-limited |
| listen16 | 50 | 49 | 49 | 0 | 12.1ms | 26.7ms | ok |
| listen16 | 500 | 499 | 498 | 0 | 10.5ms | 28.7ms | ok |
| listen16 | 2000 | 1996 | 1987 | 0 | 16.1ms | 61.7ms | ok |
| listen16 | 5000 | 4312 | 2903 | 0 | 651.3ms | 2.44s | generator-limited |
| listen16 | 10000 | 7684 | 2885 | 0 | 3.02s | 8.56s | generator-limited |
| listen16 | 20000 | 14922 | 3041 | 3045 | 5.25s | 17.95s | generator-limited |

## Table 2: real NATS JetStream deliverer

| strategy | target/s | published/s | delivered/s | backlog | p50 | p99 | verdict |
|---|---:|---:|---:|---:|---:|---:|---|
| workers4 | 500 | 499 | 492 | 0 | 415.8ms | 945.6ms | ok |
| workers4 | 2000 | 1997 | 1985 | 0 | 568.4ms | 967.9ms | ok |
| workers4 | 5000 | 4891 | 1822 | 14628 | 5.93s | 8.1s | saturated |
| workers4 | 10000 | 7069 | 1130 | 30049 | 9.17s | 15.9s | generator-limited |
| listen4 | 500 | 499 | 499 | 0 | 6ms | 20.4ms | ok |
| listen4 | 2000 | 1997 | 1691 | 0 | 826.3ms | 1.86s | ok |
| listen4 | 5000 | 4522 | 1494 | 13770 | 6.08s | 9.02s | saturated |
| listen4 | 10000 | 7575 | 1857 | 21908 | 8.78s | 12.68s | generator-limited |
| listen16 | 500 | 499 | 499 | 0 | 7.7ms | 25.5ms | ok |
| listen16 | 2000 | 1993 | 1966 | 0 | 38.3ms | 122ms | ok |
| listen16 | 5000 | 4214 | 2400 | 0 | 831.5ms | 3.18s | generator-limited |
| listen16 | 10000 | 7856 | 2602 | 0 | 2.55s | 9.09s | generator-limited |

## What the numbers say

1. **Capacity follows the number of workers, not a magic event rate.** With 2 ms of work per event,
   sustained `delivered/s` where the step saturates was about **300/s** with one worker (`poll`),
   **1,100/s** with 4 and **3,300/s** with 16. Per worker that is 3 to 5 ms per event: the 2 ms of
   work plus roughly 1.5 to 3 ms of database round trips (claim and outcome write). So a rough
   planning rule for this setup is `capacity ≈ workers / (delivery time + ~2 ms)`. It is an
   observation from these runs, not a law: change the delivery time and it changes.
2. **`ListenNotify` buys latency, not capacity.** Below capacity, p50 was **10 to 15 ms** with
   `listenN` against **about 0.5 s** with a 1 s poll (half the interval, as expected), and p99 was
   about 30 ms against about 1 s. Once the relay saturates, `listenN` and `workersN` plateau at the
   same `delivered/s`.
3. **The thresholds of "50 / 500 / 5,000 events per second" do not appear.** A single poll worker
   with 2 ms of work already saturates near 300/s, and 16 workers still handled about 2,000/s with
   p50 well under a second. What moves the limit is delivery time times parallelism.
4. **A broker did not raise throughput here.** With NATS each worker waits for a JetStream
   acknowledgement per event, and the plateau (about 1,800 to 2,600/s) is in the same range as the
   simulated work. The reasons to add a broker are the ones volume does not decide: several services
   consuming the same event, replaying history, absorbing bursts. Publishing asynchronously or in
   batches could change this number; this benchmark does not try it.

## What these numbers do not show

- **Where Postgres itself gives out.** From about 5,000 offered events per second the steps are
  `generator-limited` or the relay plateaus near 3,000 to 3,400/s with 16 workers. The load generator
  (two statements per `Publish`), Postgres in Docker, the relay and the delivery sleeps all compete
  for the same 8 threads, so that plateau is probably the machine, not the database. Do not read it as
  "Postgres tops out at 3,400/s", nor as "you need Kafka above 5,000/s".
- **A real destination.** The delivery is a 2 ms sleep or a local NATS round trip. An HTTP call with
  200 ms latency needs 100 times more workers for the same rate, and the table scales accordingly.
- **Variance.** Each cell is one 8-second run. Two complete runs agreed on each strategy's plateau
  within about 10% (`poll` 295 to 307/s, `workers4` 1,076 to 1,152/s, `workers16` 3,300 to 3,420/s,
  `listen4` 1,150 to 1,220/s), but there are no confidence intervals.
- **Production conditions.** No network between the relay and Postgres, no other tenants, no fsync
  tuning, no replication, default Postgres settings, a freshly emptied table at every step.

A first full run used a verdict that called a step `ok` when the relay had only caught up thanks to
the drain period (`poll` at 500/s delivered 307/s with a 3 s p50). The verdict was fixed
(`30ad960`) and every table above comes from the rerun.
