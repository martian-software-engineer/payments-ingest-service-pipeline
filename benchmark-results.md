# Benchmark: Design A vs Design B

Reference run on a MacBook Air (arm64, Docker Desktop with 8 CPUs and 4 GB), with everything
on one machine: Kafka, Postgres, Redis, the fraud stub, the gateway, k6, and the consumers.
Re-run on camera with `./bench/run-benchmark.sh A` and `./bench/run-benchmark.sh B`.

## Setup (same for both)

- Load: k6 `constant-arrival-rate`, 2,000 req/s target for 120 s, 30% `merchant-001`, the rest across 500 accounts.
- Topic `payments.events`, 6 partitions, keyed by `account_id`.
- Fraud stub: 20 ms ±5 ms, 2% of calls 2–5 s.
- Faults: second consumer joins at 40 s, Redis `FLUSHALL` at 60 s, first consumer `kill -9` at 80 s.
- Latency is `created_at - produced_at` per ledger row, measured in Postgres.
- Drain limit is 300 s after the load ends.

## Results

| Metric | Limit | Design A | Design B |
|---|---|---|---|
| Events produced (k6) | 240,000 target | 234,837 | 206,166 (k6 dropped 33,835) |
| Ledger rows after drain | = produced | 234,837 | 194,260 (11,894 still parked) |
| Duplicate rows | 0 | **0** | **0** |
| Out-of-order rows | 0 | **0** | **0** |
| p50, all | n/a | 43.1 s | 43.9 s |
| p99, all | ≤ 300 ms | 278 s ❌ | 312 s ❌ |
| p99, hot account | ≤ 300 ms | 282 s ❌ | 316 s ❌ |
| p99, other accounts | ≤ 300 ms | 266 s ❌ | 299 s ❌ |
| Drain after load | lag recovers | 287 s | >300 s, not drained |

The brownfield consumer, measured for comparison over a 90 s run with one `kill -9`:
4,591 duplicate events, 1,630 out-of-order rows, and lag at about 180k messages.

## Reading

- **Correctness is fixed in both designs.** Batch commits after the transaction, plus the Postgres inbox,
  hold through two rebalances, a crash, and a Redis flush. Redis is only a cache.
- **Neither design meets the latency limit, for the same reason.** kafkajs gives one batch per partition
  at a time. A batch can't be committed, and the next one isn't fetched, until its slowest fraud call returns.
  With 2% of calls at 2–5 s, almost every batch contains one, so each partition moves in 2–5 s steps and lag builds.
- **Design B is worse here.** At this traffic level every account sees a slow call within seconds, so parking
  sends a large share of all traffic, not just the hot account's, through the retry path. That path has the same
  slowest-call limit, plus an extra produce and a Postgres write per event.
- **Strict ordering puts a floor under the hot account.** At 600 msg/s and a 2% spike rate, `merchant-001`
  gets a 2–5 s call about every 80 ms. If an event can't be applied before the events ahead of it, the hot
  account is almost always waiting, so its p99 is in seconds for any design that waits for the fraud verdict before the write.

## Decision

Not settled by this run. See the open options in the README.
