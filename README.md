# payments-ingest (reference solution)

## Run locally

```bash
docker compose up -d                 # Kafka (+ retry and DLQ topics), Postgres :5433, Redis, fraud stub, Grafana :3000
cd consumer-service
npm install
npm run migrate                      # 001 + 002 (quarantines old duplicates, rebuilds balances, adds inbox)
npm run gateway                      # terminal 1, HTTP :8080 -> Kafka
npm run start:a                      # terminal 2, or start:b
```

- Integration test: `npm test` (or `TEST_DESIGNS=B npm test`). It needs the compose stack and migrations.
- Benchmark: `./bench/run-benchmark.sh A`, then `./bench/run-benchmark.sh B`. It needs the gateway running.
- Correctness queries: `consumer-service/sql/checks.sql` (open in DataGrip).

## Layout

| Path | What it is |
|---|---|
| `consumer-service/src/processor.ts` | `Processor` interface, shared runtime, ordered batch path, offset commit after the DB transaction |
| `consumer-service/src/design-a.ts` | Design A: inline fraud checks with a batch budget, ordered per-account apply, one commit per batch |
| `consumer-service/src/design-b.ts` | Design B: fast-path timeout, park-by-key in Postgres, retry topic, retry consumer |
| `consumer-service/src/ledger.ts` | Inbox insert + balance + ledger row in one transaction |
| `consumer-service/src/dedupe-cache.ts` | Redis cache in front of the inbox. Never trusted on a miss |
| `consumer-service/migrations/002_inbox_table.sql` | Inbox, unique `(account_id, event_id)`, `parked_events`, cleanup of old duplicates |
| `consumer-service/test/rebalance.integration.test.ts` | Two rebalances, Redis flush, slow and rejected fraud calls. Asserts exact-once and per-account order |
| `.github/workflows/ingest-regression.yml` | Runs the integration test for A and B on pull requests |
| `bench/run-benchmark.sh` | Same load and fault schedule for each design |
| `benchmark-results.md` | Measured results |

## Notes

- kafkajs has no `max.poll.interval.ms`. A member is evicted when it misses heartbeats for `sessionTimeout`
  (30 s), and kafkajs only heartbeats when the batch handler calls `heartbeat()`. Both designs heartbeat on a
  timer during a batch and keep fraud retries inside `BATCH_BUDGET_MS` (15 s).
- Settings are in `consumer-service/src/config.ts` and can be overridden with environment variables
  (`DESIGN`, `FRAUD_FAST_TIMEOUT_MS`, `BATCH_BUDGET_MS`, `APPLY_CONCURRENCY`, and others).
