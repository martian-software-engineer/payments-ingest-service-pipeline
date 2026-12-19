/**
 * Integration test against the docker-compose stack (Kafka, Postgres, Redis).
 * Run `docker compose up -d` and `npm run migrate` first.
 *
 * For each design it:
 *  - makes every 15th event per account take 2.5 s in the fraud check (slower than
 *    Design B's fast-path timeout, so B has to park and retry),
 *  - rejects events with amount 13.13 (they must go to the DLQ, not the ledger),
 *  - starts a second consumer mid-run (rebalance), flushes Redis, then stops the
 *    first consumer (second rebalance),
 * and asserts every approved event is in the ledger exactly once, in per-account order.
 */
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { randomUUID } from 'node:crypto';
import { Kafka, logLevel, type Producer } from 'kafkajs';
import Redis from 'ioredis';
import { Pool } from 'pg';
import { loadConfig, type Design } from '../src/config';
import { startService, type IngestService } from '../src/service';

const BROKERS = (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',');
const DATABASE_URL = process.env.DATABASE_URL ?? 'postgres://ledger:ledger@localhost:5433/ledger';
const REDIS_URL = process.env.REDIS_URL ?? 'redis://localhost:6379';
const DESIGNS = (process.env.TEST_DESIGNS ?? 'A,B').split(',') as Design[];

const SLOW_EVERY = 15;
const SLOW_MS = 2500;
const REJECT_AMOUNT = 13.13;

function startFraudStub(): Promise<Server> {
  const server = createServer((req, res) => {
    let body = '';
    req.on('data', (c) => (body += c));
    req.on('end', () => {
      const { seq, amount } = JSON.parse(body);
      const delay = seq % SLOW_EVERY === 0 ? SLOW_MS : 5;
      setTimeout(() => {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ approved: amount !== REJECT_AMOUNT }));
      }, delay);
    });
  });
  return new Promise((resolve) => server.listen(0, () => resolve(server)));
}

async function waitFor(what: string, fn: () => Promise<boolean>, timeoutMs: number): Promise<void> {
  const until = Date.now() + timeoutMs;
  while (Date.now() < until) {
    if (await fn()) return;
    await new Promise((r) => setTimeout(r, 500));
  }
  throw new Error(`timed out waiting for: ${what}`);
}

describe.each(DESIGNS)('Design %s: rebalance + slow fraud calls + Redis flush', (design) => {
  const runId = `${design.toLowerCase()}${Date.now().toString(36)}`;
  const topic = `it.${runId}.events`;
  const retryTopic = `${topic}.retry`;
  const dlqTopic = `${topic}.dlq`;
  const hot = `${runId}-hot`;
  const cold = Array.from({ length: 5 }, (_, i) => `${runId}-acct-${i + 1}`);

  const kafka = new Kafka({ clientId: `it-${runId}`, brokers: BROKERS, logLevel: logLevel.NOTHING });
  const admin = kafka.admin();
  let producer: Producer;
  let stub: Server;
  let pool: Pool;
  let redis: Redis;
  const services: IngestService[] = [];

  const seq = new Map<string, number>();
  let produced = 0;
  let rejected = 0;

  async function produceWave(count: number) {
    const messages = [];
    for (let i = 0; i < count; i++) {
      const accountId = i % 2 === 0 ? hot : cold[i % cold.length];
      const n = (seq.get(accountId) ?? 0) + 1;
      seq.set(accountId, n);
      const reject = accountId !== hot && n % 40 === 0;
      if (reject) rejected++;
      messages.push({
        key: accountId,
        value: JSON.stringify({
          event_id: randomUUID(),
          account_id: accountId,
          seq: n,
          amount: reject ? REJECT_AMOUNT : 1 + (n % 7),
          produced_at: new Date().toISOString(),
        }),
      });
    }
    await producer.send({ topic, messages });
    produced += count;
  }

  const scalar = async (sql: string) => Number((await pool.query(sql, [`${runId}-%`])).rows[0].n);
  const ledgerRows = () => scalar('SELECT count(*) AS n FROM ledger WHERE account_id LIKE $1');
  const parkedRows = () => scalar('SELECT count(*) AS n FROM parked_events WHERE account_id LIKE $1');

  beforeAll(async () => {
    await admin.connect();
    await admin.createTopics({
      waitForLeaders: true,
      topics: [topic, retryTopic, dlqTopic].map((t) => ({ topic: t, numPartitions: 6, replicationFactor: 1 })),
    });
    producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
    await producer.connect();
    stub = await startFraudStub();
    pool = new Pool({ connectionString: DATABASE_URL, max: 4 });
    redis = new Redis(REDIS_URL);
  });

  afterAll(async () => {
    await Promise.all(services.map((s) => s.stop()));
    await producer?.disconnect();
    await admin.deleteTopics({ topics: [topic, retryTopic, dlqTopic] }).catch(() => undefined);
    await admin.disconnect();
    await pool?.end();
    redis?.disconnect();
    await new Promise((r) => stub?.close(r));
  });

  test('every approved event lands exactly once, in per-account order', async () => {
    const cfg = loadConfig({
      design,
      topic,
      retryTopic,
      dlqTopic,
      groupId: `it-${runId}`,
      hotAccount: hot,
      fraudUrl: `http://localhost:${(stub.address() as AddressInfo).port}/check`,
      fraudTimeoutMs: 4000,
      fraudFastTimeoutMs: 150,
      batchBudgetMs: 12000,
      sessionTimeoutMs: 20000,
      heartbeatIntervalMs: 1000,
      logLevel: 'warn',
    });

    await produceWave(300);
    const first = await startService(cfg, `it-${runId}-1`);
    services.push(first);
    await waitFor('first rows', async () => (await ledgerRows()) >= 60, 60_000);

    // Rebalance 1: a second member joins while batches are in flight.
    const second = await startService(cfg, `it-${runId}-2`);
    services.push(second);
    // Lose the Redis cache entirely; correctness must not depend on it.
    await redis.flushdb();
    await produceWave(300);
    await waitFor('rows after rebalance', async () => (await ledgerRows()) >= 200, 90_000);

    // Rebalance 2: the first member leaves; its partitions move to the second.
    await first.stop();
    services.splice(services.indexOf(first), 1);
    await produceWave(200);

    const expected = produced - rejected;
    await waitFor(
      `${expected} ledger rows and no parked events`,
      async () => (await ledgerRows()) >= expected && (await parkedRows()) === 0,
      150_000,
    );

    const duplicates = await scalar(`
      SELECT count(*) AS n FROM (
        SELECT event_id FROM ledger WHERE account_id LIKE $1 GROUP BY account_id, event_id HAVING count(*) > 1
      ) d`);
    const outOfOrder = await scalar(`
      SELECT count(*) AS n FROM (
        SELECT seq, max(seq) OVER (PARTITION BY account_id ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prev_max
        FROM ledger WHERE account_id LIKE $1
      ) t WHERE seq < prev_max`);
    const rejectedInLedger = await scalar(`SELECT count(*) AS n FROM ledger WHERE account_id LIKE $1 AND amount = ${REJECT_AMOUNT}`);
    const balanceDrift = await scalar(`
      SELECT count(*) AS n FROM accounts a
      JOIN (SELECT account_id, sum(amount) AS total FROM ledger WHERE account_id LIKE $1 GROUP BY account_id) s USING (account_id)
      WHERE a.balance <> s.total`);

    expect({ rows: await ledgerRows(), duplicates, outOfOrder, rejectedInLedger, balanceDrift }).toEqual({
      rows: expected,
      duplicates: 0,
      outOfOrder: 0,
      rejectedInLedger: 0,
      balanceDrift: 0,
    });
  });
});
