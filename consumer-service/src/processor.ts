import { Kafka, logLevel, type Consumer, type Producer } from 'kafkajs';
import Redis from 'ioredis';
import pino, { type Logger } from 'pino';
import type { Pool } from 'pg';
import type { Design, ServiceConfig } from './config';
import { mapLimit } from './concurrency';
import { createPool } from './db';
import { DedupeCache } from './dedupe-cache';
import { groupByAccount, type InboundEvent } from './events';
import { FraudClient, type Verdict } from './fraud';
import { LedgerStore, type Path } from './ledger';
import { dlqEvents } from './metrics';

/** The two designs are interchangeable behind this interface, selected by DESIGN. */
export interface Processor {
  readonly design: Design;
  start(): Promise<void>;
  stop(): Promise<void>;
}

export interface Runtime {
  cfg: ServiceConfig;
  log: Logger;
  kafka: Kafka;
  producer: Producer;
  pool: Pool;
  redis: Redis;
  ledger: LedgerStore;
  cache: DedupeCache;
  fraud: FraudClient;
}

export async function createRuntime(cfg: ServiceConfig, clientId = 'ingest-svc'): Promise<Runtime> {
  const log = pino({ level: cfg.logLevel, name: `consumer-${cfg.design}` });
  const kafka = new Kafka({ clientId, brokers: cfg.kafkaBrokers, logLevel: logLevel.WARN });
  // Idempotent producer with one in-flight request keeps per-key order on the retry topic.
  const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
  await producer.connect();
  const pool = createPool(cfg.databaseUrl, cfg.applyConcurrency + 4);
  const redis = new Redis(cfg.redisUrl, { maxRetriesPerRequest: 1, enableOfflineQueue: false });
  redis.on('error', () => undefined);
  return {
    cfg,
    log,
    kafka,
    producer,
    pool,
    redis,
    ledger: new LedgerStore(pool, cfg.design, cfg.hotAccount),
    cache: new DedupeCache(redis, cfg.design),
    fraud: new FraudClient(cfg.fraudUrl, cfg.fraudConcurrency),
  };
}

export async function closeRuntime(rt: Runtime): Promise<void> {
  await rt.producer.disconnect().catch(() => undefined);
  await rt.pool.end().catch(() => undefined);
  rt.redis.disconnect();
}

export function newConsumer(rt: Runtime, groupId: string): Consumer {
  return rt.kafka.consumer({
    groupId,
    sessionTimeout: rt.cfg.sessionTimeoutMs,
    rebalanceTimeout: rt.cfg.sessionTimeoutMs,
    heartbeatInterval: rt.cfg.heartbeatIntervalMs,
    maxWaitTimeInMs: 50,
    maxBytesPerPartition: 256 * 1024,
  });
}

/**
 * kafkajs only heartbeats when asked to. A batch waiting on slow fraud calls
 * must keep heartbeating or the broker evicts the member and rebalances.
 */
export function keepAlive(heartbeat: () => Promise<void>, intervalMs: number): () => void {
  const timer = setInterval(() => heartbeat().catch(() => undefined), intervalMs);
  return () => clearInterval(timer);
}

/** Commits offsets only after every event in the batch is durable in Postgres. */
export async function commitBatch(
  rt: Runtime,
  consumer: Consumer,
  topic: string,
  partition: number,
  lastOffset: string,
  resolveOffset: (offset: string) => void,
): Promise<void> {
  resolveOffset(lastOffset);
  try {
    await consumer.commitOffsets([{ topic, partition, offset: (BigInt(lastOffset) + 1n).toString() }]);
  } catch (err) {
    // Lost the partition mid-commit. The new owner replays and the inbox drops duplicates.
    rt.log.warn({ err, topic, partition, lastOffset }, 'offset commit failed');
  }
}

export async function sendToDlq(rt: Runtime, events: InboundEvent[], reason: string): Promise<void> {
  if (events.length === 0) return;
  await rt.producer.send({
    topic: rt.cfg.dlqTopic,
    messages: events.map((e) => ({ key: e.event.account_id, value: e.raw, headers: { reason } })),
  });
  dlqEvents.inc({ design: rt.cfg.design, reason }, events.length);
}

/**
 * Ordered path: every event waits for its own fraud verdict, and each account's
 * events are applied in partition order. Different accounts proceed in parallel.
 * Used by Design A and by Design B's retry consumer.
 */
export async function processOrdered(
  rt: Runtime,
  events: InboundEvent[],
  path: Path,
  deadline: number,
  clearParked: boolean,
): Promise<void> {
  const ids = events.map((e) => e.event.event_id);
  const done = path === 'main' ? await rt.cache.knownDone(ids) : new Set<string>();

  const verdicts = new Map<string, Promise<Verdict>>();
  for (const e of events) {
    if (!done.has(e.event.event_id)) {
      verdicts.set(e.event.event_id, rt.fraud.checkUntil(e.event, rt.cfg.fraudTimeoutMs, deadline));
    }
  }

  await mapLimit([...groupByAccount(events)], rt.cfg.applyConcurrency, async ([accountId, list]) => {
    const toApply: InboundEvent[] = [];
    const rejected: InboundEvent[] = [];
    for (const e of list) {
      const verdict = verdicts.get(e.event.event_id);
      if (!verdict) continue;
      const v = await verdict;
      if (v === 'approved') toApply.push(e);
      else if (v === 'rejected') rejected.push(e);
      else throw new Error(`fraud check ${v} for ${e.event.event_id} within batch budget`);
    }
    const { applied } = await rt.ledger.applyInOrder(accountId, toApply, path, clearParked);
    if (rejected.length) {
      await sendToDlq(rt, rejected, 'fraud_rejected');
      if (clearParked) await rt.ledger.clearParked(rejected.map((e) => e.event.event_id));
    }
    await rt.cache.markDone(applied);
  });
}
