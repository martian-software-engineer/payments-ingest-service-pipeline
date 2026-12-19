import type { Consumer, EachBatchPayload } from 'kafkajs';
import { mapLimit } from './concurrency';
import { groupByAccount, parseMessage, type InboundEvent } from './events';
import type { Verdict } from './fraud';
import { parkedEvents } from './metrics';
import {
  commitBatch,
  keepAlive,
  newConsumer,
  processOrdered,
  sendToDlq,
  type Processor,
  type Runtime,
} from './processor';

/**
 * Design B: non-blocking main path with park-by-key.
 * - Main path gives each fraud call FRAUD_FAST_TIMEOUT_MS. A slower event is parked:
 *   written to parked_events and produced to the retry topic.
 * - While an account has parked events, all newer events for it are parked behind
 *   them, so a retried event is never overtaken. The state lives in Postgres because
 *   Redis (allkeys-lru) can evict it.
 * - A separate retry consumer applies parked events in order and clears them in the
 *   same transaction, which unblocks the account.
 */
export class DesignB implements Processor {
  readonly design = 'B' as const;
  private readonly main: Consumer;
  private readonly retry: Consumer;

  constructor(private readonly rt: Runtime) {
    this.main = newConsumer(rt, rt.cfg.groupId);
    this.retry = newConsumer(rt, `${rt.cfg.groupId}-retry`);
  }

  async start(): Promise<void> {
    await Promise.all([this.main.connect(), this.retry.connect()]);
    await this.main.subscribe({ topic: this.rt.cfg.topic, fromBeginning: true });
    await this.retry.subscribe({ topic: this.rt.cfg.retryTopic, fromBeginning: true });
    await this.retry.run({
      autoCommit: false,
      eachBatchAutoResolve: false,
      partitionsConsumedConcurrently: 6,
      eachBatch: (payload) => this.handleRetryBatch(payload),
    });
    await this.main.run({
      autoCommit: false,
      eachBatchAutoResolve: false,
      partitionsConsumedConcurrently: 6,
      eachBatch: (payload) => this.handleMainBatch(payload),
    });
  }

  async stop(): Promise<void> {
    await Promise.all([this.main.disconnect(), this.retry.disconnect()]);
  }

  private async handleMainBatch({ batch, resolveOffset, heartbeat, isRunning, isStale }: EachBatchPayload) {
    if (batch.isEmpty()) return;
    const { rt } = this;
    const stopHeartbeat = keepAlive(heartbeat, rt.cfg.heartbeatIntervalMs);
    try {
      const events = batch.messages.map(parseMessage);
      const groups = groupByAccount(events);
      const done = await rt.cache.knownDone(events.map((e) => e.event.event_id));
      const parked = await rt.ledger.parkedAccounts([...groups.keys()]);

      const verdicts = new Map<string, Promise<Verdict>>();
      for (const e of events) {
        if (!done.has(e.event.event_id) && !parked.has(e.event.account_id)) {
          verdicts.set(e.event.event_id, rt.fraud.check(e.event, rt.cfg.fraudFastTimeoutMs));
        }
      }

      await mapLimit([...groups], rt.cfg.applyConcurrency, async ([accountId, list]) => {
        const pending = list.filter((e) => !done.has(e.event.event_id));
        const toApply: InboundEvent[] = [];
        const rejected: InboundEvent[] = [];
        const toPark: InboundEvent[] = [];

        if (parked.has(accountId)) {
          toPark.push(...pending);
        } else {
          for (const e of pending) {
            if (toPark.length) {
              toPark.push(e);
              continue;
            }
            const v = await verdicts.get(e.event.event_id)!;
            if (v === 'approved') toApply.push(e);
            else if (v === 'rejected') rejected.push(e);
            else toPark.push(e);
          }
        }

        // Apply the in-order prefix first, then park the rest behind it.
        const { applied } = await rt.ledger.applyInOrder(accountId, toApply, 'main');
        await rt.cache.markDone(applied);
        await sendToDlq(rt, rejected, 'fraud_rejected');
        if (toPark.length) {
          const reason = parked.has(accountId) ? 'behind_parked' : 'fraud_slow';
          await rt.ledger.park(toPark, reason);
          await rt.producer.send({
            topic: rt.cfg.retryTopic,
            messages: toPark.map((e) => ({ key: accountId, value: e.raw, headers: { reason } })),
          });
          parkedEvents.inc({ reason }, toPark.length);
        }
      });

      if (!isRunning() || isStale()) return;
      await commitBatch(rt, this.main, batch.topic, batch.partition, batch.lastOffset(), resolveOffset);
    } finally {
      stopHeartbeat();
    }
  }

  private async handleRetryBatch({ batch, resolveOffset, heartbeat, isRunning, isStale }: EachBatchPayload) {
    if (batch.isEmpty()) return;
    const { rt } = this;
    const stopHeartbeat = keepAlive(heartbeat, rt.cfg.heartbeatIntervalMs);
    try {
      const events = batch.messages.map(parseMessage);
      await processOrdered(rt, events, 'retry', Date.now() + rt.cfg.batchBudgetMs, true);
      if (!isRunning() || isStale()) return;
      await commitBatch(rt, this.retry, batch.topic, batch.partition, batch.lastOffset(), resolveOffset);
    } finally {
      stopHeartbeat();
    }
  }
}
