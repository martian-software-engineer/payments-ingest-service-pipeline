import type { Consumer, EachBatchPayload } from 'kafkajs';
import { parseMessage } from './events';
import { commitBatch, keepAlive, newConsumer, processOrdered, type Processor, type Runtime } from './processor';

/**
 * Design A: ordered inline processing.
 * - Fraud checks run concurrently, bounded by a batch budget below the session timeout.
 * - Each account's events are applied in order, one transaction per account per batch.
 * - Offsets are committed once per batch, after the transactions.
 */
export class DesignA implements Processor {
  readonly design = 'A' as const;
  private readonly consumer: Consumer;

  constructor(private readonly rt: Runtime) {
    this.consumer = newConsumer(rt, rt.cfg.groupId);
  }

  async start(): Promise<void> {
    await this.consumer.connect();
    await this.consumer.subscribe({ topic: this.rt.cfg.topic, fromBeginning: true });
    await this.consumer.run({
      autoCommit: false,
      eachBatchAutoResolve: false,
      partitionsConsumedConcurrently: 6,
      eachBatch: (payload) => this.handleBatch(payload),
    });
  }

  async stop(): Promise<void> {
    await this.consumer.disconnect();
  }

  private async handleBatch({ batch, resolveOffset, heartbeat, isRunning, isStale }: EachBatchPayload): Promise<void> {
    if (batch.isEmpty()) return;
    const stopHeartbeat = keepAlive(heartbeat, this.rt.cfg.heartbeatIntervalMs);
    try {
      const events = batch.messages.map(parseMessage);
      await processOrdered(this.rt, events, 'main', Date.now() + this.rt.cfg.batchBudgetMs, false);
      if (!isRunning() || isStale()) return;
      await commitBatch(this.rt, this.consumer, batch.topic, batch.partition, batch.lastOffset(), resolveOffset);
    } finally {
      stopHeartbeat();
    }
  }
}
