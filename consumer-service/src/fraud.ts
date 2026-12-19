import { Semaphore, sleep } from './concurrency';
import type { LedgerEvent } from './events';
import { fraudLatency } from './metrics';

export type Verdict = 'approved' | 'rejected' | 'timeout' | 'error';

export class FraudClient {
  private readonly sem: Semaphore;

  constructor(private readonly url: string, concurrency: number) {
    this.sem = new Semaphore(concurrency);
  }

  /** One call, bounded by timeoutMs. Never throws. */
  async check(evt: LedgerEvent, timeoutMs: number): Promise<Verdict> {
    if (timeoutMs <= 0) return 'timeout';
    return this.sem.run(async () => {
      const started = Date.now();
      try {
        const res = await fetch(this.url, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ event_id: evt.event_id, account_id: evt.account_id, seq: evt.seq, amount: evt.amount }),
          signal: AbortSignal.timeout(timeoutMs),
        });
        if (!res.ok) return 'error';
        const body = (await res.json()) as { approved?: boolean };
        return body.approved === true ? 'approved' : 'rejected';
      } catch (err) {
        return (err as Error).name === 'TimeoutError' ? 'timeout' : 'error';
      } finally {
        fraudLatency.observe((Date.now() - started) / 1000);
      }
    });
  }

  /**
   * Retries until a final verdict or the deadline. The deadline keeps a batch
   * inside the consumer session so slow calls can't trigger a rebalance.
   */
  async checkUntil(evt: LedgerEvent, timeoutMs: number, deadline: number): Promise<Verdict> {
    let verdict: Verdict = 'timeout';
    for (let attempt = 0; Date.now() < deadline; attempt++) {
      verdict = await this.check(evt, Math.min(timeoutMs, deadline - Date.now()));
      if (verdict === 'approved' || verdict === 'rejected') return verdict;
      await sleep(Math.min(100 * 2 ** attempt, 1000));
    }
    return verdict;
  }
}
