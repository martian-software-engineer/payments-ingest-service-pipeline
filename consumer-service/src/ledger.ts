import type { Pool } from 'pg';
import type { InboundEvent } from './events';
import { duplicatesSkipped, ingestToLedger, ledgerWrites } from './metrics';

export type Path = 'main' | 'retry';

export interface ApplyResult {
  applied: string[];
  duplicates: string[];
}

export class LedgerStore {
  constructor(
    private readonly pool: Pool,
    private readonly design: string,
    private readonly hotAccount: string,
  ) {}

  /**
   * Applies one account's events in the given order, in a single transaction.
   * The inbox insert makes replays a no-op, so offsets can be committed after
   * the transaction without risking duplicates.
   */
  async applyInOrder(accountId: string, events: InboundEvent[], path: Path, clearParked = false): Promise<ApplyResult> {
    const result: ApplyResult = { applied: [], duplicates: [] };
    if (events.length === 0) return result;

    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      for (const { event: e } of events) {
        if (clearParked) {
          await client.query('DELETE FROM parked_events WHERE event_id = $1', [e.event_id]);
        }
        const inbox = await client.query(
          'INSERT INTO inbox (event_id, account_id, seq) VALUES ($1, $2, $3) ON CONFLICT (event_id) DO NOTHING',
          [e.event_id, accountId, e.seq],
        );
        if (inbox.rowCount === 0) {
          result.duplicates.push(e.event_id);
          continue;
        }
        const acc = await client.query<{ balance: string }>(
          `INSERT INTO accounts (account_id, balance) VALUES ($1, $2)
           ON CONFLICT (account_id) DO UPDATE SET balance = accounts.balance + EXCLUDED.balance, updated_at = now()
           RETURNING balance`,
          [accountId, e.amount],
        );
        await client.query(
          `INSERT INTO ledger (event_id, account_id, seq, amount, balance, produced_at)
           VALUES ($1, $2, $3, $4, $5, $6)`,
          [e.event_id, accountId, e.seq, e.amount, acc.rows[0].balance, e.produced_at],
        );
        result.applied.push(e.event_id);
      }
      await client.query('COMMIT');
    } catch (err) {
      await client.query('ROLLBACK').catch(() => undefined);
      throw err;
    } finally {
      client.release();
    }

    const now = Date.now();
    const hot = String(accountId === this.hotAccount);
    for (const { event: e } of events) {
      if (result.duplicates.includes(e.event_id)) continue;
      ingestToLedger.observe({ design: this.design, path, hot }, (now - Date.parse(e.produced_at)) / 1000);
    }
    ledgerWrites.inc({ design: this.design, path }, result.applied.length);
    if (result.duplicates.length) duplicatesSkipped.inc({ design: this.design, source: 'inbox' }, result.duplicates.length);
    return result;
  }

  async clearParked(eventIds: string[]): Promise<void> {
    if (eventIds.length) await this.pool.query('DELETE FROM parked_events WHERE event_id = ANY($1::uuid[])', [eventIds]);
  }

  async parkedAccounts(accountIds: string[]): Promise<Set<string>> {
    if (accountIds.length === 0) return new Set();
    const { rows } = await this.pool.query<{ account_id: string }>(
      'SELECT DISTINCT account_id FROM parked_events WHERE account_id = ANY($1::text[])',
      [accountIds],
    );
    return new Set(rows.map((r) => r.account_id));
  }

  async park(events: InboundEvent[], reason: string): Promise<void> {
    if (events.length === 0) return;
    await this.pool.query(
      `INSERT INTO parked_events (event_id, account_id, seq, reason)
       SELECT * FROM unnest($1::uuid[], $2::text[], $3::bigint[], $4::text[])
       ON CONFLICT (event_id) DO NOTHING`,
      [
        events.map((e) => e.event.event_id),
        events.map((e) => e.event.account_id),
        events.map((e) => e.event.seq),
        events.map(() => reason),
      ],
    );
  }
}
