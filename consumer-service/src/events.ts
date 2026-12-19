import type { KafkaMessage } from 'kafkajs';

export interface LedgerEvent {
  event_id: string;
  account_id: string;
  seq: number;
  amount: number;
  produced_at: string;
}

export interface InboundEvent {
  event: LedgerEvent;
  offset: string;
  raw: Buffer;
}

export function parseMessage(message: KafkaMessage): InboundEvent {
  const raw = message.value!;
  return { event: JSON.parse(raw.toString()) as LedgerEvent, offset: message.offset, raw };
}

/** Groups events by account, keeping partition (offset) order inside each group. */
export function groupByAccount(events: InboundEvent[]): Map<string, InboundEvent[]> {
  const groups = new Map<string, InboundEvent[]>();
  for (const e of events) {
    const list = groups.get(e.event.account_id);
    if (list) list.push(e);
    else groups.set(e.event.account_id, [e]);
  }
  return groups;
}
