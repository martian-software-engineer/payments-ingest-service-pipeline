import { createServer } from 'node:http';
import { randomUUID } from 'node:crypto';
import { Kafka, Partitioners, logLevel } from 'kafkajs';
import pino from 'pino';
import { config } from './config';
import { gatewayEvents, serveMetrics } from './metrics';

const log = pino({ level: config.logLevel, name: 'gateway' });
const kafka = new Kafka({ clientId: 'ingest-gateway', brokers: config.kafkaBrokers, logLevel: logLevel.WARN });
const producer = kafka.producer({ createPartitioner: Partitioners.DefaultPartitioner });

const seqByAccount = new Map<string, number>();

type Pending = { key: string; value: string; done: (err?: Error) => void };
let queue: Pending[] = [];
let flushing = false;

async function flush() {
  if (flushing || queue.length === 0) return;
  flushing = true;
  const batch = queue;
  queue = [];
  try {
    await producer.send({
      topic: config.topic,
      messages: batch.map((p) => ({ key: p.key, value: p.value })),
    });
    batch.forEach((p) => p.done());
  } catch (err) {
    batch.forEach((p) => p.done(err as Error));
  } finally {
    flushing = false;
  }
}

setInterval(flush, 5);

function readBody(req: import('node:http').IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    let data = '';
    req.on('data', (c) => (data += c));
    req.on('end', () => resolve(data));
    req.on('error', reject);
  });
}

async function main() {
  await producer.connect();
  serveMetrics(config.gatewayMetricsPort);

  createServer(async (req, res) => {
    if (req.method !== 'POST' || req.url !== '/events') {
      res.writeHead(404);
      res.end();
      return;
    }
    try {
      const body = JSON.parse(await readBody(req));
      const accountId = String(body.account_id);
      const seq = (seqByAccount.get(accountId) ?? 0) + 1;
      seqByAccount.set(accountId, seq);
      const event = {
        event_id: randomUUID(),
        account_id: accountId,
        seq,
        amount: Number(body.amount),
        produced_at: new Date().toISOString(),
      };
      await new Promise<void>((resolve, reject) => {
        queue.push({ key: accountId, value: JSON.stringify(event), done: (e) => (e ? reject(e) : resolve()) });
        if (queue.length >= 500) void flush();
      });
      gatewayEvents.inc();
      res.writeHead(202, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ event_id: event.event_id, seq }));
    } catch (err) {
      log.error({ err }, 'publish failed');
      res.writeHead(500);
      res.end();
    }
  }).listen(config.gatewayPort, () => log.info(`gateway listening on :${config.gatewayPort}`));
}

main().catch((err) => {
  log.error({ err }, 'gateway crashed');
  process.exit(1);
});
