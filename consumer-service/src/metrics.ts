import { createServer, type Server } from 'node:http';
import { Counter, Histogram, Registry, collectDefaultMetrics } from 'prom-client';

export const registry = new Registry();
collectDefaultMetrics({ register: registry });

export const ingestToLedger = new Histogram({
  name: 'ingest_to_ledger_seconds',
  help: 'Time from gateway accept to ledger commit',
  labelNames: ['design', 'path', 'hot'],
  buckets: [0.01, 0.025, 0.05, 0.1, 0.2, 0.3, 0.5, 1, 2, 5, 10, 30],
  registers: [registry],
});

export const fraudLatency = new Histogram({
  name: 'fraud_check_seconds',
  help: 'Fraud check call latency',
  buckets: [0.01, 0.025, 0.05, 0.1, 0.15, 0.5, 1, 2, 5, 10],
  registers: [registry],
});

export const ledgerWrites = new Counter({
  name: 'ledger_writes_total',
  help: 'Rows written to the ledger',
  labelNames: ['design', 'path'],
  registers: [registry],
});

export const duplicatesSkipped = new Counter({
  name: 'duplicates_skipped_total',
  help: 'Events skipped because the inbox already had them',
  labelNames: ['design', 'source'],
  registers: [registry],
});

export const parkedEvents = new Counter({
  name: 'parked_events_total',
  help: 'Events moved to the retry topic (Design B)',
  labelNames: ['reason'],
  registers: [registry],
});

export const dlqEvents = new Counter({
  name: 'dlq_events_total',
  help: 'Events sent to the dead-letter topic',
  labelNames: ['design', 'reason'],
  registers: [registry],
});

export const gatewayEvents = new Counter({
  name: 'gateway_events_total',
  help: 'Events accepted by the gateway',
  registers: [registry],
});

export function serveMetrics(port: number): Server {
  return createServer(async (_req, res) => {
    res.writeHead(200, { 'content-type': registry.contentType });
    res.end(await registry.metrics());
  }).listen(port);
}
