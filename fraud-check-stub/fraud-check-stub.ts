import { createServer } from 'node:http';

const port = Number(process.env.FRAUD_PORT ?? 8081);
const baseMs = Number(process.env.FRAUD_BASE_MS ?? 20);
const jitterMs = Number(process.env.FRAUD_JITTER_MS ?? 5);
const spikeRate = Number(process.env.FRAUD_SPIKE_RATE ?? 0.02);
const spikeMinMs = Number(process.env.FRAUD_SPIKE_MIN_MS ?? 2000);
const spikeMaxMs = Number(process.env.FRAUD_SPIKE_MAX_MS ?? 5000);

function latency(): number {
  if (Math.random() < spikeRate) {
    return spikeMinMs + Math.random() * (spikeMaxMs - spikeMinMs);
  }
  return Math.max(0, baseMs + (Math.random() * 2 - 1) * jitterMs);
}

let served = 0;
let spikes = 0;

const server = createServer((req, res) => {
  if (req.method === 'GET' && req.url === '/health') {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true, served, spikes }));
    return;
  }
  if (req.method !== 'POST' || req.url !== '/check') {
    res.writeHead(404);
    res.end();
    return;
  }
  req.resume();
  req.on('end', () => {
    const delay = latency();
    served++;
    if (delay >= spikeMinMs) spikes++;
    setTimeout(() => {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ approved: true, latencyMs: Math.round(delay) }));
    }, delay);
  });
});

server.keepAliveTimeout = 65_000;
server.listen(port, () => {
  console.log(`fraud-check stub listening on :${port} (spike rate ${spikeRate})`);
});
