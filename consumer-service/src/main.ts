import { loadConfig } from './config';
import { serveMetrics } from './metrics';
import { startService } from './service';

async function main() {
  const cfg = loadConfig();
  serveMetrics(cfg.metricsPort);
  const service = await startService(cfg);

  for (const sig of ['SIGINT', 'SIGTERM'] as const) {
    process.on(sig, async () => {
      await service.stop();
      process.exit(0);
    });
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
