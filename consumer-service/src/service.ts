import type { ServiceConfig } from './config';
import { DesignA } from './design-a';
import { DesignB } from './design-b';
import { closeRuntime, createRuntime, type Processor } from './processor';

export interface IngestService {
  processor: Processor;
  stop(): Promise<void>;
}

export async function startService(cfg: ServiceConfig, clientId?: string): Promise<IngestService> {
  const rt = await createRuntime(cfg, clientId);
  const processor: Processor = cfg.design === 'B' ? new DesignB(rt) : new DesignA(rt);
  await processor.start();
  rt.log.info({ design: cfg.design, topic: cfg.topic, group: cfg.groupId }, 'consumer started');
  return {
    processor,
    async stop() {
      await processor.stop().catch(() => undefined);
      await closeRuntime(rt);
    },
  };
}
