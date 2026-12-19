export type Design = 'A' | 'B';

export interface ServiceConfig {
  design: Design;
  kafkaBrokers: string[];
  topic: string;
  retryTopic: string;
  dlqTopic: string;
  groupId: string;
  databaseUrl: string;
  redisUrl: string;
  fraudUrl: string;
  hotAccount: string;
  /** Per-call fraud timeout on the ordered path (Design A, Design B retry path). */
  fraudTimeoutMs: number;
  /** Per-call fraud timeout on Design B's main path; slower calls are parked. */
  fraudFastTimeoutMs: number;
  /** Total time a batch may spend on fraud checks, kept well under sessionTimeout. */
  batchBudgetMs: number;
  fraudConcurrency: number;
  applyConcurrency: number;
  sessionTimeoutMs: number;
  heartbeatIntervalMs: number;
  metricsPort: number;
  gatewayPort: number;
  gatewayMetricsPort: number;
  logLevel: string;
}

const env = process.env;

export function loadConfig(overrides: Partial<ServiceConfig> = {}): ServiceConfig {
  const topic = overrides.topic ?? env.KAFKA_TOPIC ?? 'payments.events';
  const design = (overrides.design ?? env.DESIGN ?? 'A').toUpperCase();
  if (design !== 'A' && design !== 'B') throw new Error(`DESIGN must be A or B, got ${design}`);

  const cfg: ServiceConfig = {
    kafkaBrokers: (env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
    topic,
    retryTopic: env.KAFKA_RETRY_TOPIC ?? `${topic}.retry`,
    dlqTopic: env.KAFKA_DLQ_TOPIC ?? `${topic}.dlq`,
    groupId: env.KAFKA_GROUP_ID ?? 'ingest-svc',
    databaseUrl: env.DATABASE_URL ?? 'postgres://ledger:ledger@localhost:5433/ledger',
    redisUrl: env.REDIS_URL ?? 'redis://localhost:6379',
    fraudUrl: env.FRAUD_URL ?? 'http://localhost:8081/check',
    hotAccount: env.HOT_ACCOUNT ?? 'merchant-001',
    fraudTimeoutMs: Number(env.FRAUD_TIMEOUT_MS ?? 6000),
    fraudFastTimeoutMs: Number(env.FRAUD_FAST_TIMEOUT_MS ?? 150),
    batchBudgetMs: Number(env.BATCH_BUDGET_MS ?? 15000),
    fraudConcurrency: Number(env.FRAUD_CONCURRENCY ?? 256),
    applyConcurrency: Number(env.APPLY_CONCURRENCY ?? 16),
    sessionTimeoutMs: Number(env.SESSION_TIMEOUT_MS ?? 30000),
    heartbeatIntervalMs: Number(env.HEARTBEAT_INTERVAL_MS ?? 3000),
    metricsPort: Number(env.METRICS_PORT ?? 9464),
    gatewayPort: Number(env.GATEWAY_PORT ?? 8080),
    gatewayMetricsPort: Number(env.GATEWAY_METRICS_PORT ?? 9465),
    logLevel: env.LOG_LEVEL ?? 'info',
    ...overrides,
    design,
  } as ServiceConfig;

  if (cfg.batchBudgetMs >= cfg.sessionTimeoutMs) {
    throw new Error('BATCH_BUDGET_MS must be lower than SESSION_TIMEOUT_MS');
  }
  return cfg;
}

/** Kept for the gateway, which only needs static settings. */
export const config = loadConfig();
