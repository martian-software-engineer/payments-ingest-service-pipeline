import type Redis from 'ioredis';
import { duplicatesSkipped } from './metrics';

/**
 * Fast-path cache of processed event ids. It only saves fraud calls on replay.
 * Redis runs with allkeys-lru and may lose keys at any time, so a miss is never
 * trusted: the Postgres inbox decides. Errors fail open.
 */
export class DedupeCache {
  constructor(
    private readonly redis: Redis,
    private readonly design: string,
    private readonly ttlSeconds = 3600,
  ) {}

  async knownDone(eventIds: string[]): Promise<Set<string>> {
    if (eventIds.length === 0) return new Set();
    try {
      const values = await this.redis.mget(eventIds.map((id) => `evt:${id}`));
      const done = new Set(eventIds.filter((_, i) => values[i] !== null));
      if (done.size) duplicatesSkipped.inc({ design: this.design, source: 'cache' }, done.size);
      return done;
    } catch {
      return new Set();
    }
  }

  async markDone(eventIds: string[]): Promise<void> {
    if (eventIds.length === 0) return;
    try {
      const pipe = this.redis.pipeline();
      for (const id of eventIds) pipe.set(`evt:${id}`, '1', 'EX', this.ttlSeconds);
      await pipe.exec();
    } catch {
      // cache only
    }
  }
}
