import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Redis } from 'ioredis';

@Injectable()
export class RedisService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(RedisService.name);
  private readonly client: Redis;

  constructor(private readonly configService: ConfigService) {
    this.client = new Redis(this.configService.getOrThrow<string>('REDIS_URL'), {
      lazyConnect: true,
      // Fail commands immediately when there's no live connection, instead of
      // parking them on ioredis's offline queue. By default a command issued
      // while Redis is down waits until `maxRetriesPerRequest` (20) reconnect
      // attempts have failed before being rejected — at ioredis's default
      // backoff (50ms doubling to a 5s cap) that's ~76s, which is how long
      // GET /feed hung with Redis down. `maxRetriesPerRequest: 0` isn't a
      // substitute: it only flushes the queue on the *next* reconnect attempt,
      // so a command could still wait up to a full backoff interval (5s+).
      // Reconnection itself is unaffected — retryStrategy still retries in the
      // background; this only changes what a command does while it's waiting.
      enableOfflineQueue: false,
    });
    // ioredis emits 'error' on every connection-level failure (including
    // each retry while Redis is down); without a listener it falls back to
    // its own unhandled-event console warning instead of this service's
    // Logger.
    this.client.on('error', (error) => this.logger.error('Redis client error', error));
    // 'ready' fires on the first successful connection and again after every
    // automatic reconnect, so one listener covers both cases.
    this.client.on('ready', () => this.logger.log('Connected to Redis'));
  }

  onModuleInit(): void {
    // Not awaited: Redis being unreachable at startup must not block Nest's
    // bootstrap or any request path that doesn't touch Redis (e.g.
    // POST /posts). ioredis's own retryStrategy (see the 'error'/'ready'
    // listeners above) keeps retrying the connection in the background
    // regardless of how this call's promise settles — the .catch here only
    // exists to prevent an unhandled-rejection warning from this one
    // explicit connect() call.
    this.client.connect().catch(() => undefined);
  }

  onModuleDestroy(): void {
    this.client.disconnect();
  }

  async zAdd(key: string, score: number, member: string): Promise<number> {
    return this.client.zadd(key, score, member);
  }

  async zRange(key: string, start: number, stop: number): Promise<string[]> {
    return this.client.zrange(key, String(start), String(stop));
  }

  async zRevRange(key: string, start: number, stop: number): Promise<string[]> {
    return this.client.zrevrange(key, String(start), String(stop));
  }

  // Same as zRevRange, but each member comes back with its score — for callers
  // that need to merge several sorted sets by score themselves.
  async zRevRangeWithScores(
    key: string,
    start: number,
    stop: number,
  ): Promise<Array<{ member: string; score: number }>> {
    // ioredis returns WITHSCORES results flat: [member1, score1, member2, score2, ...]
    const flat = await this.client.zrevrange(key, String(start), String(stop), 'WITHSCORES');
    const entries: Array<{ member: string; score: number }> = [];
    for (let i = 0; i < flat.length; i += 2) {
      entries.push({ member: flat[i], score: Number(flat[i + 1]) });
    }
    return entries;
  }

  async get(key: string): Promise<string | null> {
    return this.client.get(key);
  }

  async setWithExpiry(key: string, value: string, seconds: number): Promise<void> {
    await this.client.set(key, value, 'EX', seconds);
  }

  async incr(key: string): Promise<number> {
    return this.client.incr(key);
  }

  async expire(key: string, seconds: number): Promise<number> {
    return this.client.expire(key, seconds);
  }

  async ttl(key: string): Promise<number> {
    return this.client.ttl(key);
  }
}
