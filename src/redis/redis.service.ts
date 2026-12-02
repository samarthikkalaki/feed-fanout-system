import {
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Redis } from 'ioredis';

// INCR a key and, when that INCR created it (result 1), set its expiry — in
// one script, so Redis runs both atomically: a key can never be left
// counting without a TTL (spec 09 Part 4).
const INCR_WITH_EXPIRY_LUA = `
local count = redis.call('INCR', KEYS[1])
if count == 1 then
  redis.call('EXPIRE', KEYS[1], ARGV[1])
end
return count
`;

// The client plus the custom command registered with defineCommand below.
type RedisWithScripts = Redis & {
  incrWithExpiry(key: string, seconds: number): Promise<number>;
};

@Injectable()
export class RedisService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(RedisService.name);
  private readonly client: RedisWithScripts;

  constructor(private readonly configService: ConfigService) {
    this.client = new Redis(
      this.configService.getOrThrow<string>('REDIS_URL'),
      {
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
      },
    ) as RedisWithScripts;
    // defineCommand sends EVALSHA and falls back to EVAL (which also caches
    // the script) when Redis replies NOSCRIPT — e.g. on first use, or after a
    // Redis restart empties the script cache.
    this.client.defineCommand('incrWithExpiry', {
      numberOfKeys: 1,
      lua: INCR_WITH_EXPIRY_LUA,
    });
    // ioredis emits 'error' on every connection-level failure (including
    // each retry while Redis is down); without a listener it falls back to
    // its own unhandled-event console warning instead of this service's
    // Logger.
    this.client.on('error', (error) =>
      this.logger.error('Redis client error', error),
    );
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
    const flat = await this.client.zrevrange(
      key,
      String(start),
      String(stop),
      'WITHSCORES',
    );
    const entries: Array<{ member: string; score: number }> = [];
    for (let i = 0; i < flat.length; i += 2) {
      entries.push({ member: flat[i], score: Number(flat[i + 1]) });
    }
    return entries;
  }

  async get(key: string): Promise<string | null> {
    return this.client.get(key);
  }

  async setWithExpiry(
    key: string,
    value: string,
    seconds: number,
  ): Promise<void> {
    await this.client.set(key, value, 'EX', seconds);
  }

  // Increments `key` and returns the new value; if this call created the key
  // (value 1), it also expires in `seconds`. Both happen atomically.
  async incrWithExpiry(key: string, seconds: number): Promise<number> {
    return this.client.incrWithExpiry(key, seconds);
  }

  async ttl(key: string): Promise<number> {
    return this.client.ttl(key);
  }
}
