import { EventEmitter } from 'events';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { ConfigService } from '@nestjs/config';

type MockRedisClient = EventEmitter & {
  connect: ReturnType<typeof vi.fn>;
  disconnect: ReturnType<typeof vi.fn>;
  zadd: ReturnType<typeof vi.fn>;
  zrange: ReturnType<typeof vi.fn>;
  zrevrange: ReturnType<typeof vi.fn>;
  defineCommand: ReturnType<typeof vi.fn>;
  incrWithExpiry: ReturnType<typeof vi.fn>;
  ttl: ReturnType<typeof vi.fn>;
  get: ReturnType<typeof vi.fn>;
  set: ReturnType<typeof vi.fn>;
};

function createMockClient(): MockRedisClient {
  const emitter = new EventEmitter() as MockRedisClient;
  emitter.connect = vi.fn().mockResolvedValue(undefined);
  emitter.disconnect = vi.fn();
  emitter.zadd = vi.fn();
  emitter.zrange = vi.fn();
  emitter.zrevrange = vi.fn();
  emitter.defineCommand = vi.fn();
  emitter.incrWithExpiry = vi.fn();
  emitter.ttl = vi.fn();
  emitter.get = vi.fn();
  emitter.set = vi.fn();
  return emitter;
}

let mockClient: MockRedisClient;

vi.mock('ioredis', () => ({
  // A plain function, not an arrow function: `new Redis(...)` in the
  // service under test requires something callable with `new`.
  Redis: vi.fn().mockImplementation(function (this: unknown) {
    return mockClient;
  }),
}));

// Imported after the mock so RedisService's `new Redis(...)` resolves to the mock above.
const { RedisService } = await import('./redis.service.js');

function createConfigMock(): ConfigService {
  return {
    getOrThrow: vi.fn().mockReturnValue('redis://localhost:6379'),
  } as unknown as ConfigService;
}

describe('RedisService', () => {
  beforeEach(() => {
    mockClient = createMockClient();
  });

  it('constructs the client with the offline queue disabled so commands fail fast while Redis is down', async () => {
    const { Redis } = await import('ioredis');

    new RedisService(createConfigMock());

    expect(Redis).toHaveBeenLastCalledWith(
      'redis://localhost:6379',
      expect.objectContaining({ enableOfflineQueue: false }),
    );
  });

  it('does not block or reject when Redis is unreachable at startup', async () => {
    mockClient.connect.mockRejectedValue(new Error('ECONNREFUSED'));

    const service = new RedisService(createConfigMock());

    // onModuleInit is synchronous (fire-and-forget) precisely so bootstrap
    // never awaits the connection attempt; this also proves the rejected
    // connect() promise can't surface as an unhandled rejection.
    expect(() => service.onModuleInit()).not.toThrow();
    await new Promise(process.nextTick);
  });

  it('logs a success line when the client reaches ready, including on a later reconnect', () => {
    const service = new RedisService(createConfigMock());
    const logSpy = vi.spyOn(
      (service as unknown as { logger: { log: unknown } }).logger as never,
      'log',
    );

    mockClient.emit('ready');
    mockClient.emit('ready');

    expect(logSpy).toHaveBeenCalledTimes(2);
    expect(logSpy).toHaveBeenCalledWith('Connected to Redis');
  });

  it('logs connection errors via the Logger instead of an unhandled event warning', () => {
    const service = new RedisService(createConfigMock());
    const errorSpy = vi.spyOn(
      (service as unknown as { logger: { error: unknown } }).logger as never,
      'error',
    );

    const error = new Error('connection refused');
    mockClient.emit('error', error);

    expect(errorSpy).toHaveBeenCalledWith('Redis client error', error);
  });

  it('disconnects the client on module destroy', () => {
    const service = new RedisService(createConfigMock());

    service.onModuleDestroy();

    expect(mockClient.disconnect).toHaveBeenCalled();
  });

  it('delegates zAdd and zRange to the underlying client', async () => {
    mockClient.zadd.mockResolvedValue(1);
    mockClient.zrange.mockResolvedValue(['post-1']);

    const service = new RedisService(createConfigMock());

    await expect(service.zAdd('feed:user-1', 123, 'post-1')).resolves.toBe(1);
    expect(mockClient.zadd).toHaveBeenCalledWith('feed:user-1', 123, 'post-1');

    await expect(service.zRange('feed:user-1', 0, -1)).resolves.toEqual([
      'post-1',
    ]);
    expect(mockClient.zrange).toHaveBeenCalledWith('feed:user-1', '0', '-1');
  });

  it('delegates zRevRange to the underlying client', async () => {
    mockClient.zrevrange.mockResolvedValue(['post-2', 'post-1']);

    const service = new RedisService(createConfigMock());

    await expect(service.zRevRange('feed:user-1', 0, 19)).resolves.toEqual([
      'post-2',
      'post-1',
    ]);
    expect(mockClient.zrevrange).toHaveBeenCalledWith('feed:user-1', '0', '19');
  });

  it('zRevRangeWithScores requests WITHSCORES and pairs the flat reply into member/score entries', async () => {
    mockClient.zrevrange.mockResolvedValue(['post-2', '200', 'post-1', '100']);

    const service = new RedisService(createConfigMock());

    await expect(
      service.zRevRangeWithScores('celebrity_posts:user-1', 0, 4),
    ).resolves.toEqual([
      { member: 'post-2', score: 200 },
      { member: 'post-1', score: 100 },
    ]);
    expect(mockClient.zrevrange).toHaveBeenCalledWith(
      'celebrity_posts:user-1',
      '0',
      '4',
      'WITHSCORES',
    );
  });

  it('delegates get, and setWithExpiry as SET ... EX', async () => {
    mockClient.get.mockResolvedValue('1');
    mockClient.set.mockResolvedValue('OK');

    const service = new RedisService(createConfigMock());

    await expect(service.get('processed:feed-fanout:post-1')).resolves.toBe(
      '1',
    );
    expect(mockClient.get).toHaveBeenCalledWith('processed:feed-fanout:post-1');

    await expect(
      service.setWithExpiry('processed:feed-fanout:post-1', '1', 86400),
    ).resolves.toBeUndefined();
    expect(mockClient.set).toHaveBeenCalledWith(
      'processed:feed-fanout:post-1',
      '1',
      'EX',
      86400,
    );
  });

  it('registers incrWithExpiry as a one-key Lua script that INCRs and sets EXPIRE only when the count is 1', () => {
    new RedisService(createConfigMock());

    expect(mockClient.defineCommand).toHaveBeenCalledTimes(1);
    const [name, definition] = mockClient.defineCommand.mock.calls[0] as [
      string,
      { numberOfKeys: number; lua: string },
    ];
    expect(name).toBe('incrWithExpiry');
    expect(definition.numberOfKeys).toBe(1);
    expect(definition.lua).toContain("redis.call('INCR', KEYS[1])");
    expect(definition.lua).toMatch(
      /if count == 1 then\s+redis\.call\('EXPIRE', KEYS\[1\], ARGV\[1\]\)/,
    );
  });

  it('incrWithExpiry runs the script in one call with the key and window, and returns the count', async () => {
    mockClient.incrWithExpiry.mockResolvedValue(1);

    const service = new RedisService(createConfigMock());

    await expect(
      service.incrWithExpiry('ratelimit:posts:user-1', 60),
    ).resolves.toBe(1);
    expect(mockClient.incrWithExpiry).toHaveBeenCalledTimes(1);
    expect(mockClient.incrWithExpiry).toHaveBeenCalledWith(
      'ratelimit:posts:user-1',
      60,
    );
  });

  it('incrWithExpiry rejects when Redis is unreachable, so callers can fail open', async () => {
    mockClient.incrWithExpiry.mockRejectedValue(
      new Error(
        "Stream isn't writeable and enableOfflineQueue options is false",
      ),
    );

    const service = new RedisService(createConfigMock());

    await expect(
      service.incrWithExpiry('ratelimit:posts:user-1', 60),
    ).rejects.toThrow("Stream isn't writeable");
  });

  it('delegates ttl to the underlying client', async () => {
    mockClient.ttl.mockResolvedValue(42);

    const service = new RedisService(createConfigMock());

    await expect(service.ttl('ratelimit:posts:user-1')).resolves.toBe(42);
    expect(mockClient.ttl).toHaveBeenCalledWith('ratelimit:posts:user-1');
  });
});
