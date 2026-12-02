import { ExecutionContext, HttpException, HttpStatus } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { RedisService } from '../../redis/redis.service.js';
import { RateLimitGuard } from './rate-limit.guard.js';

const USER_ID = '0f8fad5b-d9cb-469f-a165-70867728950e';
const KEY = `ratelimit:posts:${USER_ID}`;

function createRedisMock() {
  return {
    incrWithExpiry: vi.fn(),
    ttl: vi.fn(),
  };
}

function createConfigMock(values: Record<string, string> = {}): ConfigService {
  const config: Record<string, string> = {
    RATE_LIMIT_POSTS_MAX: '5',
    RATE_LIMIT_POSTS_WINDOW_SECONDS: '60',
    ...values,
  };
  return {
    getOrThrow: vi.fn((key: string) => config[key]),
  } as unknown as ConfigService;
}

function createContext(body: unknown): ExecutionContext {
  return {
    switchToHttp: () => ({ getRequest: () => ({ body }) }),
  } as unknown as ExecutionContext;
}

describe('RateLimitGuard', () => {
  let redis: ReturnType<typeof createRedisMock>;
  let guard: RateLimitGuard;

  beforeEach(() => {
    redis = createRedisMock();
    guard = new RateLimitGuard(
      redis as unknown as RedisService,
      createConfigMock(),
    );
  });

  it('counts each request with one atomic incrWithExpiry call carrying the window, and allows the first', async () => {
    redis.incrWithExpiry.mockResolvedValue(1);

    await expect(
      guard.canActivate(createContext({ authorId: USER_ID })),
    ).resolves.toBe(true);

    expect(redis.incrWithExpiry).toHaveBeenCalledTimes(1);
    expect(redis.incrWithExpiry).toHaveBeenCalledWith(KEY, 60);
  });

  it('allows requests up to the limit without reading the TTL', async () => {
    redis.incrWithExpiry.mockResolvedValue(5);

    await expect(
      guard.canActivate(createContext({ authorId: USER_ID })),
    ).resolves.toBe(true);

    expect(redis.ttl).not.toHaveBeenCalled();
  });

  it('rejects the request that crosses the limit with 429 and the time remaining in the window', async () => {
    redis.incrWithExpiry.mockResolvedValue(6);
    redis.ttl.mockResolvedValue(42);

    const error = await guard
      .canActivate(createContext({ authorId: USER_ID }))
      .catch((e: unknown) => e);

    expect(error).toBeInstanceOf(HttpException);
    expect((error as HttpException).getStatus()).toBe(
      HttpStatus.TOO_MANY_REQUESTS,
    );
    expect((error as HttpException).message).toContain(
      'Try again in 42 seconds',
    );
    expect(redis.ttl).toHaveBeenCalledWith(KEY);
  });

  it('reports at least 1 second if the window expired between the increment and TTL', async () => {
    redis.incrWithExpiry.mockResolvedValue(6);
    redis.ttl.mockResolvedValue(-2);

    const error = await guard
      .canActivate(createContext({ authorId: USER_ID }))
      .catch((e: unknown) => e);

    expect((error as HttpException).message).toContain(
      'Try again in 1 seconds',
    );
  });

  it('fails open and logs a warning when Redis throws', async () => {
    const warnSpy = vi.spyOn(
      (guard as unknown as { logger: { warn: unknown } }).logger as never,
      'warn',
    );
    const redisError = new Error(
      "Stream isn't writeable and enableOfflineQueue options is false",
    );
    redis.incrWithExpiry.mockRejectedValue(redisError);

    await expect(
      guard.canActivate(createContext({ authorId: USER_ID })),
    ).resolves.toBe(true);

    expect(warnSpy).toHaveBeenCalledWith(
      expect.stringContaining(USER_ID),
      redisError,
    );
  });

  it('fails open when Redis throws after the counter was already over the limit', async () => {
    redis.incrWithExpiry.mockResolvedValue(6);
    redis.ttl.mockRejectedValue(new Error('connection lost'));

    await expect(
      guard.canActivate(createContext({ authorId: USER_ID })),
    ).resolves.toBe(true);
  });

  it('logs a warning when the limit is hit', async () => {
    const warnSpy = vi.spyOn(
      (guard as unknown as { logger: { warn: unknown } }).logger as never,
      'warn',
    );
    redis.incrWithExpiry.mockResolvedValue(6);
    redis.ttl.mockResolvedValue(10);

    await guard
      .canActivate(createContext({ authorId: USER_ID }))
      .catch(() => undefined);

    expect(warnSpy).toHaveBeenCalledWith(
      expect.stringContaining(`Rate limit hit for user ${USER_ID}`),
    );
  });

  it.each([[undefined], [{}], [{ authorId: 123 }], [{ authorId: '' }]])(
    'lets a request with no usable authorId through without touching Redis (ValidationPipe rejects it next): %j',
    async (body) => {
      await expect(guard.canActivate(createContext(body))).resolves.toBe(true);

      expect(redis.incrWithExpiry).not.toHaveBeenCalled();
    },
  );

  it('uses the configured limit and window', async () => {
    guard = new RateLimitGuard(
      redis as unknown as RedisService,
      createConfigMock({
        RATE_LIMIT_POSTS_MAX: '2',
        RATE_LIMIT_POSTS_WINDOW_SECONDS: '30',
      }),
    );
    redis.incrWithExpiry.mockResolvedValueOnce(1).mockResolvedValueOnce(3);
    redis.ttl.mockResolvedValue(30);

    await expect(
      guard.canActivate(createContext({ authorId: USER_ID })),
    ).resolves.toBe(true);
    expect(redis.incrWithExpiry).toHaveBeenCalledWith(KEY, 30);
    await expect(
      guard.canActivate(createContext({ authorId: USER_ID })),
    ).rejects.toThrow('at most 2 posts per 30 seconds');
  });

  it.each([['0'], ['-1'], ['abc'], ['1.5']])(
    'refuses to construct with an invalid config value: %s',
    (value) => {
      expect(
        () =>
          new RateLimitGuard(
            redis as unknown as RedisService,
            createConfigMock({ RATE_LIMIT_POSTS_MAX: value }),
          ),
      ).toThrow('RATE_LIMIT_POSTS_MAX must be a positive integer');
    },
  );
});
