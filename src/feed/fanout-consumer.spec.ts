import { NotFoundException } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { FollowsService } from '../follows/follows.service.js';
import { ConsumedMessage, KafkaService } from '../kafka/kafka.service.js';
import {
  ResilienceOptions,
  ResilientProcessor,
} from '../kafka/resilient-processor.js';
import { RedisService } from '../redis/redis.service.js';
import { UsersService } from '../users/users.service.js';
import { FanoutConsumer } from './fanout-consumer.js';

type PostCreatedEvent = {
  postId: string;
  authorId: string;
  createdAt: string;
};

function createKafkaMock() {
  return {
    subscribe: vi.fn(),
  } as unknown as KafkaService;
}

// Stands in for the real ResilientProcessor (tested on its own): parses the
// message and runs the handler once, letting its errors through, so these
// tests see exactly what the handler does with each event.
function createResilienceMock() {
  return {
    processWithResilience: vi.fn(
      async (
        message: ConsumedMessage,
        handlerFn: (payload: PostCreatedEvent) => Promise<void>,
      ) => handlerFn(JSON.parse(message.value!) as PostCreatedEvent),
    ),
  } as unknown as ResilientProcessor;
}

function createFollowsMock() {
  return {
    getFollowerIds: vi.fn(),
  } as unknown as FollowsService;
}

function createUsersMock() {
  return {
    findById: vi.fn(),
  } as unknown as UsersService;
}

const CELEBRITY_THRESHOLD = 100;

const FANOUT_CONCURRENCY = 3;

function createConfigMock(overrides: Record<string, string> = {}) {
  const values: Record<string, string> = {
    CELEBRITY_FOLLOWER_THRESHOLD: String(CELEBRITY_THRESHOLD),
    FEED_FANOUT_CONCURRENCY: String(FANOUT_CONCURRENCY),
    ...overrides,
  };
  return {
    getOrThrow: vi.fn((key: string) => {
      if (!(key in values)) throw new Error(`missing ${key}`);
      return values[key];
    }),
  } as unknown as ConfigService;
}

function authorWithFollowers(followerCount: number) {
  return {
    id: 'author-1',
    username: 'author',
    followerCount,
    createdAt: new Date(),
  };
}

function createRedisMock() {
  return {
    zAdd: vi.fn(),
  } as unknown as RedisService;
}

const event: PostCreatedEvent = {
  postId: 'post-1',
  authorId: 'author-1',
  createdAt: '2026-09-17T12:00:00.000Z',
};

describe('FanoutConsumer', () => {
  let kafka: ReturnType<typeof createKafkaMock>;
  let resilience: ReturnType<typeof createResilienceMock>;
  let follows: ReturnType<typeof createFollowsMock>;
  let users: ReturnType<typeof createUsersMock>;
  let redis: ReturnType<typeof createRedisMock>;
  let consumer: FanoutConsumer;

  beforeEach(() => {
    kafka = createKafkaMock();
    resilience = createResilienceMock();
    follows = createFollowsMock();
    users = createUsersMock();
    redis = createRedisMock();
    // Below the threshold by default, so normal fan-out-on-write is exercised
    // unless a test says otherwise.
    vi.mocked(users.findById).mockResolvedValue(authorWithFollowers(2));
    consumer = new FanoutConsumer(
      kafka,
      resilience,
      follows,
      users,
      redis,
      createConfigMock(),
    );
  });

  // Delivers an event the way KafkaService.subscribe would: as a raw message
  // to the callback FanoutConsumer registered.
  async function deliver(payload: PostCreatedEvent): Promise<void> {
    await consumer.onModuleInit();
    const onMessage = vi.mocked(kafka.subscribe).mock.calls[0][2];
    await onMessage(
      {
        topic: 'post.created',
        partition: 0,
        offset: '7',
        value: JSON.stringify(payload),
      },
      { heartbeat: vi.fn() },
    );
  }

  it('subscribes to post.created on the feed-fanout-consumer group on module init', async () => {
    await consumer.onModuleInit();

    expect(kafka.subscribe).toHaveBeenCalledWith(
      'feed-fanout-consumer',
      'post.created',
      expect.any(Function),
    );
  });

  it('routes every message through processWithResilience as feed-fanout, with post.created.dlq and postId as the idempotency id', async () => {
    vi.mocked(follows.getFollowerIds).mockResolvedValue([]);

    await deliver(event);

    expect(resilience.processWithResilience).toHaveBeenCalledTimes(1);
    const [message, , options] = vi.mocked(resilience.processWithResilience)
      .mock.calls[0] as [
      ConsumedMessage,
      unknown,
      ResilienceOptions<PostCreatedEvent>,
    ];
    expect(message.value).toBe(JSON.stringify(event));
    expect(options.consumerName).toBe('feed-fanout');
    expect(options.dlqTopic).toBe('post.created.dlq');
    expect(options.idempotencyId(event)).toBe('post-1');
  });

  it('fans out the post to every follower via RedisService.zAdd', async () => {
    vi.mocked(follows.getFollowerIds).mockResolvedValue([
      'follower-1',
      'follower-2',
    ]);
    vi.mocked(redis.zAdd).mockResolvedValue(1);

    await deliver(event);

    expect(follows.getFollowerIds).toHaveBeenCalledWith('author-1');
    expect(redis.zAdd).toHaveBeenCalledTimes(2);
    expect(redis.zAdd).toHaveBeenCalledWith(
      'feed:follower-1',
      new Date(event.createdAt).getTime(),
      'post-1',
    );
    expect(redis.zAdd).toHaveBeenCalledWith(
      'feed:follower-2',
      new Date(event.createdAt).getTime(),
      'post-1',
    );
  });

  it('produces zero Redis writes for an author with no followers, without throwing', async () => {
    vi.mocked(follows.getFollowerIds).mockResolvedValue([]);

    await expect(deliver(event)).resolves.toBeUndefined();

    expect(redis.zAdd).not.toHaveBeenCalled();
  });

  it('throws when the follower lookup fails, so the message is retried', async () => {
    vi.mocked(follows.getFollowerIds).mockRejectedValue(new Error('db down'));

    await expect(deliver(event)).rejects.toThrow('db down');

    expect(redis.zAdd).not.toHaveBeenCalled();
  });

  it('still writes to the remaining followers when one write fails, then throws so the message is retried', async () => {
    vi.mocked(follows.getFollowerIds).mockResolvedValue([
      'follower-1',
      'follower-2',
      'follower-3',
    ]);
    vi.mocked(redis.zAdd)
      .mockResolvedValueOnce(1)
      .mockRejectedValueOnce(new Error('redis write failed'))
      .mockResolvedValueOnce(1);

    await expect(deliver(event)).rejects.toThrow(
      'Fan-out of post post-1 incomplete: 1/3 writes failed',
    );

    expect(redis.zAdd).toHaveBeenCalledTimes(3);
  });

  describe('celebrity threshold (spec 09 Part 1)', () => {
    it('writes a post from an author at the threshold once to celebrity_posts and skips per-follower fan-out', async () => {
      vi.mocked(users.findById).mockResolvedValue(
        authorWithFollowers(CELEBRITY_THRESHOLD),
      );
      vi.mocked(redis.zAdd).mockResolvedValue(1);

      await deliver(event);

      expect(follows.getFollowerIds).not.toHaveBeenCalled();
      expect(redis.zAdd).toHaveBeenCalledTimes(1);
      expect(redis.zAdd).toHaveBeenCalledWith(
        'celebrity_posts:author-1',
        new Date(event.createdAt).getTime(),
        'post-1',
      );
    });

    it('fans out normally for an author one below the threshold', async () => {
      vi.mocked(users.findById).mockResolvedValue(
        authorWithFollowers(CELEBRITY_THRESHOLD - 1),
      );
      vi.mocked(follows.getFollowerIds).mockResolvedValue(['follower-1']);
      vi.mocked(redis.zAdd).mockResolvedValue(1);

      await deliver(event);

      expect(redis.zAdd).toHaveBeenCalledTimes(1);
      expect(redis.zAdd).toHaveBeenCalledWith(
        'feed:follower-1',
        new Date(event.createdAt).getTime(),
        'post-1',
      );
    });

    it('throws when the celebrity_posts write fails, so the message is retried', async () => {
      vi.mocked(users.findById).mockResolvedValue(
        authorWithFollowers(CELEBRITY_THRESHOLD),
      );
      vi.mocked(redis.zAdd).mockRejectedValue(new Error('redis down'));

      await expect(deliver(event)).rejects.toThrow('redis down');
    });

    it('throws when the author lookup fails, without writing to Redis', async () => {
      vi.mocked(users.findById).mockRejectedValue(
        new NotFoundException('User author-1 not found'),
      );

      await expect(deliver(event)).rejects.toBeInstanceOf(NotFoundException);

      expect(follows.getFollowerIds).not.toHaveBeenCalled();
      expect(redis.zAdd).not.toHaveBeenCalled();
    });

    it.each(['0', '-5', '1.5', 'abc'])(
      'refuses to construct with an invalid threshold (%s)',
      (value) => {
        expect(
          () =>
            new FanoutConsumer(
              kafka,
              resilience,
              follows,
              users,
              redis,
              createConfigMock({ CELEBRITY_FOLLOWER_THRESHOLD: value }),
            ),
        ).toThrow('CELEBRITY_FOLLOWER_THRESHOLD must be a positive integer');
      },
    );
  });

  describe('backpressure (spec 09 Part 3)', () => {
    it('never has more than FEED_FANOUT_CONCURRENCY follower writes in flight', async () => {
      const followerIds = Array.from(
        { length: 20 },
        (_, index) => `follower-${index}`,
      );
      vi.mocked(follows.getFollowerIds).mockResolvedValue(followerIds);
      let inFlight = 0;
      let peak = 0;
      vi.mocked(redis.zAdd).mockImplementation(async () => {
        inFlight += 1;
        peak = Math.max(peak, inFlight);
        await new Promise((resolve) => setImmediate(resolve));
        inFlight -= 1;
        return 1;
      });

      await deliver(event);

      expect(redis.zAdd).toHaveBeenCalledTimes(20);
      expect(peak).toBe(FANOUT_CONCURRENCY);
    });

    it('passes the batch heartbeat through to processWithResilience', async () => {
      vi.mocked(follows.getFollowerIds).mockResolvedValue([]);
      await consumer.onModuleInit();
      const onMessage = vi.mocked(kafka.subscribe).mock.calls[0][2];
      const heartbeat = vi.fn();

      await onMessage(
        {
          topic: 'post.created',
          partition: 0,
          offset: '7',
          value: JSON.stringify(event),
        },
        { heartbeat },
      );

      const options = vi.mocked(resilience.processWithResilience).mock
        .calls[0][2] as ResilienceOptions<PostCreatedEvent>;
      expect(options.heartbeat).toBe(heartbeat);
    });

    it.each(['0', '-1', 'abc'])(
      'refuses to construct with an invalid FEED_FANOUT_CONCURRENCY (%s)',
      (value) => {
        expect(
          () =>
            new FanoutConsumer(
              kafka,
              resilience,
              follows,
              users,
              redis,
              createConfigMock({ FEED_FANOUT_CONCURRENCY: value }),
            ),
        ).toThrow('FEED_FANOUT_CONCURRENCY must be a positive integer');
      },
    );
  });
});
