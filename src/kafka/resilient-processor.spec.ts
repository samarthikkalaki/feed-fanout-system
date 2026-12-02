import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { RedisService } from '../redis/redis.service.js';
import { ConsumedMessage, KafkaService } from './kafka.service.js';
import {
  ResilienceOptions,
  ResilientProcessor,
} from './resilient-processor.js';

type Event = { postId: string };

function createKafkaMock() {
  return {
    publish: vi.fn().mockResolvedValue(undefined),
  } as unknown as KafkaService;
}

function createRedisMock() {
  return {
    get: vi.fn().mockResolvedValue(null),
    setWithExpiry: vi.fn().mockResolvedValue(undefined),
  } as unknown as RedisService;
}

function messageWith(value: string | null): ConsumedMessage {
  return { topic: 'post.created', partition: 0, offset: '42', value };
}

const validMessage = messageWith(JSON.stringify({ postId: 'post-1' }));

const options: ResilienceOptions<Event> = {
  consumerName: 'feed-fanout',
  dlqTopic: 'post.created.dlq',
  idempotencyId: (event) => event.postId,
};

describe('ResilientProcessor', () => {
  let kafka: ReturnType<typeof createKafkaMock>;
  let redis: ReturnType<typeof createRedisMock>;
  let processor: ResilientProcessor;
  let handler: ReturnType<typeof vi.fn<(event: Event) => Promise<void>>>;

  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date('2026-11-30T12:00:00.000Z'));
    kafka = createKafkaMock();
    redis = createRedisMock();
    processor = new ResilientProcessor(kafka, redis);
    handler = vi
      .fn<(event: Event) => Promise<void>>()
      .mockResolvedValue(undefined);
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  // Runs processWithResilience to completion, advancing fake time through any
  // backoff sleeps along the way.
  async function run(message: ConsumedMessage = validMessage): Promise<void> {
    const promise = processor.processWithResilience(message, handler, options);
    // Attach a no-op rejection handler so a rejection isn't reported as
    // unhandled while timers are advancing; the caller still sees it below.
    promise.catch(() => undefined);
    await vi.runAllTimersAsync();
    return promise;
  }

  describe('idempotency', () => {
    it('checks processed:{consumerName}:{id} before processing', async () => {
      await run();

      expect(redis.get).toHaveBeenCalledWith('processed:feed-fanout:post-1');
      expect(handler).toHaveBeenCalledWith({ postId: 'post-1' });
    });

    it('sets the key with a 24h TTL only after the handler succeeds', async () => {
      const order: string[] = [];
      handler.mockImplementation(async () => void order.push('handler'));
      vi.mocked(redis.setWithExpiry).mockImplementation(
        async () => void order.push('set'),
      );

      await run();

      expect(redis.setWithExpiry).toHaveBeenCalledWith(
        'processed:feed-fanout:post-1',
        '1',
        86400,
      );
      expect(order).toEqual(['handler', 'set']);
    });

    it('skips an already-processed message without calling the handler, and logs the skip', async () => {
      vi.mocked(redis.get).mockResolvedValue('1');
      const logSpy = vi.spyOn(
        (processor as unknown as { logger: { log: unknown } }).logger as never,
        'log',
      );

      await expect(run()).resolves.toBeUndefined();

      expect(handler).not.toHaveBeenCalled();
      expect(redis.setWithExpiry).not.toHaveBeenCalled();
      expect(logSpy).toHaveBeenCalledWith(
        expect.stringContaining('Skipping post-1: already processed'),
      );
    });

    it('fails open when the idempotency check errors: processes anyway and warns', async () => {
      vi.mocked(redis.get).mockRejectedValue(
        new Error("Stream isn't writeable"),
      );
      const warnSpy = vi.spyOn(
        (processor as unknown as { logger: { warn: unknown } }).logger as never,
        'warn',
      );

      await expect(run()).resolves.toBeUndefined();

      expect(handler).toHaveBeenCalledTimes(1);
      expect(warnSpy).toHaveBeenCalledWith(
        expect.stringContaining('Idempotency check for post-1 failed'),
      );
    });

    it('does not fail the message if the key cannot be set after success', async () => {
      vi.mocked(redis.setWithExpiry).mockRejectedValue(new Error('redis down'));

      await expect(run()).resolves.toBeUndefined();

      expect(handler).toHaveBeenCalledTimes(1);
      expect(kafka.publish).not.toHaveBeenCalled();
    });
  });

  describe('retry', () => {
    it('retries a failed handler and stops as soon as it succeeds', async () => {
      handler
        .mockRejectedValueOnce(new Error('boom'))
        .mockResolvedValueOnce(undefined);

      await run();

      expect(handler).toHaveBeenCalledTimes(2);
      expect(redis.setWithExpiry).toHaveBeenCalledTimes(1);
      expect(kafka.publish).not.toHaveBeenCalled();
    });

    it('waits 500ms, 1s, then 2s between the 4 attempts', async () => {
      handler.mockRejectedValue(new Error('boom'));
      const promise = processor.processWithResilience(
        validMessage,
        handler,
        options,
      );

      await vi.advanceTimersByTimeAsync(0);
      expect(handler).toHaveBeenCalledTimes(1);

      await vi.advanceTimersByTimeAsync(499);
      expect(handler).toHaveBeenCalledTimes(1);
      await vi.advanceTimersByTimeAsync(1);
      expect(handler).toHaveBeenCalledTimes(2);

      await vi.advanceTimersByTimeAsync(999);
      expect(handler).toHaveBeenCalledTimes(2);
      await vi.advanceTimersByTimeAsync(1);
      expect(handler).toHaveBeenCalledTimes(3);

      await vi.advanceTimersByTimeAsync(1999);
      expect(handler).toHaveBeenCalledTimes(3);
      await vi.advanceTimersByTimeAsync(1);
      expect(handler).toHaveBeenCalledTimes(4);

      await promise;
      expect(handler).toHaveBeenCalledTimes(4);
    });
  });

  describe('heartbeat between retries (spec 09 Part 3)', () => {
    it('heartbeats before every retry attempt, after its backoff', async () => {
      const heartbeat = vi.fn().mockResolvedValue(undefined);
      handler.mockRejectedValue(new Error('boom'));
      const promise = processor.processWithResilience(validMessage, handler, {
        ...options,
        heartbeat,
      });

      await vi.advanceTimersByTimeAsync(0);
      expect(heartbeat).not.toHaveBeenCalled();
      await vi.advanceTimersByTimeAsync(500);
      expect(heartbeat).toHaveBeenCalledTimes(1);
      expect(handler).toHaveBeenCalledTimes(2);
      await vi.advanceTimersByTimeAsync(1000);
      expect(heartbeat).toHaveBeenCalledTimes(2);
      await vi.advanceTimersByTimeAsync(2000);
      expect(heartbeat).toHaveBeenCalledTimes(3);

      await promise;
      expect(heartbeat).toHaveBeenCalledTimes(3);
    });

    it('does not heartbeat when the first attempt succeeds (KafkaService heartbeats between messages)', async () => {
      const heartbeat = vi.fn().mockResolvedValue(undefined);
      const promise = processor.processWithResilience(validMessage, handler, {
        ...options,
        heartbeat,
      });
      await vi.runAllTimersAsync();
      await promise;

      expect(heartbeat).not.toHaveBeenCalled();
    });

    it('keeps retrying when a heartbeat fails, and warns', async () => {
      const heartbeat = vi
        .fn()
        .mockRejectedValue(new Error('The group is rebalancing'));
      const warnSpy = vi.spyOn(
        (processor as unknown as { logger: { warn: unknown } }).logger as never,
        'warn',
      );
      handler
        .mockRejectedValueOnce(new Error('boom'))
        .mockResolvedValueOnce(undefined);

      const promise = processor.processWithResilience(validMessage, handler, {
        ...options,
        heartbeat,
      });
      await vi.runAllTimersAsync();
      await expect(promise).resolves.toBeUndefined();

      expect(handler).toHaveBeenCalledTimes(2);
      expect(warnSpy).toHaveBeenCalledWith(
        expect.stringContaining('Heartbeat while retrying post-1 failed'),
      );
    });
  });

  describe('dead-letter queue', () => {
    it('after 3 failed retries, publishes the original payload and error context to the DLQ topic and resolves', async () => {
      handler.mockRejectedValue(new Error('redis down'));

      await expect(run()).resolves.toBeUndefined();

      expect(handler).toHaveBeenCalledTimes(4);
      expect(kafka.publish).toHaveBeenCalledTimes(1);
      expect(kafka.publish).toHaveBeenCalledWith('post.created.dlq', {
        originalPayload: { postId: 'post-1' },
        errorMessage: 'redis down',
        failedAt: expect.any(String),
        retryCount: 3,
        consumerName: 'feed-fanout',
        sourceTopic: 'post.created',
        sourcePartition: 0,
        sourceOffset: '42',
      });
    });

    it('sets no idempotency key for a dead-lettered message', async () => {
      handler.mockRejectedValue(new Error('boom'));

      await run();

      expect(redis.setWithExpiry).not.toHaveBeenCalled();
    });

    it('rejects when the DLQ publish fails, so the offset is not committed', async () => {
      handler.mockRejectedValue(new Error('boom'));
      const publishError = new Error('The producer is disconnected');
      vi.mocked(kafka.publish).mockRejectedValue(publishError);

      await expect(run()).rejects.toBe(publishError);
    });

    it.each([
      ['invalid JSON', messageWith('{not json'), '{not json'],
      ['a null value', messageWith(null), null],
      ['a non-object payload', messageWith('42'), '42'],
      [
        'a payload without the id',
        messageWith(JSON.stringify({ authorId: 'a' })),
        '{"authorId":"a"}',
      ],
    ])(
      'sends a message with %s straight to the DLQ, without retries or calling the handler',
      async (_label, message, raw) => {
        await expect(run(message)).resolves.toBeUndefined();

        expect(handler).not.toHaveBeenCalled();
        expect(redis.get).not.toHaveBeenCalled();
        expect(kafka.publish).toHaveBeenCalledWith(
          'post.created.dlq',
          expect.objectContaining({
            originalPayload: raw,
            retryCount: 0,
            sourceOffset: '42',
          }),
        );
      },
    );
  });
});
