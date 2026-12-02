import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { ConfigService } from '@nestjs/config';

const PRODUCER_EVENTS = {
  CONNECT: 'producer.connect',
  DISCONNECT: 'producer.disconnect',
};

type MockProducer = {
  events: typeof PRODUCER_EVENTS;
  connect: ReturnType<typeof vi.fn>;
  disconnect: ReturnType<typeof vi.fn>;
  send: ReturnType<typeof vi.fn>;
  on: ReturnType<typeof vi.fn>;
  emit: (eventName: string) => void;
};

const CONSUMER_EVENTS = {
  CRASH: 'consumer.crash',
  GROUP_JOIN: 'consumer.group_join',
};

type MockConsumer = {
  events: typeof CONSUMER_EVENTS;
  on: ReturnType<typeof vi.fn>;
  emit: (eventName: string) => void;
  connect: ReturnType<typeof vi.fn>;
  subscribe: ReturnType<typeof vi.fn>;
  run: ReturnType<typeof vi.fn>;
  disconnect: ReturnType<typeof vi.fn>;
};

function createMockProducer(): MockProducer {
  const listeners = new Map<string, Array<() => void>>();
  return {
    events: PRODUCER_EVENTS,
    connect: vi.fn().mockResolvedValue(undefined),
    disconnect: vi.fn().mockResolvedValue(undefined),
    send: vi.fn().mockResolvedValue(undefined),
    on: vi.fn((eventName: string, listener: () => void) => {
      const existing = listeners.get(eventName) ?? [];
      existing.push(listener);
      listeners.set(eventName, existing);
    }),
    emit: (eventName: string) => {
      (listeners.get(eventName) ?? []).forEach((listener) => listener());
    },
  };
}

function createMockConsumer(): MockConsumer {
  const listeners = new Map<string, Array<() => void>>();
  return {
    events: CONSUMER_EVENTS,
    on: vi.fn((eventName: string, listener: () => void) => {
      const existing = listeners.get(eventName) ?? [];
      existing.push(listener);
      listeners.set(eventName, existing);
    }),
    emit: (eventName: string) => {
      (listeners.get(eventName) ?? []).forEach((listener) => listener());
    },
    connect: vi.fn().mockResolvedValue(undefined),
    subscribe: vi.fn().mockResolvedValue(undefined),
    run: vi.fn().mockResolvedValue(undefined),
    disconnect: vi.fn().mockResolvedValue(undefined),
  };
}

function createMockAdmin() {
  return {
    connect: vi.fn().mockResolvedValue(undefined),
    disconnect: vi.fn().mockResolvedValue(undefined),
    fetchTopicOffsets: vi.fn().mockResolvedValue([]),
    fetchOffsets: vi.fn().mockResolvedValue([]),
  };
}

let mockProducer: MockProducer;
let mockConsumer: MockConsumer;
let mockAdmin: ReturnType<typeof createMockAdmin>;

type MockKafkaInstance = {
  config: { retry?: { retries: number } };
  producer: ReturnType<typeof vi.fn>;
  consumer: ReturnType<typeof vi.fn>;
  admin: ReturnType<typeof vi.fn>;
};
// Every `new Kafka(...)` the service makes, in order, so tests can tell the
// producer's client from the consumer's client.
let kafkaInstances: MockKafkaInstance[] = [];

// Matches kafkajs's real `logLevel` enum values (types/index.d.ts) — kept in
// sync manually since 'kafkajs' is mocked wholesale below, so KafkaService's
// own `import { logLevel } from 'kafkajs'` resolves to this, not the real one.
const KAFKA_LOG_LEVEL = { NOTHING: 0, ERROR: 1, WARN: 2, INFO: 4, DEBUG: 5 };

vi.mock('kafkajs', () => ({
  // A plain function, not an arrow function: `new Kafka(...)` in the
  // service under test requires something callable with `new`.
  Kafka: vi.fn().mockImplementation(function (
    this: unknown,
    config: MockKafkaInstance['config'],
  ) {
    const instance: MockKafkaInstance = {
      config,
      producer: vi.fn(() => mockProducer),
      consumer: vi.fn(() => mockConsumer),
      admin: vi.fn(() => mockAdmin),
    };
    kafkaInstances.push(instance);
    return instance;
  }),
  logLevel: KAFKA_LOG_LEVEL,
}));

// Imported after the mock so KafkaService's `new Kafka(...)` resolves to the mock above.
const { KafkaService, kafkaLogCreator } = await import('./kafka.service.js');

function createConfigMock(
  overrides: Record<string, string> = {},
): ConfigService {
  const values: Record<string, string> = {
    KAFKA_BROKER: 'localhost:9092',
    CONSUMER_LAG_WARNING_THRESHOLD: '100',
    ...overrides,
  };
  return {
    getOrThrow: vi.fn((key: string) => {
      if (!(key in values)) throw new Error(`missing ${key}`);
      return values[key];
    }),
  } as unknown as ConfigService;
}

// What kafkajs passes to eachBatch, with spies for the helpers.
function batchPayload(
  messages: Array<{ offset: string; value: Buffer | null }>,
  {
    running = () => true,
    stale = () => false,
  }: { running?: () => boolean; stale?: () => boolean } = {},
) {
  return {
    batch: { topic: 'topic-1', partition: 0, messages },
    resolveOffset: vi.fn(),
    heartbeat: vi.fn().mockResolvedValue(undefined),
    isRunning: vi.fn(running),
    isStale: vi.fn(stale),
  };
}

describe('KafkaService', () => {
  beforeEach(() => {
    vi.useFakeTimers();
    mockProducer = createMockProducer();
    mockConsumer = createMockConsumer();
    mockAdmin = createMockAdmin();
    kafkaInstances = [];
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  describe('producer connection (onModuleInit)', () => {
    it('does not block or throw when Kafka is unreachable at startup', () => {
      mockProducer.connect.mockRejectedValue(new Error('ECONNREFUSED'));

      const service = new KafkaService(createConfigMock());

      expect(() => service.onModuleInit()).not.toThrow();
    });

    it('keeps retrying in the background until the producer connects, with no app restart', async () => {
      mockProducer.connect
        .mockRejectedValueOnce(new Error('ECONNREFUSED'))
        .mockRejectedValueOnce(new Error('ECONNREFUSED'))
        .mockResolvedValueOnce(undefined);

      const service = new KafkaService(createConfigMock());
      service.onModuleInit();

      expect(mockProducer.connect).toHaveBeenCalledTimes(1);

      await vi.advanceTimersByTimeAsync(5000);
      expect(mockProducer.connect).toHaveBeenCalledTimes(2);

      await vi.advanceTimersByTimeAsync(5000);
      expect(mockProducer.connect).toHaveBeenCalledTimes(3);

      // Retry loop stops once connected — no further attempts scheduled.
      await vi.advanceTimersByTimeAsync(20000);
      expect(mockProducer.connect).toHaveBeenCalledTimes(3);
    });

    it('logs success via the producer CONNECT event, including on a later reconnect', () => {
      const service = new KafkaService(createConfigMock());
      const logSpy = vi.spyOn(
        (service as unknown as { logger: { log: unknown } }).logger as never,
        'log',
      );

      mockProducer.emit(PRODUCER_EVENTS.CONNECT);
      mockProducer.emit(PRODUCER_EVENTS.CONNECT);

      expect(logSpy).toHaveBeenCalledTimes(2);
      expect(logSpy).toHaveBeenCalledWith('Connected to Kafka');
    });

    it('stops retrying once onModuleDestroy has been called', async () => {
      mockProducer.connect.mockRejectedValue(new Error('ECONNREFUSED'));

      const service = new KafkaService(createConfigMock());
      service.onModuleInit();
      await vi.advanceTimersByTimeAsync(5000);
      const callsBeforeShutdown = mockProducer.connect.mock.calls.length;

      await service.onModuleDestroy();
      await vi.advanceTimersByTimeAsync(20000);

      expect(mockProducer.connect).toHaveBeenCalledTimes(callsBeforeShutdown);
    });
  });

  describe('subscribe', () => {
    it('resolves immediately without waiting for the consumer to actually connect', async () => {
      let resolveConnect!: () => void;
      mockConsumer.connect.mockReturnValue(
        new Promise<void>((resolve) => (resolveConnect = resolve)),
      );

      const service = new KafkaService(createConfigMock());
      await expect(
        service.subscribe('group-1', 'topic-1', vi.fn()),
      ).resolves.toBeUndefined();

      resolveConnect();
    });

    it('connects, subscribes, and runs the consumer for the given topic', async () => {
      const service = new KafkaService(createConfigMock());
      const onMessage = vi.fn();

      await service.subscribe('group-1', 'topic-1', onMessage);
      await vi.advanceTimersByTimeAsync(0);

      expect(mockConsumer.connect).toHaveBeenCalledTimes(1);
      expect(mockConsumer.subscribe).toHaveBeenCalledWith({
        topic: 'topic-1',
        fromBeginning: false,
      });
      expect(mockConsumer.run).toHaveBeenCalledTimes(1);
    });

    async function subscribeAndGetRunConfig(
      onMessage: (...args: never[]) => Promise<void>,
    ) {
      const service = new KafkaService(createConfigMock());
      await service.subscribe('group-1', 'topic-1', onMessage as never);
      await vi.advanceTimersByTimeAsync(0);
      return mockConsumer.run.mock.calls[0][0];
    }

    it('runs with eachBatch and manual offset resolution (no eachMessage, no auto-resolve)', async () => {
      const runConfig = await subscribeAndGetRunConfig(vi.fn());

      expect(runConfig.eachBatchAutoResolve).toBe(false);
      expect(runConfig.eachBatch).toEqual(expect.any(Function));
      expect(runConfig.eachMessage).toBeUndefined();
    });

    it('hands over a batch one message at a time, in order, each finishing before the next starts', async () => {
      const events: string[] = [];
      const onMessage = vi.fn(async (message: { offset: string }) => {
        events.push(`start ${message.offset}`);
        await Promise.resolve();
        events.push(`end ${message.offset}`);
      });
      const { eachBatch } = await subscribeAndGetRunConfig(onMessage);
      const payload = batchPayload([
        { offset: '5', value: Buffer.from('a') },
        { offset: '6', value: Buffer.from('b') },
        { offset: '7', value: Buffer.from('c') },
      ]);

      await eachBatch(payload);

      expect(events).toEqual([
        'start 5',
        'end 5',
        'start 6',
        'end 6',
        'start 7',
        'end 7',
      ]);
    });

    it('forwards each message raw (unparsed) with topic, partition and offset, plus the batch heartbeat', async () => {
      const onMessage = vi.fn();
      const { eachBatch } = await subscribeAndGetRunConfig(onMessage);
      const payload = batchPayload([
        { offset: '5', value: Buffer.from('{not json') },
        { offset: '6', value: null },
      ]);

      await eachBatch(payload);

      // Not parsed here: a malformed value must reach the handler (and from
      // there a DLQ), not throw inside kafkajs and crash the consumer.
      expect(onMessage).toHaveBeenNthCalledWith(
        1,
        { topic: 'topic-1', partition: 0, offset: '5', value: '{not json' },
        { heartbeat: payload.heartbeat },
      );
      expect(onMessage).toHaveBeenNthCalledWith(
        2,
        { topic: 'topic-1', partition: 0, offset: '6', value: null },
        { heartbeat: payload.heartbeat },
      );
    });

    it('resolves each offset right after its message is handled, and heartbeats between messages', async () => {
      const order: string[] = [];
      const onMessage = vi.fn(
        async (message: { offset: string }) =>
          void order.push(`handle ${message.offset}`),
      );
      const { eachBatch } = await subscribeAndGetRunConfig(onMessage);
      const payload = batchPayload([
        { offset: '5', value: Buffer.from('a') },
        { offset: '6', value: Buffer.from('b') },
      ]);
      payload.resolveOffset.mockImplementation(
        (offset: string) => void order.push(`resolve ${offset}`),
      );
      payload.heartbeat.mockImplementation(
        async () => void order.push('heartbeat'),
      );

      await eachBatch(payload);

      expect(order).toEqual([
        'handle 5',
        'resolve 5',
        'heartbeat',
        'handle 6',
        'resolve 6',
        'heartbeat',
      ]);
    });

    it('stops before the next message once the consumer is no longer running', async () => {
      const onMessage = vi.fn();
      const { eachBatch } = await subscribeAndGetRunConfig(onMessage);
      let running = true;
      onMessage.mockImplementation(async () => {
        running = false;
      });
      const payload = batchPayload(
        [
          { offset: '5', value: Buffer.from('a') },
          { offset: '6', value: Buffer.from('b') },
        ],
        { running: () => running },
      );

      await eachBatch(payload);

      expect(onMessage).toHaveBeenCalledTimes(1);
      expect(payload.resolveOffset).toHaveBeenCalledTimes(1);
      expect(payload.resolveOffset).toHaveBeenCalledWith('5');
    });

    it('stops before the next message once the batch is stale (rebalance)', async () => {
      const onMessage = vi.fn();
      const { eachBatch } = await subscribeAndGetRunConfig(onMessage);
      let stale = false;
      onMessage.mockImplementation(async () => {
        stale = true;
      });
      const payload = batchPayload(
        [
          { offset: '5', value: Buffer.from('a') },
          { offset: '6', value: Buffer.from('b') },
        ],
        { stale: () => stale },
      );

      await eachBatch(payload);

      expect(onMessage).toHaveBeenCalledTimes(1);
      expect(payload.resolveOffset).toHaveBeenCalledWith('5');
      expect(payload.resolveOffset).not.toHaveBeenCalledWith('6');
    });

    it('on a handler error: earlier offsets stay resolved, the failing one is not, and the error reaches kafkajs', async () => {
      const error = new Error('DLQ publish failed');
      const onMessage = vi
        .fn()
        .mockResolvedValueOnce(undefined)
        .mockRejectedValueOnce(error);
      const { eachBatch } = await subscribeAndGetRunConfig(onMessage);
      const payload = batchPayload([
        { offset: '5', value: Buffer.from('a') },
        { offset: '6', value: Buffer.from('b') },
        { offset: '7', value: Buffer.from('c') },
      ]);

      await expect(eachBatch(payload)).rejects.toBe(error);

      expect(payload.resolveOffset).toHaveBeenCalledTimes(1);
      expect(payload.resolveOffset).toHaveBeenCalledWith('5');
      expect(onMessage).toHaveBeenCalledTimes(2);
    });

    it('keeps retrying until the consumer starts running, with no app restart', async () => {
      mockConsumer.connect
        .mockRejectedValueOnce(new Error('ECONNREFUSED'))
        .mockResolvedValueOnce(undefined);

      const service = new KafkaService(createConfigMock());
      await service.subscribe('group-1', 'topic-1', vi.fn());
      await vi.advanceTimersByTimeAsync(0);

      expect(mockConsumer.connect).toHaveBeenCalledTimes(1);
      expect(mockConsumer.run).not.toHaveBeenCalled();

      await vi.advanceTimersByTimeAsync(5000);

      expect(mockConsumer.connect).toHaveBeenCalledTimes(2);
      expect(mockConsumer.run).toHaveBeenCalledTimes(1);
    });
  });

  describe('separate producer and consumer clients', () => {
    it("builds the producer from a client with retries: 0 and the consumer from a client with kafkajs's default retry", async () => {
      const service = new KafkaService(createConfigMock());
      await service.subscribe('group-1', 'topic-1', vi.fn());

      expect(kafkaInstances).toHaveLength(2);
      const producerClient = kafkaInstances.find(
        (instance) => instance.producer.mock.calls.length > 0,
      )!;
      const consumerClient = kafkaInstances.find(
        (instance) => instance.consumer.mock.calls.length > 0,
      )!;

      expect(producerClient).not.toBe(consumerClient);
      expect(producerClient.config.retry).toEqual({ retries: 0 });
      // No `retry` key at all => kafkajs's own default (growing backoff), not zeroed out.
      expect(consumerClient.config.retry).toBeUndefined();
      expect(producerClient.consumer).not.toHaveBeenCalled();
      expect(consumerClient.producer).not.toHaveBeenCalled();
    });

    it('builds the lag-check admin client from the consumer-side client, not the retries: 0 producer client', () => {
      new KafkaService(createConfigMock());

      const producerClient = kafkaInstances.find(
        (instance) => instance.producer.mock.calls.length > 0,
      )!;
      const adminClient = kafkaInstances.find(
        (instance) => instance.admin.mock.calls.length > 0,
      )!;
      expect(adminClient).not.toBe(producerClient);
      expect(adminClient.config.retry).toBeUndefined();
    });

    it('keeps the producer at retries: 1 so the idempotent producer accepts the client-level 0', () => {
      new KafkaService(createConfigMock());

      const producerClient = kafkaInstances.find(
        (instance) => instance.producer.mock.calls.length > 0,
      )!;
      expect(producerClient.producer).toHaveBeenCalledWith({
        idempotent: true,
        retry: { retries: 1 },
      });
    });
  });

  describe('consumer lag monitoring', () => {
    it('refuses to construct with an invalid CONSUMER_LAG_WARNING_THRESHOLD', () => {
      expect(
        () =>
          new KafkaService(
            createConfigMock({ CONSUMER_LAG_WARNING_THRESHOLD: '0' }),
          ),
      ).toThrow('CONSUMER_LAG_WARNING_THRESHOLD must be a positive integer');
    });

    it('checks lag for every subscribed group, without blocking startup on Kafka', async () => {
      mockAdmin.connect.mockRejectedValue(new Error('ECONNREFUSED'));
      const service = new KafkaService(createConfigMock());

      expect(() => service.onModuleInit()).not.toThrow();
      await service.subscribe('feed-fanout-consumer', 'post.created', vi.fn());
      await service.subscribe(
        'search-indexer-consumer',
        'post.created',
        vi.fn(),
      );

      // Kafka down: the first check fails quietly, the next one tries again.
      await vi.advanceTimersByTimeAsync(10_000);
      expect(mockAdmin.connect).toHaveBeenCalledTimes(1);

      mockAdmin.connect.mockResolvedValue(undefined);
      await vi.advanceTimersByTimeAsync(30_000);
      expect(mockAdmin.fetchOffsets).toHaveBeenCalledWith({
        groupId: 'feed-fanout-consumer',
        topics: ['post.created'],
      });
      expect(mockAdmin.fetchOffsets).toHaveBeenCalledWith({
        groupId: 'search-indexer-consumer',
        topics: ['post.created'],
      });

      await service.onModuleDestroy();
    });

    it('stops the lag checks on module destroy', async () => {
      const service = new KafkaService(createConfigMock());
      service.onModuleInit();
      await service.subscribe('g', 't', vi.fn());

      await service.onModuleDestroy();
      await vi.advanceTimersByTimeAsync(120_000);

      expect(mockAdmin.fetchOffsets).not.toHaveBeenCalled();
    });
  });

  describe('consumer crash recovery logging', () => {
    async function subscribeAndSpy() {
      const service = new KafkaService(createConfigMock());
      const logger = (
        service as unknown as { logger: { log: (message: string) => void } }
      ).logger;
      const logSpy = vi.spyOn(logger, 'log');
      await service.subscribe('group-1', 'topic-1', vi.fn());
      await vi.advanceTimersByTimeAsync(0);
      logSpy.mockClear(); // drop the first-start "subscribed" line; only recovery lines matter here
      return logSpy;
    }

    it('logs when the consumer rejoins its group after a crash', async () => {
      const logSpy = await subscribeAndSpy();

      mockConsumer.emit(CONSUMER_EVENTS.CRASH);
      mockConsumer.emit(CONSUMER_EVENTS.GROUP_JOIN);

      expect(logSpy).toHaveBeenCalledTimes(1);
      expect(logSpy).toHaveBeenCalledWith(
        expect.stringContaining('recovered after a crash'),
      );
    });

    it('does not log a recovery for a group join that no crash preceded (first start or a plain rebalance)', async () => {
      const logSpy = await subscribeAndSpy();

      mockConsumer.emit(CONSUMER_EVENTS.GROUP_JOIN);
      mockConsumer.emit(CONSUMER_EVENTS.GROUP_JOIN);

      expect(logSpy).not.toHaveBeenCalled();
    });

    it('logs one recovery per crash, not one per later rebalance', async () => {
      const logSpy = await subscribeAndSpy();

      mockConsumer.emit(CONSUMER_EVENTS.CRASH);
      mockConsumer.emit(CONSUMER_EVENTS.CRASH); // crashed again while still restarting
      mockConsumer.emit(CONSUMER_EVENTS.GROUP_JOIN);
      mockConsumer.emit(CONSUMER_EVENTS.GROUP_JOIN); // ordinary rebalance afterwards

      expect(logSpy).toHaveBeenCalledTimes(1);
    });
  });

  describe('kafkaLogCreator', () => {
    const log = kafkaLogCreator();

    it("suppresses kafkajs's own per-attempt Connection and BrokerPool logs", () => {
      const errorSpy = vi
        .spyOn(console, 'error')
        .mockImplementation(() => undefined);

      log({
        namespace: 'Connection',
        level: KAFKA_LOG_LEVEL.ERROR,
        label: 'ERROR',
        log: {
          timestamp: '2026-09-18T00:00:00.000Z',
          logger: 'kafkajs',
          message: 'Connection error: ',
        },
      });
      log({
        namespace: 'BrokerPool',
        level: KAFKA_LOG_LEVEL.ERROR,
        label: 'ERROR',
        log: {
          timestamp: '2026-09-18T00:00:00.000Z',
          logger: 'kafkajs',
          message:
            'Failed to connect to seed broker, trying another broker from the list: Connection error: ',
          retryCount: 0,
          retryTime: 316,
        },
      });

      expect(errorSpy).not.toHaveBeenCalled();
    });

    it("passes through other namespaces unchanged, in kafkajs's default console format", () => {
      const errorSpy = vi
        .spyOn(console, 'error')
        .mockImplementation(() => undefined);

      log({
        namespace: 'Consumer',
        level: KAFKA_LOG_LEVEL.ERROR,
        label: 'ERROR',
        log: {
          timestamp: '2026-09-18T00:00:00.000Z',
          logger: 'kafkajs',
          message: 'Crash: KafkaJSNumberOfRetriesExceeded: Connection error: ',
          groupId: 'feed-fanout-consumer',
          retryCount: 5,
        },
      });

      expect(errorSpy).toHaveBeenCalledTimes(1);
      const payload = JSON.parse(errorSpy.mock.calls[0][0] as string);
      expect(payload).toMatchObject({
        level: 'ERROR',
        message:
          '[Consumer] Crash: KafkaJSNumberOfRetriesExceeded: Connection error: ',
        groupId: 'feed-fanout-consumer',
        retryCount: 5,
      });
    });

    it('dispatches non-error levels to the matching console method', () => {
      const infoSpy = vi
        .spyOn(console, 'info')
        .mockImplementation(() => undefined);

      log({
        namespace: 'ConsumerGroup',
        level: KAFKA_LOG_LEVEL.INFO,
        label: 'INFO',
        log: {
          timestamp: '2026-09-18T00:00:00.000Z',
          logger: 'kafkajs',
          message: 'Consumer has joined the group',
        },
      });

      expect(infoSpy).toHaveBeenCalledTimes(1);
    });
  });
});
