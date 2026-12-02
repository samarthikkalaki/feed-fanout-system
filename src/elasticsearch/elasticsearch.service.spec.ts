import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { ConfigService } from '@nestjs/config';

type MockClient = {
  ping: ReturnType<typeof vi.fn>;
  close: ReturnType<typeof vi.fn>;
  index: ReturnType<typeof vi.fn>;
  search: ReturnType<typeof vi.fn>;
  indices: {
    exists: ReturnType<typeof vi.fn>;
    create: ReturnType<typeof vi.fn>;
  };
};

function createMockClient(): MockClient {
  return {
    ping: vi.fn().mockResolvedValue(undefined),
    close: vi.fn().mockResolvedValue(undefined),
    index: vi.fn().mockResolvedValue(undefined),
    search: vi.fn().mockResolvedValue({ hits: { hits: [] } }),
    indices: {
      exists: vi.fn().mockResolvedValue(false),
      create: vi.fn().mockResolvedValue(undefined),
    },
  };
}

let mockClient: MockClient;

// Stand-in for the real errors.ResponseError, which the service checks with instanceof.
class MockResponseError extends Error {
  constructor(public body: unknown) {
    super('response error');
  }
}

vi.mock('@elastic/elasticsearch', () => ({
  errors: { ResponseError: MockResponseError },
  // A plain function, not an arrow function: `new Client(...)` in the
  // service under test requires something callable with `new`.
  Client: vi.fn().mockImplementation(function (this: unknown) {
    return mockClient;
  }),
}));

// Imported after the mock so ElasticsearchService's `new Client(...)` resolves to the mock above.
const { ElasticsearchService } = await import('./elasticsearch.service.js');
const { Client } = await import('@elastic/elasticsearch');

function createConfigMock(): ConfigService {
  return {
    getOrThrow: vi.fn().mockReturnValue('http://localhost:9200'),
  } as unknown as ConfigService;
}

describe('ElasticsearchService', () => {
  beforeEach(() => {
    vi.useFakeTimers();
    mockClient = createMockClient();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('does not block or throw when Elasticsearch is unreachable at startup', () => {
    mockClient.ping.mockRejectedValue(new Error('ECONNREFUSED'));

    const service = new ElasticsearchService(createConfigMock());

    expect(() => service.onModuleInit()).not.toThrow();
  });

  it('keeps retrying in the background until ping succeeds, with no app restart', async () => {
    mockClient.ping
      .mockRejectedValueOnce(new Error('ECONNREFUSED'))
      .mockRejectedValueOnce(new Error('ECONNREFUSED'))
      .mockResolvedValueOnce(undefined);

    const service = new ElasticsearchService(createConfigMock());
    service.onModuleInit();

    expect(mockClient.ping).toHaveBeenCalledTimes(1);

    await vi.advanceTimersByTimeAsync(5000);
    expect(mockClient.ping).toHaveBeenCalledTimes(2);

    await vi.advanceTimersByTimeAsync(5000);
    expect(mockClient.ping).toHaveBeenCalledTimes(3);

    // Retry loop stops once connected — no further attempts scheduled.
    await vi.advanceTimersByTimeAsync(20000);
    expect(mockClient.ping).toHaveBeenCalledTimes(3);
  });

  it('logs success once ping resolves', async () => {
    const service = new ElasticsearchService(createConfigMock());
    const logSpy = vi.spyOn(
      (service as unknown as { logger: { log: unknown } }).logger as never,
      'log',
    );

    service.onModuleInit();
    await vi.advanceTimersByTimeAsync(0);

    expect(logSpy).toHaveBeenCalledWith('Connected to Elasticsearch');
  });

  it('logs connection errors without throwing', async () => {
    mockClient.ping.mockRejectedValue(new Error('ECONNREFUSED'));
    const service = new ElasticsearchService(createConfigMock());
    const errorSpy = vi.spyOn(
      (service as unknown as { logger: { error: unknown } }).logger as never,
      'error',
    );

    service.onModuleInit();
    await vi.advanceTimersByTimeAsync(0);

    expect(errorSpy).toHaveBeenCalledWith(
      'Failed to connect to Elasticsearch; retrying shortly',
      expect.any(Error),
    );
  });

  it('stops retrying once onModuleDestroy has been called', async () => {
    mockClient.ping.mockRejectedValue(new Error('ECONNREFUSED'));

    const service = new ElasticsearchService(createConfigMock());
    service.onModuleInit();
    await vi.advanceTimersByTimeAsync(5000);
    const callsBeforeShutdown = mockClient.ping.mock.calls.length;

    await service.onModuleDestroy();
    await vi.advanceTimersByTimeAsync(20000);

    expect(mockClient.ping).toHaveBeenCalledTimes(callsBeforeShutdown);
    expect(mockClient.close).toHaveBeenCalled();
  });

  it('constructs the client with fail-fast request options', () => {
    new ElasticsearchService(createConfigMock());

    // The mocked client can't exercise real timeout/retry behavior, so pin the
    // options themselves: defaults (30s timeout, 3 retries) made a call against
    // an unreachable Elasticsearch take seconds to minutes to fail.
    expect(Client).toHaveBeenLastCalledWith(
      expect.objectContaining({
        node: 'http://localhost:9200',
        requestTimeout: 5000,
        maxRetries: 0,
      }),
    );
  });

  it('delegates indexDocument and search to the underlying client', async () => {
    const service = new ElasticsearchService(createConfigMock());

    await service.indexDocument('posts', 'post-1', { postId: 'post-1' });
    expect(mockClient.index).toHaveBeenCalledWith({
      index: 'posts',
      id: 'post-1',
      document: { postId: 'post-1' },
    });

    await service.search('posts', { match: { content: 'hello' } }, 20);
    expect(mockClient.search).toHaveBeenCalledWith({
      index: 'posts',
      query: { match: { content: 'hello' } },
      size: 20,
    });
  });

  describe('createIndexIfNotExists', () => {
    const mappings = { properties: { postId: { type: 'keyword' as const } } };

    it('creates the index with the given mappings when it does not exist', async () => {
      const service = new ElasticsearchService(createConfigMock());

      await service.createIndexIfNotExists('posts', mappings);

      expect(mockClient.indices.create).toHaveBeenCalledWith({
        index: 'posts',
        mappings,
      });
    });

    it('does nothing when the index already exists', async () => {
      mockClient.indices.exists.mockResolvedValue(true);
      const service = new ElasticsearchService(createConfigMock());

      await service.createIndexIfNotExists('posts', mappings);

      expect(mockClient.indices.create).not.toHaveBeenCalled();
    });

    it('treats losing a creation race as success', async () => {
      mockClient.indices.create.mockRejectedValue(
        new MockResponseError({
          error: { type: 'resource_already_exists_exception' },
        }),
      );
      const service = new ElasticsearchService(createConfigMock());

      await expect(
        service.createIndexIfNotExists('posts', mappings),
      ).resolves.toBeUndefined();
    });

    it('rethrows any other creation failure', async () => {
      mockClient.indices.create.mockRejectedValue(new Error('ECONNREFUSED'));
      const service = new ElasticsearchService(createConfigMock());

      await expect(
        service.createIndexIfNotExists('posts', mappings),
      ).rejects.toThrow('ECONNREFUSED');
    });
  });
});
