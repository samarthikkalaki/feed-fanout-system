import { InternalServerErrorException, NotFoundException } from '@nestjs/common';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { ElasticsearchService } from '../elasticsearch/elasticsearch.service.js';
import { KafkaService } from '../kafka/kafka.service.js';
import { PostsService } from '../posts/posts.service.js';
import { SearchService } from './search.service.js';

type PostCreatedEvent = {
  postId: string;
  authorId: string;
  createdAt: string;
};

function createKafkaMock() {
  return { subscribe: vi.fn() } as unknown as KafkaService;
}

function createElasticsearchMock() {
  return {
    indexDocument: vi.fn(),
    search: vi.fn(),
    createIndexIfNotExists: vi.fn(),
  } as unknown as ElasticsearchService;
}

function createPostsMock() {
  return { findById: vi.fn() } as unknown as PostsService;
}

const event: PostCreatedEvent = {
  postId: 'post-1',
  authorId: 'author-1',
  createdAt: '2026-09-17T12:00:00.000Z',
};

describe('SearchService', () => {
  let kafka: ReturnType<typeof createKafkaMock>;
  let elasticsearch: ReturnType<typeof createElasticsearchMock>;
  let posts: ReturnType<typeof createPostsMock>;
  let service: SearchService;

  // Runs the message handler exactly as KafkaService.subscribe would hand it over.
  async function deliver(payload: PostCreatedEvent): Promise<void> {
    await service.onModuleInit();
    const handler = vi.mocked(kafka.subscribe).mock.calls[0][2];
    await handler(payload);
  }

  beforeEach(() => {
    kafka = createKafkaMock();
    elasticsearch = createElasticsearchMock();
    posts = createPostsMock();
    service = new SearchService(kafka, elasticsearch, posts);
    vi.mocked(posts.findById).mockResolvedValue({
      id: 'post-1',
      authorId: 'author-1',
      content: 'hello world',
      createdAt: new Date('2026-09-17T12:00:00.000Z'),
    });
  });

  describe('consumer', () => {
    it('subscribes to post.created with its own consumer group, separate from feed-fanout-consumer', async () => {
      await service.onModuleInit();

      expect(kafka.subscribe).toHaveBeenCalledWith('search-indexer-consumer', 'post.created', expect.any(Function));
    });

    it('fetches the post and indexes it under its postId as the document id', async () => {
      await deliver(event);

      expect(posts.findById).toHaveBeenCalledWith('post-1');
      expect(elasticsearch.indexDocument).toHaveBeenCalledWith('posts', 'post-1', {
        postId: 'post-1',
        authorId: 'author-1',
        content: 'hello world',
        createdAt: '2026-09-17T12:00:00.000Z',
      });
    });

    it('re-delivering the same event indexes under the same document id (idempotent overwrite)', async () => {
      await deliver(event);
      await deliver(event);

      const calls = vi.mocked(elasticsearch.indexDocument).mock.calls;
      expect(calls).toHaveLength(2);
      expect(calls[0]).toEqual(calls[1]);
      expect(calls[0][1]).toBe('post-1');
    });

    it('creates the posts index with the spec mapping once, not per message', async () => {
      await deliver(event);
      await deliver(event);

      expect(elasticsearch.createIndexIfNotExists).toHaveBeenCalledTimes(1);
      expect(elasticsearch.createIndexIfNotExists).toHaveBeenCalledWith('posts', {
        properties: {
          postId: { type: 'keyword' },
          authorId: { type: 'keyword' },
          content: { type: 'text' },
          createdAt: { type: 'date' },
        },
      });
    });

    it('retries index creation on the next message if it failed', async () => {
      vi.mocked(elasticsearch.createIndexIfNotExists).mockRejectedValueOnce(new Error('ECONNREFUSED'));

      await deliver(event);
      expect(elasticsearch.indexDocument).not.toHaveBeenCalled();

      await deliver(event);
      expect(elasticsearch.indexDocument).toHaveBeenCalledTimes(1);
    });

    it('swallows and logs an Elasticsearch indexing failure, with the postId', async () => {
      vi.mocked(elasticsearch.indexDocument).mockRejectedValue(new Error('ECONNREFUSED'));
      const errorSpy = vi.spyOn((service as unknown as { logger: { error: unknown } }).logger as never, 'error');

      await expect(deliver(event)).resolves.toBeUndefined();

      expect(errorSpy).toHaveBeenCalledWith('Failed to index post post-1', expect.any(Error));
    });

    it('swallows and logs a failed post lookup without indexing', async () => {
      vi.mocked(posts.findById).mockRejectedValue(new NotFoundException('Post post-1 not found'));
      const errorSpy = vi.spyOn((service as unknown as { logger: { error: unknown } }).logger as never, 'error');

      await expect(deliver(event)).resolves.toBeUndefined();

      expect(elasticsearch.indexDocument).not.toHaveBeenCalled();
      expect(errorSpy).toHaveBeenCalledWith('Failed to index post post-1', expect.any(NotFoundException));
    });
  });

  describe('search', () => {
    function hit(id: string, content: string) {
      return {
        _id: id,
        _index: 'posts',
        _source: {
          postId: id,
          authorId: 'author-1',
          content,
          createdAt: '2026-09-17T12:00:00.000Z',
        },
      };
    }

    it('runs a match query on content with the given limit', async () => {
      vi.mocked(elasticsearch.search).mockResolvedValue({
        hits: { hits: [] },
      } as never);

      await service.search('hello', 20);

      expect(elasticsearch.search).toHaveBeenCalledWith('posts', { match: { content: 'hello' } }, 20);
    });

    it('returns hits in Elasticsearch order, in the spec response shape', async () => {
      vi.mocked(elasticsearch.search).mockResolvedValue({
        hits: { hits: [hit('post-2', 'hello hello'), hit('post-1', 'hello')] },
      } as never);

      const result = await service.search('hello', 20);

      expect(result).toEqual([
        {
          postId: 'post-2',
          authorId: 'author-1',
          content: 'hello hello',
          createdAt: '2026-09-17T12:00:00.000Z',
        },
        {
          postId: 'post-1',
          authorId: 'author-1',
          content: 'hello',
          createdAt: '2026-09-17T12:00:00.000Z',
        },
      ]);
    });

    it('returns an empty array when nothing matches', async () => {
      vi.mocked(elasticsearch.search).mockResolvedValue({
        hits: { hits: [] },
      } as never);

      await expect(service.search('nothing', 20)).resolves.toEqual([]);
    });

    it('logs and surfaces an Elasticsearch failure as a 500', async () => {
      vi.mocked(elasticsearch.search).mockRejectedValue(new Error('ECONNREFUSED'));
      const errorSpy = vi.spyOn((service as unknown as { logger: { error: unknown } }).logger as never, 'error');

      await expect(service.search('hello', 20)).rejects.toBeInstanceOf(InternalServerErrorException);
      expect(errorSpy).toHaveBeenCalled();
    });

    it('surfaces an index-creation failure as a 500 too', async () => {
      vi.mocked(elasticsearch.createIndexIfNotExists).mockRejectedValue(new Error('ECONNREFUSED'));

      await expect(service.search('hello', 20)).rejects.toBeInstanceOf(InternalServerErrorException);
      expect(elasticsearch.search).not.toHaveBeenCalled();
    });
  });
});
