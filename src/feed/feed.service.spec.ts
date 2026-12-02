import { NotFoundException } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { FollowsService } from '../follows/follows.service.js';
import { type Post, type User } from '../generated/prisma/client.js';
import { PostsService } from '../posts/posts.service.js';
import { RedisService } from '../redis/redis.service.js';
import { UsersService } from '../users/users.service.js';
import { FeedService } from './feed.service.js';

function createUsersMock() {
  return {
    findById: vi.fn(),
    findIdsWithMinFollowers: vi.fn(),
  } as unknown as UsersService;
}

function createFollowsMock() {
  return {
    getFollowingIds: vi.fn(),
  } as unknown as FollowsService;
}

const CELEBRITY_THRESHOLD = 100;

function createConfigMock() {
  return {
    getOrThrow: vi.fn().mockReturnValue(String(CELEBRITY_THRESHOLD)),
  } as unknown as ConfigService;
}

function createRedisMock() {
  return {
    zRevRange: vi.fn(),
    zRevRangeWithScores: vi.fn(),
  } as unknown as RedisService;
}

function createPostsMock() {
  return {
    findManyByIds: vi.fn(),
  } as unknown as PostsService;
}

function makeUser(overrides: Partial<User> = {}): User {
  return {
    id: 'user-1',
    username: 'alice',
    followerCount: 0,
    createdAt: new Date(),
    ...overrides,
  };
}

function makePost(overrides: Partial<Post> = {}): Post {
  return {
    id: 'post-1',
    authorId: 'author-1',
    content: 'hello',
    createdAt: new Date('2026-01-01T00:00:00.000Z'),
    ...overrides,
  };
}

describe('FeedService', () => {
  let users: ReturnType<typeof createUsersMock>;
  let follows: ReturnType<typeof createFollowsMock>;
  let redis: ReturnType<typeof createRedisMock>;
  let posts: ReturnType<typeof createPostsMock>;
  let service: FeedService;

  beforeEach(() => {
    users = createUsersMock();
    follows = createFollowsMock();
    redis = createRedisMock();
    posts = createPostsMock();
    // No celebrity followees by default, so the pre-spec-09 tests below
    // exercise the plain feed:{userId} read path unchanged.
    vi.mocked(follows.getFollowingIds).mockResolvedValue([]);
    vi.mocked(users.findIdsWithMinFollowers).mockResolvedValue([]);
    service = new FeedService(users, follows, redis, posts, createConfigMock());
  });

  it('throws NotFoundException when userId does not exist', async () => {
    vi.mocked(users.findById).mockRejectedValue(
      new NotFoundException('User missing not found'),
    );

    await expect(service.getFeed('missing', 20, 0)).rejects.toBeInstanceOf(
      NotFoundException,
    );
    expect(redis.zRevRange).not.toHaveBeenCalled();
  });

  it('returns an empty array when the sorted set has no post IDs', async () => {
    vi.mocked(users.findById).mockResolvedValue(makeUser());
    vi.mocked(redis.zRevRange).mockResolvedValue([]);

    await expect(service.getFeed('user-1', 20, 0)).resolves.toEqual([]);
    expect(posts.findManyByIds).not.toHaveBeenCalled();
  });

  it('reads the sorted set with the requested offset/limit window', async () => {
    vi.mocked(users.findById).mockResolvedValue(makeUser());
    vi.mocked(redis.zRevRange).mockResolvedValue([]);

    await service.getFeed('user-1', 10, 20);

    expect(redis.zRevRange).toHaveBeenCalledWith('feed:user-1', 20, 29);
  });

  it('re-orders hydrated posts to match the newest-first order returned by Redis, even when Postgres returns them out of order', async () => {
    vi.mocked(users.findById).mockResolvedValue(makeUser());
    vi.mocked(redis.zRevRange).mockResolvedValue(['post-2', 'post-1']);
    // Deliberately returned in the opposite order to prove FeedService
    // re-orders rather than trusting Postgres's return order.
    vi.mocked(posts.findManyByIds).mockResolvedValue([
      makePost({
        id: 'post-1',
        createdAt: new Date('2026-01-01T00:00:00.000Z'),
      }),
      makePost({
        id: 'post-2',
        createdAt: new Date('2026-01-02T00:00:00.000Z'),
      }),
    ]);

    await expect(service.getFeed('user-1', 20, 0)).resolves.toEqual([
      {
        postId: 'post-2',
        authorId: 'author-1',
        content: 'hello',
        createdAt: '2026-01-02T00:00:00.000Z',
      },
      {
        postId: 'post-1',
        authorId: 'author-1',
        content: 'hello',
        createdAt: '2026-01-01T00:00:00.000Z',
      },
    ]);
  });

  it('drops a post ID with no matching Postgres record instead of throwing', async () => {
    vi.mocked(users.findById).mockResolvedValue(makeUser());
    vi.mocked(redis.zRevRange).mockResolvedValue(['post-1', 'post-deleted']);
    vi.mocked(posts.findManyByIds).mockResolvedValue([
      makePost({ id: 'post-1' }),
    ]);

    await expect(service.getFeed('user-1', 20, 0)).resolves.toEqual([
      {
        postId: 'post-1',
        authorId: 'author-1',
        content: 'hello',
        createdAt: '2026-01-01T00:00:00.000Z',
      },
    ]);
  });

  it('surfaces a Redis read failure as a 500, not an empty-array fallback', async () => {
    vi.mocked(users.findById).mockResolvedValue(makeUser());
    vi.mocked(redis.zRevRange).mockRejectedValue(new Error('connection reset'));

    await expect(service.getFeed('user-1', 20, 0)).rejects.toThrow(
      'Failed to read feed',
    );
    expect(posts.findManyByIds).not.toHaveBeenCalled();
  });

  describe('celebrity read-time merge (spec 09)', () => {
    // Hydration just echoes back a post per requested id, so assertions can
    // focus on which ids were picked and in what order.
    function hydrateAll() {
      vi.mocked(posts.findManyByIds).mockImplementation(async (ids: string[]) =>
        ids.map((id) => makePost({ id })),
      );
    }

    function scoresByKey(map: Record<string, Array<[string, number]>>) {
      vi.mocked(redis.zRevRangeWithScores).mockImplementation(
        async (key: string) =>
          (map[key] ?? []).map(([member, score]) => ({ member, score })),
      );
    }

    beforeEach(() => {
      vi.mocked(users.findById).mockResolvedValue(makeUser());
      hydrateAll();
    });

    it('filters followees to celebrities using the configured threshold', async () => {
      vi.mocked(follows.getFollowingIds).mockResolvedValue([
        'normal-1',
        'celeb-1',
      ]);
      vi.mocked(redis.zRevRange).mockResolvedValue([]);

      await service.getFeed('user-1', 20, 0);

      expect(follows.getFollowingIds).toHaveBeenCalledWith('user-1');
      expect(users.findIdsWithMinFollowers).toHaveBeenCalledWith(
        ['normal-1', 'celeb-1'],
        CELEBRITY_THRESHOLD,
      );
    });

    it('merges celebrity posts with fanned-out posts, newest first', async () => {
      vi.mocked(follows.getFollowingIds).mockResolvedValue([
        'celeb-1',
        'celeb-2',
      ]);
      vi.mocked(users.findIdsWithMinFollowers).mockResolvedValue([
        'celeb-1',
        'celeb-2',
      ]);
      scoresByKey({
        'feed:user-1': [
          ['normal-c', 50],
          ['normal-a', 10],
        ],
        'celebrity_posts:celeb-1': [
          ['celeb1-b', 40],
          ['celeb1-a', 5],
        ],
        'celebrity_posts:celeb-2': [['celeb2-a', 60]],
      });

      const feed = await service.getFeed('user-1', 20, 0);

      expect(feed.map((item) => item.postId)).toEqual([
        'celeb2-a',
        'normal-c',
        'celeb1-b',
        'normal-a',
        'celeb1-a',
      ]);
      expect(redis.zRevRange).not.toHaveBeenCalled();
    });

    it('reads the top offset+limit of every source and pages the merged result', async () => {
      vi.mocked(follows.getFollowingIds).mockResolvedValue(['celeb-1']);
      vi.mocked(users.findIdsWithMinFollowers).mockResolvedValue(['celeb-1']);
      scoresByKey({
        'feed:user-1': [
          ['n4', 40],
          ['n2', 20],
        ],
        'celebrity_posts:celeb-1': [
          ['c3', 30],
          ['c1', 10],
        ],
      });

      const feed = await service.getFeed('user-1', 2, 1);

      expect(redis.zRevRangeWithScores).toHaveBeenCalledWith(
        'feed:user-1',
        0,
        2,
      );
      expect(redis.zRevRangeWithScores).toHaveBeenCalledWith(
        'celebrity_posts:celeb-1',
        0,
        2,
      );
      // Merged order: n4, c3, n2, c1 → offset 1, limit 2.
      expect(feed.map((item) => item.postId)).toEqual(['c3', 'n2']);
    });

    it('never returns the same post twice if it shows up in more than one source', async () => {
      vi.mocked(follows.getFollowingIds).mockResolvedValue(['celeb-1']);
      vi.mocked(users.findIdsWithMinFollowers).mockResolvedValue(['celeb-1']);
      scoresByKey({
        'feed:user-1': [['dup', 20]],
        'celebrity_posts:celeb-1': [
          ['dup', 20],
          ['c1', 10],
        ],
      });

      const feed = await service.getFeed('user-1', 20, 0);

      expect(feed.map((item) => item.postId)).toEqual(['dup', 'c1']);
    });

    it('surfaces a celebrity-set read failure as a 500', async () => {
      vi.mocked(follows.getFollowingIds).mockResolvedValue(['celeb-1']);
      vi.mocked(users.findIdsWithMinFollowers).mockResolvedValue(['celeb-1']);
      vi.mocked(redis.zRevRangeWithScores).mockRejectedValue(
        new Error('connection reset'),
      );

      await expect(service.getFeed('user-1', 20, 0)).rejects.toThrow(
        'Failed to read feed',
      );
      expect(posts.findManyByIds).not.toHaveBeenCalled();
    });

    it('lets a followee-lookup failure propagate untouched for the global Prisma filter to handle', async () => {
      const error = new Error('ECONNREFUSED');
      vi.mocked(follows.getFollowingIds).mockRejectedValue(error);

      await expect(service.getFeed('user-1', 20, 0)).rejects.toBe(error);
      expect(redis.zRevRange).not.toHaveBeenCalled();
    });
  });
});
