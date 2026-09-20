import { NotFoundException } from '@nestjs/common';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { type Post, type User } from '../generated/prisma/client.js';
import { PostsService } from '../posts/posts.service.js';
import { RedisService } from '../redis/redis.service.js';
import { UsersService } from '../users/users.service.js';
import { FeedService } from './feed.service.js';

function createUsersMock() {
  return {
    findById: vi.fn(),
  } as unknown as UsersService;
}

function createRedisMock() {
  return {
    zRevRange: vi.fn(),
  } as unknown as RedisService;
}

function createPostsMock() {
  return {
    findManyByIds: vi.fn(),
  } as unknown as PostsService;
}

function makeUser(overrides: Partial<User> = {}): User {
  return { id: 'user-1', username: 'alice', followerCount: 0, createdAt: new Date(), ...overrides };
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
  let redis: ReturnType<typeof createRedisMock>;
  let posts: ReturnType<typeof createPostsMock>;
  let service: FeedService;

  beforeEach(() => {
    users = createUsersMock();
    redis = createRedisMock();
    posts = createPostsMock();
    service = new FeedService(users, redis, posts);
  });

  it('throws NotFoundException when userId does not exist', async () => {
    vi.mocked(users.findById).mockRejectedValue(new NotFoundException('User missing not found'));

    await expect(service.getFeed('missing', 20, 0)).rejects.toBeInstanceOf(NotFoundException);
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
      makePost({ id: 'post-1', createdAt: new Date('2026-01-01T00:00:00.000Z') }),
      makePost({ id: 'post-2', createdAt: new Date('2026-01-02T00:00:00.000Z') }),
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
    vi.mocked(posts.findManyByIds).mockResolvedValue([makePost({ id: 'post-1' })]);

    await expect(service.getFeed('user-1', 20, 0)).resolves.toEqual([
      { postId: 'post-1', authorId: 'author-1', content: 'hello', createdAt: '2026-01-01T00:00:00.000Z' },
    ]);
  });

  it('surfaces a Redis read failure as a 500, not an empty-array fallback', async () => {
    vi.mocked(users.findById).mockResolvedValue(makeUser());
    vi.mocked(redis.zRevRange).mockRejectedValue(new Error('connection reset'));

    await expect(service.getFeed('user-1', 20, 0)).rejects.toThrow('Failed to read feed');
    expect(posts.findManyByIds).not.toHaveBeenCalled();
  });
});
