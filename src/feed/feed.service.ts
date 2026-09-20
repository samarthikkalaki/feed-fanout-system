import { Injectable, InternalServerErrorException, Logger } from '@nestjs/common';
import { PostsService } from '../posts/posts.service.js';
import { RedisService } from '../redis/redis.service.js';
import { UsersService } from '../users/users.service.js';

export interface FeedItem {
  postId: string;
  authorId: string;
  content: string;
  createdAt: string;
}

@Injectable()
export class FeedService {
  private readonly logger = new Logger(FeedService.name);

  constructor(
    private readonly users: UsersService,
    private readonly redis: RedisService,
    private readonly posts: PostsService,
  ) {}

  async getFeed(userId: string, limit: number, offset: number): Promise<FeedItem[]> {
    // Throws NotFoundException if userId doesn't exist.
    await this.users.findById(userId);

    let postIds: string[];
    try {
      postIds = await this.redis.zRevRange(`feed:${userId}`, offset, offset + limit - 1);
    } catch (error) {
      this.logger.error(`Failed to read feed for user ${userId}`, error);
      throw new InternalServerErrorException('Failed to read feed');
    }

    if (postIds.length === 0) {
      return [];
    }

    const posts = await this.posts.findManyByIds(postIds);
    const postsById = new Map(posts.map((post) => [post.id, post]));

    // Postgres doesn't guarantee findMany's result order matches postIds, so
    // re-order explicitly to preserve the newest-first order Redis returned.
    return postIds
      .map((postId) => postsById.get(postId))
      .filter((post) => post !== undefined)
      .map((post) => ({
        postId: post.id,
        authorId: post.authorId,
        content: post.content,
        createdAt: post.createdAt.toISOString(),
      }));
  }
}
