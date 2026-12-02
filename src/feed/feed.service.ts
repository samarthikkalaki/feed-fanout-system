import {
  Injectable,
  InternalServerErrorException,
  Logger,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { FollowsService } from '../follows/follows.service.js';
import { PostsService } from '../posts/posts.service.js';
import { RedisService } from '../redis/redis.service.js';
import { UsersService } from '../users/users.service.js';
import {
  celebrityPostsKey,
  readCelebrityFollowerThreshold,
} from './celebrity-threshold.js';

export interface FeedItem {
  postId: string;
  authorId: string;
  content: string;
  createdAt: string;
}

@Injectable()
export class FeedService {
  private readonly logger = new Logger(FeedService.name);
  private readonly celebrityFollowerThreshold: number;

  constructor(
    private readonly users: UsersService,
    private readonly follows: FollowsService,
    private readonly redis: RedisService,
    private readonly posts: PostsService,
    configService: ConfigService,
  ) {
    this.celebrityFollowerThreshold =
      readCelebrityFollowerThreshold(configService);
  }

  async getFeed(
    userId: string,
    limit: number,
    offset: number,
  ): Promise<FeedItem[]> {
    // Throws NotFoundException if userId doesn't exist.
    await this.users.findById(userId);

    // Postgres errors here propagate as-is: a connectivity failure becomes a
    // 503 via the global PrismaExceptionFilter, same as every other endpoint.
    const followingIds = await this.follows.getFollowingIds(userId);
    const celebrityIds = await this.users.findIdsWithMinFollowers(
      followingIds,
      this.celebrityFollowerThreshold,
    );

    let postIds: string[];
    try {
      postIds =
        celebrityIds.length === 0
          ? await this.redis.zRevRange(
              `feed:${userId}`,
              offset,
              offset + limit - 1,
            )
          : await this.readMergedPostIds(userId, celebrityIds, limit, offset);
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

  // Read-time merge for followed celebrities (spec 09 Part 1). The requested
  // page can only contain entries from the top `offset + limit` of each source
  // set, so that's how much is read from the user's own feed and from each
  // celebrity's set; the merged list is then sorted by timestamp and paged —
  // limit/offset apply to the merged feed, not to any one source.
  private async readMergedPostIds(
    userId: string,
    celebrityIds: string[],
    limit: number,
    offset: number,
  ): Promise<string[]> {
    const window = offset + limit;
    const sources = [`feed:${userId}`, ...celebrityIds.map(celebrityPostsKey)];
    const results = await Promise.all(
      sources.map((key) => this.redis.zRevRangeWithScores(key, 0, window - 1)),
    );

    // A post lives in exactly one place by design, but the merge dedupes by
    // postId anyway so a stray duplicate can never appear twice in a page.
    const seen = new Set<string>();
    return results
      .flat()
      .sort((a, b) => b.score - a.score || a.member.localeCompare(b.member))
      .filter(({ member }) => {
        if (seen.has(member)) return false;
        seen.add(member);
        return true;
      })
      .slice(offset, offset + limit)
      .map(({ member }) => member);
  }
}
