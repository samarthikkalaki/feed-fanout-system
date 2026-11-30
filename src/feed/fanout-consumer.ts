import { Injectable, Logger, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { FollowsService } from '../follows/follows.service.js';
import { type User } from '../generated/prisma/client.js';
import { KafkaService } from '../kafka/kafka.service.js';
import { RedisService } from '../redis/redis.service.js';
import { UsersService } from '../users/users.service.js';
import { celebrityPostsKey, readCelebrityFollowerThreshold } from './celebrity-threshold.js';

const POST_CREATED_TOPIC = 'post.created';
const FEED_FANOUT_CONSUMER_GROUP = 'feed-fanout-consumer';

type PostCreatedEvent = {
  postId: string;
  authorId: string;
  createdAt: string;
};

@Injectable()
export class FanoutConsumer implements OnModuleInit {
  private readonly logger = new Logger(FanoutConsumer.name);
  private readonly celebrityFollowerThreshold: number;

  constructor(
    private readonly kafka: KafkaService,
    private readonly follows: FollowsService,
    private readonly users: UsersService,
    private readonly redis: RedisService,
    configService: ConfigService,
  ) {
    this.celebrityFollowerThreshold = readCelebrityFollowerThreshold(configService);
  }

  async onModuleInit(): Promise<void> {
    await this.kafka.subscribe<PostCreatedEvent>(FEED_FANOUT_CONSUMER_GROUP, POST_CREATED_TOPIC, (event) =>
      this.handlePostCreated(event),
    );
  }

  private async handlePostCreated(event: PostCreatedEvent): Promise<void> {
    const { postId, authorId, createdAt } = event;
    // Redis sorted-set score must be numeric; the event carries createdAt as
    // an ISO string (per the post.created contract), so it's converted to
    // epoch ms here for the score, per architecture-context.md's
    // "score = post timestamp".
    const score = new Date(createdAt).getTime();

    let author: User;
    try {
      author = await this.users.findById(authorId);
    } catch (error) {
      this.logger.error(`Failed to fan out post ${postId}: could not load author ${authorId}`, error);
      return;
    }

    if (author.followerCount >= this.celebrityFollowerThreshold) {
      await this.storeCelebrityPost(postId, authorId, author.followerCount, score);
      return;
    }

    await this.fanOutToFollowers(postId, authorId, score);
  }

  // Fan-out-on-read (spec 09 Part 1): one write instead of one per follower.
  // Followers pick this post up at read time, when FeedService merges this
  // set into their feed.
  private async storeCelebrityPost(postId: string, authorId: string, followerCount: number, score: number) {
    const key = celebrityPostsKey(authorId);
    try {
      await this.redis.zAdd(key, score, postId);
      this.logger.log(
        `Stored post ${postId} in ${key}; skipped per-follower fan-out (author has ${followerCount} followers, ` +
          `threshold ${this.celebrityFollowerThreshold})`,
      );
    } catch (error) {
      this.logger.error(`Failed to write post ${postId} to ${key}`, error);
    }
  }

  private async fanOutToFollowers(postId: string, authorId: string, score: number): Promise<void> {
    let followerIds: string[];
    try {
      followerIds = await this.follows.getFollowerIds(authorId);
    } catch (error) {
      this.logger.error(`Failed to fan out post ${postId}: could not load followers for author ${authorId}`, error);
      return;
    }

    let fannedOutCount = 0;
    for (const followerId of followerIds) {
      try {
        await this.redis.zAdd(`feed:${followerId}`, score, postId);
        fannedOutCount += 1;
      } catch (error) {
        this.logger.error(`Failed to write post ${postId} to feed:${followerId}`, error);
      }
    }

    this.logger.log(`Fanned out post ${postId} to ${fannedOutCount}/${followerIds.length} followers`);
  }
}
