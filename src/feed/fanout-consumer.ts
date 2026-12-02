import { Injectable, Logger, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { FollowsService } from '../follows/follows.service.js';
import { KafkaService } from '../kafka/kafka.service.js';
import { ResilientProcessor } from '../kafka/resilient-processor.js';
import { RedisService } from '../redis/redis.service.js';
import { UsersService } from '../users/users.service.js';
import { readPositiveIntConfig } from '../shared/config/read-positive-int-config.js';
import { mapSettledWithConcurrency } from '../shared/map-with-concurrency.js';
import {
  celebrityPostsKey,
  readCelebrityFollowerThreshold,
} from './celebrity-threshold.js';

const POST_CREATED_TOPIC = 'post.created';
const FEED_FANOUT_CONSUMER_GROUP = 'feed-fanout-consumer';
// Spec 09 Part 2: name used in the idempotency key (processed:feed-fanout:{postId})
// and this consumer's own DLQ topic.
const FEED_FANOUT_CONSUMER_NAME = 'feed-fanout';
const FEED_FANOUT_DLQ_TOPIC = 'post.created.dlq';

type PostCreatedEvent = {
  postId: string;
  authorId: string;
  createdAt: string;
};

@Injectable()
export class FanoutConsumer implements OnModuleInit {
  private readonly logger = new Logger(FanoutConsumer.name);
  private readonly celebrityFollowerThreshold: number;
  // Spec 09 Part 3: most per-follower Redis writes in flight for one message.
  private readonly fanoutConcurrency: number;

  constructor(
    private readonly kafka: KafkaService,
    private readonly resilience: ResilientProcessor,
    private readonly follows: FollowsService,
    private readonly users: UsersService,
    private readonly redis: RedisService,
    configService: ConfigService,
  ) {
    this.celebrityFollowerThreshold =
      readCelebrityFollowerThreshold(configService);
    this.fanoutConcurrency = readPositiveIntConfig(
      configService,
      'FEED_FANOUT_CONCURRENCY',
    );
  }

  async onModuleInit(): Promise<void> {
    await this.kafka.subscribe(
      FEED_FANOUT_CONSUMER_GROUP,
      POST_CREATED_TOPIC,
      (message, { heartbeat }) =>
        this.resilience.processWithResilience<PostCreatedEvent>(
          message,
          (event) => this.handlePostCreated(event),
          {
            consumerName: FEED_FANOUT_CONSUMER_NAME,
            dlqTopic: FEED_FANOUT_DLQ_TOPIC,
            idempotencyId: (event) => event.postId,
            heartbeat,
          },
        ),
    );
  }

  // Throws on any failure: ResilientProcessor retries the whole message, then
  // dead-letters it. Re-running a partly completed fan-out is safe, since
  // re-adding an existing sorted-set member changes nothing.
  private async handlePostCreated(event: PostCreatedEvent): Promise<void> {
    const { postId, authorId, createdAt } = event;
    // Redis sorted-set score must be numeric; the event carries createdAt as
    // an ISO string (per the post.created contract), so it's converted to
    // epoch ms here for the score, per architecture-context.md's
    // "score = post timestamp".
    const score = new Date(createdAt).getTime();

    const author = await this.users.findById(authorId);

    if (author.followerCount >= this.celebrityFollowerThreshold) {
      await this.storeCelebrityPost(
        postId,
        authorId,
        author.followerCount,
        score,
      );
      return;
    }

    await this.fanOutToFollowers(postId, authorId, score);
  }

  // Fan-out-on-read (spec 09 Part 1): one write instead of one per follower.
  // Followers pick this post up at read time, when FeedService merges this
  // set into their feed.
  private async storeCelebrityPost(
    postId: string,
    authorId: string,
    followerCount: number,
    score: number,
  ) {
    const key = celebrityPostsKey(authorId);
    await this.redis.zAdd(key, score, postId);
    this.logger.log(
      `Stored post ${postId} in ${key}; skipped per-follower fan-out (author has ${followerCount} followers, ` +
        `threshold ${this.celebrityFollowerThreshold})`,
    );
  }

  private async fanOutToFollowers(
    postId: string,
    authorId: string,
    score: number,
  ): Promise<void> {
    const followerIds = await this.follows.getFollowerIds(authorId);

    // At most fanoutConcurrency writes in flight, however many followers. One
    // failed write doesn't stop the rest (each is logged), but the message as
    // a whole fails afterwards so it gets retried.
    const results = await mapSettledWithConcurrency(
      followerIds,
      this.fanoutConcurrency,
      (followerId) => this.redis.zAdd(`feed:${followerId}`, score, postId),
    );
    results.forEach((result, index) => {
      if (result.status === 'rejected') {
        this.logger.error(
          `Failed to write post ${postId} to feed:${followerIds[index]}`,
          result.reason,
        );
      }
    });
    const fannedOutCount = results.filter(
      (result) => result.status === 'fulfilled',
    ).length;

    if (fannedOutCount < followerIds.length) {
      throw new Error(
        `Fan-out of post ${postId} incomplete: ${followerIds.length - fannedOutCount}/${followerIds.length} writes failed`,
      );
    }
    this.logger.log(
      `Fanned out post ${postId} to ${fannedOutCount}/${followerIds.length} followers ` +
        `(at most ${this.fanoutConcurrency} writes in flight)`,
    );
  }
}
