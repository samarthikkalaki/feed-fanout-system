import {
  Injectable,
  InternalServerErrorException,
  Logger,
  OnModuleInit,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { ElasticsearchService } from '../elasticsearch/elasticsearch.service.js';
import { KafkaService } from '../kafka/kafka.service.js';
import { ResilientProcessor } from '../kafka/resilient-processor.js';
import { PostsService } from '../posts/posts.service.js';
import { readPositiveIntConfig } from '../shared/config/read-positive-int-config.js';

const POST_CREATED_TOPIC = 'post.created';
// Deliberately its own group, separate from feed-fanout-consumer (spec 05):
// the two consumers read the same topic independently, so Elasticsearch being
// slow or down never holds back Redis fan-out, and vice versa.
const SEARCH_INDEXER_CONSUMER_GROUP = 'search-indexer-consumer';
// Spec 09 Part 2: name used in the idempotency key (processed:search-indexer:{postId})
// and this consumer's own DLQ topic, separate from fan-out's.
const SEARCH_INDEXER_CONSUMER_NAME = 'search-indexer';
const SEARCH_INDEXER_DLQ_TOPIC = 'post.created.search.dlq';

const POSTS_INDEX = 'posts';
const POSTS_INDEX_MAPPINGS = {
  properties: {
    postId: { type: 'keyword' },
    authorId: { type: 'keyword' },
    content: { type: 'text' },
    createdAt: { type: 'date' },
  },
} as const;

type PostCreatedEvent = {
  postId: string;
  authorId: string;
  createdAt: string;
};

export interface SearchResult {
  postId: string;
  authorId: string;
  content: string;
  createdAt: string;
}

@Injectable()
export class SearchService implements OnModuleInit {
  private readonly logger = new Logger(SearchService.name);
  private postsIndexReady = false;
  private readonly indexerConcurrency: number;

  constructor(
    private readonly kafka: KafkaService,
    private readonly resilience: ResilientProcessor,
    private readonly elasticsearch: ElasticsearchService,
    private readonly posts: PostsService,
    configService: ConfigService,
  ) {
    this.indexerConcurrency = readPositiveIntConfig(
      configService,
      'SEARCH_INDEXER_CONCURRENCY',
    );
  }

  async onModuleInit(): Promise<void> {
    // Spec 09 Part 3: each message is one index call and messages are
    // processed one at a time, so there's never more than one write to bound.
    // The setting is still read and validated, for consistency with
    // FEED_FANOUT_CONCURRENCY and so a per-message write pool can use it later.
    this.logger.log(
      `search-indexer indexes one post per message, one message at a time ` +
        `(SEARCH_INDEXER_CONCURRENCY=${this.indexerConcurrency})`,
    );
    await this.kafka.subscribe(
      SEARCH_INDEXER_CONSUMER_GROUP,
      POST_CREATED_TOPIC,
      (message, { heartbeat }) =>
        this.resilience.processWithResilience<PostCreatedEvent>(
          message,
          (event) => this.handlePostCreated(event),
          {
            consumerName: SEARCH_INDEXER_CONSUMER_NAME,
            dlqTopic: SEARCH_INDEXER_DLQ_TOPIC,
            idempotencyId: (event) => event.postId,
            heartbeat,
          },
        ),
    );
  }

  // Throws on any failure (post lookup or Elasticsearch): ResilientProcessor
  // logs it with the postId, retries, then dead-letters it.
  private async handlePostCreated(event: PostCreatedEvent): Promise<void> {
    const { postId, authorId, createdAt } = event;

    // The event carries no content (minimal contract, per
    // architecture-context.md), so the full post is fetched before indexing.
    const post = await this.posts.findById(postId);
    await this.ensurePostsIndex();
    // postId is the document id, so a redelivered event overwrites the same
    // document instead of creating a duplicate.
    await this.elasticsearch.indexDocument(POSTS_INDEX, postId, {
      postId,
      authorId,
      content: post.content,
      createdAt,
    });
    this.logger.log(`Indexed post ${postId}`);
  }

  async search(q: string, limit: number): Promise<SearchResult[]> {
    try {
      await this.ensurePostsIndex();
      const response = await this.elasticsearch.search<SearchResult>(
        POSTS_INDEX,
        { match: { content: q } },
        limit,
      );
      // Elasticsearch returns hits most-relevant first; no custom ranking (MVP).
      return response.hits.hits
        .map((hit) => hit._source)
        .filter((source) => source !== undefined)
        .map(({ postId, authorId, content, createdAt }) => ({
          postId,
          authorId,
          content,
          createdAt,
        }));
    } catch (error) {
      this.logger.error(`Failed to search posts for query "${q}"`, error);
      throw new InternalServerErrorException('Failed to search posts');
    }
  }

  // The spec fixes the index shape (postId/authorId keyword, content text,
  // createdAt date) but not who creates the index. Left to Elasticsearch's
  // dynamic mapping, authorId/postId would become analyzed text, so the
  // mapping is applied here — this module owns it, the elasticsearch module
  // only exposes a generic create-if-missing helper. Lazy rather than at
  // startup so Elasticsearch being down at boot never blocks anything; only
  // marked done on success, so it is retried on the next call otherwise.
  private async ensurePostsIndex(): Promise<void> {
    if (this.postsIndexReady) return;
    await this.elasticsearch.createIndexIfNotExists(
      POSTS_INDEX,
      POSTS_INDEX_MAPPINGS,
    );
    this.postsIndexReady = true;
  }
}
