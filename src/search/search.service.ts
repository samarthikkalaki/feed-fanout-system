import { Injectable, InternalServerErrorException, Logger, OnModuleInit } from '@nestjs/common';
import { ElasticsearchService } from '../elasticsearch/elasticsearch.service.js';
import { KafkaService } from '../kafka/kafka.service.js';
import { PostsService } from '../posts/posts.service.js';

const POST_CREATED_TOPIC = 'post.created';
// Deliberately its own group, separate from feed-fanout-consumer (spec 05):
// the two consumers read the same topic independently, so Elasticsearch being
// slow or down never holds back Redis fan-out, and vice versa.
const SEARCH_INDEXER_CONSUMER_GROUP = 'search-indexer-consumer';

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

  constructor(
    private readonly kafka: KafkaService,
    private readonly elasticsearch: ElasticsearchService,
    private readonly posts: PostsService,
  ) {}

  async onModuleInit(): Promise<void> {
    await this.kafka.subscribe<PostCreatedEvent>(SEARCH_INDEXER_CONSUMER_GROUP, POST_CREATED_TOPIC, (event) =>
      this.handlePostCreated(event),
    );
  }

  private async handlePostCreated(event: PostCreatedEvent): Promise<void> {
    const { postId, authorId, createdAt } = event;

    try {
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
    } catch (error) {
      // Log-only for now: dropping the message here is the placeholder that
      // spec 09's DLQ/retry replaces for both consumers.
      this.logger.error(`Failed to index post ${postId}`, error);
    }
  }

  async search(q: string, limit: number): Promise<SearchResult[]> {
    try {
      await this.ensurePostsIndex();
      const response = await this.elasticsearch.search<SearchResult>(POSTS_INDEX, { match: { content: q } }, limit);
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
    await this.elasticsearch.createIndexIfNotExists(POSTS_INDEX, POSTS_INDEX_MAPPINGS);
    this.postsIndexReady = true;
  }
}
