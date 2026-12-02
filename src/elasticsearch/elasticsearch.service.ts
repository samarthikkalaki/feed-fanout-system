import {
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Client, errors, estypes } from '@elastic/elasticsearch';

// Elasticsearch's client is stateless HTTP per request (unlike ioredis/
// kafkajs, which hold a persistent connection that itself needs
// reconnecting) — so once the server is reachable again, index()/search()
// calls just succeed on their own. The only thing that needs its own retry
// loop is the initial health check below, so bootstrap never blocks on it
// and there's still a clear "Connected"/"still down" signal in the logs.
const ELASTICSEARCH_RECONNECT_RETRY_DELAY_MS = 5000;

// The client's defaults (30s request timeout, 3 retries) make a call against
// an unreachable Elasticsearch take seconds to minutes to fail — measured
// against @elastic/elasticsearch 9.5.1: ~6-8s to fail when nothing is
// listening, and a hung server multiplies the 30s timeout by the retries.
// The startup ping loop above never covered this: it only keeps the boot
// log honest. index()/search() need their own fail-fast bound, since
// GET /search awaits them in the request path. With these values: nothing
// listening -> fails in single-digit ms; server accepts but never answers ->
// fails after REQUEST_TIMEOUT_MS. maxRetries 0 because retrying is a
// caller/spec 09 concern, not something to hide inside one awaited call.
const ELASTICSEARCH_REQUEST_TIMEOUT_MS = 5000;
const ELASTICSEARCH_MAX_RETRIES = 0;

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

@Injectable()
export class ElasticsearchService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(ElasticsearchService.name);
  private readonly client: Client;
  private shuttingDown = false;

  constructor(private readonly configService: ConfigService) {
    this.client = new Client({
      node: this.configService.getOrThrow<string>('ELASTICSEARCH_URL'),
      requestTimeout: ELASTICSEARCH_REQUEST_TIMEOUT_MS,
      maxRetries: ELASTICSEARCH_MAX_RETRIES,
    });
  }

  onModuleInit(): void {
    // Not awaited: Elasticsearch being unreachable at startup must not
    // block Nest's bootstrap or any request path that doesn't touch it
    // (e.g. POST /posts, GET /users).
    void this.pingWithRetry();
  }

  async onModuleDestroy(): Promise<void> {
    this.shuttingDown = true;
    await this.client.close();
  }

  private async pingWithRetry(): Promise<void> {
    while (!this.shuttingDown) {
      try {
        await this.client.ping();
        this.logger.log('Connected to Elasticsearch');
        return;
      } catch (error) {
        this.logger.error(
          'Failed to connect to Elasticsearch; retrying shortly',
          error,
        );
        await sleep(ELASTICSEARCH_RECONNECT_RETRY_DELAY_MS);
      }
    }
  }

  // Generic helpers only — what gets indexed, under which id, and what query
  // to run are the calling business module's decisions.
  async indexDocument(
    index: string,
    id: string,
    document: Record<string, unknown>,
  ): Promise<void> {
    await this.client.index({ index, id, document });
  }

  async search<T>(
    index: string,
    query: estypes.QueryDslQueryContainer,
    size: number,
  ): Promise<estypes.SearchResponse<T>> {
    return this.client.search<T>({ index, query, size });
  }

  async createIndexIfNotExists(
    index: string,
    mappings: estypes.MappingTypeMapping,
  ): Promise<void> {
    if (await this.client.indices.exists({ index })) return;
    try {
      await this.client.indices.create({ index, mappings });
    } catch (error) {
      // Lost a creation race with another caller — the index exists, which is all we wanted.
      if (
        error instanceof errors.ResponseError &&
        error.body?.error?.type === 'resource_already_exists_exception'
      ) {
        return;
      }
      throw error;
    }
  }
}
