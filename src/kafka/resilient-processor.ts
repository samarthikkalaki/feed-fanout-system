import { Injectable, Logger } from '@nestjs/common';
import { RedisService } from '../redis/redis.service.js';
import { ConsumedMessage, KafkaService } from './kafka.service.js';

// Spec 09 Part 2: idempotency, retry and dead-lettering for Kafka consumers,
// written once and shared by feed-fanout-consumer and search-indexer-consumer.
// Generic on purpose (this is an infrastructure module): it knows nothing
// about post.created — the caller says how to derive the idempotency id from
// its payload and which DLQ topic its failures go to.

const IDEMPOTENCY_KEY_TTL_SECONDS = 24 * 60 * 60;
// One delay per retry: 3 retries after the first attempt, 4 attempts in all.
const RETRY_BACKOFF_MS = [500, 1000, 2000];

export interface ResilienceOptions<T> {
  // Short name used in the idempotency key and logs, e.g. 'feed-fanout'.
  consumerName: string;
  dlqTopic: string;
  // Returns the id that makes this message unique for idempotency (e.g.
  // postId). Anything other than a non-empty string means the message is
  // malformed.
  idempotencyId: (payload: T) => unknown;
  // Called before every retry attempt (spec 09 Part 3). One message can take
  // ~23.5s when Elasticsearch hangs (4 × 5s requestTimeout + 3.5s backoff),
  // too close to kafkajs's 30s session timeout to rely only on the heartbeat
  // between messages.
  heartbeat?: () => Promise<void>;
}

export interface DeadLetterRecord extends Record<string, unknown> {
  // The parsed payload, or the raw string if it couldn't be parsed — so a
  // replay can republish exactly what was received.
  originalPayload: unknown;
  errorMessage: string;
  failedAt: string;
  retryCount: number;
  consumerName: string;
  sourceTopic: string;
  sourcePartition: number;
  sourceOffset: string;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function errorMessageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

@Injectable()
export class ResilientProcessor {
  private readonly logger = new Logger(ResilientProcessor.name);

  constructor(
    private readonly kafka: KafkaService,
    private readonly redis: RedisService,
  ) {}

  // Resolves when the message is done with — processed, skipped as already
  // processed, or dead-lettered — so its offset can be committed. Rejects
  // only when a DLQ publish fails, so the offset is NOT committed and the
  // message is redelivered rather than lost.
  async processWithResilience<T>(
    message: ConsumedMessage,
    handlerFn: (payload: T) => Promise<void>,
    options: ResilienceOptions<T>,
  ): Promise<void> {
    const { consumerName } = options;

    const parsed = this.parse(message, options);
    if (!parsed.ok) {
      // Retrying can't fix a malformed message, so it goes straight to the DLQ.
      this.logger.error(
        `[${consumerName}] Malformed message at offset ${message.offset}: ${parsed.reason}`,
      );
      await this.deadLetter(message, message.value, parsed.reason, 0, options);
      return;
    }
    const { payload, id } = parsed;
    const idempotencyKey = `processed:${consumerName}:${id}`;

    if (await this.alreadyProcessed(idempotencyKey, consumerName, id)) {
      this.logger.log(
        `[${consumerName}] Skipping ${id}: already processed (${idempotencyKey} is set)`,
      );
      return;
    }

    let lastError: unknown;
    for (let attempt = 0; attempt <= RETRY_BACKOFF_MS.length; attempt++) {
      if (attempt > 0) {
        await sleep(RETRY_BACKOFF_MS[attempt - 1]);
        await this.heartbeat(options, id);
      }
      try {
        await handlerFn(payload);
        await this.markProcessed(idempotencyKey, consumerName, id);
        return;
      } catch (error) {
        lastError = error;
        const retriesLeft = RETRY_BACKOFF_MS.length - attempt;
        if (retriesLeft > 0) {
          this.logger.warn(
            `[${consumerName}] Processing ${id} failed (attempt ${attempt + 1}); retrying in ` +
              `${RETRY_BACKOFF_MS[attempt]}ms: ${errorMessageOf(error)}`,
          );
        }
      }
    }

    this.logger.error(
      `[${consumerName}] Processing ${id} failed after ${RETRY_BACKOFF_MS.length} retries; routing to DLQ`,
      lastError,
    );
    // No idempotency key is set: a later manual replay is processed normally.
    await this.deadLetter(
      message,
      payload,
      errorMessageOf(lastError),
      RETRY_BACKOFF_MS.length,
      options,
    );
  }

  private parse<T>(
    message: ConsumedMessage,
    options: ResilienceOptions<T>,
  ): { ok: true; payload: T; id: string } | { ok: false; reason: string } {
    if (message.value === null) {
      return { ok: false, reason: 'message has no value' };
    }
    let payload: T;
    try {
      payload = JSON.parse(message.value) as T;
    } catch (error) {
      return { ok: false, reason: `invalid JSON: ${errorMessageOf(error)}` };
    }
    if (payload === null || typeof payload !== 'object') {
      return { ok: false, reason: 'payload is not a JSON object' };
    }
    const id = options.idempotencyId(payload);
    if (typeof id !== 'string' || id.length === 0) {
      return { ok: false, reason: 'payload has no idempotency id' };
    }
    return { ok: true, payload, id };
  }

  // A failed heartbeat (e.g. a rebalance has started) doesn't abort the
  // message mid-retry: it's logged, the attempts continue, and the heartbeat
  // KafkaService sends after the message surfaces the rebalance to kafkajs
  // the normal way. If the partition did move, the new owner may process the
  // same message again; the idempotency key (or the writes' own idempotency)
  // covers that.
  private async heartbeat<T>(
    options: ResilienceOptions<T>,
    id: string,
  ): Promise<void> {
    if (!options.heartbeat) return;
    try {
      await options.heartbeat();
    } catch (error) {
      this.logger.warn(
        `[${options.consumerName}] Heartbeat while retrying ${id} failed: ${errorMessageOf(error)}`,
      );
    }
  }

  // Fails open: if Redis can't be read, process anyway. The consumers' writes
  // are idempotent themselves (sorted-set members, Elasticsearch doc id =
  // postId), so the worst case is redundant work, not duplicate data.
  private async alreadyProcessed(
    key: string,
    consumerName: string,
    id: string,
  ): Promise<boolean> {
    try {
      return (await this.redis.get(key)) !== null;
    } catch (error) {
      this.logger.warn(
        `[${consumerName}] Idempotency check for ${id} failed; processing anyway: ${errorMessageOf(error)}`,
      );
      return false;
    }
  }

  // The work already succeeded; failing to record it only means a redelivery
  // would redo it (harmlessly), so this logs rather than failing the message.
  private async markProcessed(
    key: string,
    consumerName: string,
    id: string,
  ): Promise<void> {
    try {
      await this.redis.setWithExpiry(key, '1', IDEMPOTENCY_KEY_TTL_SECONDS);
    } catch (error) {
      this.logger.warn(
        `[${consumerName}] Processed ${id} but could not set ${key}; a redelivery would reprocess it: ` +
          errorMessageOf(error),
      );
    }
  }

  private async deadLetter<T>(
    message: ConsumedMessage,
    originalPayload: unknown,
    errorMessage: string,
    retryCount: number,
    options: ResilienceOptions<T>,
  ): Promise<void> {
    const record: DeadLetterRecord = {
      originalPayload,
      errorMessage,
      failedAt: new Date().toISOString(),
      retryCount,
      consumerName: options.consumerName,
      sourceTopic: message.topic,
      sourcePartition: message.partition,
      sourceOffset: message.offset,
    };
    try {
      // KafkaService.publish goes through the producer-side client
      // (retries: 0), never the consumer's client.
      await this.kafka.publish(options.dlqTopic, record);
    } catch (error) {
      this.logger.error(
        `[${options.consumerName}] Failed to publish offset ${message.offset} to ${options.dlqTopic}; ` +
          'leaving the offset uncommitted so the message is redelivered',
        error,
      );
      throw error;
    }
    this.logger.warn(
      `[${options.consumerName}] Published offset ${message.offset} to ${options.dlqTopic}: ${errorMessage}`,
    );
  }
}
