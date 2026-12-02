import {
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import {
  Consumer,
  Kafka,
  logLevel as KafkaLogLevel,
  LogEntry,
  Producer,
} from 'kafkajs';
import { readPositiveIntConfig } from '../shared/config/read-positive-int-config.js';
import { ConsumerLagMonitor } from './consumer-lag-monitor.js';

// kafkajs's RequestQueue reschedules its idle check as `throttledUntil - Date.now()`,
// which is negative whenever there's no broker-side throttling (throttledUntil defaults
// to -1) — kafkajs (unmaintained since 2023) never guards against that, so Node emits
// this warning every cycle. Harmless (Node just clamps the delay to 1ms). A `process.on
// ('warning', ...)` listener does not stop Node's default stderr print — both fire
// regardless — so this patches `emitWarning` itself to drop only this one warning type.
const originalEmitWarning = process.emitWarning.bind(process);
process.emitWarning = ((warning: string | Error, ...args: unknown[]) => {
  const name = typeof warning === 'string' ? args[0] : warning.name;
  if (name === 'TimeoutNegativeWarning') return;
  return (originalEmitWarning as (...a: unknown[]) => void)(warning, ...args);
}) as typeof process.emitWarning;

// kafkajs's own connect() retrier is bounded (5 attempts on the consumer's
// default client, 0 on the producer's — either way it rejects for good)
// rather than retrying forever the way ioredis does — so getting "keeps
// trying until Kafka becomes reachable, no app restart needed" requires
// wrapping it in our own unbounded loop.
// This is only for the initial-connection cold-start case; once a producer
// or consumer has connected successfully once, kafkajs's own per-request
// broker handling already recovers transparently from a later outage (see
// feature-spec 04's verification notes), so no ongoing retry is needed
// past that point.
const KAFKA_RECONNECT_RETRY_DELAY_MS = 5000;

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// kafkajs's default console logger repeats "[Connection] Connection error"
// and "[BrokerPool] Failed to connect to seed broker" once per internal
// sub-attempt of its own bounded connect retrier (see
// node_modules/kafkajs/src/network/connection.js and
// .../cluster/brokerPool.js) — redundant once KafkaService's own retry loop
// above already logs one attempt/failure summary per outer attempt. A
// logLevel cutoff can't isolate just these two: kafkajs logs other,
// non-redundant things at the same ERROR level (e.g. a running consumer's
// own crash/restart messages), so this filters by namespace instead and
// otherwise reproduces kafkajs's default console format unchanged.
const SUPPRESSED_KAFKA_LOG_NAMESPACES = new Set(['Connection', 'BrokerPool']);

export function kafkaLogCreator() {
  return (entry: LogEntry) => {
    if (SUPPRESSED_KAFKA_LOG_NAMESPACES.has(entry.namespace)) return;

    const { message, ...extra } = entry.log;
    const prefix = entry.namespace ? `[${entry.namespace}] ` : '';
    const payload = JSON.stringify({
      level: entry.label,
      ...extra,
      message: `${prefix}${message}`,
    });

    switch (entry.level) {
      case KafkaLogLevel.ERROR:
        console.error(payload);
        return;
      case KafkaLogLevel.WARN:
        console.warn(payload);
        return;
      case KafkaLogLevel.INFO:
        console.info(payload);
        return;
      case KafkaLogLevel.DEBUG:
        console.log(payload);
        return;
    }
  };
}

// One consumed message, as subscribe() hands it to the caller: the raw value
// (not yet parsed — parsing is part of processing, so a malformed message can
// be routed to a DLQ instead of crashing the consumer) plus where it came
// from, for error context.
export interface ConsumedMessage {
  topic: string;
  partition: number;
  offset: string;
  value: string | null;
}

// Per-batch helpers handed to the caller alongside each message. heartbeat()
// tells the group coordinator this consumer is still alive; a handler that can
// run long (retries with backoff) should call it between attempts, so a slow
// message never outlasts the session timeout (kafkajs default 30s).
export interface MessageContext {
  heartbeat: () => Promise<void>;
}

@Injectable()
export class KafkaService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(KafkaService.name);
  private readonly producerClient: Kafka;
  private readonly consumerClient: Kafka;
  private readonly producer: Producer;
  private readonly consumers: Consumer[] = [];
  private readonly lagMonitor: ConsumerLagMonitor;
  private shuttingDown = false;

  constructor(private readonly configService: ConfigService) {
    const clientConfig = {
      clientId: 'feed-fanout',
      brokers: [this.configService.getOrThrow<string>('KAFKA_BROKER')],
      logCreator: kafkaLogCreator,
    };
    // Two separate kafkajs clients, because the setting that matters here can
    // only be chosen per client: every producer()/consumer() builds its own
    // Cluster from the client constructor's `retry` alone, with no
    // per-producer/per-consumer override (node_modules/kafkajs/src/index.js,
    // CREATE_CLUSTER) — and that cluster-level retrier is what drives
    // connection retries, the reconnect a failed send() attempts before giving
    // up, AND the delay kafkajs's own crash-restart waits before restarting a
    // consumer (`retryTime` in consumer/index.js). Producer and consumer want
    // opposite things from it, and a consumer-level `retry` can't compensate
    // (probed directly: with a shared retries:0 client, a consumer asking for
    // a 3s backoff honored it once, then fell back to ~300ms restarts).
    //
    // Producer client: retries: 0. A failed producer.send() first tries to
    // reconnect the cluster through this retrier before giving up (see
    // node_modules/kafkajs/src/producer/sendMessages.js), so with the default
    // (5 retries, ~10s) POST /posts stalled 20+ seconds when Kafka was down;
    // with 0 it fails in milliseconds and PostsService logs it immediately.
    this.producerClient = new Kafka({ ...clientConfig, retry: { retries: 0 } });
    // Consumer client: kafkajs's default retry, on purpose. With retries: 0
    // its crash-restart delay collapsed to ~300ms — 982 restarts and ~5,600
    // log lines in a 5-minute outage, hammering the broker. The default
    // backoff grows (seconds, not milliseconds) between restarts.
    this.consumerClient = new Kafka(clientConfig);
    // idempotent producer protects against duplicate publishes if the producer
    // itself retries a send internally, per feature-spec 04.
    //
    // retry.retries here is NOT independent of the client-level retry above:
    // producerClient.producer() merges it in as this producer's own base
    // default (`{ ...clientRetry, ...producerRetry }`, in
    // node_modules/kafkajs/src/index.js's producer() method) — so without an
    // explicit override, this producer would silently inherit retries: 0 from
    // its client, and kafkajs hard-rejects that combination for an idempotent
    // producer at construction time ("Idempotent producer must allow retries
    // to protect against transient errors" — hit this directly while
    // verifying live). 1 is the lowest value kafkajs accepts here. It's a
    // separate concern from the client-level 0 above: this governs the outer
    // retry of the whole send() operation for a genuinely retriable error
    // (e.g. a leader election in progress) where retrying the send itself is
    // the right response; the "Kafka is unreachable" case is a
    // KafkaJSNumberOfRetriesExceeded from the client-level retrier, which
    // kafkajs treats as non-retriable regardless of this setting, so it
    // still fails fast.
    this.producer = this.producerClient.producer({
      idempotent: true,
      retry: { retries: 1 },
    });
    // Fires on every successful connect() call, including a later one from
    // the retry loop below, so one listener covers both first-connect and
    // cold-start-recovery logging.
    this.producer.on(this.producer.events.CONNECT, () =>
      this.logger.log('Connected to Kafka'),
    );

    // Spec 09 Part 3. The admin client comes from the consumer-side client
    // (kafkajs's default, growing retry), not the producer's retries: 0
    // client. Lag checks run on their own timer, so waiting out a retry there
    // never delays a request.
    this.lagMonitor = new ConsumerLagMonitor(
      this.consumerClient.admin(),
      readPositiveIntConfig(
        this.configService,
        'CONSUMER_LAG_WARNING_THRESHOLD',
      ),
    );
  }

  onModuleInit(): void {
    // Not awaited: Kafka being unreachable at startup must not block Nest's
    // bootstrap or any request path that doesn't touch Kafka (e.g.
    // GET /users). Same for the lag monitor, which only schedules its checks.
    void this.connectProducerWithRetry();
    this.lagMonitor.start();
  }

  private async connectProducerWithRetry(): Promise<void> {
    while (!this.shuttingDown) {
      try {
        await this.producer.connect();
        return;
      } catch (error) {
        this.logger.error(
          'Failed to connect to Kafka producer; retrying shortly',
          error,
        );
        await sleep(KAFKA_RECONNECT_RETRY_DELAY_MS);
      }
    }
  }

  async onModuleDestroy(): Promise<void> {
    this.shuttingDown = true;
    await this.lagMonitor.stop();
    await this.producer.disconnect();
    await Promise.all(this.consumers.map((consumer) => consumer.disconnect()));
  }

  async publish<T extends Record<string, unknown>>(
    topic: string,
    message: T,
  ): Promise<void> {
    await this.producer.send({
      topic,
      messages: [{ value: JSON.stringify(message) }],
      // KafkaJS's `acks` is numeric, not the string 'all' — -1 requests
      // acknowledgment from every in-sync replica (the durability the spec
      // calls "acks: 'all'"), and is also required alongside idempotent: true
      acks: -1,
    });
  }

  createConsumer(groupId: string): Consumer {
    return this.consumerClient.consumer({ groupId });
  }

  // Generic subscribe helper: connects a consumer, subscribes it to a topic,
  // and forwards each raw message to the caller's handler. Owns the
  // connect/subscribe/run wiring only — parsing, what a topic's payload
  // means, and what to do with it are entirely up to the caller (normally
  // via ResilientProcessor.processWithResilience).
  //
  // Messages arrive via eachBatch but are handed over one at a time, in
  // order, each awaited before the next (spec 09 Part 3): parallelism, if
  // any, belongs inside a single message's handling. Each message's offset is
  // resolved as soon as onMessage returns, so a crash mid-batch only replays
  // the unfinished tail of the batch.
  //
  // If onMessage throws, that message's offset is not resolved: kafkajs
  // commits the offsets resolved so far, then redelivers from there (its own
  // consumer retry, then crash-restart). ResilientProcessor relies on this
  // when it can't publish to a DLQ.
  //
  // Callers (e.g. FanoutConsumer.onModuleInit) await this, so — same
  // reasoning as the producer above — it must not block on Kafka actually
  // being reachable: it resolves once the consumer is registered for
  // shutdown and its connect/subscribe/run attempt has been scheduled in
  // the background, not once that attempt has succeeded.
  async subscribe(
    groupId: string,
    topic: string,
    onMessage: (
      message: ConsumedMessage,
      context: MessageContext,
    ) => Promise<void>,
  ): Promise<void> {
    const consumer = this.createConsumer(groupId);
    this.consumers.push(consumer);
    this.lagMonitor.watch(groupId, topic);
    this.logRecoveryAfterCrash(consumer, groupId, topic);
    void this.runConsumerWithRetry(consumer, groupId, topic, onMessage);
  }

  // Once a consumer has started running, a lost connection is handled by
  // kafkajs's own crash-restart, not by runConsumerWithRetry (which has long
  // since returned) — so nothing in this service ever logged that the consumer
  // was back; the only trace was kafkajs's internal "[Consumer] Starting" /
  // "[ConsumerGroup] Consumer has joined the group" lines, buried among its
  // crash logs. GROUP_JOIN also fires for the first join and for ordinary
  // rebalances, so it only counts as a recovery when a CRASH preceded it.
  private logRecoveryAfterCrash(
    consumer: Consumer,
    groupId: string,
    topic: string,
  ): void {
    let crashed = false;
    consumer.on(consumer.events.CRASH, () => {
      crashed = true;
    });
    consumer.on(consumer.events.GROUP_JOIN, () => {
      if (!crashed) return;
      crashed = false;
      this.logger.log(
        `Consumer ${groupId} recovered after a crash and rejoined the group for ${topic}`,
      );
    });
  }

  private async runConsumerWithRetry(
    consumer: Consumer,
    groupId: string,
    topic: string,
    onMessage: (
      message: ConsumedMessage,
      context: MessageContext,
    ) => Promise<void>,
  ): Promise<void> {
    while (!this.shuttingDown) {
      try {
        await consumer.connect();
        await consumer.subscribe({ topic, fromBeginning: false });
        await consumer.run({
          // Offsets are resolved per message below, never wholesale at the
          // end of the batch.
          eachBatchAutoResolve: false,
          eachBatch: async ({
            batch,
            resolveOffset,
            heartbeat,
            isRunning,
            isStale,
          }) => {
            for (const message of batch.messages) {
              // Stop cleanly on shutdown or a rebalance (the batch is stale
              // once its partition has been reassigned or seeked).
              if (!isRunning() || isStale()) break;
              await onMessage(
                {
                  topic: batch.topic,
                  partition: batch.partition,
                  offset: message.offset,
                  value: message.value ? message.value.toString() : null,
                },
                { heartbeat },
              );
              resolveOffset(message.offset);
              await heartbeat();
            }
          },
        });
        this.logger.log(`Consumer ${groupId} subscribed to ${topic}`);
        return;
      } catch (error) {
        this.logger.error(
          `Failed to start consumer ${groupId} for topic ${topic}; retrying shortly`,
          error,
        );
        await sleep(KAFKA_RECONNECT_RETRY_DELAY_MS);
      }
    }
  }
}
