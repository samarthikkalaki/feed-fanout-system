import { Logger } from '@nestjs/common';
import { Admin } from 'kafkajs';

// Spec 09 Part 3: lag = how far each consumer group's committed offset trails
// the topic's latest offset. Logged as a warning above the threshold — a
// visible signal, never an automatic action.
//
// First check shortly after startup rather than a full interval later: a
// restart that finds a backlog is exactly the case worth flagging, and 10s
// gives the consumers time to subscribe and join their groups first.
export const LAG_CHECK_INITIAL_DELAY_MS = 10_000;
export const LAG_CHECK_INTERVAL_MS = 30_000;

interface WatchedGroup {
  groupId: string;
  topic: string;
}

function errorMessageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export class ConsumerLagMonitor {
  private readonly logger = new Logger(ConsumerLagMonitor.name);
  private readonly watched: WatchedGroup[] = [];
  private timer?: ReturnType<typeof setTimeout>;
  private adminConnected = false;
  private stopped = false;

  constructor(
    private readonly admin: Admin,
    private readonly warningThreshold: number,
  ) {}

  watch(groupId: string, topic: string): void {
    this.watched.push({ groupId, topic });
  }

  // Never awaits Kafka: Kafka being down at startup must not block bootstrap.
  start(): void {
    this.schedule(LAG_CHECK_INITIAL_DELAY_MS);
  }

  async stop(): Promise<void> {
    this.stopped = true;
    clearTimeout(this.timer);
    if (this.adminConnected) {
      this.adminConnected = false;
      await this.admin.disconnect();
    }
  }

  // The next check is scheduled only once the current one has finished, so
  // checks never overlap even when a call takes a while to fail (this admin
  // client uses kafkajs's default, growing retry).
  private schedule(delayMs: number): void {
    if (this.stopped) return;
    this.timer = setTimeout(() => void this.runChecks(), delayMs);
  }

  async runChecks(): Promise<void> {
    try {
      if (!this.adminConnected) {
        await this.admin.connect();
        this.adminConnected = true;
      }
      for (const { groupId, topic } of this.watched) {
        const lag = await this.measureLag(groupId, topic);
        if (lag > this.warningThreshold) {
          this.logger.warn(
            `Consumer group ${groupId} is ${lag} messages behind on ${topic} ` +
              `(warning threshold ${this.warningThreshold})`,
          );
        }
      }
    } catch (error) {
      // Kafka unreachable (or a call failed): log and try again next interval.
      // Reconnect from scratch next time rather than trusting a half-broken
      // admin connection.
      this.logger.warn(
        `Consumer lag check failed; retrying in ${LAG_CHECK_INTERVAL_MS / 1000}s: ${errorMessageOf(error)}`,
      );
      await this.disconnectQuietly();
    } finally {
      this.schedule(LAG_CHECK_INTERVAL_MS);
    }
  }

  async measureLag(groupId: string, topic: string): Promise<number> {
    const [latestOffsets, groupOffsets] = await Promise.all([
      this.admin.fetchTopicOffsets(topic),
      this.admin.fetchOffsets({ groupId, topics: [topic] }),
    ]);
    const committedByPartition = new Map(
      (
        groupOffsets.find((entry) => entry.topic === topic)?.partitions ?? []
      ).map(({ partition, offset }) => [partition, Number(offset)]),
    );

    let lag = 0;
    for (const { partition, high } of latestOffsets) {
      const committed = committedByPartition.get(partition) ?? -1;
      // -1 = the group has never committed on this partition. Consumers
      // subscribe with fromBeginning: false, so such a group starts at the
      // latest offset — there's no backlog to count.
      if (committed < 0) continue;
      lag += Math.max(0, Number(high) - committed);
    }
    return lag;
  }

  private async disconnectQuietly(): Promise<void> {
    if (!this.adminConnected) return;
    this.adminConnected = false;
    try {
      await this.admin.disconnect();
    } catch (error) {
      this.logger.warn(
        `Failed to disconnect the lag-check admin client: ${errorMessageOf(error)}`,
      );
    }
  }
}
