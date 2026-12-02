import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { Admin } from 'kafkajs';
import {
  ConsumerLagMonitor,
  LAG_CHECK_INITIAL_DELAY_MS,
  LAG_CHECK_INTERVAL_MS,
} from './consumer-lag-monitor.js';

function createAdminMock() {
  return {
    connect: vi.fn().mockResolvedValue(undefined),
    disconnect: vi.fn().mockResolvedValue(undefined),
    fetchTopicOffsets: vi.fn(),
    fetchOffsets: vi.fn(),
  };
}

// Topic at `high` on partition 0; group committed at `committed` ('-1' = never).
function setOffsets(
  admin: ReturnType<typeof createAdminMock>,
  high: string,
  committed: string,
) {
  admin.fetchTopicOffsets.mockResolvedValue([
    { partition: 0, offset: high, high, low: '0' },
  ]);
  admin.fetchOffsets.mockResolvedValue([
    {
      topic: 'post.created',
      partitions: [{ partition: 0, offset: committed }],
    },
  ]);
}

describe('ConsumerLagMonitor', () => {
  let admin: ReturnType<typeof createAdminMock>;
  let monitor: ConsumerLagMonitor;
  let warnSpy: ReturnType<typeof vi.spyOn>;

  beforeEach(() => {
    vi.useFakeTimers();
    admin = createAdminMock();
    monitor = new ConsumerLagMonitor(admin as unknown as Admin, 100);
    warnSpy = vi.spyOn(
      (monitor as unknown as { logger: { warn: unknown } }).logger as never,
      'warn',
    );
  });

  afterEach(async () => {
    await monitor.stop();
    vi.useRealTimers();
  });

  describe('measureLag', () => {
    it('is the latest offset minus the committed offset', async () => {
      setOffsets(admin, '250', '100');

      await expect(
        monitor.measureLag('feed-fanout-consumer', 'post.created'),
      ).resolves.toBe(150);
      expect(admin.fetchTopicOffsets).toHaveBeenCalledWith('post.created');
      expect(admin.fetchOffsets).toHaveBeenCalledWith({
        groupId: 'feed-fanout-consumer',
        topics: ['post.created'],
      });
    });

    it('sums lag across partitions', async () => {
      admin.fetchTopicOffsets.mockResolvedValue([
        { partition: 0, offset: '50', high: '50', low: '0' },
        { partition: 1, offset: '30', high: '30', low: '0' },
      ]);
      admin.fetchOffsets.mockResolvedValue([
        {
          topic: 'post.created',
          partitions: [
            { partition: 0, offset: '40' },
            { partition: 1, offset: '10' },
          ],
        },
      ]);

      await expect(monitor.measureLag('g', 'post.created')).resolves.toBe(30);
    });

    it('counts no lag for a partition the group has never committed on (it starts at the latest offset)', async () => {
      setOffsets(admin, '250', '-1');

      await expect(monitor.measureLag('g', 'post.created')).resolves.toBe(0);
    });
  });

  describe('scheduled checks', () => {
    it('runs the first check after the initial delay, then every interval, and warns only above the threshold', async () => {
      monitor.watch('feed-fanout-consumer', 'post.created');
      setOffsets(admin, '101', '0'); // lag 101 > 100
      monitor.start();

      await vi.advanceTimersByTimeAsync(LAG_CHECK_INITIAL_DELAY_MS - 1);
      expect(admin.fetchOffsets).not.toHaveBeenCalled();
      await vi.advanceTimersByTimeAsync(1);
      expect(warnSpy).toHaveBeenCalledWith(
        'Consumer group feed-fanout-consumer is 101 messages behind on post.created (warning threshold 100)',
      );

      warnSpy.mockClear();
      setOffsets(admin, '100', '0'); // lag 100 = threshold: not above it
      await vi.advanceTimersByTimeAsync(LAG_CHECK_INTERVAL_MS);
      expect(admin.fetchOffsets).toHaveBeenCalledTimes(2);
      expect(warnSpy).not.toHaveBeenCalled();
    });

    it('checks every watched group', async () => {
      monitor.watch('feed-fanout-consumer', 'post.created');
      monitor.watch('search-indexer-consumer', 'post.created');
      setOffsets(admin, '500', '0');
      monitor.start();

      await vi.advanceTimersByTimeAsync(LAG_CHECK_INITIAL_DELAY_MS);

      expect(warnSpy).toHaveBeenCalledWith(
        expect.stringContaining('feed-fanout-consumer is 500'),
      );
      expect(warnSpy).toHaveBeenCalledWith(
        expect.stringContaining('search-indexer-consumer is 500'),
      );
    });

    it('connects the admin client once and reuses it', async () => {
      monitor.watch('g', 'post.created');
      setOffsets(admin, '0', '0');
      monitor.start();

      await vi.advanceTimersByTimeAsync(
        LAG_CHECK_INITIAL_DELAY_MS + 2 * LAG_CHECK_INTERVAL_MS,
      );

      expect(admin.connect).toHaveBeenCalledTimes(1);
      expect(admin.fetchOffsets).toHaveBeenCalledTimes(3);
    });

    it('when Kafka is down: logs a warning, never throws, and tries again (reconnecting) next interval', async () => {
      monitor.watch('g', 'post.created');
      admin.connect.mockRejectedValueOnce(new Error('ECONNREFUSED'));
      setOffsets(admin, '0', '0');
      monitor.start();

      await vi.advanceTimersByTimeAsync(LAG_CHECK_INITIAL_DELAY_MS);
      expect(warnSpy).toHaveBeenCalledWith(
        'Consumer lag check failed; retrying in 30s: ECONNREFUSED',
      );
      expect(admin.fetchOffsets).not.toHaveBeenCalled();

      await vi.advanceTimersByTimeAsync(LAG_CHECK_INTERVAL_MS);
      expect(admin.connect).toHaveBeenCalledTimes(2);
      expect(admin.fetchOffsets).toHaveBeenCalledTimes(1);
    });

    it('drops a connection that failed mid-check, so the next check reconnects', async () => {
      monitor.watch('g', 'post.created');
      setOffsets(admin, '0', '0');
      admin.fetchOffsets.mockRejectedValueOnce(new Error('Connection error'));
      monitor.start();

      await vi.advanceTimersByTimeAsync(LAG_CHECK_INITIAL_DELAY_MS);
      expect(admin.disconnect).toHaveBeenCalledTimes(1);

      await vi.advanceTimersByTimeAsync(LAG_CHECK_INTERVAL_MS);
      expect(admin.connect).toHaveBeenCalledTimes(2);
    });

    it('never overlaps checks: the next one is scheduled only after a slow one finishes', async () => {
      monitor.watch('g', 'post.created');
      let finishConnect!: () => void;
      admin.connect.mockReturnValueOnce(
        new Promise<void>((resolve) => (finishConnect = resolve)),
      );
      setOffsets(admin, '0', '0');
      monitor.start();

      await vi.advanceTimersByTimeAsync(
        LAG_CHECK_INITIAL_DELAY_MS + 3 * LAG_CHECK_INTERVAL_MS,
      );
      expect(admin.connect).toHaveBeenCalledTimes(1);
      expect(admin.fetchOffsets).not.toHaveBeenCalled();

      finishConnect();
      await vi.advanceTimersByTimeAsync(0);
      expect(admin.fetchOffsets).toHaveBeenCalledTimes(1);
    });

    it('stop() cancels future checks and disconnects the admin client', async () => {
      monitor.watch('g', 'post.created');
      setOffsets(admin, '0', '0');
      monitor.start();
      await vi.advanceTimersByTimeAsync(LAG_CHECK_INITIAL_DELAY_MS);

      await monitor.stop();
      await vi.advanceTimersByTimeAsync(5 * LAG_CHECK_INTERVAL_MS);

      expect(admin.fetchOffsets).toHaveBeenCalledTimes(1);
      expect(admin.disconnect).toHaveBeenCalledTimes(1);
    });
  });
});
