import { describe, expect, it } from 'vitest';
import { mapSettledWithConcurrency } from './map-with-concurrency.js';

// Each call stays pending until the test releases it, so the number of calls
// in flight at any moment can be observed exactly.
function controllableTask() {
  let inFlight = 0;
  let peak = 0;
  const pending: Array<() => void> = [];
  const started: number[] = [];

  const fn = (item: number) =>
    new Promise<number>((resolve, reject) => {
      inFlight += 1;
      peak = Math.max(peak, inFlight);
      started.push(item);
      pending.push(() => {
        inFlight -= 1;
        if (item < 0) reject(new Error(`bad ${item}`));
        else resolve(item * 10);
      });
    });

  async function releaseOne() {
    pending.shift()!();
    await new Promise((resolve) => setImmediate(resolve));
  }

  return {
    fn,
    releaseOne,
    stats: () => ({ inFlight, peak, started: [...started] }),
  };
}

async function flush() {
  await new Promise((resolve) => setImmediate(resolve));
}

describe('mapSettledWithConcurrency', () => {
  it('never has more than `limit` calls in flight, and starts the next one as soon as a slot frees up', async () => {
    const task = controllableTask();
    const items = Array.from({ length: 25 }, (_, index) => index);

    const done = mapSettledWithConcurrency(items, 3, task.fn);
    await flush();
    expect(task.stats()).toMatchObject({ inFlight: 3, started: [0, 1, 2] });

    await task.releaseOne();
    expect(task.stats()).toMatchObject({ inFlight: 3, started: [0, 1, 2, 3] });

    for (let i = 0; i < 24; i++) {
      await task.releaseOne();
      expect(task.stats().inFlight).toBeLessThanOrEqual(3);
    }

    await done;
    expect(task.stats().peak).toBe(3);
    expect(task.stats().started).toEqual(items);
  });

  it('returns every outcome in input order, including rejections, without stopping early', async () => {
    const results = await mapSettledWithConcurrency(
      [1, -2, 3],
      2,
      async (item) => {
        if (item < 0) throw new Error(`bad ${item}`);
        return item * 10;
      },
    );

    expect(results).toEqual([
      { status: 'fulfilled', value: 10 },
      { status: 'rejected', reason: new Error('bad -2') },
      { status: 'fulfilled', value: 30 },
    ]);
  });

  it('runs everything at once when there are fewer items than the limit', async () => {
    const task = controllableTask();

    const done = mapSettledWithConcurrency([1, 2], 10, task.fn);
    await flush();
    expect(task.stats().inFlight).toBe(2);

    await task.releaseOne();
    await task.releaseOne();
    await expect(done).resolves.toHaveLength(2);
  });

  it('resolves to [] for no items', async () => {
    await expect(
      mapSettledWithConcurrency([], 3, async () => 1),
    ).resolves.toEqual([]);
  });

  it.each([0, -1, 1.5])('rejects an invalid limit (%s)', async (limit) => {
    await expect(
      mapSettledWithConcurrency([1], limit, async () => 1),
    ).rejects.toThrow('concurrency limit must be a positive integer');
  });
});
