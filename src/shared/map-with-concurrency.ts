// Runs `fn` over `items` with at most `limit` calls in flight at once (spec 09
// Part 3's concurrency cap), and reports every outcome like
// Promise.allSettled, in input order. A small internal helper rather than a
// dependency such as p-limit, per ai-workflow-rules.md.
export async function mapSettledWithConcurrency<T, R>(
  items: readonly T[],
  limit: number,
  fn: (item: T) => Promise<R>,
): Promise<PromiseSettledResult<R>[]> {
  if (!Number.isInteger(limit) || limit < 1) {
    throw new Error(
      `concurrency limit must be a positive integer, got ${limit}`,
    );
  }

  const results: PromiseSettledResult<R>[] = [];
  let nextIndex = 0;

  // Each worker takes the next unstarted item as soon as its previous one
  // settles, so exactly min(limit, remaining) calls are in flight.
  async function worker(): Promise<void> {
    while (nextIndex < items.length) {
      const index = nextIndex++;
      try {
        results[index] = { status: 'fulfilled', value: await fn(items[index]) };
      } catch (reason) {
        results[index] = { status: 'rejected', reason };
      }
    }
  }

  await Promise.all(
    Array.from({ length: Math.min(limit, items.length) }, () => worker()),
  );
  return results;
}
