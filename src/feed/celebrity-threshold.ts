import { ConfigService } from '@nestjs/config';

// Spec 09 Part 1: authors at or above this follower count are "celebrities" —
// their posts skip per-follower fan-out and are merged into readers' feeds at
// read time instead. Shared by FanoutConsumer (write side) and FeedService
// (read side) so both always agree on who counts as a celebrity.
export const CELEBRITY_FOLLOWER_THRESHOLD_ENV = 'CELEBRITY_FOLLOWER_THRESHOLD';

export function readCelebrityFollowerThreshold(configService: ConfigService): number {
  return readPositiveIntConfig(configService, CELEBRITY_FOLLOWER_THRESHOLD_ENV);
}

// Reads a required positive-integer env var; refuses to boot otherwise.
export function readPositiveIntConfig(configService: ConfigService, name: string): number {
  const value = configService.getOrThrow<string>(name);
  const parsed = Number(value);
  if (!Number.isInteger(parsed) || parsed < 1) {
    throw new Error(`${name} must be a positive integer, got "${value}"`);
  }
  return parsed;
}

export function celebrityPostsKey(authorId: string): string {
  return `celebrity_posts:${authorId}`;
}
