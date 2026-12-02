import { ConfigService } from '@nestjs/config';
import { readPositiveIntConfig } from '../shared/config/read-positive-int-config.js';

// Spec 09 Part 1: authors at or above this follower count are "celebrities" —
// their posts skip per-follower fan-out and are merged into readers' feeds at
// read time instead. Shared by FanoutConsumer (write side) and FeedService
// (read side) so both always agree on who counts as a celebrity.
export const CELEBRITY_FOLLOWER_THRESHOLD_ENV = 'CELEBRITY_FOLLOWER_THRESHOLD';

export function readCelebrityFollowerThreshold(
  configService: ConfigService,
): number {
  return readPositiveIntConfig(configService, CELEBRITY_FOLLOWER_THRESHOLD_ENV);
}

export function celebrityPostsKey(authorId: string): string {
  return `celebrity_posts:${authorId}`;
}
