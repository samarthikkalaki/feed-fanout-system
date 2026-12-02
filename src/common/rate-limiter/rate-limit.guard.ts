import { CanActivate, ExecutionContext, HttpException, HttpStatus, Injectable, Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { RedisService } from '../../redis/redis.service.js';

type RateLimitDecision = { allowed: true } | { allowed: false; retryAfterSeconds: number };

// Fixed-window counter per user (spec 08): INCR the user's key on every
// request, set its EXPIRE on the first increment of a window (atomically with
// that INCR since spec 09 Part 4), reject once the count exceeds the limit. A burst of up to 2x the limit across a window
// boundary is an accepted tradeoff of the algorithm, not a gap.
@Injectable()
export class RateLimitGuard implements CanActivate {
  private readonly logger = new Logger(RateLimitGuard.name);
  private readonly maxPosts: number;
  private readonly windowSeconds: number;

  constructor(
    private readonly redis: RedisService,
    configService: ConfigService,
  ) {
    this.maxPosts = parsePositiveInt(configService.getOrThrow<string>('RATE_LIMIT_POSTS_MAX'), 'RATE_LIMIT_POSTS_MAX');
    this.windowSeconds = parsePositiveInt(
      configService.getOrThrow<string>('RATE_LIMIT_POSTS_WINDOW_SECONDS'),
      'RATE_LIMIT_POSTS_WINDOW_SECONDS',
    );
  }

  async canActivate(context: ExecutionContext): Promise<boolean> {
    // Guards run before ValidationPipe, so the body is still unvalidated here.
    // A missing/non-string authorId is let through untouched — ValidationPipe
    // rejects it with a 400 right after, and there's no user to count against.
    const request = context.switchToHttp().getRequest<{ body?: { authorId?: unknown } }>();
    const userId = request.body?.authorId;
    if (typeof userId !== 'string' || userId.length === 0) {
      return true;
    }

    let decision: RateLimitDecision;
    try {
      decision = await this.checkAndIncrement(userId);
    } catch (error) {
      // Fail open: the limiter protects fan-out load, it must not become a
      // single point of failure that blocks legitimate posts while Redis is
      // down (same principle as the Kafka publish failure in spec 04).
      this.logger.warn(`Rate limit check failed for user ${userId}; allowing request through`, error);
      return true;
    }

    if (decision.allowed) {
      return true;
    }

    this.logger.warn(`Rate limit hit for user ${userId}; retry in ${decision.retryAfterSeconds}s`);
    throw new HttpException(
      `Rate limit exceeded: at most ${this.maxPosts} posts per ${this.windowSeconds} seconds. ` +
        `Try again in ${decision.retryAfterSeconds} seconds.`,
      HttpStatus.TOO_MANY_REQUESTS,
    );
  }

  private async checkAndIncrement(userId: string): Promise<RateLimitDecision> {
    const key = `ratelimit:posts:${userId}`;

    // One atomic INCR + EXPIRE-on-first-increment (spec 09 Part 4): the key
    // can't be left without a TTL, which would lock the user out for good.
    const count = await this.redis.incrWithExpiry(key, this.windowSeconds);

    if (count <= this.maxPosts) {
      return { allowed: true };
    }

    const ttl = await this.redis.ttl(key);

    // ttl can be 0/-2 if the window expired between INCR and TTL; report at
    // least 1 second rather than "try again in 0 seconds".
    return { allowed: false, retryAfterSeconds: Math.max(ttl, 1) };
  }
}

function parsePositiveInt(value: string, name: string): number {
  const parsed = Number(value);
  if (!Number.isInteger(parsed) || parsed < 1) {
    throw new Error(`${name} must be a positive integer, got "${value}"`);
  }
  return parsed;
}
