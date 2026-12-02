import { Controller, Get, Query } from '@nestjs/common';
import { ApiOkResponse, ApiOperation, ApiTags } from '@nestjs/swagger';
import {
  ApiErrorResponse,
  ApiPostgresUnavailableResponse,
  errorBody,
} from '../shared/swagger/api-error-response.js';
import { FeedItemResponseDto } from './dto/feed-item-response.dto.js';
import { GetFeedDto } from './dto/get-feed.dto.js';
import { FeedService } from './feed.service.js';

@ApiTags('feed')
@Controller('feed')
export class FeedController {
  constructor(private readonly feedService: FeedService) {}

  @Get()
  @ApiOperation({
    summary: "Read a user's feed, newest first",
    description:
      "Reads the user's Redis feed, merges in recent posts from any followed " +
      'celebrity accounts (at or above CELEBRITY_FOLLOWER_THRESHOLD followers), ' +
      'then hydrates the posts from Postgres.',
  })
  @ApiOkResponse({ type: [FeedItemResponseDto] })
  @ApiErrorResponse(400, 'Invalid query parameters', {
    validation: {
      summary: 'Malformed userId, limit out of range',
      value: errorBody(400, 'Bad Request', [
        'userId must be a UUID',
        'limit must not be greater than 50',
      ]),
    },
  })
  @ApiErrorResponse(404, 'No user with this id', {
    notFound: {
      summary: 'Unknown user',
      value: errorBody(
        404,
        'Not Found',
        'User 3f2b8c1e-6d4a-4e8b-9c2f-1a7d5e0b9c41 not found',
      ),
    },
  })
  @ApiErrorResponse(
    500,
    'Redis is unreachable; no partial or empty feed is returned',
    {
      redisDown: {
        summary: 'Redis is unreachable',
        value: errorBody(500, 'Internal Server Error', 'Failed to read feed'),
      },
    },
  )
  @ApiPostgresUnavailableResponse()
  getFeed(@Query() query: GetFeedDto): Promise<FeedItemResponseDto[]> {
    return this.feedService.getFeed(query.userId, query.limit, query.offset);
  }
}
