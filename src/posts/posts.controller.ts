import {
  Body,
  Controller,
  Get,
  Param,
  Post as HttpPost,
  UseGuards,
} from '@nestjs/common';
import {
  ApiCreatedResponse,
  ApiOkResponse,
  ApiOperation,
  ApiParam,
  ApiTags,
} from '@nestjs/swagger';
import { RateLimitGuard } from '../common/rate-limiter/rate-limit.guard.js';
import {
  ApiErrorResponse,
  ApiPostgresUnavailableResponse,
  errorBody,
} from '../shared/swagger/api-error-response.js';
import { CreatePostDto } from './dto/create-post.dto.js';
import { PostResponseDto } from './dto/post-response.dto.js';
import { PostsService } from './posts.service.js';

@ApiTags('posts')
@Controller('posts')
export class PostsController {
  constructor(private readonly postsService: PostsService) {}

  @HttpPost()
  @UseGuards(RateLimitGuard)
  @ApiOperation({
    summary: 'Create a post',
    description:
      'Stores the post in Postgres and publishes post.created to Kafka; ' +
      'fan-out to follower feeds and search indexing happen asynchronously. ' +
      'If the Kafka publish fails, the post is still created (201) and the failure is logged. ' +
      'Rate limited per authorId (fixed window, RATE_LIMIT_POSTS_MAX per ' +
      'RATE_LIMIT_POSTS_WINDOW_SECONDS); the limiter lets requests through if Redis is down.',
  })
  @ApiCreatedResponse({ type: PostResponseDto })
  @ApiErrorResponse(400, 'Invalid body', {
    validation: {
      summary: 'Malformed authorId, content too long',
      value: errorBody(400, 'Bad Request', [
        'authorId must be a UUID',
        'content must be shorter than or equal to 500 characters',
      ]),
    },
  })
  @ApiErrorResponse(404, 'The author does not exist', {
    notFound: {
      summary: 'Unknown author',
      value: errorBody(
        404,
        'Not Found',
        'User 9a1c4f7d-2b3e-4c5a-8d6f-0e1b2c3d4e5f not found',
      ),
    },
  })
  @ApiErrorResponse(
    429,
    'The author has hit the post rate limit for the current window. ' +
      'This body has no `error` field.',
    {
      rateLimited: {
        summary: 'Rate limit exceeded',
        value: {
          statusCode: 429,
          message:
            'Rate limit exceeded: at most 5 posts per 60 seconds. Try again in 42 seconds.',
        },
      },
    },
  )
  @ApiPostgresUnavailableResponse()
  createPost(@Body() dto: CreatePostDto): Promise<PostResponseDto> {
    return this.postsService.createPost(dto);
  }

  @Get(':id')
  @ApiOperation({ summary: 'Get a post by id' })
  @ApiParam({
    name: 'id',
    description: 'Post id',
    example: 'c7e2a9b4-5f1d-4a3c-8e6b-2d9f0a1b3c5e',
  })
  @ApiOkResponse({ type: PostResponseDto })
  @ApiErrorResponse(404, 'No post with this id', {
    notFound: {
      summary: 'Unknown post',
      value: errorBody(
        404,
        'Not Found',
        'Post c7e2a9b4-5f1d-4a3c-8e6b-2d9f0a1b3c5e not found',
      ),
    },
  })
  @ApiPostgresUnavailableResponse()
  findById(@Param('id') id: string): Promise<PostResponseDto> {
    return this.postsService.findById(id);
  }
}
