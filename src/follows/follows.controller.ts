import { Body, Controller, Get, Param, Post } from '@nestjs/common';
import {
  ApiCreatedResponse,
  ApiOkResponse,
  ApiOperation,
  ApiParam,
  ApiTags,
} from '@nestjs/swagger';
import {
  ApiErrorResponse,
  ApiPostgresUnavailableResponse,
  errorBody,
} from '../shared/swagger/api-error-response.js';
import { CreateFollowDto } from './dto/create-follow.dto.js';
import {
  FollowersResponseDto,
  FollowResponseDto,
} from './dto/follow-response.dto.js';
import { FollowsService } from './follows.service.js';

@ApiTags('follows')
@Controller()
export class FollowsController {
  constructor(private readonly followsService: FollowsService) {}

  @Post('follows')
  @ApiOperation({
    summary: 'Follow a user',
    description:
      "Creates the follow and increments the followed user's followerCount in one transaction.",
  })
  @ApiCreatedResponse({ type: FollowResponseDto })
  @ApiErrorResponse(400, 'Invalid body, a self-follow, or an existing follow', {
    validation: {
      summary: 'Malformed ids',
      value: errorBody(400, 'Bad Request', [
        'followerId must be a UUID',
        'followingId must be a UUID',
      ]),
    },
    selfFollow: {
      summary: 'Following yourself',
      value: errorBody(400, 'Bad Request', 'Cannot follow yourself'),
    },
    duplicate: {
      summary: 'Already following',
      value: errorBody(
        400,
        'Bad Request',
        '3f2b8c1e-6d4a-4e8b-9c2f-1a7d5e0b9c41 already follows 9a1c4f7d-2b3e-4c5a-8d6f-0e1b2c3d4e5f',
      ),
    },
  })
  @ApiErrorResponse(404, 'The follower or the followed user does not exist', {
    notFound: {
      summary: 'Unknown user',
      value: errorBody(
        404,
        'Not Found',
        'User 9a1c4f7d-2b3e-4c5a-8d6f-0e1b2c3d4e5f not found',
      ),
    },
  })
  @ApiPostgresUnavailableResponse()
  createFollow(@Body() dto: CreateFollowDto): Promise<FollowResponseDto> {
    return this.followsService.createFollow(dto);
  }

  @Get('users/:id/followers')
  @ApiOperation({ summary: "List a user's followers" })
  @ApiParam({
    name: 'id',
    description: 'User id',
    example: '9a1c4f7d-2b3e-4c5a-8d6f-0e1b2c3d4e5f',
  })
  @ApiOkResponse({ type: FollowersResponseDto })
  @ApiErrorResponse(404, 'No user with this id', {
    notFound: {
      summary: 'Unknown user',
      value: errorBody(
        404,
        'Not Found',
        'User 9a1c4f7d-2b3e-4c5a-8d6f-0e1b2c3d4e5f not found',
      ),
    },
  })
  @ApiPostgresUnavailableResponse()
  getFollowers(@Param('id') id: string): Promise<FollowersResponseDto> {
    return this.followsService.getFollowers(id);
  }
}
