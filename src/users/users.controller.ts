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
import { CreateUserDto } from './dto/create-user.dto.js';
import { UserResponseDto } from './dto/user-response.dto.js';
import { UsersService } from './users.service.js';

@ApiTags('users')
@Controller('users')
export class UsersController {
  constructor(private readonly usersService: UsersService) {}

  @Post()
  @ApiOperation({ summary: 'Create a user' })
  @ApiCreatedResponse({ type: UserResponseDto })
  @ApiErrorResponse(400, 'Invalid body, or the username is taken', {
    validation: {
      summary: 'Missing or empty username',
      value: errorBody(400, 'Bad Request', [
        'username should not be empty',
        'username must be a string',
      ]),
    },
    duplicate: {
      summary: 'Username already taken',
      value: errorBody(
        400,
        'Bad Request',
        'Username "ada_lovelace" is already taken',
      ),
    },
  })
  @ApiPostgresUnavailableResponse()
  createUser(@Body() dto: CreateUserDto): Promise<UserResponseDto> {
    return this.usersService.createUser(dto);
  }

  @Get(':id')
  @ApiOperation({ summary: 'Get a user by id' })
  @ApiParam({
    name: 'id',
    description: 'User id',
    example: '9a1c4f7d-2b3e-4c5a-8d6f-0e1b2c3d4e5f',
  })
  @ApiOkResponse({ type: UserResponseDto })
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
  findById(@Param('id') id: string): Promise<UserResponseDto> {
    return this.usersService.findById(id);
  }
}
