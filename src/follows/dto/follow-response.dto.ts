import { ApiProperty } from '@nestjs/swagger';

// Documentation only: the shape of the Prisma Follow row POST /follows returns.
export class FollowResponseDto {
  @ApiProperty({
    format: 'uuid',
    example: '3f2b8c1e-6d4a-4e8b-9c2f-1a7d5e0b9c41',
  })
  followerId!: string;

  @ApiProperty({
    format: 'uuid',
    example: '9a1c4f7d-2b3e-4c5a-8d6f-0e1b2c3d4e5f',
  })
  followingId!: string;
}

// Documentation only: FollowsService's FollowersSummary.
export class FollowersResponseDto {
  @ApiProperty({ type: 'integer', example: 1 })
  followerCount!: number;

  @ApiProperty({
    type: [String],
    format: 'uuid',
    example: ['3f2b8c1e-6d4a-4e8b-9c2f-1a7d5e0b9c41'],
  })
  followerIds!: string[];
}
