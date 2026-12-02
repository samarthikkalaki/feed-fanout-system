import { ApiProperty } from '@nestjs/swagger';

// Documentation only: the shape of the Prisma User row the endpoints return.
export class UserResponseDto {
  @ApiProperty({
    format: 'uuid',
    example: '9a1c4f7d-2b3e-4c5a-8d6f-0e1b2c3d4e5f',
  })
  id!: string;

  @ApiProperty({ example: 'ada_lovelace' })
  username!: string;

  @ApiProperty({
    description:
      'Denormalized follower count, kept in sync on every follow write',
    type: 'integer',
    example: 0,
  })
  followerCount!: number;

  // A Date in code (the Prisma row), serialized to an ISO string in JSON.
  @ApiProperty({
    type: 'string',
    format: 'date-time',
    example: '2026-12-02T10:15:30.000Z',
  })
  createdAt!: Date;
}
