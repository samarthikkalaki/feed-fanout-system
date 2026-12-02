import { ApiProperty } from '@nestjs/swagger';

// Documentation only: the shape of the Prisma Post row the endpoints return.
export class PostResponseDto {
  @ApiProperty({
    format: 'uuid',
    example: 'c7e2a9b4-5f1d-4a3c-8e6b-2d9f0a1b3c5e',
  })
  id!: string;

  @ApiProperty({
    format: 'uuid',
    example: '9a1c4f7d-2b3e-4c5a-8d6f-0e1b2c3d4e5f',
  })
  authorId!: string;

  @ApiProperty({ example: 'Shipping the fan-out consumer today #kafka' })
  content!: string;

  // A Date in code (the Prisma row), serialized to an ISO string in JSON.
  @ApiProperty({
    type: 'string',
    format: 'date-time',
    example: '2026-12-02T10:16:02.000Z',
  })
  createdAt!: Date;
}
