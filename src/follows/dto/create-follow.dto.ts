import { ApiProperty } from '@nestjs/swagger';
import { IsNotEmpty, IsUUID } from 'class-validator';

export class CreateFollowDto {
  @ApiProperty({
    description: 'The user who follows',
    format: 'uuid',
    example: '3f2b8c1e-6d4a-4e8b-9c2f-1a7d5e0b9c41',
  })
  @IsUUID()
  @IsNotEmpty()
  followerId!: string;

  @ApiProperty({
    description: 'The user being followed; must differ from followerId',
    format: 'uuid',
    example: '9a1c4f7d-2b3e-4c5a-8d6f-0e1b2c3d4e5f',
  })
  @IsUUID()
  @IsNotEmpty()
  followingId!: string;
}
