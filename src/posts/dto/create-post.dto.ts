import { ApiProperty } from '@nestjs/swagger';
import { IsNotEmpty, IsString, IsUUID, MaxLength } from 'class-validator';

export class CreatePostDto {
  @ApiProperty({
    description: 'The posting user; must exist',
    format: 'uuid',
    example: '9a1c4f7d-2b3e-4c5a-8d6f-0e1b2c3d4e5f',
  })
  @IsUUID()
  @IsNotEmpty()
  authorId!: string;

  @ApiProperty({
    description: 'Post text',
    maxLength: 500,
    example: 'Shipping the fan-out consumer today #kafka',
  })
  @IsString()
  @IsNotEmpty()
  @MaxLength(500)
  content!: string;
}
