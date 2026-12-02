import { ApiProperty } from '@nestjs/swagger';
import { IsNotEmpty, IsString } from 'class-validator';

export class CreateUserDto {
  @ApiProperty({ description: 'Unique username', example: 'ada_lovelace' })
  @IsString()
  @IsNotEmpty()
  username!: string;
}
