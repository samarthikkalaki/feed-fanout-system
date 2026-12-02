import {
  Body,
  Controller,
  Get,
  Param,
  Post as HttpPost,
  UseGuards,
} from '@nestjs/common';
import { RateLimitGuard } from '../common/rate-limiter/rate-limit.guard.js';
import { Post } from '../generated/prisma/client.js';
import { CreatePostDto } from './dto/create-post.dto.js';
import { PostsService } from './posts.service.js';

@Controller('posts')
export class PostsController {
  constructor(private readonly postsService: PostsService) {}

  @HttpPost()
  @UseGuards(RateLimitGuard)
  createPost(@Body() dto: CreatePostDto): Promise<Post> {
    return this.postsService.createPost(dto);
  }

  @Get(':id')
  findById(@Param('id') id: string): Promise<Post> {
    return this.postsService.findById(id);
  }
}
