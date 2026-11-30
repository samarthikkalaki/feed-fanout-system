import { Module } from '@nestjs/common';
import { KafkaModule } from '../kafka/kafka.module.js';
import { PrismaModule } from '../prisma/prisma.module.js';
import { RedisModule } from '../redis/redis.module.js';
import { PostsController } from './posts.controller.js';
import { PostsService } from './posts.service.js';

@Module({
  // RedisModule is here only so Nest can resolve RateLimitGuard's RedisService
  // dependency — guards applied via @UseGuards are instantiated in the
  // controller's module. PostsService itself never touches Redis.
  imports: [PrismaModule, KafkaModule, RedisModule],
  controllers: [PostsController],
  providers: [PostsService],
  exports: [PostsService],
})
export class PostsModule {}
