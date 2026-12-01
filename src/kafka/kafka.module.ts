import { Module } from '@nestjs/common';
import { RedisModule } from '../redis/redis.module.js';
import { KafkaService } from './kafka.service.js';
import { ResilientProcessor } from './resilient-processor.js';

@Module({
  // RedisModule backs ResilientProcessor's idempotency keys (spec 09 Part 2).
  imports: [RedisModule],
  providers: [KafkaService, ResilientProcessor],
  exports: [KafkaService, ResilientProcessor],
})
export class KafkaModule {}
