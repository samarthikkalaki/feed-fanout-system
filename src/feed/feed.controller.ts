import { Controller, Get, Query } from '@nestjs/common';
import { GetFeedDto } from './dto/get-feed.dto.js';
import { FeedItem, FeedService } from './feed.service.js';

@Controller('feed')
export class FeedController {
  constructor(private readonly feedService: FeedService) {}

  @Get()
  getFeed(@Query() query: GetFeedDto): Promise<FeedItem[]> {
    return this.feedService.getFeed(query.userId, query.limit, query.offset);
  }
}
