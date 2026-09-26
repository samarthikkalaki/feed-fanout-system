import { Controller, Get, Query } from '@nestjs/common';
import { SearchPostsDto } from './dto/search-posts.dto.js';
import { SearchResult, SearchService } from './search.service.js';

@Controller('search')
export class SearchController {
  constructor(private readonly searchService: SearchService) {}

  @Get()
  search(@Query() query: SearchPostsDto): Promise<SearchResult[]> {
    return this.searchService.search(query.q, query.limit);
  }
}
