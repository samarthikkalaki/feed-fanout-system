import { Controller, Get, Query } from '@nestjs/common';
import { ApiOkResponse, ApiOperation, ApiTags } from '@nestjs/swagger';
import {
  ApiErrorResponse,
  errorBody,
} from '../shared/swagger/api-error-response.js';
import { SearchPostsDto } from './dto/search-posts.dto.js';
import { SearchResultResponseDto } from './dto/search-result-response.dto.js';
import { SearchService } from './search.service.js';

@ApiTags('search')
@Controller('search')
export class SearchController {
  constructor(private readonly searchService: SearchService) {}

  @Get()
  @ApiOperation({
    summary: 'Full-text search over post content',
    description:
      'Queries Elasticsearch only (no Postgres access). Posts are indexed ' +
      'asynchronously after creation, so a new post becomes searchable after a short delay.',
  })
  @ApiOkResponse({ type: [SearchResultResponseDto] })
  @ApiErrorResponse(400, 'Invalid query parameters', {
    validation: {
      summary: 'Blank (whitespace-only) q',
      value: errorBody(400, 'Bad Request', ['q should not be empty']),
    },
  })
  @ApiErrorResponse(500, 'Elasticsearch is unreachable', {
    elasticsearchDown: {
      summary: 'Elasticsearch is unreachable',
      value: errorBody(500, 'Internal Server Error', 'Failed to search posts'),
    },
  })
  search(@Query() query: SearchPostsDto): Promise<SearchResultResponseDto[]> {
    return this.searchService.search(query.q, query.limit);
  }
}
