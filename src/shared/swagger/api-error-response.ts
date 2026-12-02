import { ApiResponse } from '@nestjs/swagger';

// Documentation only (spec 10 Part 2): describes the error bodies Nest already
// returns, with no effect on runtime behavior. Built-in HttpException
// subclasses (NotFoundException, ValidationPipe's BadRequestException, ...)
// return { message, error, statusCode }; ValidationPipe's message is an array
// of rule violations. A plain HttpException(message, status), as the rate
// limiter throws, returns { statusCode, message } with no `error` field.
const ERROR_BODY_SCHEMA = {
  type: 'object',
  properties: {
    message: {
      oneOf: [{ type: 'string' }, { type: 'array', items: { type: 'string' } }],
    },
    error: { type: 'string' },
    statusCode: { type: 'integer' },
  },
  required: ['message', 'statusCode'],
};

export interface ErrorExample {
  summary: string;
  value: Record<string, unknown>;
}

export function errorBody(
  statusCode: number,
  error: string,
  message: string | string[],
): Record<string, unknown> {
  return { message, error, statusCode };
}

export function ApiErrorResponse(
  status: number,
  description: string,
  examples: Record<string, ErrorExample>,
): MethodDecorator & ClassDecorator {
  return ApiResponse({
    status,
    description,
    content: {
      'application/json': { schema: ERROR_BODY_SCHEMA, examples },
    },
  });
}

// 503 from the global PrismaExceptionFilter, shared by every endpoint that
// reads or writes Postgres.
export function ApiPostgresUnavailableResponse(): MethodDecorator &
  ClassDecorator {
  return ApiErrorResponse(503, 'Postgres is unreachable', {
    postgresDown: {
      summary: 'Postgres is unreachable',
      value: errorBody(
        503,
        'Service Unavailable',
        'Database is temporarily unavailable',
      ),
    },
  });
}
