import { INestApplication, ValidationPipe } from '@nestjs/common';

// Request-pipeline setup shared by main.ts and the E2E suite (spec 10
// Part 3), so the tests exercise the same validation as the real server.
export function configureApp(app: INestApplication): void {
  app.useGlobalPipes(new ValidationPipe({ whitelist: true, transform: true }));
}
