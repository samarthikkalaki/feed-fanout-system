import { Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { NestFactory } from '@nestjs/core';
import { DocumentBuilder, SwaggerModule } from '@nestjs/swagger';
import { configureApp } from './app-setup.js';
import { AppModule } from './app.module.js';

async function bootstrap() {
  const logger = new Logger('Bootstrap');
  const app = await NestFactory.create(AppModule);
  const configService = app.get(ConfigService);

  configureApp(app);
  // Run onModuleDestroy on SIGINT/SIGTERM (e.g. Ctrl+C), so the Kafka
  // consumers leave their groups and the clients disconnect cleanly instead
  // of lingering until the broker's session timeout.
  app.enableShutdownHooks();

  // API docs (spec 10 Part 2): Swagger UI at GET /docs, the OpenAPI JSON at
  // GET /docs-json. Documentation only; no effect on routing or validation.
  const swaggerConfig = new DocumentBuilder()
    .setTitle('Feed Fan-Out API')
    .setDescription(
      'Backend-only feed fan-out system: users and follows, posts published ' +
        'to Kafka, per-user Redis feeds with read-time celebrity merge, and ' +
        'Elasticsearch full-text search.',
    )
    .setVersion('1.0')
    .build();
  SwaggerModule.setup(
    'docs',
    app,
    SwaggerModule.createDocument(app, swaggerConfig),
  );

  const port = configService.get<string>('PORT') ?? 3000;
  await app.listen(port);
  logger.log(`Application is running on port ${port}`);
}
await bootstrap();
