import { NestFactory } from '@nestjs/core';
import { FastifyAdapter, NestFastifyApplication } from '@nestjs/platform-fastify';
import { BadRequestException, ValidationError, ValidationPipe, Logger } from '@nestjs/common';
import { SwaggerModule, DocumentBuilder } from '@nestjs/swagger';
import { ConfigService } from '@nestjs/config';
import { Logger as PinoNestLogger } from 'nestjs-pino';
import fastifyHelmet from '@fastify/helmet';
import fastifyCors from '@fastify/cors';
import fastifyCookie from '@fastify/cookie';
import { AppModule } from './app.module';
import { HttpExceptionFilter } from './common/filters/http-exception.filter';
import { TransformInterceptor } from './common/interceptors/transform.interceptor';
import { ERROR_CODES } from './common/constants/business.constants';
import { SERVICE_METADATA } from './common/constants/service.constant';
import { assertRequiredSecrets } from './common/utils/required-secrets.util';
import { assertCorsConfig, corsOrigin, helmetOptions, registerNoStore, trustProxyHops } from './common/utils/http-security.util';
import { logFatalCrashes, rootLogger, useJsonLoggerFromBoot } from './infrastructure/logging/logger.config';
import { registerRequestLogging } from './infrastructure/logging/request-logging';
import { registerZippedBodies } from './common/utils/zipped-body.util';

// The connector sends Tally's replies and exports as they are, up to 5 MB of XML in one body (connector protocol sections 5 and 10)
const BODY_LIMIT_BYTES = 8 * 1024 * 1024;

const flatten = (errors: ValidationError[], prefix = ''): string[] =>
  errors.flatMap((e) => [
    ...Object.values(e.constraints ?? {}).map((m) => (prefix ? `${prefix}.${m}` : m)),
    ...flatten(e.children ?? [], prefix ? `${prefix}.${e.property}` : e.property),
  ]);

async function bootstrap() {
  logFatalCrashes();
  useJsonLoggerFromBoot();
  assertRequiredSecrets();
  assertCorsConfig();

  const logger = new Logger('TallySyncService');
  const fastifyAdapter = new FastifyAdapter({
    logger: false,
    trustProxy: trustProxyHops(),
    bodyLimit: BODY_LIMIT_BYTES,
  });

  registerRequestLogging(fastifyAdapter.getInstance());
  registerNoStore(fastifyAdapter.getInstance());
  registerZippedBodies(fastifyAdapter.getInstance());

  // abortOnError off: a refused start rejects here and exits with code 1.
  const app = await NestFactory.create<NestFastifyApplication>(AppModule, fastifyAdapter, { bufferLogs: true, abortOnError: false });
  app.useLogger(app.get(PinoNestLogger));

  const configService = app.get(ConfigService);
  const port = configService.get<number>('PORT', SERVICE_METADATA.port);

  await app.register(fastifyHelmet as any, helmetOptions());
  await app.register(fastifyCors as any, {
    origin: corsOrigin(),
    credentials: true,
    methods: ['GET', 'HEAD', 'PUT', 'PATCH', 'POST', 'DELETE', 'OPTIONS'],
    exposedHeaders: ['X-Request-Id'],
  });
  await app.register(fastifyCookie as any, {
    secret: configService.getOrThrow<string>('COOKIE_SECRET'),
  });

  app.useGlobalPipes(
    new ValidationPipe({
      whitelist: true,
      forbidNonWhitelisted: true,
      transform: true,
      // api-specification.md section 10: a body or query that does not match is VALIDATION_FAILED
      exceptionFactory: (errors) => {
        const details = flatten(errors);
        return new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: details.join(', ') || 'The request does not match.', details });
      },
    }),
  );

  app.useGlobalFilters(new HttpExceptionFilter());
  app.useGlobalInterceptors(new TransformInterceptor());
  app.enableShutdownHooks();

  // The API description at /docs only when SWAGGER_ENABLED=true (0.2.0 piece 12): off by default, in every environment
  if (process.env.SWAGGER_ENABLED === 'true') {
    const config = new DocumentBuilder()
      .setTitle('Choice ERP: Tally Sync Service')
      .setDescription('Queue, conversion and console for the Tally books; the Tally connector’s protocol')
      .setVersion(SERVICE_METADATA.version)
      .addBearerAuth()
      .addCookieAuth('access_token')
      .build();
    const document = SwaggerModule.createDocument(app, config);
    SwaggerModule.setup('docs', app, document);
  }

  await app.listen(port, '0.0.0.0');
  logger.log(`tally-sync-service running on port ${port} [Fastify Engine]`);
}

bootstrap().catch((err: Error) => {
  rootLogger().fatal({ context: 'Bootstrap' }, `Refused to start: ${err.message}`);
  process.exit(1);
});
