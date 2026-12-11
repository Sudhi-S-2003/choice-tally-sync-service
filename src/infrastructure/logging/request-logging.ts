import { FastifyInstance, FastifyRequest } from 'fastify';
import { LogContext, resolveTraceId, runWithLogContext, safeId } from './log-context';
import { rootLogger } from './logger.config';

// The probes and the metrics scrape (N14): repeated every few seconds, never worth a line
const HEALTH_PATHS = new Set(['/', '/healthz', '/readyz', '/metrics']);

const MAX_LOGGED_PATH = 256;

type RequestWithContext = FastifyRequest & { logContext?: LogContext | null };

/** The path without its query string, which can carry a phone number or GSTIN (search). Never log request.url. */
export function requestPath(request: FastifyRequest): string {
  return request.url.split(/[?;]/)[0].slice(0, MAX_LOGGED_PATH);
}

/** The route pattern when one matched, otherwise the bare path. */
export function requestRoute(request: FastifyRequest): string {
  return request.routeOptions?.url ?? requestPath(request);
}

/** Read from the request, not storage: Fastify rejects an oversized body from a stream event, outside the async context. */
export function requestLogContext(request: FastifyRequest): LogContext {
  const holder = request as RequestWithContext;
  holder.logContext ??= {
    traceId: resolveTraceId(request.headers),
    companyId: safeId(request.headers['x-company-id']),
    userId: null,
  };
  return holder.logContext;
}

/** Call once on the Fastify instance, before the app starts. */
export function registerRequestLogging(fastify: FastifyInstance): void {
  fastify.decorateRequest('logContext', null);

  fastify.addHook('onRequest', (request, reply, done) => {
    const context = requestLogContext(request);
    reply.header('X-Request-Id', context.traceId);
    runWithLogContext(context, () => done());
  });

  // onResponse fires from a stream event, outside the context entered above
  fastify.addHook('onResponse', (request, reply, done) => {
    if (!HEALTH_PATHS.has(requestPath(request))) {
      runWithLogContext(requestLogContext(request), () => {
        rootLogger().info(
          {
            context: 'HTTP',
            durationMs: Math.round(reply.elapsedTime * 10) / 10,
            method: request.method,
            statusCode: reply.statusCode,
            route: requestRoute(request),
          },
          'request completed',
        );
      });
    }
    done();
  });
}
