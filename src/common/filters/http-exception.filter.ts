import {
  ExceptionFilter,
  Catch,
  ArgumentsHost,
  HttpException,
  HttpStatus,
  BadRequestException,
  Logger,
} from '@nestjs/common';
import { FastifyReply, FastifyRequest } from 'fastify';
import { runWithLogContext } from '../../infrastructure/logging/log-context';
import { requestLogContext, requestPath, requestRoute } from '../../infrastructure/logging/request-logging';

const JSON_PARSE_ERROR = /\b(in|after) JSON\b|JSON input|not valid JSON/;

function clientErrorStatus(exception: unknown): number | null {
  if (exception instanceof HttpException || !(exception instanceof Error)) return null;
  const status = (exception as { statusCode?: unknown }).statusCode;
  return typeof status === 'number' && status >= 400 && status < 500 ? status : null;
}

/**
 * D2-22b: ids are uuid columns. A value that is not a UUID (an id in the path, a filter, a cursor or a body) reaches
 * PostgreSQL as the caller's mistake: Prisma raises P2023, a raw query P2010 with 22P02 "invalid input syntax for type
 * uuid". Both answer 400 INVALID_ID, never a 500. A missing ::uuid cast (42883) is a fault of ours and stays a 500.
 */
export function isInvalidUuid(exception: unknown): boolean {
  const e = exception as { code?: unknown; meta?: { code?: unknown; message?: unknown } } | null;
  if (e?.code === 'P2023') return true;
  return e?.code === 'P2010' && e.meta?.code === '22P02' && /type uuid/.test(String(e.meta?.message ?? ''));
}

@Catch()
export class HttpExceptionFilter implements ExceptionFilter {
  private readonly logger = new Logger(HttpExceptionFilter.name);

  catch(exception: unknown, host: ArgumentsHost) {
    const ctx = host.switchToHttp();
    const response = ctx.getResponse<FastifyReply>();
    const request = ctx.getRequest<FastifyRequest>();

    // Fastify and its plugins raise their own errors for a client's mistake: too large, bad media type, empty JSON
    if (isInvalidUuid(exception)) exception = new BadRequestException({ error: 'INVALID_ID', message: 'An id in the request is not valid' });
    const clientStatus = clientErrorStatus(exception);
    const status =
      exception instanceof HttpException
        ? exception.getStatus()
        : clientStatus ?? HttpStatus.INTERNAL_SERVER_ERROR;

    const exceptionResponse =
      exception instanceof HttpException ? exception.getResponse() : null;

    let errorCode = 'INTERNAL_SERVER_ERROR';
    let errorMessage = 'An unexpected error occurred';
    let details: any = null;

    if (clientStatus) {
      errorCode = (exception as { code?: string }).code ?? 'BAD_REQUEST';
      errorMessage = (exception as Error).message;
    }

    if (typeof exceptionResponse === 'string') {
      errorMessage = exceptionResponse;
    } else if (
      typeof exceptionResponse === 'object' &&
      exceptionResponse !== null
    ) {
      const respObj = exceptionResponse as Record<string, any>;
      errorMessage = respObj.message || errorMessage;
      errorCode = respObj.error || (status === 404 ? 'NOT_FOUND' : 'BAD_REQUEST');
      details = respObj.message && Array.isArray(respObj.message) ? respObj.message : respObj.details || null;
    }

    const path = requestPath(request);
    // Nest's unknown-route message is "Cannot GET <url>", query string included
    let message = (Array.isArray(errorMessage) ? errorMessage.join(', ') : String(errorMessage)).split(request.url).join(path);
    // A JSON parse error quotes the body it failed on, and that body can hold a password
    if (status === 400 && JSON_PARSE_ERROR.test(message)) {
      message = 'Request body is not valid JSON';
    }
    const logContext = requestLogContext(request);

    runWithLogContext(logContext, () => {
      const fields = { method: request.method, statusCode: status, route: requestRoute(request), errorCode };
      if (status < 500) {
        this.logger.warn(fields, message);
      } else if (exception instanceof HttpException || !(exception instanceof Error)) {
        this.logger.error(fields, message);
      } else {
        // Internal detail for the log only; the client gets the generic message (AGENT.md §3.9)
        this.logger.error({ ...fields, err: exception }, exception.message);
      }
    });

    response.status(status).send({
      success: false,
      error: {
        code: errorCode,
        message,
        details,
      },
      timestamp: new Date().toISOString(),
      path,
      requestId: logContext.traceId,
    });
  }
}
