import { Logger } from '@nestjs/common';
import { Logger as PinoNestLogger, Params, PinoLogger } from 'nestjs-pino';
import { pino, DestinationStream, Logger as PinoInstance } from 'pino';
import { SERVICE_METADATA } from '../../common/constants/service.constant';
import { currentLogContext } from './log-context';

const LOG_LEVELS = ['fatal', 'error', 'warn', 'info', 'debug', 'trace', 'silent'];

const REDACTED_HEADERS = ['authorization', 'cookie', 'set-cookie', 'x-access-token', 'x-refresh-token', 'x-remember-me'];

function logLevel(): string {
  const level = process.env.LOG_LEVEL ?? 'info';
  return LOG_LEVELS.includes(level) ? level : 'info';
}

function destination(): DestinationStream {
  if (process.env.NODE_ENV === 'development') {
    try {
      // devDependency, so it is required here and never reached outside development
      return require('pino-pretty')({ sync: true, translateTime: 'SYS:HH:MM:ss', ignore: 'pid,service,servicePort,version,env' });
    } catch {
      // Not installed: JSON is still correct
    }
  }
  // Synchronous: an async buffer can lose the last lines in a crash. Alloy reads stdout; never add a Loki transport here.
  return pino.destination({ dest: 1, sync: true });
}

let root: PinoInstance | undefined;

/** The one pino instance of the process. First called after ConfigModule has loaded .env, never at import time. */
export function rootLogger(): PinoInstance {
  root ??= pino(
    {
      level: logLevel(),
      base: {
        pid: process.pid,
        service: SERVICE_METADATA.name,
        servicePort: Number(process.env.PORT) || SERVICE_METADATA.port,
        version: SERVICE_METADATA.version,
        env: process.env.NODE_ENV ?? 'unset',
      },
      timestamp: pino.stdTimeFunctions.isoTime,
      formatters: { level: (label) => ({ level: label }) },
      // Runs for every line, so the fields are there whichever logger wrote it. Grafana depends on these names.
      mixin: () => {
        const context = currentLogContext();
        return {
          traceId: context?.traceId ?? null,
          companyId: context?.companyId ?? null,
          userId: context?.userId ?? null,
          context: null,
        };
      },
      // Headers are not logged at all today; this is the backstop if someone logs a request object
      redact: {
        paths: REDACTED_HEADERS.flatMap((header) => [`headers["${header}"]`, `*.headers["${header}"]`]),
        censor: '[REDACTED]',
      },
    },
    destination(),
  );
  return root;
}

/**
 * forRoutes: [] leaves out the pino-http middleware; request lines come from request-logging.ts. The middleware only
 * sees Node's raw request, which has no route pattern, and it serializes headers, so redaction would be the only guard.
 */
export function loggerModuleParams(): Params {
  return { pinoHttp: { logger: rootLogger() }, forRoutes: [] };
}

/** Covers the lines written before app.useLogger, so a start refused during module init is JSON too. */
export function useJsonLoggerFromBoot(): void {
  const params = loggerModuleParams();
  Logger.overrideLogger(new PinoNestLogger(new PinoLogger(params), params));
}

/** Node would exit on these anyway; this only makes the last line JSON on stdout instead of text on stderr. */
export function logFatalCrashes(): void {
  const crash = (err: unknown, kind: string) => {
    rootLogger().fatal({ context: 'Process', err }, `${kind}: ${err instanceof Error ? err.message : String(err)}`);
    process.exit(1);
  };
  process.on('uncaughtException', (err) => crash(err, 'Uncaught exception'));
  process.on('unhandledRejection', (err) => crash(err, 'Unhandled rejection'));
}
