import { Injectable, Logger, OnApplicationShutdown } from '@nestjs/common';

/** How long the process may stay up once Nest's shutdown has finished (0.2.0 piece 11a). */
export const EXIT_AFTER_SHUTDOWN_MS = 2_000;

/** Standard output and error: open in every process, never a leak. */
const STDIO = new Set(['PipeWrap', 'TTYWrap']);

/**
 * Ends the process once Nest's shutdown after a signal has run (0.2.0 piece 11a). By then every destroy hook has finished:
 * workers drained, Kafka consumers stopped, the producer, the pools, Redis and Prisma closed, the HTTP server closed. What can
 * still hold the event loop is a kafkajs connect begun before the signal while the broker was away: kafkajs keeps retrying it
 * after disconnect(), for up to about 15 s, and offers no way to cancel it (seen in the exit check, broker down: 7 to 11 s).
 * As PID 1 in its container the process is not ended by the signal NestJS raises again after its shutdown, so it would wait
 * for those retries, or for Kubernetes' SIGKILL and exit code 137. The timer is unref'd: a process with nothing left open
 * exits at once, as before; this fires only when something is still open, and names it in the log. Copied unchanged
 * between services; registered in each AppModule.
 */
@Injectable()
export class ExitAfterShutdown implements OnApplicationShutdown {
  private readonly logger = new Logger(ExitAfterShutdown.name);

  onApplicationShutdown(signal?: string): void {
    // app.close() without a signal (tests, scripts): the caller decides when the process ends
    if (!signal) return;
    const timer = setTimeout(() => {
      const open = process.getActiveResourcesInfo().filter((type) => !STDIO.has(type));
      const kinds = [...new Set(open)].join(', ');
      this.logger.warn(`Shutdown finished ${EXIT_AFTER_SHUTDOWN_MS} ms ago with ${open.length} handles left (${kinds}): exiting`);
      process.exit(0);
    }, EXIT_AFTER_SHUTDOWN_MS);
    timer.unref();
  }
}
