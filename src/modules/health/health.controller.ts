import { Controller, Get, Logger, Res } from '@nestjs/common';
import { ApiOperation, ApiTags } from '@nestjs/swagger';
import { FastifyReply } from 'fastify';
import { Public } from '../../common/decorators/public.decorator';
import { SERVICE_METADATA } from '../../common/constants/service.constant';
import { PrismaService } from '../../infrastructure/database/prisma.service';
import { RedisService } from '../../infrastructure/cache/redis.service';

// Under Kubernetes' default 1 second probe timeout, so the answer is a clean 503 rather than a probe timeout
const CHECK_TIMEOUT_MS = 800;
const SECONDS_PER_DAY = 86400;

/** Resolves to null when healthy, otherwise an error code. The error text stays out of logs and the response. */
async function check(run: () => PromiseLike<unknown>): Promise<string | null> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<string>((resolve) => {
    timer = setTimeout(() => resolve('TIMEOUT'), CHECK_TIMEOUT_MS);
  });
  try {
    const healthy = Promise.resolve(run()).then(() => null);
    return await Promise.race([healthy, timeout]);
  } catch (err: any) {
    return err?.code ?? err?.errorCode ?? (err?.name && err.name !== 'Error' ? err.name : 'UNAVAILABLE');
  } finally {
    clearTimeout(timer);
  }
}

/**
 * Probes for Kubernetes (deployment-guide.md section 3). They reply directly to keep their plain shape instead of
 * the standard envelope, and stay outside any version prefix. Request logs skip them (request-logging.ts).
 */
@ApiTags('Health')
@Public()
@Controller()
export class HealthController {
  private readonly logger = new Logger(HealthController.name);
  private ready: boolean | null = null;

  constructor(
    private readonly prisma: PrismaService,
    private readonly redis: RedisService,
  ) {}

  // Public, so it names only the service. Whole days, so that it never shows when the service last restarted.
  // Never add a port, host, environment or version here.
  @Get()
  @ApiOperation({ summary: 'Service name, status and uptime in whole days.' })
  root(@Res() reply: FastifyReply) {
    reply.code(200).send({ service: SERVICE_METADATA.name, status: 'ok', uptimeDays: Math.floor(process.uptime() / SECONDS_PER_DAY) });
  }

  @Get('healthz')
  @ApiOperation({ summary: 'Liveness: the process responds. No dependency checks.' })
  liveness(@Res() reply: FastifyReply) {
    reply.code(200).send({ status: 'ok', service: SERVICE_METADATA.name });
  }

  @Get('readyz')
  @ApiOperation({ summary: 'Readiness: PostgreSQL and Redis reachable. The owners’ read databases are not checked: a scan skips one it cannot read.' })
  async readiness(@Res() reply: FastifyReply) {
    const [postgres, redis] = await Promise.all([
      check(() => this.prisma.$queryRaw`SELECT 1`),
      check(() => this.redis.ping()),
    ]);
    const ready = !postgres && !redis;
    this.logStateChange(ready, postgres, redis);

    reply.code(ready ? 200 : 503).send({
      status: ready ? 'ok' : 'unavailable',
      service: SERVICE_METADATA.name,
      checks: { postgres: postgres ? 'down' : 'ok', redis: redis ? 'down' : 'ok' },
    });
  }

  // Probes repeat every few seconds, so only a change is worth a line
  private logStateChange(ready: boolean, postgres: string | null, redis: string | null) {
    if (ready === this.ready) return;
    this.ready = ready;
    if (ready) {
      this.logger.log('Service is ready: PostgreSQL and Redis reachable');
    } else {
      this.logger.warn(`Service is not ready: PostgreSQL ${postgres ?? 'ok'}, Redis ${redis ?? 'ok'}`);
    }
  }
}
