import { Injectable, Logger, OnApplicationBootstrap, OnModuleDestroy } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { OUTCOME_CHUNK, OutcomesService } from './outcomes.service';

/** How often each copy looks for an outcome not yet told (the backstop; the main paths publish in their own transaction). */
const EVERY_MS = 30_000;
/** Chunks one company's mode may take in one pass, so one busy company never holds a copy for long. */
const MAX_CHUNKS = 10;

/**
 * 0.2.0 piece 13a: the outcome backstop. Every 30 seconds in every copy, each active connection's due voucher Cancel and Alter jobs
 * (a person's retry, resolve or accept, the night check: paths that settle a job without publishing) are claimed in chunks of 100
 * FOR UPDATE SKIP LOCKED in a short transaction and published there (OutcomesService.sweep), each once however many copies run
 * (background-jobs.md). Off with TALLY_SCAN_ENABLED=false, as the scan and the alerts.
 */
@Injectable()
export class TallyOutcomesWorker implements OnApplicationBootstrap, OnModuleDestroy {
  private readonly logger = new Logger(TallyOutcomesWorker.name);
  private readonly enabled: boolean;
  private timer?: NodeJS.Timeout;
  private running = false;
  private lastError: string | null = null;

  constructor(
    config: ConfigService,
    private readonly prisma: PrismaService,
    private readonly outcomes: OutcomesService,
  ) {
    this.enabled = config.get<string>('TALLY_SCAN_ENABLED', 'true') !== 'false';
  }

  onApplicationBootstrap() {
    if (!this.enabled) return;
    this.timer = setInterval(() => void this.tick(), EVERY_MS);
    this.timer.unref();
  }

  onModuleDestroy() {
    clearInterval(this.timer);
  }

  async tick(now = new Date()) {
    if (this.running) return;
    this.running = true;
    try {
      await this.check(now);
      if (this.lastError) this.logger.log('Tally outcome check recovered');
      this.lastError = null;
    } catch (err) {
      const msg = (err as Error).message;
      if (msg !== this.lastError) this.logger.warn(`Tally outcome check failed: ${msg}`);
      this.lastError = msg;
    } finally {
      this.running = false;
    }
  }

  /** One pass over the active connections (one per company). Returns the outcomes this copy published. */
  async check(now = new Date()): Promise<number> {
    const conns = await this.prisma.tallyConnection.findMany({ where: { status: 'ACTIVE' }, orderBy: { companyId: 'asc' }, take: 20, select: { companyId: true, mode: true } });
    let published = 0;
    for (const c of conns) {
      for (let i = 0; i < MAX_CHUNKS; i++) {
        const r = await this.outcomes.sweep(this.prisma, c.companyId, c.mode, now);
        published += r.published;
        if (r.claimed < OUTCOME_CHUNK) break;
      }
    }
    return published;
  }
}
