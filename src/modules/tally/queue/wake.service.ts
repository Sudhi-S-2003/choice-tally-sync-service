import { Injectable, Logger, OnApplicationBootstrap, OnModuleDestroy } from '@nestjs/common';
import type Redis from 'ioredis';
import { REDIS_KEYS } from '../../../common/constants/redis-keys.constant';
import { RedisService } from '../../../infrastructure/cache/redis.service';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { onQueueChanged } from './company-lock';

/** The safety net under the wake: one look per pod this often, and only while a poll waits. */
const LOOK_MS = 2_000;
/** A company whose look found something that could not be leased (paused, Tally down) is not looked at again for this long. */
const MUTE_MS = 10_000;

/**
 * Wakes the connector's waiting long poll when its company's queue changed (fault F15), so a push starts at once instead of at the
 * next 2 s look.
 *
 * Redis publish, after the commit, and not LISTEN/NOTIFY: the database is reached through PgBouncer in transaction mode, which
 * carries a NOTIFY but no LISTEN, so listening would take one more direct PostgreSQL session per pod, from the same few the
 * migrations use. Redis is here already (sessions, the connector's guard), costs one more connection per pod, and a wake may be
 * lost without harm: a 2 s look stands behind it. The look is one indexed statement for every poll of the pod together, made
 * only while one waits; a poll that nothing concerns makes no query at all.
 */
@Injectable()
export class WakeService implements OnApplicationBootstrap, OnModuleDestroy {
  private readonly logger = new Logger(WakeService.name);
  private readonly counts = new Map<string, number>();
  private readonly waiters = new Set<{ companies: string[]; wake: () => void }>();
  private readonly muted = new Map<string, number>();
  private sub?: Redis;
  private timer?: NodeJS.Timeout;
  private looking = false;
  private stopListening?: () => void;
  /** Looks made, for the test that nothing is asked of the database while nothing waits. */
  looks = 0;

  constructor(private readonly prisma: PrismaService, private readonly redis: RedisService) {}

  onApplicationBootstrap() {
    this.stopListening = onQueueChanged((companyId) => this.publish(companyId));
    try {
      // A connection of its own: a subscribed connection takes no other command. It reconnects and subscribes again by itself
      this.sub = this.redis.getClient().duplicate({ lazyConnect: true, enableOfflineQueue: false, maxRetriesPerRequest: null });
      this.sub.on('error', () => undefined); // RedisService already says when Redis is down
      this.sub.on('ready', () => void this.sub!.subscribe(REDIS_KEYS.queueWake()).catch(() => undefined));
      this.sub.on('message', (_channel: string, companyId: string) => this.wake(companyId));
      void this.sub.connect().catch(() => undefined);
    } catch (err) {
      this.logger.warn(`Wake-ups not received (${(err as Error).message}): the long poll looks every ${LOOK_MS / 1000} s`);
    }
  }

  onModuleDestroy() {
    this.stopListening?.();
    clearInterval(this.timer);
    this.sub?.disconnect();
    for (const w of [...this.waiters]) w.wake();
  }

  /** Tells every pod, this one at once. Never awaited, never fails its caller. */
  publish(companyId: string) {
    this.wake(companyId);
    try {
      void this.redis.getClient()?.publish(REDIS_KEYS.queueWake(), companyId).catch(() => undefined);
    } catch {
      // Redis is down: the other pods' looks find it
    }
  }

  private wake(companyId: string) {
    this.counts.set(companyId, (this.counts.get(companyId) ?? 0) + 1);
    this.muted.delete(companyId);
    for (const w of [...this.waiters]) if (w.companies.includes(companyId)) w.wake();
  }

  /** How often these companies were woken: taken before looking for a job, so a wake in between is not missed. */
  mark(companies: string[]): number {
    return companies.reduce((n, c) => n + (this.counts.get(c) ?? 0), 0);
  }

  /** Waits until one of the companies is woken after `mark`, or `ms` have passed. True when woken. */
  wait(companies: string[], ms: number, mark: number): Promise<boolean> {
    if (this.mark(companies) !== mark) return Promise.resolve(true);
    return new Promise((resolve) => {
      const done = (woken: boolean) => {
        clearTimeout(timer);
        this.waiters.delete(entry);
        if (!this.waiters.size) {
          clearInterval(this.timer);
          this.timer = undefined;
        }
        resolve(woken);
      };
      const entry = { companies, wake: () => done(true) };
      const timer = setTimeout(() => done(false), ms);
      this.waiters.add(entry);
      if (!this.timer) {
        this.timer = setInterval(() => void this.look(), LOOK_MS);
        this.timer.unref();
      }
    });
  }

  /** The poll was woken and found nothing it may take: the next looks leave these companies out for a while. */
  mute(companies: string[]) {
    const until = Date.now() + MUTE_MS;
    for (const c of companies) this.muted.set(c, until);
  }

  /** One statement for every waiting poll of this pod: which of their companies has a job due, or a step whose lease ran out. */
  private async look() {
    if (this.looking) return;
    this.looking = true;
    try {
      const now = Date.now();
      const companies = [...new Set([...this.waiters].flatMap((w) => w.companies))].filter((c) => (this.muted.get(c) ?? 0) <= now);
      if (!companies.length) return;
      this.looks++;
      const due = await this.prisma.$queryRaw<{ companyId: string }[]>`/* due-work */
        SELECT c."companyId" FROM tally_connections c
         WHERE c.status = 'ACTIVE' AND c."companyId" = ANY(${companies}::text[])
           AND (EXISTS (SELECT 1 FROM tally_jobs j
                         WHERE j."companyId" = c."companyId" AND j.mode = c.mode AND j.state = 'QUEUED' AND (j."nextAttemptAt" IS NULL OR j."nextAttemptAt" <= now()))
             OR EXISTS (SELECT 1 FROM tally_jobs j
                         WHERE j.state = 'SENDING' AND j."companyId" = c."companyId" AND (j."leaseExpiresAt" < now() OR j."nextAttemptAt" <= now())))
         LIMIT 20`;
      for (const d of due) for (const w of [...this.waiters]) if (w.companies.includes(d.companyId)) w.wake();
    } catch {
      // A look that failed is made again in 2 s
    } finally {
      this.looking = false;
    }
  }
}
