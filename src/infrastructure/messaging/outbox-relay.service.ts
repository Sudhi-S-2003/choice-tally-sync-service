import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Prisma } from '@prisma/client';
import { PrismaService } from '../database/prisma.service';
import { KafkaProducerService } from './kafka-producer.service';

const LEASE_SECONDS = 60;
const BATCH_SIZE = 50;
const MAX_ROUNDS_PER_TICK = 20;
const MAX_BACKOFF_MS = 60_000;
const WARN_EVERY_ATTEMPTS = 20;
const RETENTION_DAYS = 30;
const PRUNE_EVERY_MS = 60 * 60 * 1000;

interface ClaimedEvent {
  id: string;
  topic: string;
  key: string;
  value: Prisma.JsonObject;
  headers: Record<string, string> | null;
  traceId: string | null;
  attempts: number;
}

/**
 * Publishes committed events. Safe with several pods: FOR UPDATE SKIP LOCKED plus a lease, so a pod that dies only
 * delays its claim. One aggregate stays in order: only the oldest unpublished event of each topic and key can be
 * claimed, so a failing event holds its own key and no other. At-least-once: a crash between send and mark publishes
 * again, so consumers stay idempotent (AGENT.md 3.8).
 */
@Injectable()
export class OutboxRelayService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(OutboxRelayService.name);
  private readonly enabled: boolean;
  private readonly pollMs: number;
  private timer?: NodeJS.Timeout;
  private pruneTimer?: NodeJS.Timeout;
  private running: Promise<void> | null = null;

  constructor(
    private readonly prisma: PrismaService,
    private readonly kafka: KafkaProducerService,
    config: ConfigService,
  ) {
    this.enabled = config.get<string>('OUTBOX_RELAY_ENABLED', 'true') !== 'false';
    this.pollMs = Number(config.get<string>('OUTBOX_POLL_MS', '1000'));
  }

  onModuleInit() {
    if (!this.enabled) {
      this.logger.log('Outbox relay disabled by OUTBOX_RELAY_ENABLED=false');
      return;
    }
    this.timer = setInterval(() => void this.tick(), this.pollMs);
    this.timer.unref();
    this.pruneTimer = setInterval(() => void this.prune(), PRUNE_EVERY_MS);
    this.pruneTimer.unref();
  }

  async onModuleDestroy() {
    if (this.timer) clearInterval(this.timer);
    if (this.pruneTimer) clearInterval(this.pruneTimer);
    await this.running;
  }

  /** One poll; overlapping ticks are skipped, never queued. */
  tick(): Promise<void> {
    if (!this.running) {
      this.running = this.drain()
        .catch((err: any) => this.logger.debug(`Outbox tick failed: ${err?.code ?? err?.name}`))
        .finally(() => {
          this.running = null;
        });
    }
    return this.running;
  }

  /** Repeats so an aggregate's next events follow at once. Stops when nothing is due, or when the broker fails. */
  private async drain(): Promise<void> {
    for (let round = 0; round < MAX_ROUNDS_PER_TICK; round += 1) {
      const { claimed, failed } = await this.runOnce();
      if (claimed === 0 || failed) return;
    }
  }

  async runOnce(): Promise<{ claimed: number; failed: boolean }> {
    const events = await this.prisma.$queryRaw<ClaimedEvent[]>`
      UPDATE outbox_events
         SET attempts = attempts + 1,
             "nextAttemptAt" = now() + (${LEASE_SECONDS}::int * interval '1 second')
       WHERE id IN (
         SELECT o.id FROM outbox_events o
          WHERE o."publishedAt" IS NULL
            AND o."nextAttemptAt" <= now()
            AND NOT EXISTS (
              SELECT 1 FROM outbox_events earlier
               WHERE earlier.topic = o.topic
                 AND earlier.key = o.key
                 AND earlier."publishedAt" IS NULL
                 AND earlier.seq < o.seq
            )
          ORDER BY o.seq ASC
          LIMIT ${BATCH_SIZE}::int
          FOR UPDATE OF o SKIP LOCKED
       )
      RETURNING id, topic, key, value, headers, "traceId", attempts`;

    // A failure is most likely the broker, so the rest wait: each send would otherwise spend kafkajs's retries and outlast the lease
    let failed = false;
    for (const event of events) {
      if (failed) {
        await this.backoff(event, null);
        continue;
      }
      try {
        await this.kafka.send(event.topic, event.key, event.value, event.headers, event.traceId);
        await this.prisma.outboxEvent.update({ where: { id: event.id }, data: { publishedAt: new Date(), lastErrorCode: null } });
      } catch (err: any) {
        failed = true;
        if (event.attempts % WARN_EVERY_ATTEMPTS === 1) {
          this.logger.warn(`Outbox event ${event.id} on ${event.topic} not published (attempt ${event.attempts}): ${err?.message ?? 'error'}, retrying`);
        }
        await this.backoff(event, err?.code ?? err?.name ?? 'SEND_FAILED');
      }
    }
    return { claimed: events.length, failed };
  }

  private backoff(event: ClaimedEvent, errorCode: string | null) {
    const delay = Math.min(1000 * 2 ** event.attempts, MAX_BACKOFF_MS);
    return this.prisma.outboxEvent.update({
      where: { id: event.id },
      data: { nextAttemptAt: new Date(Date.now() + delay), ...(errorCode ? { lastErrorCode: errorCode } : {}) },
    });
  }

  private async prune(): Promise<void> {
    const before = new Date(Date.now() - RETENTION_DAYS * 24 * 60 * 60 * 1000);
    await this.prisma.outboxEvent.deleteMany({ where: { publishedAt: { lt: before } } }).catch(() => undefined);
  }
}
