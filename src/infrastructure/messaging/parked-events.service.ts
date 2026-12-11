// The parked events of this service (0.2.0 F8, N1): listed, replayed through the handler that parked them, or dismissed
// with a reason. The same file in every service that consumes Kafka. The row is its own trail: who replayed or dismissed
// it, when, and why.
import { BadRequestException, ConflictException, Injectable, NotFoundException, UnprocessableEntityException } from '@nestjs/common';
import { Prisma } from '@prisma/client';
import type { EachMessagePayload } from 'kafkajs';
import { PrismaService } from '../database/prisma.service';
import { KafkaConsumerService } from './kafka-consumer.service';
import { isUuid, NIL_UUID } from '../../common/utils/uuidv7.util';
import { eventsFailingMessage, lockGroupTopic, stillParked } from './parked-events';

export const FAILED_EVENT_STATUSES = ['PARKED', 'REPLAYED', 'DISMISSED'] as const;
export type FailedEventStatus = (typeof FAILED_EVENT_STATUSES)[number];
const PAGE_MAX = 100;
const REASON_MAX = 500;

export interface FailedEventRow {
  id: string;
  groupId: string;
  topic: string;
  partition: number;
  kafkaOffset: string;
  key: string | null;
  headers: Record<string, string | string[] | null>;
  payload: string | null;
  kind: string;
  errorCode: string | null;
  error: string;
  attempts: number;
  status: FailedEventStatus;
  parkedAt: Date;
  resolvedAt: Date | null;
  resolvedBy: string | null;
  note: string | null;
}

/** A cursor over (parkedAt, id), newest first: the timestamp and the id, joined. */
const encode = (row: { parkedAt: Date; id: string }) => Buffer.from(`${row.parkedAt.toISOString()}|${row.id}`).toString('base64url');
function decode(cursor: string): { at: Date; id: string } {
  const [at, id] = Buffer.from(cursor, 'base64url').toString('utf8').split('|');
  const when = new Date(at ?? '');
  if (Number.isNaN(when.getTime()) || !isUuid(id)) throw new BadRequestException({ error: 'INVALID_CURSOR', message: 'The cursor is not one this list gave' });
  return { at: when, id };
}

@Injectable()
export class ParkedEventsService {
  constructor(
    private readonly prisma: PrismaService,
    private readonly kafka: KafkaConsumerService,
  ) {}

  /** A page of the parked events, newest first, by cursor; PARKED only unless a status is asked for. */
  async list(query: { status?: string; topic?: string; cursor?: string; limit?: number }) {
    const status = (query.status ?? 'PARKED').toUpperCase();
    if (!(FAILED_EVENT_STATUSES as readonly string[]).includes(status)) throw new BadRequestException({ error: 'INVALID_STATUS', message: `Status is one of ${FAILED_EVENT_STATUSES.join(', ')}` });
    const limit = Math.min(Math.max(Number(query.limit) || 25, 1), PAGE_MAX);
    const after = query.cursor ? decode(query.cursor) : null;
    const rows = await this.prisma.$queryRaw<FailedEventRow[]>`
      SELECT id, "groupId", topic, partition, "kafkaOffset", key, headers, payload, kind::text AS kind, "errorCode", error, attempts, status::text AS status,
             "parkedAt", "resolvedAt", "resolvedBy", note
        FROM failed_events
       WHERE status = ${status}::"FailedEventStatus"
         ${query.topic ? Prisma.sql`AND topic = ${query.topic}` : Prisma.empty}
         ${after ? Prisma.sql`AND ("parkedAt", id) < (${after.at}::timestamptz, ${after.id}::uuid)` : Prisma.empty}
       ORDER BY "parkedAt" DESC, id DESC
       LIMIT ${limit + 1}::int`;
    const items = rows.slice(0, limit);
    return { items, nextCursor: rows.length > limit ? encode(items[items.length - 1]) : null };
  }

  async get(id: string): Promise<FailedEventRow> {
    const [row] = await this.prisma.$queryRaw<FailedEventRow[]>`
      SELECT id, "groupId", topic, partition, "kafkaOffset", key, headers, payload, kind::text AS kind, "errorCode", error, attempts, status::text AS status,
             "parkedAt", "resolvedAt", "resolvedBy", note
        FROM failed_events WHERE id = ${isUuid(id) ? id : NIL_UUID}::uuid LIMIT 1`;
    if (!row) throw new NotFoundException({ error: 'FAILED_EVENT_NOT_FOUND', message: 'There is no such parked event' });
    return row;
  }

  /**
   * Hands the event to the handler that parked it, once, as it came (the same key, value and headers). It worked: REPLAYED.
   * It failed: it stays parked, its try and error counted, and the caller is told why. The handlers deduplicate, so a
   * replay of an event that did reach its effect changes nothing.
   */
  async replay(id: string, actorId: string, note?: string) {
    const row = await this.get(id);
    if (row.status !== 'PARKED') throw new ConflictException({ error: 'NOT_PARKED', message: `This event is ${row.status.toLowerCase()}` });
    const handler = this.kafka.handlerFor(row.groupId, row.topic);
    if (!handler) throw new ConflictException({ error: 'NO_HANDLER', message: `No consumer of ${row.topic} in ${row.groupId} runs in this copy of the service` });
    const payload = {
      topic: row.topic,
      partition: row.partition,
      message: {
        key: row.key === null ? null : Buffer.from(row.key, 'utf8'),
        value: row.payload === null ? null : Buffer.from(row.payload, 'utf8'),
        offset: row.kafkaOffset,
        timestamp: String(row.parkedAt.getTime()),
        attributes: 0,
        size: 0,
        headers: Object.fromEntries(Object.entries(row.headers ?? {}).map(([k, v]) => [k, v === null ? undefined : Array.isArray(v) ? v.map((x) => Buffer.from(x)) : Buffer.from(v)])),
      },
      heartbeat: async () => undefined,
      pause: () => () => undefined,
    } as unknown as EachMessagePayload;
    try {
      await handler(payload);
    } catch (err: any) {
      const message = String(err?.response?.message ?? err?.message ?? err).slice(0, 2_000);
      await this.prisma.$executeRaw`UPDATE failed_events SET attempts = attempts + 1, error = ${message}, "updatedAt" = now() WHERE id = ${row.id}::uuid AND status = 'PARKED'`;
      throw new UnprocessableEntityException({ error: 'REPLAY_FAILED', message: `The replay failed again: ${message}` });
    }
    await this.resolve(row.id, 'REPLAYED', actorId, note?.trim().slice(0, REASON_MAX) || null, row);
    return { id: row.id, status: 'REPLAYED' as const };
  }

  /** Closes it without handling it, with the reason: someone decided the event is not to be applied. */
  async dismiss(id: string, actorId: string, reason: string) {
    const why = (reason ?? '').trim();
    if (why.length < 3) throw new BadRequestException({ error: 'REASON_REQUIRED', message: 'Say why the event is dismissed' });
    const row = await this.get(id);
    if (row.status !== 'PARKED') throw new ConflictException({ error: 'NOT_PARKED', message: `This event is ${row.status.toLowerCase()}` });
    await this.resolve(row.id, 'DISMISSED', actorId, why.slice(0, REASON_MAX), row);
    return { id: row.id, status: 'DISMISSED' as const };
  }

  /**
   * Closes it. With the "events failing" alert wired (piece 11), in one transaction under the group and topic's lock: closing
   * the last event parked of them resolves the alert, written with the close (parked-events.ts).
   */
  private async resolve(id: string, status: 'REPLAYED' | 'DISMISSED', actorId: string, note: string | null, row?: Pick<FailedEventRow, 'groupId' | 'topic'>) {
    const close = (client: Pick<Prisma.TransactionClient, '$executeRaw'>) => client.$executeRaw`
      UPDATE failed_events SET status = ${status}::"FailedEventStatus", "resolvedAt" = now(), "resolvedBy" = ${actorId}, note = ${note}, "updatedAt" = now()
       WHERE id = ${id}::uuid AND status = 'PARKED'`;
    const alerts = this.kafka.parkAlerts;
    const done = !alerts || !row
      ? await close(this.prisma)
      : await this.prisma.$transaction(async (tx) => {
          await lockGroupTopic(tx, row.groupId, row.topic);
          const closed = await close(tx);
          if (closed === 1 && !(await stillParked(tx, row.groupId, row.topic, id))) {
            await alerts.publish(tx, eventsFailingMessage(alerts.service, row.groupId, row.topic, 'RESOLVED', new Date()));
          }
          return closed;
        });
    if (!done) throw new ConflictException({ error: 'NOT_PARKED', message: 'Someone else closed this event first' });
  }
}
