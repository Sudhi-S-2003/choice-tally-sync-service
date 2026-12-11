// Parked events (0.2.0 part 4 F8, part 5 N1): one bad message never stops its stream. The same file in every service that
// consumes Kafka. Each message is handled as before; what keeps failing is written to failed_events with what is needed to
// look at it and replay it, the house log says so, and the offset moves on. The first one parked of a group and topic raises
// one "events failing" system alert, written with the park; closing the last one resolves it (piece 11).
//  - a business refusal (an HttpException below 500) is parked at once: it would fail the same way on every try;
//  - a message that is not JSON, or names a company that is neither CTL nor FS, is parked at once (INVALID);
//  - an outage (the database, another service's reader, a lock or deadlock) is waited out, the consumer's session kept alive,
//    for up to TRANSIENT_GIVE_UP_MS, then parked;
//  - anything else is tried PARK_AFTER_TRIES times, then parked.
// When the row cannot be written (this database is down), nothing is committed: the message comes again.
import { HttpException, Logger } from '@nestjs/common';
import { Prisma } from '@prisma/client';
import type { EachMessageHandler, EachMessagePayload } from 'kafkajs';
import { uuidv7 } from '../../common/utils/uuidv7.util';

export const PARK_AFTER_TRIES = 3;
export const TRANSIENT_GIVE_UP_MS = 15 * 60_000;
const BACKOFF_MS = [1_000, 2_000, 5_000, 10_000, 30_000, 60_000];
/** A wait is cut into slices of this, each followed by a heartbeat, so the group does not take the partition away. */
const HEARTBEAT_EVERY_MS = 3_000;
const COMPANIES = new Set(['CTL', 'FS']);
const TEXT_MAX = 2_000;

export type ParkKind = 'REFUSED' | 'INVALID' | 'FAILED';

/** What a parked event says, for the log and for whoever is told (the system alerts, part 5). */
export interface ParkedEvent {
  id: string;
  groupId: string;
  topic: string;
  partition: number;
  offset: string;
  kind: ParkKind;
  errorCode: string | null;
  error: string;
  attempts: number;
}

export type ParkingDb = Pick<Prisma.TransactionClient, '$executeRaw'> & {
  $queryRaw?: Prisma.TransactionClient['$queryRaw'];
  $transaction?: <T>(fn: (tx: any) => Promise<T>) => Promise<T>;
};

// ---------------------------------------------------------------------------------------------------------------------
// "Events failing" (0.2.0 part 5 section 1 and N1, piece 11): one system alert per group and topic, never one per message.
// The first event parked of a group and topic raises it; the replay or dismissal that leaves none of them parked resolves it.
// Both happen under a transaction-scoped advisory lock on the group and topic, with the alert written in the same transaction
// (the service's outbox), so a park and the last close can never cross and leave the alert wrong.
// ---------------------------------------------------------------------------------------------------------------------
export const EVENTS_FAILING_EVENT = 'choice.system.events_failing';
export const SYSTEM_EVENTS_TOPIC = 'system-job-events';

export interface EventsFailingMessage {
  topic: typeof SYSTEM_EVENTS_TOPIC;
  key: string;
  headers: { eventType: typeof EVENTS_FAILING_EVENT };
  value: {
    eventType: typeof EVENTS_FAILING_EVENT;
    service: string;
    state: 'RAISED' | 'RESOLVED';
    companyId: null;
    subject: string;
    at: string;
    fields: { groupId: string; topic: string; kind: string | null; errorCode: string | null };
  };
}

/** The alert's message: the condition is the group and topic (its subject); ids and codes only, never the message itself. */
export function eventsFailingMessage(service: string, groupId: string, topic: string, state: 'RAISED' | 'RESOLVED', at: Date, park?: Pick<ParkedEvent, 'kind' | 'errorCode'>): EventsFailingMessage {
  const when = at.toISOString();
  return {
    topic: SYSTEM_EVENTS_TOPIC,
    key: `${EVENTS_FAILING_EVENT}:${service}:${groupId}:${topic}:${state}:${when}`,
    headers: { eventType: EVENTS_FAILING_EVENT },
    value: {
      eventType: EVENTS_FAILING_EVENT,
      service,
      state,
      companyId: null,
      subject: `${groupId} ${topic}`.slice(0, 200),
      at: when,
      fields: { groupId: groupId.slice(0, 200), topic: topic.slice(0, 200), kind: park?.kind ?? null, errorCode: park?.errorCode ?? null },
    },
  };
}

/** Who writes the alert, and as which service: each service's outbox, inside the transaction it is given. */
export interface ParkAlerts {
  service: string;
  publish: (tx: any, message: EventsFailingMessage) => Promise<unknown>;
}

/** The lock of one group and topic, for the transaction only. */
export async function lockGroupTopic(tx: Pick<Prisma.TransactionClient, '$executeRaw'>, groupId: string, topic: string): Promise<void> {
  await tx.$executeRaw`SELECT pg_advisory_xact_lock(hashtextextended(${`failed_events:${groupId}:${topic}`}, 0)) LIMIT 1`;
}

/** Whether any event of the group and topic is still parked, other than `except` (failed_events_groupId_topic_status_idx). The group
 * id is text here (a Kafka consumer group), compared as a row: equal to the two equalities for the planner. */
export async function stillParked(tx: { $queryRaw: Prisma.TransactionClient['$queryRaw'] }, groupId: string, topic: string, except: string): Promise<boolean> {
  const rows = await tx.$queryRaw<{ id: string }[]>`
    SELECT id FROM failed_events WHERE ("groupId", topic) = ROW(${groupId}, ${topic}) AND status = 'PARKED' AND id <> ${except}::uuid LIMIT 1`;
  return rows.length > 0;
}

export interface ParkingOptions {
  groupId: string;
  db: ParkingDb;
  logger: Logger;
  /** Told after the row is written (the system alert, part 5). A failure here is logged, never undoes the park. */
  onParked?: (event: ParkedEvent) => Promise<void> | void;
  /** The "events failing" alert, written with the park (piece 11). Read at each park: wired after the consumers start */
  alerts?: () => ParkAlerts | undefined;
  sleep?: (ms: number) => Promise<void>;
  now?: () => number;
}

/** An outage: retried, never this message's fault. */
export function isTransient(err: unknown): boolean {
  if (err instanceof HttpException) return err.getStatus() >= 500;
  const e = err as { code?: unknown; meta?: { code?: unknown } } | null;
  const code = String(e?.code ?? '');
  const sqlState = String(e?.meta?.code ?? code);
  // Prisma: cannot reach, timed out, closed, the pool's wait, a write conflict or deadlock
  if (['P1001', 'P1002', 'P1008', 'P1017', 'P2024', 'P2034'].includes(code)) return true;
  if (['ECONNREFUSED', 'ECONNRESET', 'ETIMEDOUT', 'EPIPE', 'ENOTFOUND', 'EAI_AGAIN'].includes(code)) return true;
  // PostgreSQL: serialization, deadlock, lock not available, statement timeout, shutting down, too many connections, connection lost
  return ['40001', '40P01', '55P03', '57014', '57P01', '57P03', '53300', '08000', '08001', '08003', '08006'].includes(sqlState);
}

/** A business refusal: the same on every try. */
export const isRefusal = (err: unknown): boolean => err instanceof HttpException && err.getStatus() < 500;

/** Why a message cannot be handled at all, or null. An empty value (a tombstone) is the handler's to judge. */
export function invalidReason(value: Buffer | null | undefined): string | null {
  if (!value || value.length === 0) return null;
  let parsed: unknown;
  try {
    parsed = JSON.parse(value.toString('utf8'));
  } catch {
    return 'The message is not JSON';
  }
  if (parsed && typeof parsed === 'object' && 'companyId' in parsed) {
    const company = (parsed as { companyId?: unknown }).companyId;
    if (company !== null && company !== undefined && !COMPANIES.has(company as string)) return `The message names no company of ours (${String(company).slice(0, 20)})`;
  }
  return null;
}

const errorCodeOf = (err: unknown): string | null => {
  if (err instanceof HttpException) {
    const body = err.getResponse() as { error?: unknown } | string;
    return typeof body === 'object' && typeof body.error === 'string' ? body.error.slice(0, 80) : `HTTP_${err.getStatus()}`;
  }
  const code = (err as { code?: unknown } | null)?.code;
  return typeof code === 'string' || typeof code === 'number' ? String(code).slice(0, 80) : null;
};
const messageOf = (err: unknown): string => {
  if (err instanceof HttpException) {
    const body = err.getResponse() as { message?: unknown } | string;
    const text = typeof body === 'string' ? body : [body.message ?? err.message].flat().join('; ');
    return String(text).slice(0, TEXT_MAX);
  }
  return String((err as Error)?.message ?? err).slice(0, TEXT_MAX);
};

/** Waits, keeping the consumer's session: a heartbeat that fails (a rebalance) ends the wait and the message comes again. */
async function waitKeepingSession(payload: EachMessagePayload, ms: number, sleep: (ms: number) => Promise<void>) {
  for (let left = ms; left > 0; left -= HEARTBEAT_EVERY_MS) {
    await sleep(Math.min(left, HEARTBEAT_EVERY_MS));
    await payload.heartbeat();
  }
}

/**
 * Writes the row, once per offset of the group. With `alerts`, in one transaction under the group and topic's lock: the first
 * event parked of them raises "events failing" through `alerts.publish` in that same transaction.
 */
export async function park(db: ParkingDb, groupId: string, payload: EachMessagePayload, kind: ParkKind, err: unknown, attempts: number, alerts?: ParkAlerts, now: () => number = Date.now): Promise<ParkedEvent> {
  const { topic, partition, message } = payload;
  const position = message.offset; // Kafka's offset, bound as text (column "kafkaOffset")
  const event: ParkedEvent = { id: uuidv7(), groupId, topic, partition, offset: message.offset, kind, errorCode: errorCodeOf(err), error: messageOf(err), attempts };
  const headers = Object.fromEntries(Object.entries(message.headers ?? {}).map(([k, v]) => [k, Array.isArray(v) ? v.map(String) : v === undefined ? null : String(v)]));
  const insert = (client: Pick<Prisma.TransactionClient, '$executeRaw'>) => client.$executeRaw`
    INSERT INTO failed_events (id, "groupId", topic, partition, "kafkaOffset", key, headers, payload, kind, "errorCode", error, attempts, status, "parkedAt", "updatedAt")
    VALUES (${event.id}::uuid, ${groupId}, ${topic}, ${partition}, ${position}, ${message.key?.toString('utf8') ?? null}, ${JSON.stringify(headers)}::jsonb,
            ${message.value?.toString('utf8') ?? null}, ${kind}::"FailedEventKind", ${event.errorCode}, ${event.error}, ${attempts}, 'PARKED', now(), now())
    ON CONFLICT ("groupId", topic, partition, "kafkaOffset") DO NOTHING`;
  if (!alerts || !db.$transaction) {
    await insert(db);
    return event;
  }
  await db.$transaction(async (tx) => {
    await lockGroupTopic(tx, groupId, topic);
    const inserted = await insert(tx);
    if (inserted === 1 && !(await stillParked(tx, groupId, topic, event.id))) {
      await alerts.publish(tx, eventsFailingMessage(alerts.service, groupId, topic, 'RAISED', new Date(now()), event));
    }
  });
  return event;
}

/** The handler, with parking around it. */
export function parking(handler: EachMessageHandler, options: ParkingOptions): EachMessageHandler {
  const sleep = options.sleep ?? ((ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms)));
  const now = options.now ?? Date.now;
  const parked = async (payload: EachMessagePayload, kind: ParkKind, err: unknown, attempts: number) => {
    const event = await park(options.db, options.groupId, payload, kind, err, attempts, options.alerts?.(), now);
    options.logger.error(`EVENT_PARKED ${event.topic}[${event.partition}]@${event.offset} for ${event.groupId}: ${kind} ${event.errorCode ?? ''} after ${attempts} ${attempts === 1 ? 'try' : 'tries'}: ${event.error}`);
    try {
      await options.onParked?.(event);
    } catch (alertErr) {
      options.logger.warn(`The alert of parked event ${event.id} failed: ${(alertErr as Error)?.message ?? alertErr}`);
    }
  };
  return async (payload) => {
    const invalid = invalidReason(payload.message.value);
    if (invalid) return parked(payload, 'INVALID', new Error(invalid), 0);
    const started = now();
    for (let attempt = 1; ; attempt += 1) {
      try {
        await handler(payload);
        return;
      } catch (err) {
        if (isRefusal(err)) return parked(payload, 'REFUSED', err, attempt);
        const transient = isTransient(err);
        if (transient ? now() - started >= TRANSIENT_GIVE_UP_MS : attempt >= PARK_AFTER_TRIES) return parked(payload, 'FAILED', err, attempt);
        if (attempt === 1 || attempt % 10 === 0) options.logger.warn(`${payload.topic}[${payload.partition}]@${payload.message.offset}: try ${attempt} failed (${errorCodeOf(err) ?? 'error'}), trying again`);
        await waitKeepingSession(payload, BACKOFF_MS[Math.min(attempt - 1, BACKOFF_MS.length - 1)], sleep);
      }
    }
  };
}
