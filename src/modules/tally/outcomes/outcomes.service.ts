import { Injectable } from '@nestjs/common';
import { Prisma, TallyJob, TallyVoucherLink } from '@prisma/client';
import { KAFKA_TOPICS, TALLY_MASTER_EVENTS, TALLY_NUMBER_EVENTS, TALLY_OUTCOME_EVENTS, TALLY_STANDING_EVENTS } from '../../../common/constants/business.constants';
import { SERVICE_METADATA } from '../../../common/constants/service.constant';
import { OutboxClient, OutboxMessage, OutboxService } from '../../../infrastructure/messaging/outbox.service';
import { METRIC, METRICS, SECONDS_BUCKETS } from '../../../infrastructure/metrics/metrics';
import { fromDbDate, toDbDate } from '../../../common/utils/date.util';
import { financialYearOf } from '../../../common/utils/financial-year.util';
import { HOW_TO_FIX } from '../domain/labels';
import { parseRef } from '../domain/rules';
import type { Standing, TallyErrorCode } from '../domain/types';

type Db = Prisma.TransactionClient;

/** What was published of a voucher CANCEL or ALTER (tally_jobs.outcomeState). */
export type OutcomeState = 'CONFIRMED' | 'REFUSED';

/** A refusal's words are at most this long on the event (the owner shows them on the document). */
const MAX_REASON = 500;
/** Due jobs claimed in one short transaction (background-jobs.md: 100-row chunks). */
export const OUTCOME_CHUNK = 100;
/** A number Tally gave again is told after this long even when the voucher that had it could not be read: its owner then asks a person. */
const NUMBER_CHECK_MS = 60 * 60 * 1000;

/**
 * Due, written once for SQL: the very condition of the partial index tally_jobs_outcome_due (the init), so a claim reads only that index.
 * Keep the two the same, and outcomeOf below.
 */
export const OUTCOME_DUE_SQL = Prisma.sql`j.lane = 'VOUCHER' AND j.action IN ('CANCEL', 'ALTER') AND ((j.state IN ('SYNCED', 'VERIFIED') AND j."outcomeState" IS DISTINCT FROM 'CONFIRMED') OR (j."outcomeState" IS NULL AND (j.state = 'DLQ' OR (j.state = 'DRIFT' AND j.action = 'ALTER') OR (j.state = 'HELD' AND j."errorCode" = 'CHANGED_IN_TALLY'))))`;

/** What an outcome needs of a job. */
export type OutcomeJob = Pick<TallyJob, 'id' | 'companyId' | 'kind' | 'docId' | 'docNo' | 'action' | 'lane' | 'state' | 'errorCode' | 'errorText' | 'heldReason' | 'remoteId' | 'cancelSentAt' | 'outcomeState'>;
const OUTCOME_SELECT = {
  id: true, companyId: true, kind: true, docId: true, docNo: true, action: true, lane: true, state: true, errorCode: true, errorText: true, heldReason: true, remoteId: true, cancelSentAt: true, outcomeState: true,
} as const;

/**
 * 0.2.0 piece 13a (contract 1b): the outcome a voucher CANCEL or ALTER owes its owner now, or null. CONFIRMED once Tally confirmed it
 * (SYNCED, or VERIFIED by the night check), unless that was published already: a refusal published before, then retried and confirmed,
 * publishes the confirmation too. REFUSED once it went to a person (DLQ), was held because the voucher changed in Tally (F-e), or an
 * ALTER was read back different (DRIFT), and nothing was published yet: a later refusal of the same job says nothing new. A CANCEL in
 * DRIFT was read back cancelled (F-a) with something else odd (another voucher with its reference, a mark): Tally holds it cancelled, so
 * it is never told refused; it is told confirmed once a person settles it (SYNCED), as contract 1b names the refusals.
 */
export function outcomeOf(job: Pick<TallyJob, 'lane' | 'action' | 'state' | 'errorCode' | 'outcomeState'>): OutcomeState | null {
  if (job.lane !== 'VOUCHER' || (job.action !== 'CANCEL' && job.action !== 'ALTER')) return null;
  if ((job.state === 'SYNCED' || job.state === 'VERIFIED') && job.outcomeState !== 'CONFIRMED') return 'CONFIRMED';
  if (job.outcomeState == null && (job.state === 'DLQ' || (job.state === 'DRIFT' && job.action === 'ALTER') || (job.state === 'HELD' && job.errorCode === 'CHANGED_IN_TALLY'))) return 'REFUSED';
  return null;
}

/** A refusal's code and plain words: tally-sync's own, never a party or an amount beyond what its error text already holds. */
export function refusalOf(job: Pick<TallyJob, 'action' | 'state' | 'errorCode' | 'errorText' | 'heldReason'>): { code: string; reason: string } {
  if (job.state === 'DRIFT') return { code: 'READ_BACK_DIFFERS', reason: 'Tally took the change, but its read-back is not what was sent: a person looks at it under Differences in Tally sync.' };
  const code = job.errorCode ?? 'TALLY_ERROR';
  const reason = job.errorText?.trim() || job.heldReason?.trim() || HOW_TO_FIX[code as TallyErrorCode] || 'It went to a person in Tally sync.';
  return { code, reason: reason.slice(0, MAX_REASON) };
}

/** The event of an outcome (contract 1b): topic tally-sync-events, key `<companyId>:<kind>:<docId>`, header eventType. */
export function outcomeMessage(job: OutcomeJob, outcome: OutcomeState | 'WITHDRAWN', at: Date): OutboxMessage {
  const eventType =
    outcome === 'REFUSED' ? TALLY_OUTCOME_EVENTS.VOUCHER_REFUSED : outcome === 'WITHDRAWN' || job.action === 'CANCEL' ? TALLY_OUTCOME_EVENTS.VOUCHER_CANCELLED : TALLY_OUTCOME_EVENTS.VOUCHER_ALTERED;
  const refused = outcome === 'REFUSED' ? refusalOf(job) : null;
  return {
    topic: KAFKA_TOPICS.TALLY_SYNC_EVENTS,
    key: `${job.companyId}:${job.kind}:${job.docId}`,
    headers: { eventType },
    value: {
      eventId: `${job.id}:${outcome}`,
      eventType,
      service: SERVICE_METADATA.name,
      companyId: job.companyId,
      kind: job.kind,
      docId: job.docId,
      // The ERP's own number, or null: an unnumbered document's job shows its id in docNo (vouchers.ts), which is no number
      docNo: job.docNo && job.docNo !== job.docId ? job.docNo : null,
      // A withdrawn CREATE is named by its own job: no CANCEL went (D-N10)
      action: outcome === 'WITHDRAWN' ? 'CANCEL' : job.action,
      jobId: job.id,
      remoteId: job.remoteId ?? null,
      ...(outcome === 'WITHDRAWN' ? { withdrawn: true } : {}),
      ...(refused && job.action === 'CANCEL' ? { cancelSent: job.cancelSentAt != null } : {}),
      ...(refused ? { code: refused.code, reason: refused.reason } : {}),
      at: at.toISOString(),
    },
  };
}

/** What voucher.numbered needs of a job (0.2.0 step 3). */
/**
 * tally_time_to_number_seconds (0.2.0 step 5-19, PLATFORM.md section 2): from a sale or credit note made here (its own time, docAt,
 * the owner view's) to Tally's number stored at its read-back, the console's time to Tally (D-N5) to the number. Observed once a
 * voucher, where numbered() stores the number (the compare-and-set), by kind and mode: the alert reads its p95. A voucher brought in
 * from Tally is not one of ours to time.
 */
function observeTimeToNumber(job: Pick<TallyJob, 'kind'> & Partial<Pick<TallyJob, 'docAt' | 'origin' | 'mode'>>, at: Date): void {
  if (!job.docAt || (job.kind !== 'SALES' && job.kind !== 'CREDIT_NOTE') || (job.origin && job.origin !== 'APP')) return;
  const seconds = Math.max(0, (at.getTime() - new Date(job.docAt).getTime()) / 1000);
  METRICS.observe(METRIC.TIME_TO_NUMBER[0], METRIC.TIME_TO_NUMBER[1], { kind: job.kind, mode: job.mode ?? 'UNKNOWN' }, seconds, SECONDS_BUCKETS);
}

type NumberingJob = NumberedJob & Pick<TallyJob, 'action' | 'lane' | 'mode' | 'voucherNo'> & Partial<Pick<TallyJob, 'docAt' | 'origin' | 'syncedAt'>>;
type NumberHolder = Pick<TallyVoucherLink, 'ref' | 'masterId' | 'date' | 'deleted' | 'lastReadAt'>;

/** Those not read since this voucher was made: they may have been deleted in Tally, which frees the number. None after NUMBER_CHECK_MS. */
function unreadHolders(holders: NumberHolder[], job: NumberingJob, at: Date): NumberHolder[] {
  const since = job.syncedAt ?? at;
  return at.getTime() - since.getTime() < NUMBER_CHECK_MS ? holders.filter((h) => !h.deleted && h.lastReadAt < since) : [];
}

export type NumberedJob = Pick<TallyJob, 'id' | 'companyId' | 'kind' | 'docId' | 'docNo' | 'ref' | 'remoteId' | 'voucherType'>;
/** What Tally holds of the voucher, as its read-back showed it. */
export interface NumberedVoucher { number: string; voucherType: string; date: string; masterId: number | null; alterId: number | null; guid: string | null; epoch: number }

/**
 * voucher.numbered (0.2.0 step 3, TALLY-NUMBERS-AND-IDS section 4): topic tally-sync-events, key `<companyId>:<kind>:<docId>` as the
 * outcomes, header eventType, eventId `<jobId>:NUMBERED` (consumers idempotent by it). `erpRef` is the reference sent as REMOTEID;
 * `docNo` the document's own number if it came with one (null once the owners stop minting, step 4).
 */
export function numberedMessage(job: NumberedJob, v: NumberedVoucher, at: Date, x: { previousNumber?: string | null; removedDocIds?: string[] } = {}): OutboxMessage {
  const eventType = TALLY_NUMBER_EVENTS.VOUCHER_NUMBERED;
  return {
    topic: KAFKA_TOPICS.TALLY_SYNC_EVENTS,
    key: `${job.companyId}:${job.kind}:${job.docId}`,
    headers: { eventType },
    value: {
      eventId: `${job.id}:NUMBERED`,
      eventType,
      service: SERVICE_METADATA.name,
      companyId: job.companyId,
      kind: job.kind,
      docId: job.docId,
      erpRef: job.remoteId ?? job.ref,
      // The ERP's own number, or null: an unnumbered document's job shows its id in docNo (vouchers.ts), which is no number
      docNo: job.docNo && job.docNo !== job.docId ? job.docNo : null,
      number: v.number,
      // Sent again after it was deleted in Tally: the number this one takes the place of
      previousNumber: x.previousNumber ?? null,
      // Documents of this kind that had the number and are no longer in Tally: told here, as this message may arrive before their own
      removedDocIds: x.removedDocIds ?? [],
      voucherType: v.voucherType,
      date: v.date,
      masterId: v.masterId != null ? String(v.masterId) : null,
      alterId: v.alterId != null ? String(v.alterId) : null,
      guid: v.guid,
      epoch: v.epoch,
      jobId: job.id,
      at: at.toISOString(),
    },
  };
}
/** What master.linked needs of a job (0.2.0 3-2). */
export type LinkedJob = Pick<TallyJob, 'id' | 'companyId' | 'mode' | 'kind' | 'docId' | 'ref'>;
/** The link as stored (tally_master_links), and the GUID it replaced (null for a new link). */
export interface LinkedMaster { guid: string; masterId: bigint | null; name: string; linkedBy: string; linkedAt: Date; previousGuid: string | null }

/**
 * master.linked (0.2.0 3-2, masters by GUID): as voucher.numbered, topic tally-sync-events, key `<companyId>:<kind>:<docId>`, header
 * eventType. eventId `<jobId>:LINKED:<guid>` (consumers idempotent by it): one job links one GUID once, so a read-back seen twice or a
 * refresh of the name or MasterID never repeats it. `name` is Tally's name of the master as read back; the GUID is Tally's.
 */
export function masterLinkedMessage(job: LinkedJob, link: LinkedMaster, at: Date): OutboxMessage {
  const eventType = TALLY_MASTER_EVENTS.MASTER_LINKED;
  return {
    topic: KAFKA_TOPICS.TALLY_SYNC_EVENTS,
    key: `${job.companyId}:${job.kind}:${job.docId}`,
    headers: { eventType },
    value: {
      eventId: `${job.id}:LINKED:${link.guid}`,
      eventType,
      service: SERVICE_METADATA.name,
      companyId: job.companyId,
      mode: job.mode,
      ref: job.ref,
      kind: job.kind,
      docId: job.docId,
      guid: link.guid,
      masterId: link.masterId != null ? String(link.masterId) : null,
      name: link.name,
      linkedBy: link.linkedBy,
      linkedAt: link.linkedAt.toISOString(),
      previousGuid: link.previousGuid,
      jobId: job.id,
      at: at.toISOString(),
    },
  };
}

/**
 * 0.2.0 piece 13a: the outcome of a voucher's Cancel or Alter, told to its owner on tally-sync-events through the outbox, in the
 * transaction that settles it, exactly once (contract 1b). The owners (customer-receivables, procurement, compliance) apply a cancel or
 * an alteration only on it, idempotent by its eventId. Where a job settles in a transaction this service can reach cheaply (the
 * connector's result, a build, a withdraw) it is published there; the outcome worker (outcomes.worker.ts) is the backstop for the rest
 * (a person's retry, resolve or accept, the night check), claiming due jobs FOR UPDATE SKIP LOCKED.
 */
@Injectable()
export class OutcomesService {
  constructor(private readonly outbox: OutboxService) {}

  /**
   * Publishes the job's outcome when one is due, in the caller's transaction. A compare-and-set on its state and outcomeState as read,
   * so two transactions (the result and the worker, two pods) never publish it twice. True when this call published it.
   */
  async publishIfDue(db: Db, jobId: string, at = new Date()): Promise<boolean> {
    const job = await db.tallyJob.findUnique({ where: { id: jobId }, select: OUTCOME_SELECT });
    if (!job) return false;
    const outcome = outcomeOf(job);
    if (!outcome) return false;
    const res = await db.tallyJob.updateMany({ where: { id: job.id, state: job.state, outcomeState: job.outcomeState }, data: { outcomeState: outcome, outcomeAt: at } });
    if (!res.count) return false;
    await this.outbox.add(db, outcomeMessage(job, outcome, at));
    return true;
  }

  /**
   * Our own voucher's number, the moment its read-back shows it (0.2.0 step 3, section 6b "our own voucher is never held"): stored on
   * the CREATE job (tallyNumber) and voucher.numbered added to the outbox, in the caller's transaction (the connector's result, under
   * the company's lock). Once per job: a compare-and-set on numberedAt, so a second read-back (a person's Retry, a lost reply looked
   * up) publishes nothing. Nothing else waits for it: a read-back that differs still numbers the voucher, and is a difference beside.
   * True when this call published it. A number another voucher of ours still seems to have waits until that one is read again
   * (holdersToCheck, releaseNumbers): Tally gives a number again once its last voucher is deleted.
   */
  async numbered(db: Db, job: NumberingJob, v: NumberedVoucher, at = new Date()): Promise<boolean> {
    if (job.lane !== 'VOUCHER' || job.action !== 'CREATE' || !v.number) return false;
    const holders = await this.numberHolders(db, job, v);
    if (unreadHolders(holders, job, at).length) return false;
    const res = await db.tallyJob.updateMany({ where: { id: job.id, numberedAt: null }, data: { tallyNumber: v.number, numberedAt: at } });
    if (!res.count) return false;
    const before = job.voucherNo === null ? await db.tallyJob.findFirst({ where: { companyId: job.companyId, mode: job.mode, ref: job.ref, action: 'CREATE', id: { not: job.id }, tallyNumber: { not: null } }, orderBy: { seq: 'desc' }, select: { tallyNumber: true } }) : null;
    const removedDocIds = holders.filter((h) => h.deleted).flatMap((h) => parseRef(h.ref!, job.companyId)?.docId ?? []);
    await this.outbox.add(db, numberedMessage(job, v, at, { previousNumber: before?.tallyNumber, removedDocIds }));
    observeTimeToNumber(job, at);
    return true;
  }

  /** The vouchers to read again before this number is told: others of ours that had it when last read. */
  async holdersToCheck(db: Db, job: NumberingJob, v: NumberedVoucher, at: Date): Promise<Pick<TallyVoucherLink, 'masterId' | 'date'>[]> {
    return unreadHolders(await this.numberHolders(db, job, v), job, at);
  }

  /** Our other documents of this kind whose voucher has, or had when deleted, this number of the same type and financial year. */
  private async numberHolders(db: Db, job: NumberingJob, v: NumberedVoucher): Promise<NumberHolder[]> {
    if (job.voucherNo !== null) return []; // numbered by the app
    const year = financialYearOf(v.date);
    const of = { companyId: job.companyId, mode: job.mode, ref: { startsWith: job.ref.slice(0, -job.docId.length), not: job.ref } };
    const holders = await db.tallyVoucherLink.findMany({
      where: { ...of, epoch: v.epoch, voucherType: v.voucherType, number: v.number, date: { gte: toDbDate(`${year}-04-01`), lt: toDbDate(`${year + 1}-04-01`) } },
      take: OUTCOME_CHUNK,
      select: { ref: true, masterId: true, date: true, deleted: true, lastReadAt: true },
    });
    const gone = holders.filter((h) => h.deleted).map((h) => h.ref!);
    // Deleted and sent again since: that document has another voucher now
    const again = gone.length ? await db.tallyVoucherLink.findMany({ where: { ...of, ref: { in: gone }, deleted: false }, take: OUTCOME_CHUNK, select: { ref: true } }) : [];
    return holders.filter((h) => !h.deleted || !again.some((a) => a.ref === h.ref));
  }

  /** The numbers that waited for another voucher to be read again (numbered): told once it was, or after NUMBER_CHECK_MS. */
  private async releaseNumbers(db: Db, companyId: string, mode: TallyJob['mode'], at: Date): Promise<void> {
    const due = await db.$queryRaw<{ id: string }[]>`/* numbers to tell */
      SELECT j.id FROM tally_jobs j
       WHERE j."companyId" = ${companyId} AND j.mode = ${mode}::"TallyMode" AND j.lane = 'VOUCHER' AND j.action = 'CREATE' AND j.origin = 'APP' AND j."voucherNo" IS NULL AND j."numberedAt" IS NULL
         AND j.state IN ('SYNCED', 'VERIFIED', 'DRIFT') AND j."syncedAt" > ${new Date(at.getTime() - 48 * NUMBER_CHECK_MS)}::timestamptz
       ORDER BY j."syncedAt" LIMIT ${OUTCOME_CHUNK}::int FOR UPDATE SKIP LOCKED`;
    for (const { id } of due) {
      const job = (await db.tallyJob.findUnique({ where: { id } }))!;
      const link = await db.tallyVoucherLink.findFirst({ where: { companyId, mode, ref: job.ref, deleted: false }, orderBy: { epoch: 'desc' } });
      if (!link?.number) continue;
      await this.numbered(db, job, { number: link.number, voucherType: link.voucherType, date: fromDbDate(link.date), masterId: Number(link.masterId), alterId: Number(link.alterId), guid: link.guid, epoch: link.epoch }, at);
    }
  }

  /** A person cancelled or deleted this document's voucher in Tally, or it is there again: told to its owner, which marks the document. */
  async standing(db: OutboxClient, job: Pick<TallyJob, 'id' | 'companyId' | 'kind' | 'docId'>, standing: Standing, at: Date): Promise<void> {
    const eventType = TALLY_STANDING_EVENTS.VOUCHER_STANDING;
    await this.outbox.add(db, {
      topic: KAFKA_TOPICS.TALLY_SYNC_EVENTS,
      key: `${job.companyId}:${job.kind}:${job.docId}`,
      headers: { eventType },
      value: { eventId: `${job.id}:${standing}:${at.getTime()}`, eventType, service: SERVICE_METADATA.name, companyId: job.companyId, kind: job.kind, docId: job.docId, standing, at: at.toISOString() },
    });
  }

  /**
   * A master linked by its GUID, new or with another GUID than before (0.2.0 3-2): master.linked added to the outbox in the caller's
   * transaction, the one that stores the link (connector.service.ts linkMaster, under the company's lock), so it exists exactly when
   * the link does.
   */
  async masterLinked(db: OutboxClient, job: LinkedJob, link: LinkedMaster, at = new Date()): Promise<void> {
    await this.outbox.add(db, masterLinkedMessage(job, link, at));
  }

  /**
   * A CREATE withdrawn with the cancel of its document before it ever reached Tally (D-N10): nothing in Tally to cancel, so the owner
   * applies its cancel now (`withdrawn: true`). Called once, in the transaction whose compare-and-set made it WITHDRAWN.
   */
  async withdrawn(db: OutboxClient, create: Omit<OutcomeJob, 'outcomeState'>, at = new Date()): Promise<void> {
    if (create.lane !== 'VOUCHER' || create.action !== 'CREATE') return;
    await this.outbox.add(db, outcomeMessage({ ...create, outcomeState: null }, 'WITHDRAWN', at));
  }

  /**
   * One chunk of due jobs of a company's mode, claimed FOR UPDATE SKIP LOCKED on tally_jobs_outcome_due in one short transaction, each
   * published (the backstop). A copy that finds them taken skips them, so 4 or 8 copies publish each once. Returns the number claimed.
   */
  async sweep(prisma: { $transaction: <T>(fn: (db: Db) => Promise<T>, options?: { maxWait?: number; timeout?: number }) => Promise<T> }, companyId: string, mode: TallyJob['mode'], at = new Date()): Promise<{ claimed: number; published: number }> {
    return prisma.$transaction(
      async (db) => {
        await db.$queryRaw`SELECT set_config('lock_timeout', '2s', true) AS lock_timeout, set_config('statement_timeout', '10s', true) AS statement_timeout`;
        const rows = await db.$queryRaw<{ id: string }[]>`/* outcomes due */
          SELECT j.id FROM tally_jobs j
           WHERE j."companyId" = ${companyId} AND j.mode = ${mode}::"TallyMode" AND ${OUTCOME_DUE_SQL}
           ORDER BY j.seq LIMIT ${OUTCOME_CHUNK}::int FOR UPDATE SKIP LOCKED`;
        let published = 0;
        for (const r of rows) if (await this.publishIfDue(db, r.id, at)) published++;
        await this.releaseNumbers(db, companyId, mode, at);
        return { claimed: rows.length, published };
      },
      { maxWait: 5_000, timeout: 20_000 },
    );
  }
}
