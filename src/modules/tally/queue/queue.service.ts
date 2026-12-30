import { Injectable, Logger } from '@nestjs/common';
import { Prisma, TallyConnection, TallyJob } from '@prisma/client';
import {
  AWAY_CODES, backoffSeconds, CONFIRMED_STATES, DONE_STATES, isDone, isDownCode, isMaster, isSeriesDone, KEPT_HOLDS, laneOf, MAX_ATTEMPTS, MAX_LOST_REPLIES, OPEN_DIFFERENCE_STATES, parseRef, parseWait, PENDING_STATES as NOT_DONE_STATES, refOf,
  SERIES_DONE_STATES, SUPERSEDABLE_STATES, TallyProblem, TallyWait, TypeNotRead, inactiveTypeText, inBackupWindow, WAIT_PREFIX, waitEntry, WITHDRAWABLE_STATES,
} from '../domain/rules';
import { businessDateOf, fromDbDate, toDbDate } from '../../../common/utils/date.util';
import type { AgstBill, AnyDoc, Book, BuiltVoucher, HeldNumber, MappingData, ParentBill, TallyAction, TallyErrorCode, TallyJobKind, TallyJobState } from '../domain/types';
import { masterFallback } from '../domain/masters';
import { billParents, buildFor, CarriedLaw, checkNamesInTally, directEntryFor, noteSale, saleName, seriesOfDocNo, voucherTypeOf, yearSuffixed } from '../domain/vouchers';
import { decode, esc, parseVoucher } from '../domain/xml';
import { KnownNames, MappingService, spellingOf } from '../mapping/mapping.service';
import { namesNowInTally } from '../mapping/renamed-in-tally';
import { markDirty } from '../pull/day-marks';
import { hiddenText, isHidden } from '../pull/period';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { sameVoucher } from '../domain/reconcile';
import { ReconcileService } from '../reads/reconcile.service';
import { JobSource, OwnerReaderService } from '../sources/owner-reader.service';
import { isUuid } from '../../../common/utils/uuidv7.util';
import { withCompanyLock } from './company-lock';
import { OutcomesService } from '../outcomes/outcomes.service';
import type { ParsedVoucher } from '../domain/xml';

type Db = Prisma.TransactionClient;

/** The cancellation that makes a voucher's REMOTEID final (F-c). */
export type FinalCancel = Pick<TallyJob, 'id' | 'docNo' | 'state'>;

/** Why a later job for a cancelled voucher is refused (0.2.0 piece 12a, F-c), in plain words. */
export const cancelFinalText = (final: FinalCancel, action: TallyAction) =>
  `${final.docNo} was ${CONFIRMED_STATES.includes(final.state as TallyJobState) ? 'cancelled' : 'sent to be cancelled'} in Tally, and a cancellation is final: Tally would bring the voucher back if it were ${action === 'CREATE' ? 'posted again' : 'altered'}. This ${action === 'CREATE' ? 'post' : 'change'} was not sent.`;

/** What one run (a scan, a rebuild, a person's fix) works with for one company. */
export interface QueueContext {
  conn: Pick<TallyConnection, 'id' | 'companyId' | 'mode' | 'syncStart' | 'baselineAt' | 'epoch'> & Partial<Pick<TallyConnection, 'numberFirstBefore'>>;
  book: Book;
  known: KnownNames;
  /** Latest job per ref that is not SUPERSEDED, loaded as refs come up. Emptied whenever the scan takes the lock again. */
  latest: Map<string, LatestJob>;
  /** Parents' headers read from their owners before the lock (readParents): null when the owner has none. */
  parents?: Map<string, { at: Date | null } | null>;
  now: Date;
  /** When the mapping, the overrides and Tally's master list last changed, as this context read them (refreshContext). */
  stamp?: string;
}

/** Held jobs not built yet, with their documents read before the lock: key `<kind>:<docId>`, null when the owner lacks it. */
export interface WaitingRebuild {
  ids: string[];
  docs: Map<string, AnyDoc | null>;
  /** Where the next page begins; null: this was the last. */
  next: bigint | null;
}

/** Unbuilt jobs in one page, pages worked in one scan round or one person's step, and what a job says meanwhile. */
const UNBUILT_PAGE = 200;
export const UNBUILT_PAGES = 5;
const TO_BUILD = 'It is being built again with the names as they are now';
/** Jobs marked to be built again in one statement. */
const AGAIN_PAGE = 500;
/** What of a connection the holds look at. */
type HoldConn = Pick<TallyConnection, 'companyId' | 'mode' | 'backup' | 'hiddenFrom' | 'hiddenTo' | 'hiddenUntil'>;

/** One series' issued numbers, read from the owner before the lock (advanceSeries). */
export interface SeriesPlan {
  key: string;
  fy: string;
  hadRow: boolean;
  start: number;
  max: number;
  issued: number[];
}

export type LatestJob = Pick<TallyJob, 'id' | 'ref' | 'action' | 'state' | 'key' | 'seq' | 'docNo' | 'kind' | 'docDate' | 'broughtIn'> & Partial<Pick<TallyJob, 'notCheckedSince' | 'cancelSentAt'>>;
/**
 * What the scan does for a document (decide): a job for an action, or TAKE_BACK, a cancel that has not left taken back because its document
 * is no longer cancelled (0.2.0 piece 13a: the owner withdrew its cancel request).
 */
export type QueueDecision = TallyAction | 'TAKE_BACK';
/** 0.2.0 piece 13a (F-d): the kinds whose cancellation is refused while another voucher is set against their bill. */
export const SET_AGAINST_KINDS: TallyJobKind[] = ['SALES', 'PURCHASE', 'CREDIT_NOTE'];
/** The bills a voucher opens on its party's ledger (its New Ref names) looked at for F-d: one or two, never near this. */
const OPENED_BILLS = 10;

/** The bills a voucher opens on its party's ledger: the New Ref names on its ledger lines, which only a party line carries (0.2.0 piece 13a, F-d; Tally's ISPARTYLEDGER is not relied on). */
export function openedBills(parsed: ParsedVoucher | null): { ledger: string; name: string }[] {
  const out = new Map<string, { ledger: string; name: string }>();
  for (const l of parsed?.ledgers ?? []) {
    for (const b of l.bills) if (b.type === 'New Ref' && b.name.trim()) out.set(`${l.ledger}|${b.name}`, { ledger: l.ledger, name: b.name });
  }
  return [...out.values()].slice(0, OPENED_BILLS);
}

/** A CANCEL that has not left and may still be taken back (0.2.0 piece 13a): waiting or a person's, and its import never handed out (F-c). */
export const isUnsentCancel = (j: Pick<LatestJob, 'action' | 'state' | 'cancelSentAt'>) =>
  j.action === 'CANCEL' && SUPERSEDABLE_STATES.includes(j.state as TallyJobState) && j.cancelSentAt == null;

/** Why a cancellation is refused while another voucher is set against it (F-d): that voucher's type and number, nothing else. */
export const setAgainstText = (other: { voucherType: string; number: string | null }) =>
  `Tally holds ${other.voucherType} ${other.number ?? '(no number)'} set against this voucher’s bill, so it was not cancelled: undo that first, then Retry.`;

/** Waiting alterations of one document, or jobs at one number of a series: one or two, never near this. */
const JOBS_PER_REF = 50;
/** The states a lost reply, an expired lease or a step Tally stopped on may leave a job in are read this many at a time. */
const OUTAGE_PAGE = 500;

/** What a retry or an expired lease needs of a job. */
export type LeasedStep = Pick<TallyJob, 'id' | 'attempts' | 'attemptId' | 'stops' | 'stopsSeen' | 'lostReplies'>;

/** The voucher number a payload carries, or null (a voucher sent without one, a master). Receipts carry theirs (D-N1). */
export function payloadNumber(xml: string): string | null {
  if (!xml.startsWith('<VOUCHER')) return null;
  const m = /<VOUCHERNUMBER>([^<]+)<\/VOUCHERNUMBER>/.exec(xml);
  return m ? decode(m[1]).trim() || null : null;
}

/** refreshHolds reads the waiting jobs this many at a time. */
export const HOLDS_PAGE = 1000;
type WaitingJob = Pick<TallyJob, 'id' | 'seq' | 'ref' | 'kind' | 'action' | 'state' | 'heldReason' | 'dependsOn' | 'seriesKey' | 'seriesFy' | 'seriesNo' | 'voucherType' | 'voucherNo' | 'errorCode' | 'docDate'>;
const WAITING_COLUMNS = Prisma.sql`j.id, j.seq, j.ref, j.kind, j.action, j.state, j."heldReason", COALESCE(j."dependsOn", '{}') AS "dependsOn", j."seriesKey", j."seriesFy", j."seriesNo", j."voucherType", j."voucherNo", j."errorCode", j."docDate"`;
/** What refreshHolds learnt about each series, kept across its pages. */
interface SeriesCache {
  expected: Map<string, number>;
  atNumber: Map<string, { state: string; docNo: string }>;
  lowestOpen: Map<string, { no: number; docNo: string }>;
  seen?: Set<string>;
  /** 0.2.0 step 4-1 (date order): the voucher types Tally numbers (lower case), and per type the first unnumbered create still to go. */
  tallyTypes?: Set<string>;
  firstOfType?: Map<string, { docDate: Date; seq: bigint; docNo: string } | null>;
}
/** The voucher types that hold their jobs, by lower-case name: why a number could change (P4 4.8), and the name of a type not active in Tally (5-6). */
interface TypeHolds {
  unsafe: Map<string, string>;
  inactive: Map<string, string>;
}
/** A series asked about for a page of holds: its key, year and the number asked at (0 when no number is asked). */
interface SeriesAsk {
  k: string;
  seriesKey: string;
  seriesFy: string | null;
  no: number;
}
/** One job's new hold, as holdsPage decided it. */
interface HoldChange {
  id: string;
  state: TallyJobState;
  reason: string | null;
  setCode: boolean;
  code: string | null;
  deps: string[] | null;
}
/** The states of a CREATE still to go: the series step looks only at these. */
const OPEN_SERIES_STATES: TallyJobState[] = ['QUEUED', 'HELD', 'SENDING', 'FAILED', 'DLQ'];
/** The same states written out in SQL (constants of this file, never input), as the index tally_jobs_open_series names them. */
const OPEN_SERIES_SQL = Prisma.raw(OPEN_SERIES_STATES.map((s) => `'${s}'`).join(', '));
/**
 * 0.2.0 step 4-1, date order: the states of an unnumbered create that keep later ones of its voucher type waiting, as the index
 * tally_jobs_date_order names them (with no number and no series number: one that carries the ERP's series number keeps series order, so the
 * two never wait for each other). One with a person (DLQ) does not: the rest of the type goes on, and it takes the next number when
 * it is fixed (D2-51, recorded in the business logic page).
 */
const DATE_ORDER_STATES: TallyJobState[] = ['QUEUED', 'HELD', 'SENDING', 'FAILED'];
const DATE_ORDER_SQL = Prisma.raw(DATE_ORDER_STATES.map((s) => `'${s}'`).join(', '));

/** The payload, dependencies and problem a build puts on a job. */
interface BuildOutcome {
  docNo: string;
  docDate: string;
  party: string | null;
  voucherType: string | null;
  voucherNo: string | null;
  payloadXml: string;
  remoteId: string | null;
  seriesKey: string | null;
  seriesFy: string | null;
  seriesNo: number | null;
  dependsOn: string[];
  state: TallyJobState;
  heldReason: string | null;
  errorCode: string | null;
  errorText: string | null;
  problem: Prisma.InputJsonValue | typeof Prisma.DbNull;
  attemptText: string | null;
  /** 0.2.0 step 4-1: the bill the voucher opens on its party's ledger (BuiltVoucher.billName), kept on the job. */
  billName?: string | null;
}

/**
 * The queue (demo outbox.ts and connector.ts, made to work on PostgreSQL): creating jobs with the demo's rules, holds,
 * series order, supersede, retries and requeue after an outage. Every method takes the caller's transaction, so a scan or a
 * person's step is all or nothing, under the company's advisory lock (company-lock.ts). The queue writes no audit lines.
 */
@Injectable()
export class QueueService {
  private readonly logger = new Logger(QueueService.name);
  /** Where this pod's next page of unbuilt jobs begins, by company and mode: the oldest ones never keep the others from their turn. */
  private readonly unbuiltAfter = new Map<string, bigint>();

  constructor(
    private readonly owners: OwnerReaderService,
    private readonly mapping: MappingService,
    private readonly reconcile: ReconcileService,
    private readonly outcomes: OutcomesService,
  ) {}

  /**
   * A run's context. `stamp`: the scan builds it outside the company's lock and takes the lock once per page, so it first
   * notes when the names it is about to read last changed; refreshContext reloads them under the lock when they moved since.
   */
  async context(db: Db, conn: QueueContext['conn'], now = new Date(), opts: { stamp?: boolean } = {}): Promise<QueueContext> {
    const stamp = opts.stamp ? await this.contextStamp(db, conn.companyId) : undefined;
    const [book, known] = await Promise.all([this.mapping.book(db, conn, now), this.mapping.known(db, conn.companyId, conn.mode)]);
    book.spelling = spellingOf(known);
    return { conn, book, known, latest: new Map(), now, stamp };
  }

  /** When the mapping, the name overrides and Tally's master list last changed: a few indexed reads, no rows. */
  private async contextStamp(db: Db, companyId: string): Promise<string> {
    const mapping = await db.tallyMapping.findUnique({ where: { companyId }, select: { updatedAt: true } });
    const override = await db.tallyNameOverride.findFirst({ where: { companyId }, orderBy: { updatedAt: 'desc' }, select: { updatedAt: true } });
    const overrides = await db.tallyNameOverride.count({ where: { companyId } });
    const name = await db.tallyMasterName.findFirst({ where: { companyId }, orderBy: { seenAt: 'desc' }, select: { seenAt: true } });
    const names = await db.tallyMasterName.count({ where: { companyId } });
    return [mapping?.updatedAt?.getTime() ?? 0, override?.updatedAt?.getTime() ?? 0, overrides, name?.seenAt?.getTime() ?? 0, names].join('|');
  }

  /**
   * Each time the scan takes the company's lock again: the latest jobs are read afresh (a person or the connector may have moved
   * them meanwhile), and the mapping, overrides and master list too when they changed since the context read them. The
   * owners' part of the book (settings, godowns, banks, parties) stays as read at the start of the round.
   */
  async refreshContext(db: Db, ctx: QueueContext) {
    ctx.latest.clear();
    const stamp = await this.contextStamp(db, ctx.conn.companyId);
    if (stamp === ctx.stamp) return;
    const [row, overrides, known] = await Promise.all([this.mapping.ensure(db, ctx.conn.companyId), this.mapping.overrides(db, ctx.conn.companyId), this.mapping.known(db, ctx.conn.companyId, ctx.conn.mode)]);
    ctx.book.mapping = this.mapping.toData(row);
    ctx.book.overrides = overrides;
    ctx.book.numbering = await this.mapping.numbering(db, ctx.conn.companyId);
    ctx.known = known;
    ctx.book.spelling = spellingOf(known);
    ctx.stamp = stamp;
  }

  /** The latest non-superseded job for each ref not in `into` yet, 500 refs a statement, one index entry each on [companyId, mode, ref, seq desc]. */
  async readLatest(db: Db, conn: Pick<QueueContext['conn'], 'companyId' | 'mode'>, refs: string[], into = new Map<string, LatestJob>()): Promise<Map<string, LatestJob>> {
    const missing = [...new Set(refs)].filter((r) => !into.has(r));
    for (let i = 0; i < missing.length; i += 500) {
      const part = missing.slice(i, i + 500);
      const rows = await db.$queryRaw<LatestJob[]>`/* latest-jobs */
        SELECT j.* FROM unnest(${part}::text[]) AS r(ref)
         CROSS JOIN LATERAL (
           SELECT t.id, t.ref, t.action, t.state, t.key, t.seq, t."docNo", t.kind, t."docDate", t."broughtIn", t."notCheckedSince", t."cancelSentAt" FROM tally_jobs t
            WHERE t."companyId" = ${conn.companyId} AND t.mode = ${conn.mode}::"TallyMode" AND t.ref = r.ref AND t.state <> 'SUPERSEDED'
            ORDER BY t.seq DESC LIMIT 1) j`;
      for (const r of rows) into.set(r.ref, r);
    }
    return into;
  }

  /** Loads the latest non-superseded job for each ref not yet in the context. */
  async loadLatest(db: Db, ctx: QueueContext, refs: string[]) {
    await this.readLatest(db, ctx.conn, refs, ctx.latest);
  }

  /**
   * The demo's syncOutbox decision for one row (business logic section 1): a new CREATE, a CANCEL, an ALTER, or nothing.
   * `baselineKey` is set for a master from before the baseline: its first job is an ALTER, and only when its key moved.
   * A document brought in from Tally (tallyMasterId) with no job yet gets its CREATE, which createFor makes already SYNCED
   * and linked to that voucher (demo linkBroughtIn): it is never queued back. A later cancel or edit goes as usual.
   */
  decide(src: JobSource, prev: LatestJob | undefined, opts: { preBaseline?: boolean; baselineKey?: string | null } = {}): QueueDecision | null {
    if (!src.ready) return null;
    // Withdrawn (D-N10): the document was cancelled before its voucher left. Nothing of it ever goes to Tally again
    if (prev?.state === 'WITHDRAWN') return null;
    // Its cancel taken back in the app before it left (0.2.0 piece 13a): that CANCEL is taken back too. One sent is final (F-c)
    if (prev && !src.cancelled && isUnsentCancel(prev)) return 'TAKE_BACK';
    if (!prev) {
      if (src.tallyMasterId != null) return 'CREATE';
      if (src.cancelled) return null;
      if (opts.preBaseline) return opts.baselineKey != null && opts.baselineKey !== src.key ? 'ALTER' : null;
      return 'CREATE';
    }
    if (src.cancelled) return prev.action !== 'CANCEL' ? 'CANCEL' : null;
    // 0.2.0 step 4-1: the bill's rename waits for compliance (scan.service.ts renameKeys); a cancel never does
    if (src.renameWait) return null;
    return prev.key !== src.key ? 'ALTER' : null;
  }

  /**
   * One new job for a document action (demo createFor): an older waiting alteration of the same document is replaced, a
   * CREATE never; the new job waits behind the latest job of its document that is not replaced. Returns the job, or null
   * when the document needs no voucher.
   */
  async createFor(db: Db, ctx: QueueContext, src: JobSource, action: TallyAction, doc: AnyDoc | null): Promise<TallyJob | null> {
    const ref = refOf(ctx.conn.companyId, src.kind, src.docId);
    /** The days whose totals this changes: the new job's, and those of the jobs it takes the place of. */
    const days: (Date | null)[] = [];
    /** Tally stopped on the change this one takes the place of, and no person has answered that: it is held the same way (P4 4.2). */
    let stops = 0;
    /** The jobs this one takes the place of, as the connector left them (one it took meanwhile is not among them). */
    let gone: { id: string }[] = [];
    /** Tally may hold one of them: its reply was lost, or Tally stopped on it. */
    let mayHold = false;
    if (action !== 'CREATE') {
      const old = await db.tallyJob.findMany({
        // A cancellation that was sent is never replaced (0.2.0 piece 12a, F-c): it is final in Tally whatever its state here
        where: { companyId: ctx.conn.companyId, mode: ctx.conn.mode, ref, action: { not: 'CREATE' }, state: { in: SUPERSEDABLE_STATES }, cancelSentAt: null },
        orderBy: { seq: 'asc' },
        take: JOBS_PER_REF,
        select: { id: true, docDate: true, stops: true, stopsSeen: true, outcomeUnknown: true },
      });
      stops = Math.max(0, ...old.map((o) => o.stops - o.stopsSeen));
      if (old.length) {
        days.push(...old.map((o) => o.docDate));
        await db.tallyJob.updateMany({ where: { id: { in: old.map((o) => o.id) }, state: { in: SUPERSEDABLE_STATES }, cancelSentAt: null }, data: { state: 'SUPERSEDED', heldReason: null } });
        // One the connector took meanwhile was not replaced
        gone = await db.tallyJob.findMany({ where: { id: { in: old.map((o) => o.id) }, state: 'SUPERSEDED' }, take: old.length, select: { id: true } });
        const goneIds = new Set(gone.map((g) => g.id));
        mayHold = old.some((o) => goneIds.has(o.id) && (o.outcomeUnknown || o.stops > 0));
        ctx.latest.delete(ref);
      }
    }
    await this.loadLatest(db, ctx, [ref]);
    const anchor = ctx.latest.get(ref);
    // An alteration taken back in the app before it left (0.2.0 piece 13a): the document is again as Tally confirmed it last, so the
    // waiting alteration is replaced by nothing. Only when none of them may have reached Tally; else a new ALTER sends it as it is now
    const takenBack = action === 'ALTER' && laneOf(src.kind) === 'VOUCHER' && gone.length > 0 && !mayHold && !!anchor && (anchor.state === 'SYNCED' || anchor.state === 'VERIFIED') && anchor.key === src.key;
    if (gone.length) {
      const text = takenBack ? 'Taken back in the app before it was sent: the document is again as Tally has it.' : 'Replaced by a newer alteration before it was sent.';
      await db.tallyAttempt.createMany({ data: gone.map((o) => ({ jobId: o.id, outcome: 'NOT_SENT', text, at: ctx.now })) });
    }
    if (takenBack) {
      await markDirty(db, ctx.conn.companyId, ctx.conn.mode, days);
      return null;
    }
    if (action === 'CREATE' && !anchor && src.tallyMasterId != null) return this.linkBroughtIn(db, ctx, src, doc);
    // Cancelled before its CREATE left (D-N10): the CREATE is withdrawn and no CANCEL is made, so nothing is sent and then cancelled
    if (action === 'CANCEL' && anchor?.action === 'CREATE' && (await this.withdraw(db, ctx, anchor.id, 'Cancelled in the app before it was sent: withdrawn, nothing goes to Tally.'))) {
      if (days.length) await markDirty(db, ctx.conn.companyId, ctx.conn.mode, days);
      return null;
    }
    const outcome = doc ? await this.applyBuild(db, ctx, src.kind, action, doc, anchor ? [anchor.id] : [], { ref, broughtIn: !!anchor?.broughtIn }) : this.missing(src, anchor ? [anchor.id] : []);
    if (!outcome) return null;
    // An alteration of a ledger older than the pairing has no job before it that says what was agreed
    const fallback = action === 'ALTER' && laneOf(src.kind) === 'MASTER' ? masterFallback(src.kind, doc, ctx.book.mapping) : null;
    const job = await db.tallyJob.create({
      data: {
        companyId: ctx.conn.companyId, mode: ctx.conn.mode, ref, kind: src.kind, action, lane: laneOf(src.kind), docId: src.docId,
        docNo: outcome.docNo, docDate: toDbDate(outcome.docDate), docAt: src.at, party: outcome.party,
        seriesKey: action === 'CREATE' ? outcome.seriesKey : null, seriesFy: action === 'CREATE' ? outcome.seriesFy : null, seriesNo: action === 'CREATE' ? outcome.seriesNo : null,
        dependsOn: outcome.dependsOn, voucherType: outcome.voucherType, voucherNo: outcome.voucherNo, payloadXml: outcome.payloadXml, billName: outcome.billName ?? null, remoteId: outcome.remoteId, key: src.key,
        state: outcome.state, heldReason: outcome.heldReason, errorCode: outcome.errorCode, errorText: outcome.errorText, problem: outcome.problem,
        broughtIn: !!anchor?.broughtIn,
        // Looked up by its number first (0.2.0 piece 12), as a voucher typed in Tally has no reference of ours to find: one queued by moving
        // the sync start back and dated before the start it had then, or one dated before the sync start that is queued only because it
        // changed after it (made ready, or edited: changed_at), which someone may have entered in Tally by hand meanwhile
        numberFirst: action === 'CREATE' && laneOf(src.kind) === 'VOUCHER' && ((!!ctx.conn.numberFirstBefore && src.at < ctx.conn.numberFirstBefore) || src.at < ctx.conn.syncStart),
        ...(fallback ? { masterCheck: { fallback } as unknown as Prisma.InputJsonValue } : {}),
        ...(stops > 0 && (outcome.state === 'QUEUED' || outcome.state === 'HELD')
          ? { state: 'HELD' as const, errorCode: 'TALLY_STOPPED_ON_IT', heldReason: 'Tally stopped while it worked on this document’s change before. It is looked up when Tally is back, and never sent again by itself.', outcomeUnknown: true, stops, stopsSeen: 0 }
          : {}),
        createdAt: ctx.now,
      },
    });
    if (outcome.attemptText) await db.tallyAttempt.create({ data: { jobId: job.id, outcome: 'NOT_SENT', code: outcome.errorCode, text: outcome.attemptText, at: ctx.now } });
    if (job.state === 'RESOLVED') await this.outcomes.standing(db, job, 'REMOVED', ctx.now);
    // A cancel or change refused at once (F-c, F-d, a build a person must fix): its owner closes the request with the reason (0.2.0 piece 13a)
    if (job.state === 'DLQ' && job.action !== 'CREATE') await this.outcomes.publishIfDue(db, job.id, ctx.now);
    if (job.lane === 'VOUCHER') await markDirty(db, job.companyId, job.mode, [...days, anchor?.docDate ?? null, job.docDate]);
    ctx.latest.set(ref, { id: job.id, ref, action, state: job.state, key: job.key, seq: job.seq, docNo: job.docNo, kind: job.kind, docDate: job.docDate, broughtIn: job.broughtIn });
    return job;
  }

  /**
   * Withdraws a CREATE that never left (D-N10): waiting, its outcome known, no Tally id, and Tally never stopped on it. Only as read
   * (compare-and-set on the state): one the connector took meanwhile is sending, and its cancel is made as usual. A CREATE with a lost
   * reply is looked up first (connector.service.ts onLookup), and withdrawn only when Tally does not hold it. True when withdrawn.
   */
  async withdraw(db: Db, ctx: Pick<QueueContext, 'conn' | 'latest' | 'now'>, jobId: string, text: string): Promise<boolean> {
    const job = await db.tallyJob.findUnique({ where: { id: jobId } });
    if (!job || job.action !== 'CREATE' || !WITHDRAWABLE_STATES.includes(job.state as TallyJobState) || job.outcomeUnknown || job.tallyMasterId != null || job.stops > 0) return false;
    const res = await db.tallyJob.updateMany({
      where: { id: job.id, state: job.state, outcomeUnknown: false, tallyMasterId: null, stops: 0 },
      data: { state: 'WITHDRAWN', heldReason: null, nextAttemptAt: null, sendNow: false, leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, lookupBy: null },
    });
    if (!res.count) return false;
    await db.tallyAttempt.create({ data: { jobId: job.id, outcome: 'WITHDRAWN', text, at: ctx.now } });
    // Its owner applies the cancel now: nothing of it is in Tally (0.2.0 piece 13a)
    await this.outcomes.withdrawn(db, job, ctx.now);
    if (job.lane === 'VOUCHER') await markDirty(db, job.companyId, job.mode, [job.docDate]);
    // Its number is never used in Tally: the series goes on past it
    await this.advanceSeriesFast(db, job.companyId, job.mode, job.seriesKey, job.seriesFy);
    const latest = ctx.latest.get(job.ref);
    if (latest?.id === job.id) ctx.latest.set(job.ref, { ...latest, state: 'WITHDRAWN' });
    return true;
  }

  /**
   * What the scan decided for a document (decide), under the company's lock: a job for an action (createFor), or a cancel taken back.
   * A cancel taken back leaves the document as its latest job before it; when the document changed meanwhile, its alteration is made
   * now. Returns the job made, or null.
   */
  async act(db: Db, ctx: QueueContext, src: JobSource, decision: QueueDecision, doc: AnyDoc | null): Promise<TallyJob | null> {
    if (decision !== 'TAKE_BACK') return this.createFor(db, ctx, src, decision, doc);
    if (!(await this.takeBack(db, ctx, src))) return null;
    const next = this.decide(src, ctx.latest.get(refOf(ctx.conn.companyId, src.kind, src.docId)));
    return next === 'ALTER' ? this.createFor(db, ctx, src, next, doc) : null;
  }

  /**
   * A cancel taken back in the app before it left (0.2.0 piece 13a): the owner withdrew its cancel request, so the document is no longer
   * cancelled. The latest job, a CANCEL waiting or a person's whose import was never handed out, is SUPERSEDED: never sent, no event
   * (the owner withdrew it itself). Only as read (compare-and-set on its state and cancelSentAt): one the connector took meanwhile is
   * sending, and is final once sent (F-c). True when taken back.
   */
  async takeBack(db: Db, ctx: QueueContext, src: JobSource): Promise<boolean> {
    const ref = refOf(ctx.conn.companyId, src.kind, src.docId);
    const latest = ctx.latest.get(ref);
    if (!latest || !isUnsentCancel(latest)) return false;
    const res = await db.tallyJob.updateMany({
      where: { id: latest.id, action: 'CANCEL', state: latest.state, cancelSentAt: null },
      data: { state: 'SUPERSEDED', heldReason: null, nextAttemptAt: null, sendNow: false },
    });
    if (!res.count) return false;
    await db.tallyAttempt.create({ data: { jobId: latest.id, outcome: 'NOT_SENT', text: 'The cancel was taken back in the app before it was sent.', at: ctx.now } });
    if (laneOf(src.kind) === 'VOUCHER') await markDirty(db, ctx.conn.companyId, ctx.conn.mode, [latest.docDate]);
    ctx.latest.delete(ref);
    await this.loadLatest(db, ctx, [ref]);
    return true;
  }

  /**
   * The voucher a brought-in document came from: its master id alone is not enough after a backup was restored in Tally, when
   * ids can be given again. Of the links that ever had it, the one whose difference was brought in; else the latest epoch's.
   */
  private async broughtInLink(db: Db, conn: QueueContext['conn'], masterId: bigint) {
    const links = await db.tallyVoucherLink.findMany({ where: { companyId: conn.companyId, mode: conn.mode, epoch: { lte: conn.epoch }, masterId }, orderBy: { epoch: 'desc' }, take: 20 });
    if (links.length < 2) return links[0] ?? null;
    const brought = await db.tallyDifference.findFirst({ where: { voucherLinkId: { in: links.map((l) => l.id) }, state: { in: ['BROUGHT_IN', 'BRINGING_IN'] } }, orderBy: { foundAt: 'desc' } });
    return links.find((l) => l.id === brought?.voucherLinkId) ?? links[0];
  }

  /**
   * A brought-in document is already in Tally (demo linkBroughtIn): its job is made SYNCED, origin BROUGHT_IN, with that
   * voucher's ids, judged by Tally's version of it (compareTo), with no dependencies and no attempt to send. The payload is
   * built only so the console and the XML download can show it, by the pure builder: no master job is made for it, and a
   * build that fails leaves the payload empty. The voucher's link now names this job's ref, so reads judge it as ours.
   * The version it is judged by is the one that was brought in: an edit made in Tally meanwhile, read before this, is a
   * difference at once, or no later read would ever see one.
   */
  private async linkBroughtIn(db: Db, ctx: QueueContext, src: JobSource, doc: AnyDoc | null): Promise<TallyJob> {
    const ref = refOf(ctx.conn.companyId, src.kind, src.docId);
    const masterId = src.tallyMasterId!;
    const link = await this.broughtInLink(db, ctx.conn, masterId);
    let built: BuiltVoucher | null = null;
    try {
      built = doc ? buildFor(ctx.book, doc, 'CREATE') : null;
    } catch {
      built = null;
    }
    const taken = link ? await db.tallyDifference.findFirst({ where: { voucherLinkId: link.id, kind: 'DIRECT', state: { in: ['BROUGHT_IN', 'BRINGING_IN'] } }, orderBy: { foundAt: 'desc' }, select: { bringIn: true } }) : null;
    const planned = ((taken?.bringIn ?? null) as { planned?: ParsedVoucher } | null)?.planned ?? null;
    const parsed = (link?.parsed ?? null) as ParsedVoucher | null;
    const docNo = built?.docNo ?? link?.number ?? src.docNo;
    // A build that failed still leaves the job in its series, read from the number: a null seriesNo would leave the series
    // expecting this number for ever, and every later document of it held
    const series = built ?? seriesOfDocNo(src.kind, docNo, ctx.conn.companyId);
    const job = await db.tallyJob.create({
      data: {
        companyId: ctx.conn.companyId, mode: ctx.conn.mode, ref, kind: src.kind, action: 'CREATE', lane: laneOf(src.kind), docId: src.docId,
        docNo, docDate: toDbDate(built?.docDate ?? (link ? fromDbDate(link.date) : businessDateOf(src.at))), docAt: src.at,
        party: built?.party ?? parsed?.party ?? null, seriesKey: series.seriesKey ?? null, seriesFy: series.seriesFy ?? null, seriesNo: series.seriesNo ?? null,
        dependsOn: [], voucherType: built?.voucherType ?? link?.voucherType ?? null, voucherNo: link?.number ?? null, payloadXml: built?.xml ?? '', remoteId: built?.remoteId ?? null, key: src.key,
        state: 'SYNCED', origin: 'BROUGHT_IN', broughtIn: true, syncedAt: ctx.now, compareTo: link ? ((planned ?? parsed) as unknown as Prisma.InputJsonValue) : Prisma.DbNull,
        tallyMasterId: masterId, tallyEpoch: link?.epoch ?? ctx.conn.epoch, tallyAlterId: link?.alterId ?? null, tallyGuid: link?.guid ?? null, createdAt: ctx.now,
      },
    });
    await db.tallyAttempt.create({
      data: { jobId: job.id, outcome: 'BROUGHT_IN', text: `Brought in from Tally voucher ${link?.number ?? String(masterId)}: already in Tally, never sent.`, by: src.tallyBroughtInBy ?? null, at: ctx.now },
    });
    // Its change number as brought in is the one our last read saw (0.2.0 piece 12a, F-e): a later change of ours goes only while Tally still has it
    if (link) await db.tallyVoucherLink.update({ where: { id: link.id }, data: { ref, readBackAlterId: link.alterId } });
    await markDirty(db, job.companyId, job.mode, [job.docDate, link?.date ?? null]);
    if (link && planned && parsed && !sameVoucher(planned, parsed)) {
      await db.tallyJob.updateMany({ where: { id: job.id, state: 'SYNCED' }, data: { state: 'DRIFT' } });
      await this.reconcile.raise(db, ctx.conn, { ...link, ref }, 'EDITED', job, 'READ', parsed, ctx.now);
    }
    ctx.latest.set(ref, { id: job.id, ref, action: 'CREATE', state: job.state, key: job.key, seq: job.seq, docNo: job.docNo, kind: job.kind, docDate: job.docDate, broughtIn: true });
    return job;
  }

  /** The owner no longer has the document: a person decides (demo buildFor's "not in the book"). */
  private missing(src: JobSource, dependsOn: string[]): BuildOutcome {
    const text = `Document ${src.docId} is not in its owner's records.`;
    return {
      docNo: src.docNo, docDate: businessDateOf(src.at), party: null, voucherType: null, voucherNo: null, payloadXml: '', remoteId: null, seriesKey: null, seriesFy: null, seriesNo: null,
      dependsOn, state: 'DLQ', heldReason: null, errorCode: 'BUILD_FAILED', errorText: text, problem: Prisma.DbNull, attemptText: `Pre-flight check: ${text}`,
    };
  }

  /**
   * Builds and checks the payload (demo applyBuild). A problem a person must fix sends the job to the needs-a-person list
   * with empty XML; a document that cannot be built yet waits, held. Null: no voucher is needed.
   */
  async applyBuild(db: Db, ctx: QueueContext, kind: TallyJobKind, action: TallyAction, doc: AnyDoc, baseDeps: string[], of: { ref?: string; broughtIn?: boolean } = {}): Promise<BuildOutcome | null> {
    const fallbackNo = docNoOf(doc);
    const fallbackDate = docDateOf(doc, ctx.now);
    try {
      const carried = action === 'ALTER' && (kind === 'SALES' || kind === 'CREDIT_NOTE') && of.ref ? await this.carriedLaw(db, ctx.conn, of.ref, !!of.broughtIn) : undefined;
      // 0.2.0 step 4-1: the bills its parents open in Tally (Agst Ref names), and the number Tally gave its own voucher (an alteration
      // carries it unchanged), read for this build only
      const parents = billParents(ctx.conn.companyId, doc);
      const bills = parents.size ? await this.parentBills(db, ctx, parents) : undefined;
      const held = action !== 'CREATE' && (kind === 'SALES' || kind === 'CREDIT_NOTE') && of.ref && !of.broughtIn ? await this.heldNumbers(db, ctx.conn, [of.ref]) : undefined;
      const book: Book = bills || held ? { ...ctx.book, bills, held } : ctx.book;
      const b = buildFor(book, doc, action, carried);
      if (!b) return null;
      // A document brought in from Tally: its voucher was typed there and carries no reference of ours, so a change built as ours would
      // be a second voucher (0.2.0 3-2). Built in the direct-entry form (Alter and Cancel proved in 4-4), with the same checks
      if (of.broughtIn && of.ref && laneOf(kind) === 'VOUCHER' && (action === 'ALTER' || action === 'CANCEL')) return await this.directEntryBuild(db, ctx, action, of.ref, b, baseDeps);
      // A credit note of a bill a person deleted or cancelled in Tally puts right the app alone: sent too, the customer would be credited
      // twice there. Closed with no payload; while nobody has settled the bill's difference it waits, as the bill may be sent again
      const against = doc.kind === 'CREDIT_NOTE' ? noteSale(doc.doc.h) : null;
      const gone = against ? await this.billGone(db, ctx.conn, refOf(ctx.conn.companyId, 'SALES', against), of.ref) : null;
      if (gone) {
        return {
          docNo: b.docNo, docDate: b.docDate, party: b.party, voucherType: b.voucherType, voucherNo: null, payloadXml: '', remoteId: b.remoteId, seriesKey: b.seriesKey, seriesFy: b.seriesFy, seriesNo: b.seriesNo,
          dependsOn: baseDeps, state: 'RESOLVED', heldReason: null, errorCode: null, errorText: null, problem: Prisma.DbNull, attemptText: `Stays in the app only: its bill was ${gone} in Tally.`,
        };
      }
      // A cancellation is final per REMOTEID (0.2.0 piece 12a, F-c): Tally brings a cancelled voucher back on an alteration, and a create
      // with its reference writes over it (TALLY-DATA-CHECK 6b). Refused here, with no payload, for a person; the lease checks again
      const final = laneOf(kind) === 'VOUCHER' && action !== 'CANCEL' && b.remoteId ? await this.finalCancel(db, ctx.conn.companyId, ctx.conn.mode, b.remoteId) : null;
      if (final) {
        const text = cancelFinalText(final, action);
        return {
          docNo: b.docNo, docDate: b.docDate, party: b.party, voucherType: b.voucherType, voucherNo: payloadNumber(b.xml), payloadXml: '', remoteId: b.remoteId, seriesKey: null, seriesFy: null,
          seriesNo: null, dependsOn: baseDeps, state: 'DLQ', heldReason: null, errorCode: 'CANCEL_FINAL', errorText: text, problem: Prisma.DbNull, attemptText: `Not sent: ${text}`,
        };
      }
      // F-d (0.2.0 piece 13a): a cancellation is refused while Tally holds another voucher set against its bill (a receipt typed there
      // counts). A person's, with its payload kept: Retry looks it up, and checks again, before anything is sent
      if (action === 'CANCEL' && SET_AGAINST_KINDS.includes(kind)) {
        const other = await this.setAgainst(db, ctx.conn, { ref: of.ref ?? null, remoteId: b.remoteId, masterId: null }, safeParse(b.xml));
        if (other) {
          const text = setAgainstText(other);
          return {
            docNo: b.docNo, docDate: b.docDate, party: b.party, voucherType: b.voucherType, voucherNo: payloadNumber(b.xml), payloadXml: b.xml, remoteId: b.remoteId, seriesKey: null, seriesFy: null,
            seriesNo: null, dependsOn: baseDeps, state: 'DLQ', heldReason: null, errorCode: 'SET_AGAINST', errorText: text, problem: Prisma.DbNull, attemptText: `Not sent: ${text}`,
          };
        }
      }
      const preSync = new Set<string>();
      const dependsOn = await this.dependencies(db, ctx, b, baseDeps, preSync);
      const problem = await this.nameProblem(db, ctx, b);
      if (problem) throw problem;
      // Open item 2 (0.2.0 step 3): set against a bill Tally may lack, Tally would make it a new bill without a word (TALLY-DATA-CHECK
      // 6c). A person's, its payload kept: Retry sends it as it is once they checked the bill in Tally
      const lacking = action !== 'CANCEL' && b.agstBills?.length ? await this.billTallyMayLack(db, ctx.conn, b, preSync) : null;
      if (lacking) {
        const text = `Set against bill ${lacking.name}, which Tally may not hold: ${lacking.opening ? 'an opening bill' : `${b.parentLabels[lacking.parent!] ?? 'its invoice'}, from before the sync start`}, not seen in any voucher read from Tally. Tally would make it a new bill silently, so it is not sent. Check the bill in Tally, then Retry; or correct the allocation in the app.`;
        return {
          docNo: b.docNo, docDate: b.docDate, party: b.party, voucherType: b.voucherType, voucherNo: payloadNumber(b.xml), payloadXml: b.xml, remoteId: b.remoteId, seriesKey: b.seriesKey, seriesFy: b.seriesFy,
          seriesNo: b.seriesNo, dependsOn, state: 'DLQ', heldReason: null, errorCode: 'BILL_NOT_IN_TALLY', errorText: text, problem: Prisma.DbNull, attemptText: `Not sent: ${text}`, billName: b.billName ?? null,
        };
      }
      return {
        docNo: b.docNo, docDate: b.docDate, party: b.party, voucherType: b.voucherType, voucherNo: payloadNumber(b.xml), payloadXml: b.xml, remoteId: b.remoteId,
        seriesKey: b.seriesKey, seriesFy: b.seriesFy, seriesNo: b.seriesNo, dependsOn, state: 'QUEUED', heldReason: null,
        errorCode: null, errorText: null, problem: Prisma.DbNull, attemptText: null, billName: b.billName ?? null,
      };
    } catch (e) {
      // 0.2.0 step 3-1 (D2-51): its voucher type is not in the types read from Tally, so whether Tally numbers it is not known. Held with
      // its code, using no tries; refreshHolds leaves it (KEPT_HOLDS) and the next types read releases it or hands it to a person (typesRead).
      // Its series and date are kept from a build that sends no number, so the jobs after it in its series wait behind it, in order
      if (e instanceof TypeNotRead) {
        let probe: BuiltVoucher | null = null;
        try {
          probe = buildFor({ ...ctx.book, numbering: new Map([...(ctx.book.numbering ?? new Map()), [e.voucherType.toLowerCase(), 'TALLY' as const]]) }, doc, action);
        } catch {
          probe = null;
        }
        return {
          docNo: probe?.docNo ?? fallbackNo, docDate: probe?.docDate ?? fallbackDate, party: probe?.party ?? null, voucherType: e.voucherType, voucherNo: null, payloadXml: '', remoteId: probe?.remoteId ?? null,
          seriesKey: probe?.seriesKey ?? null, seriesFy: probe?.seriesFy ?? null, seriesNo: probe?.seriesNo ?? null, dependsOn: baseDeps, state: 'HELD', heldReason: e.message,
          errorCode: 'VOUCHER_TYPE_NOT_READ', errorText: e.message, problem: Prisma.DbNull, attemptText: `Held: ${e.message}`,
        };
      }
      if (e instanceof TallyWait) {
        // Its voucher type kept where it is plain without a build (a receipt, a note, a refund), so a create of the same type dated
        // after it waits behind it (0.2.0 step 4-1, date order: holdsPage)
        return {
          docNo: fallbackNo, docDate: fallbackDate, party: null, voucherType: action === 'CREATE' ? voucherTypeOf(ctx.book, kind) : null, voucherNo: null, payloadXml: '', remoteId: null, seriesKey: null, seriesFy: null, seriesNo: null,
          dependsOn: baseDeps, state: 'HELD', heldReason: e.message, errorCode: null, errorText: null, problem: Prisma.DbNull, attemptText: null,
        };
      }
      const p = e instanceof TallyProblem ? e : null;
      if (!p) this.logger.error(`Building ${kind} ${fallbackNo} failed: ${(e as Error).message}`);
      const code: TallyErrorCode = p?.code ?? 'BUILD_FAILED';
      const text = p ? p.message : `The voucher could not be built: ${(e as Error).message}`;
      return {
        docNo: fallbackNo, docDate: fallbackDate, party: null, voucherType: null, voucherNo: null, payloadXml: '', remoteId: null, seriesKey: null, seriesFy: null, seriesNo: null,
        dependsOn: baseDeps, state: 'DLQ', heldReason: null, errorCode: code, errorText: text, problem: p?.subject ? (p.subject as unknown as Prisma.InputJsonValue) : Prisma.DbNull,
        attemptText: `Pre-flight check: ${text}`,
      };
    }
  }

  /** How this bill left Tally by a person's hand there, when the note set against it is not in Tally either; else null. */
  private async billGone(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode'>, bill: string, note: string | undefined): Promise<'deleted' | 'cancelled' | null> {
    const at = await this.reconcile.standings(db, conn, note ? [bill, note] : [bill]);
    const standing = at.get(bill);
    if ((standing !== 'REMOVED' && standing !== 'CANCELLED') || (note && at.has(note))) return null;
    const gone = standing === 'REMOVED' ? 'deleted' : 'cancelled';
    const open = await db.tallyDifference.findFirst({ where: { companyId: conn.companyId, mode: conn.mode, jobRef: bill, state: { in: OPEN_DIFFERENCE_STATES } }, select: { id: true } });
    if (open) throw new TallyWait(`Waits: its bill was ${gone} in Tally. Settle that under Differences first.`);
    return gone;
  }

  /**
   * The first name of the voucher Tally does not hold and no master job is still to make (checkNamesInTally), or null. One whose master is
   * linked by its Tally id and renamed there is told with the name it has now, which Fix mapping then offers.
   */
  private async nameProblem(db: Db, ctx: QueueContext, b: Pick<BuiltVoucher, 'names'>): Promise<TallyProblem | null> {
    const p = checkNamesInTally(b.names, ctx.known, (ref) => {
      const job = ctx.latest.get(ref);
      return !!job && !isDone(job.state as TallyJobState);
    });
    if (!p?.masterRef || !p.subject) return p;
    const now = (await namesNowInTally(db, ctx.conn, [p.masterRef])).get(p.masterRef);
    if (!now) return p;
    return new TallyProblem(p.code, `${p.message} It was renamed there: it is now "${now}". Use that name (Fix mapping and retry), or rename it back in Tally and Retry.`, { ...p.subject, tallyName: now }, p.masterRef);
  }

  /**
   * A later ALTER or CANCEL of a brought-in document (0.2.0 3-2): the voucher typed in Tally, named by the type, number and date it has
   * there (its link in this epoch, by the ref index; else as built), in the direct-entry form (vouchers.ts directEntryFor), carrying the
   * built voucher's fields. Alter and Cancel are proved (step 4-4 T0, PROVED_DIRECT_ACTIONS), so it is queued like any change: looked up
   * by its Tally id (connector.service.ts, F-e and F-d there as for ours), sent, and read back. The same checks as ours first: a voucher
   * whose cancellation is final is never changed again (F-c, by our reference, which the job keeps for that index), and its masters must
   * be in Tally. One Tally gave no number cannot be named in this form: a person's, with no payload, nothing handed out.
   */
  private async directEntryBuild(db: Db, ctx: QueueContext, action: 'ALTER' | 'CANCEL', ref: string, b: BuiltVoucher, deps: string[]): Promise<BuildOutcome> {
    const link = await db.tallyVoucherLink.findFirst({ where: { companyId: ctx.conn.companyId, mode: ctx.conn.mode, epoch: ctx.conn.epoch, ref, deleted: false }, select: { voucherType: true, number: true, date: true } });
    const voucherType = link?.voucherType ?? b.voucherType;
    const number = link?.number ?? payloadNumber(b.xml);
    const date = link ? fromDbDate(link.date) : b.docDate;
    const base = { docNo: b.docNo, docDate: b.docDate, party: b.party, voucherType, voucherNo: number, remoteId: b.remoteId, seriesKey: null, seriesFy: null, seriesNo: null, dependsOn: deps, heldReason: null, problem: Prisma.DbNull };
    // F-c (0.2.0 piece 12a): after a cancellation that is final, nothing else of it goes; the lease checks again
    const final = action !== 'CANCEL' && b.remoteId ? await this.finalCancel(db, ctx.conn.companyId, ctx.conn.mode, b.remoteId) : null;
    if (final) {
      const text = cancelFinalText(final, action);
      return { ...base, payloadXml: '', state: 'DLQ', errorCode: 'CANCEL_FINAL', errorText: text, attemptText: `Not sent: ${text}` };
    }
    let form: ReturnType<typeof directEntryFor> | null = null;
    try {
      form = number && voucherType ? directEntryFor(action, b.xml, voucherType, number, date) : null;
    } catch {
      form = null;
    }
    if (form?.proved) {
      const dependsOn = await this.dependencies(db, ctx, b, deps, new Set<string>());
      const problem = await this.nameProblem(db, ctx, b);
      if (problem) throw problem;
      return { ...base, dependsOn, payloadXml: form.xml, state: 'QUEUED', errorCode: null, errorText: null, attemptText: null };
    }
    const text = number
      ? `This voucher was typed in Tally (${voucherType ?? 'its voucher type'} number ${number} of ${date}), and the app could not write the ${action === 'CANCEL' ? 'cancellation' : 'change'} in the form Tally takes for it, so it was not sent: make it in Tally.`
      : `This voucher was typed in Tally (${voucherType ?? 'its voucher type'} of ${date}) with no number, and the app can name such a voucher in Tally only by its number, so this ${action === 'CANCEL' ? 'cancellation' : 'change'} was not sent: make it in Tally.`;
    return { ...base, payloadXml: '', state: 'DLQ', errorCode: 'DIRECT_ENTRY_NOT_PROVED', errorText: text, attemptText: `Not sent: ${text}` };
  }

  /**
   * The cancellation that makes a voucher's REMOTEID final (0.2.0 piece 12a, F-c): one Tally confirmed (read back cancelled, or a
   * person settled it so), or one whose import was handed out and that Tally did not cleanly refuse (cancelSentAt), whatever its state
   * now. By the (companyId, mode, remoteId) index; the latest such job, or null.
   */
  async finalCancel(db: Db | PrismaService, companyId: string, mode: TallyJob['mode'], remoteId: string): Promise<FinalCancel | null> {
    return db.tallyJob.findFirst({
      where: { companyId, mode, remoteId, action: 'CANCEL', OR: [{ cancelSentAt: { not: null } }, { state: { in: CONFIRMED_STATES } }] },
      orderBy: { seq: 'desc' },
      select: { id: true, docNo: true, state: true },
    });
  }

  /**
   * F-d (0.2.0 piece 13a): another voucher Tally holds set against one of this voucher's bills, or null. Of the company's vouchers as
   * last read in this epoch (tally_voucher_links), not cancelled or deleted and not this one (its reference, its ref or its master id),
   * one whose `parsed` holds on the party's ledger an `Agst Ref` allocation of a bill this voucher opens (its party line's New Ref
   * names). By JSON containment on the GIN index tally_voucher_links_parsed_idx, one statement per bill (one or two), LIMIT 1.
   * Only as good as what was read: a voucher typed in Tally whose light listing carried no bill allocations is not seen.
   */
  async setAgainst(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode' | 'epoch'>, own: { ref: string | null; remoteId: string | null; masterId: bigint | null }, parsed: ParsedVoucher | null): Promise<{ voucherType: string; number: string | null } | null> {
    for (const b of openedBills(parsed)) {
      const [hit] = await db.$queryRaw<{ voucherType: string; number: string | null }[]>`/* set against */
        SELECT k."voucherType", k.number FROM tally_voucher_links k
         WHERE k.parsed @> jsonb_build_object('ledgers', jsonb_build_array(jsonb_build_object('ledger', ${b.ledger}::text, 'bills', jsonb_build_array(jsonb_build_object('name', ${b.name}::text, 'type', 'Agst Ref')))))
           AND k."companyId" = ${conn.companyId} AND k.mode = ${conn.mode}::"TallyMode" AND k.epoch = ${conn.epoch}::int
           AND NOT k.cancelled AND NOT k.deleted AND k."remoteId" IS DISTINCT FROM ${own.remoteId}::text AND k.ref IS DISTINCT FROM ${own.ref}::text
           AND k."masterId" IS DISTINCT FROM ${own.masterId}::bigint
         LIMIT 1`;
      if (hit) return hit;
    }
    return null;
  }

  /**
   * Open item 2 (0.2.0 step 3): the first bill this receipt or supplier payment is set against that Tally may not hold, or null. Only
   * the bills nothing of ours makes first: an opening bill, the bill of a parent from before the sync start (preSync, from
   * dependencies), and a bill with no parent at all. A bill counts as held when a voucher Tally holds, as last read in this epoch (tally_voucher_links, not cancelled or
   * deleted, not this one), carries it by name on the party's ledger, as its New Ref or set against it: by JSON containment on the GIN
   * index tally_voucher_links_parsed_idx, one statement per such bill, LIMIT 1. 0.2.0 step 4-4: a bill the opening-bills read at cut-over
   * found open in Tally, in this company, mode and epoch (tally_opening_bills, by its primary key: the same exact ledger and bill name), is held
   * too, looked up first. Until that read has run, a bill no voucher read shows waits for a person's word.
   */
  async billTallyMayLack(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode' | 'epoch'>, b: Pick<BuiltVoucher, 'agstBills' | 'remoteId'>, preSync: Set<string>): Promise<AgstBill | null> {
    for (const bill of b.agstBills ?? []) {
      // A parent of ours in the sync waits to be in Tally first (dependencies), so its bill is there when this goes
      if (bill.parent && !preSync.has(bill.parent)) continue;
      const opening = await db.tallyOpeningBill.findUnique({ where: { companyId_mode_epoch_ledger_name: { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, ledger: bill.ledger, name: bill.name } }, select: { name: true } });
      if (opening) continue;
      const [hit] = await db.$queryRaw<{ one: number }[]>`/* bill in tally */
        SELECT 1 AS one FROM tally_voucher_links k
         WHERE k.parsed @> jsonb_build_object('ledgers', jsonb_build_array(jsonb_build_object('ledger', ${bill.ledger}::text, 'bills', jsonb_build_array(jsonb_build_object('name', ${bill.name}::text)))))
           AND k."companyId" = ${conn.companyId} AND k.mode = ${conn.mode}::"TallyMode" AND k.epoch = ${conn.epoch}::int
           AND NOT k.cancelled AND NOT k.deleted AND k."remoteId" IS DISTINCT FROM ${b.remoteId}::text
         LIMIT 1`;
      if (!hit) return bill;
    }
    return null;
  }

  /**
   * A job leased for a voucher whose cancellation is final (F-c, the second guard after applyBuild): to a person, never sent. Only as
   * read (compare-and-set on its state). True when refused.
   */
  async refuseAfterCancel(db: Db | PrismaService, job: TallyJob, final: FinalCancel, now: Date): Promise<boolean> {
    const text = cancelFinalText(final, job.action as TallyAction);
    const res = await db.tallyJob.updateMany({
      where: { id: job.id, state: job.state },
      data: { state: 'DLQ', errorCode: 'CANCEL_FINAL', errorText: text, heldReason: null, nextAttemptAt: null, sendNow: false, leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, lookupBy: null },
    });
    if (!res.count) return false;
    await db.tallyAttempt.create({ data: { jobId: job.id, outcome: 'REJECTED', code: 'CANCEL_FINAL', text: `Not sent: ${text}`, at: now } });
    if (job.lane === 'VOUCHER') await markDirty(db as Db, job.companyId, job.mode, [job.docDate]);
    return true;
  }

  /**
   * What Tally may still hold of a sale's or credit note's IRN and e-way bill before an alteration (0.2.0 piece 12a, F-b): what we
   * sent on any job of the document, then our last read of its voucher (the link of the latest epoch). One aggregate statement, by the
   * (companyId, mode, ref, seq) and (companyId, mode, ref) indexes; the payloads are matched in the database, never fetched.
   * A brought-in document's IRN and e-way bill in Tally are Tally's own (fault F17): never cleared unless we sent one.
   */
  async carriedLaw(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode'>, ref: string, broughtIn: boolean): Promise<CarriedLaw> {
    const [r] = await db.$queryRaw<{ irnSent: boolean | null; ewaySent: boolean | null; statutory: Record<string, unknown> | null; irn: string | null; ewayNo: string | null; linked: boolean }[]>`/* carried law */
      SELECT (SELECT bool_or(j."payloadXml" ~ '<IRN>[^<]') FROM tally_jobs j WHERE j."companyId" = ${conn.companyId} AND j.mode = ${conn.mode}::"TallyMode" AND j.ref = ${ref}) AS "irnSent",
             (SELECT bool_or(j."payloadXml" ~ '<BILLNUMBER>[^<]') FROM tally_jobs j WHERE j."companyId" = ${conn.companyId} AND j.mode = ${conn.mode}::"TallyMode" AND j.ref = ${ref}) AS "ewaySent",
             l.parsed -> 'statutory' AS statutory, l.irn, l."ewayNo", l.id IS NOT NULL AS linked
        FROM (SELECT 1) one
        LEFT JOIN LATERAL (SELECT k.id, k.parsed, k.irn, k."ewayNo" FROM tally_voucher_links k WHERE k."companyId" = ${conn.companyId} AND k.mode = ${conn.mode}::"TallyMode" AND k.ref = ${ref} AND NOT k.deleted
                           ORDER BY k.epoch DESC LIMIT 1) l ON true`;
    const known = (sent: boolean | null, held: string | null, field: string): boolean | null => {
      if (sent) return true;
      if (broughtIn) return false;
      if (held) return true;
      return r?.linked && r.statutory && field in r.statutory ? r.statutory[field] != null : null;
    };
    return { irn: known(r?.irnSent ?? null, r?.irn ?? null, 'irn'), eway: known(r?.ewaySent ?? null, r?.ewayNo ?? null, 'ewayNo') };
  }

  /**
   * 0.2.0 step 4-1: the bill each parent opens in Tally, for the vouchers set against it (vouchers.ts agstName). A bill renamed after a
   * receipt was set against it leaves that receipt on a loose bill of the old name (T0, 7 Dec 2026), so what is set against a bill goes
   * only once Tally holds the bill under its final name:
   *  - a parent whose create named its bill by a number (sent with the app's number on a Manual type, or numbered by the ERP before):
   *    final at once, named so;
   *  - a parent whose create named its bill by its document id (Tally numbers it, no number yet): final once a job of it that Tally
   *    confirmed (SYNCED, VERIFIED) carries another name, Tally's number (the follow-up alteration, scan.service.ts renameKeys); until
   *    then it waits, as does a parent whose create is not built yet; 0.2.0 step 5-1: once Tally's number is read back without the
   *    document's own year (vouchers.ts yearSuffixed) no rename comes, and the document id is final;
   *  - a parent with no job: one from before the sync start (or one its owner no longer has) is in Tally already, named as its owner says;
   *    any other waits for its job;
   *  - a parent brought in from Tally, withdrawn or closed by a person, or whose create opens no bill: named as its owner says, as before.
   * One statement for the parents (one or a few), each its latest CREATE by tally_jobs_companyId_mode_ref_seq_idx and its latest confirmed
   * job with a bill name by the same index.
   */
  async parentBills(db: Db, ctx: QueueContext, parents: Map<string, string>): Promise<Map<string, ParentBill>> {
    const { companyId, mode } = ctx.conn;
    const refs = [...parents.keys()];
    const rows = await db.$queryRaw<{ ref: string; state: string; docId: string; broughtIn: boolean; unbuilt: boolean; createBill: string | null; tallyNumber: string | null; docDate: string; confirmedBill: string | null }[]>`/* parent bills */
      SELECT r.ref, c.state, c."docId"::text AS "docId", c."broughtIn", c.unbuilt, c."billName" AS "createBill", c."tallyNumber", c."docDate"::text AS "docDate",
             (SELECT k."billName" FROM tally_jobs k
               WHERE k."companyId" = ${companyId} AND k.mode = ${mode}::"TallyMode" AND k.ref = r.ref AND k.state IN ('SYNCED', 'VERIFIED') AND k."billName" IS NOT NULL
               ORDER BY k.seq DESC LIMIT 1) AS "confirmedBill"
        FROM unnest(${refs}::text[]) AS r(ref)
        CROSS JOIN LATERAL (
          SELECT t.state, t."docId", t."broughtIn", t."billName", t."tallyNumber", t."docDate", (t.state = 'HELD' AND t."payloadXml" = '') AS unbuilt FROM tally_jobs t
           WHERE t."companyId" = ${companyId} AND t.mode = ${mode}::"TallyMode" AND t.ref = r.ref AND t.action = 'CREATE' AND t.state <> 'SUPERSEDED'
           ORDER BY t.seq DESC LIMIT 1) c`;
    const out = new Map<string, ParentBill>();
    const byRef = new Map(rows.map((r) => [r.ref, r]));
    for (const ref of refs) {
      const label = parents.get(ref)!;
      const c = byRef.get(ref);
      if (!c) {
        const parsed = parseRef(ref, companyId);
        if (!parsed) continue;
        let head = ctx.parents?.get(ref);
        try {
          if (head === undefined) head = await this.owners.parentHeader(companyId, parsed.kind, parsed.docId);
        } catch {
          throw new TallyWait(`Waits: ${label} could not be looked up`);
        }
        // From before the sync start, or not its owner's any more: in Tally already, or never. Else its job is waited for
        if (!head || (head.at && head.at < ctx.conn.syncStart)) continue;
        out.set(ref, { name: null, label, why: `Waits for ${label}` });
        continue;
      }
      if (c.broughtIn || c.state === 'WITHDRAWN' || c.state === 'RESOLVED') continue;
      if (c.unbuilt) {
        out.set(ref, { name: null, label, why: `Waits for ${label}` });
        continue;
      }
      if (!c.createBill) continue;
      // Named by a number at its create: final. Named by its id: final once Tally confirmed it under another name (the rename)
      if (c.createBill !== c.docId) out.set(ref, { name: c.createBill, label });
      // 0.2.0 step 5-1: Tally's number read back without its own year is never renamed to: the document id is final
      else if (c.tallyNumber && !yearSuffixed(c.tallyNumber, c.docDate)) out.set(ref, { name: c.docId, label });
      else out.set(ref, { name: c.confirmedBill && c.confirmedBill !== c.docId ? c.confirmedBill : null, label });
    }
    return out;
  }

  /**
   * 0.2.0 step 4-1: the number Tally gave each of these vouchers, as the ERP holds it (vouchers.ts heldNumber): its create's read-back
   * number (tallyNumber, the one voucher.numbered announced), else Tally's number as last read (its link of the latest epoch). Pending
   * while its create, sent without a number, is not confirmed yet. Only a voucher whose create went without the app's number is listed;
   * billById when that create named its bill by the document id (0.2.0 step 5-1: the bill takes Tally's number only with its year).
   * One statement, by tally_jobs_companyId_mode_ref_seq_idx and tally_voucher_links_companyId_mode_ref_idx.
   */
  async heldNumbers(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode'>, refs: string[]): Promise<Map<string, HeldNumber>> {
    const rows = await db.$queryRaw<{ ref: string; voucherNo: string | null; tallyNumber: string | null; state: string; billById: boolean; linked: string | null }[]>`/* held numbers */
      SELECT r.ref, c."voucherNo", c."tallyNumber", c.state, (c."billName" IS NOT DISTINCT FROM c."docId"::text) AS "billById",
             (SELECT k.number FROM tally_voucher_links k WHERE k."companyId" = ${conn.companyId} AND k.mode = ${conn.mode}::"TallyMode" AND k.ref = r.ref AND NOT k.deleted ORDER BY k.epoch DESC LIMIT 1) AS linked
        FROM unnest(${refs}::text[]) AS r(ref)
        CROSS JOIN LATERAL (
          SELECT t."voucherNo", t."tallyNumber", t.state, t."billName", t."docId" FROM tally_jobs t
           WHERE t."companyId" = ${conn.companyId} AND t.mode = ${conn.mode}::"TallyMode" AND t.ref = r.ref AND t.action = 'CREATE' AND t.state <> 'SUPERSEDED'
           ORDER BY t.seq DESC LIMIT 1) c`;
    const out = new Map<string, HeldNumber>();
    for (const r of rows) {
      if (r.voucherNo != null) continue;
      const number = r.tallyNumber ?? r.linked ?? null;
      out.set(r.ref, { number, pending: !number && !CONFIRMED_STATES.includes(r.state as TallyJobState), billById: r.billById });
    }
    return out;
  }

  /**
   * 0.2.0 step 4-1: the documents whose latest CREATE went without a number, not brought in, with its bill named by the document id
   * (no number yet when it was built) and Tally's number read back (tallyNumber, numberedAt): the scan renames their bill to it
   * (scan.service.ts renameKeys). One whose bill was named by the ERP's number keeps it. 0.2.0 step 5-1: only a number that carries the
   * document's own financial year (vouchers.ts yearSuffixed); any other keeps the document id as its bill's name, so a bill of one year
   * never meets the same name in another. One look-up per ref, by the latest job per document index.
   */
  async renameNumbers(db: Db | PrismaService, conn: Pick<TallyConnection, 'companyId' | 'mode'>, refs: string[]): Promise<Map<string, { number: string; at: Date | null }>> {
    if (!refs.length) return new Map();
    const rows = await db.$queryRaw<{ ref: string; tallyNumber: string; numberedAt: Date | null; docDate: string }[]>`/* rename numbers */
      SELECT r.ref, c."tallyNumber", c."numberedAt", c."docDate"::text AS "docDate"
        FROM unnest(${refs}::text[]) AS r(ref)
        CROSS JOIN LATERAL (
          SELECT t."voucherNo", t."tallyNumber", t."numberedAt", t."broughtIn", t."billName", t."docId", t."docDate" FROM tally_jobs t
           WHERE t."companyId" = ${conn.companyId} AND t.mode = ${conn.mode}::"TallyMode" AND t.ref = r.ref AND t.action = 'CREATE' AND t.state <> 'SUPERSEDED'
           ORDER BY t.seq DESC LIMIT 1) c
       WHERE c."voucherNo" IS NULL AND NOT c."broughtIn" AND c."tallyNumber" IS NOT NULL AND c."billName" = c."docId"::text`;
    return new Map(rows.filter((r) => yearSuffixed(r.tallyNumber, r.docDate)).map((r) => [r.ref, { number: r.tallyNumber, at: r.numberedAt }]));
  }

  /** Masters and parents become dependsOn (business logic section 2). A parent with no job yet is waited for. */
  private async dependencies(db: Db, ctx: QueueContext, b: BuiltVoucher, baseDeps: string[], preSync = new Set<string>()): Promise<string[]> {
    for (const m of b.masters) {
      const wm = parseRef(m, ctx.conn.companyId);
      if (wm?.kind === 'WM_ITEM') await this.ensureWmJob(db, ctx, wm.docId);
    }
    await this.loadLatest(db, ctx, [...b.masters, ...b.parents]);
    const deps = new Set(baseDeps);
    for (const m of b.masters) {
      const dep = ctx.latest.get(m);
      if (!dep) continue;
      if (dep.action !== 'ALTER') {
        deps.add(dep.id);
        continue;
      }
      // An alteration of a ledger or item that is there keeps no voucher waiting, least of all one a person must look at: only the
      // job that makes it does
      const made = await db.tallyJob.findFirst({ where: { companyId: ctx.conn.companyId, mode: ctx.conn.mode, ref: m, action: 'CREATE', state: { notIn: DONE_STATES } }, orderBy: { seq: 'desc' }, select: { id: true } });
      if (made) deps.add(made.id);
    }
    for (const p of b.parents) {
      const dep = ctx.latest.get(p);
      if (dep) {
        deps.add(dep.id);
        continue;
      }
      const parsed = parseRef(p, ctx.conn.companyId);
      if (!parsed) continue;
      let head = ctx.parents?.get(p);
      try {
        if (head === undefined) head = await this.owners.parentHeader(ctx.conn.companyId, parsed.kind, parsed.docId);
      } catch {
        // An owner that cannot be read now is no fault of the document: it waits, and is built on a later round
        throw new TallyWait(`Waits: ${b.parentLabels[p] ?? p} could not be looked up`);
      }
      // A parent from before the sync start is in Tally already; an opening document never goes
      if (!head || (head.at && head.at < ctx.conn.syncStart)) {
        preSync.add(p);
        continue;
      }
      deps.add(waitEntry(p, b.parentLabels[p] ?? p));
    }
    return [...deps];
  }

  /**
   * The headers of the parents these documents name, read with no lock held, so that making their jobs under it reads no owner. One
   * that cannot be read now is asked for again there, and its document waits.
   */
  async readParents(ctx: QueueContext, docs: { doc: AnyDoc | null | undefined; action: TallyAction }[]): Promise<void> {
    const wanted = new Map<TallyJobKind, Set<string>>();
    for (const { doc, action } of docs) {
      let parents: string[] = [];
      try {
        parents = doc ? buildFor(ctx.book, doc, action)?.parents ?? [] : [];
      } catch {
        // What cannot be built says so when its job is made
      }
      for (const p of parents) {
        const ref = parseRef(p, ctx.conn.companyId);
        if (ref) wanted.set(ref.kind, (wanted.get(ref.kind) ?? new Set<string>()).add(ref.docId));
      }
    }
    ctx.parents ??= new Map();
    for (const [kind, ids] of wanted) {
      try {
        const heads = await this.owners.parentHeaders(ctx.conn.companyId, kind, [...ids]);
        for (const id of ids) ctx.parents.set(refOf(ctx.conn.companyId, kind, id), heads.get(id) ?? null);
      } catch (err) {
        this.logger.warn(`Parents of kind ${kind} not read before the lock: ${(err as Error).message}`);
      }
    }
  }

  /** A product with World Market stock and no WM- item in this book: its item goes first (demo ensureWmJob). */
  async ensureWmJob(db: Db, ctx: QueueContext, itemId: string) {
    const ref = refOf(ctx.conn.companyId, 'WM_ITEM', itemId);
    await this.loadLatest(db, ctx, [ref]);
    if (ctx.latest.has(ref)) return;
    const item = ctx.book.items.get(itemId);
    if (!item) return;
    const src: JobSource = { kind: 'WM_ITEM', docId: itemId, docNo: `${ctx.book.mapping.wmPrefix}${item.tally_name ?? item.name}`, at: ctx.now, key: '', ready: true, cancelled: false };
    await this.createFor(db, ctx, src, 'CREATE', { kind: 'WM_ITEM', doc: item });
  }

  /**
   * Builds a job's frozen payload again from its document (demo rebuild), already read (null: the owner no longer has it): when a
   * person fixed a name it needed, retried a job with no XML, or the parent a waiting job needed now exists. Only a job held and
   * unbuilt, as it was read: one that moved meanwhile is never written over.
   */
  private async rebuildWith(db: Db, ctx: QueueContext, job: TallyJob, doc: AnyDoc | null): Promise<void> {
    const asRead = { id: job.id, state: 'HELD' as const, payloadXml: '', errorCode: null };
    const keep = job.dependsOn.filter((d) => !d.startsWith(WAIT_PREFIX));
    const base = keep.length ? keep : [];
    const outcome = doc
      ? await this.applyBuild(db, ctx, job.kind as TallyJobKind, job.action as TallyAction, doc, base, { ref: job.ref, broughtIn: job.broughtIn })
      : this.missing({ kind: job.kind as TallyJobKind, docId: job.docId, docNo: job.docNo, at: job.docAt, key: job.key, ready: true, cancelled: false }, base);
    if (!outcome) {
      // The document no longer needs a voucher (a transfer now between two godowns Tally cannot tell apart)
      if (!(await db.tallyJob.updateMany({ where: asRead, data: { state: 'RESOLVED', heldReason: null } })).count) return;
      await db.tallyAttempt.create({ data: { jobId: job.id, outcome: 'NOT_SENT', text: 'Rebuilt: this document no longer needs a voucher in Tally.', at: ctx.now } });
      if (job.lane === 'VOUCHER') await markDirty(db, job.companyId, job.mode, [job.docDate]);
      return;
    }
    const res = await db.tallyJob.updateMany({
      where: asRead,
      data: {
        docNo: outcome.docNo, docDate: toDbDate(outcome.docDate), party: outcome.party, voucherType: outcome.voucherType, voucherNo: outcome.voucherNo, payloadXml: outcome.payloadXml, billName: outcome.billName ?? null,
        remoteId: outcome.remoteId, dependsOn: outcome.dependsOn, state: outcome.state, heldReason: outcome.heldReason, errorCode: outcome.errorCode,
        errorText: outcome.errorText, problem: outcome.problem,
        ...(job.action === 'CREATE' ? { seriesKey: outcome.seriesKey, seriesFy: outcome.seriesFy, seriesNo: outcome.seriesNo } : {}),
      },
    });
    if (!res.count) return;
    if (outcome.attemptText) await db.tallyAttempt.create({ data: { jobId: job.id, outcome: 'NOT_SENT', code: outcome.errorCode, text: outcome.attemptText, at: ctx.now } });
    if (outcome.state === 'RESOLVED') await this.outcomes.standing(db, job, 'REMOVED', ctx.now);
    if (job.lane === 'VOUCHER') await markDirty(db, job.companyId, job.mode, [job.docDate, toDbDate(outcome.docDate)]);
  }

  /**
   * Marks waiting jobs to be built again: held, unbuilt, their documents read later with no lock held (buildWaiting, the scan).
   * Every one that matches, a page at a time; no owner is read here. One from the needs-a-person list starts afresh, as with
   * Retry, and one Tally may hold is looked up first. One with the connector is left alone. Returns the documents.
   */
  async buildAgain(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode'>, where: Prisma.TallyJobWhereInput, why: { outcome: string; text: string; by?: string }, now: Date): Promise<string[]> {
    const docNos: string[] = [];
    let after = BigInt(0);
    for (;;) {
      const page: { id: string; seq: bigint; docNo: string }[] = await db.tallyJob.findMany({
        where: { AND: [where, { companyId: conn.companyId, mode: conn.mode, seq: { gt: after }, state: { in: ['QUEUED', 'HELD', 'FAILED', 'DLQ'] } }] },
        orderBy: { seq: 'asc' },
        take: AGAIN_PAGE,
        select: { id: true, seq: true, docNo: true },
      });
      if (!page.length) return docNos;
      await db.$executeRaw`/* build-again */
        UPDATE tally_jobs SET state = 'HELD', "heldReason" = ${TO_BUILD}, "payloadXml" = '', "errorCode" = NULL, "errorText" = NULL, problem = NULL, "nextAttemptAt" = NULL, "sendNow" = false, "lookupBy" = NULL,
               "stopsSeen" = CASE WHEN state IN ('DLQ', 'FAILED') THEN stops ELSE "stopsSeen" END, "lostReplies" = CASE WHEN state IN ('DLQ', 'FAILED') THEN 0 ELSE "lostReplies" END,
               attempts = CASE WHEN state IN ('DLQ', 'FAILED') THEN 0 ELSE attempts END, "readBackTries" = CASE WHEN state IN ('DLQ', 'FAILED') THEN 0 ELSE "readBackTries" END,
               "outcomeUnknown" = "outcomeUnknown" OR (state IN ('DLQ', 'FAILED') AND "tallyMasterId" IS NOT NULL)
         WHERE id = ANY(${page.map((j) => j.id)}::uuid[]) AND state IN ('QUEUED', 'HELD', 'FAILED', 'DLQ')`;
      await db.tallyAttempt.createMany({ data: page.map((j) => ({ jobId: j.id, outcome: why.outcome, text: why.text, by: why.by ?? null, at: now })) });
      docNos.push(...page.map((j) => j.docNo));
      if (page.length < AGAIN_PAGE) return docNos;
      after = page[page.length - 1].seq;
    }
  }

  /**
   * After a types read is written (reads.service.ts types, under the company's lock), the jobs held because their voucher type was not
   * known (VOUCHER_TYPE_NOT_READ, 0.2.0 step 3-1, D2-51), in queue order: a type now listed is built again (buildAgain; the scan builds
   * them in seq order, the order their documents were found); a type this read still does not list goes to a person, with that code, if
   * the job was held before this read was asked; one held since then waits for the next read, which is asked (true). Never one Tally may
   * hold: held jobs were never built, so none was sent. A page at a time on the [companyId, mode, state, seq] index.
   */
  async typesRead(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode'>, askedAt: Date, now: Date): Promise<{ released: number; toPerson: number; waiting: number }> {
    const numbering = await this.mapping.numbering(db, conn.companyId);
    const out = { released: 0, toPerson: 0, waiting: 0 };
    let after = BigInt(0);
    for (;;) {
      const page = await db.tallyJob.findMany({
        where: { companyId: conn.companyId, mode: conn.mode, state: 'HELD', seq: { gt: after }, errorCode: 'VOUCHER_TYPE_NOT_READ' },
        orderBy: { seq: 'asc' },
        take: AGAIN_PAGE,
        select: { id: true, seq: true, voucherType: true, heldReason: true },
      });
      if (!page.length) return out;
      const known = page.filter((j) => !!j.voucherType && numbering.has(j.voucherType.toLowerCase()));
      if (known.length) {
        const types = [...new Set(known.map((j) => j.voucherType!))];
        out.released += (await this.buildAgain(db, conn, { id: { in: known.map((j) => j.id) }, state: 'HELD', errorCode: 'VOUCHER_TYPE_NOT_READ' }, { outcome: 'RETRY', text: `Tally's voucher types were read (${types.join(', ')}): built again, in line.` }, now)).length;
      }
      const unknown = page.filter((j) => !known.includes(j));
      if (unknown.length) {
        // When each was held last: its latest hold attempt, by the attempts' [jobId, at] index
        const held = await db.tallyAttempt.groupBy({ by: ['jobId'], where: { jobId: { in: unknown.map((j) => j.id) }, code: 'VOUCHER_TYPE_NOT_READ' }, _max: { at: true }, orderBy: { jobId: 'asc' }, take: unknown.length });
        const heldAt = new Map(held.map((h) => [h.jobId, h._max.at]));
        const late = unknown.filter((j) => { const at = heldAt.get(j.id); return !at || at >= askedAt; });
        const stale = unknown.filter((j) => !late.includes(j));
        out.waiting += late.length;
        for (const j of stale) {
          const text = `Tally's voucher types were read and do not list "${j.voucherType}", so whether Tally numbers it is not known: not sent. Check the type in Tally (create it, or correct its name in the mapping), then Retry.`;
          const res = await db.tallyJob.updateMany({ where: { id: j.id, state: 'HELD', errorCode: 'VOUCHER_TYPE_NOT_READ' }, data: { state: 'DLQ', heldReason: null, errorText: text } });
          if (!res.count) continue;
          await db.tallyAttempt.create({ data: { jobId: j.id, outcome: 'NOT_SENT', code: 'VOUCHER_TYPE_NOT_READ', text: `Not sent: ${text}`, at: now } });
          out.toPerson++;
        }
      }
      if (page.length < AGAIN_PAGE) return out;
      after = page[page.length - 1].seq;
    }
  }

  /** Whether a job waits for the voucher types to be read (VOUCHER_TYPE_NOT_READ): the scan asks for them then. One index entry. */
  async waitsForTypes(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode'>): Promise<boolean> {
    return !!(await db.tallyJob.findFirst({ where: { companyId: conn.companyId, mode: conn.mode, state: 'HELD', errorCode: 'VOUCHER_TYPE_NOT_READ' }, orderBy: { seq: 'asc' }, select: { id: true } }));
  }

  /**
   * Jobs on the needs-a-person list for one error code only (UNKNOWN_UNIT once units arrive): built again with what is known now.
   * A job that still cannot be built goes back to the list with the same code. Never sent before (a pre-flight failure, empty
   * XML), so nothing can post twice. Returns the documents.
   */
  requeueCode(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode'>, code: TallyErrorCode, text: string, now: Date): Promise<string[]> {
    return this.buildAgain(db, conn, { state: { in: ['DLQ', 'FAILED'] }, errorCode: code, payloadXml: '', tallyMasterId: null }, { outcome: 'RETRY', text }, now);
  }

  /**
   * Waiting jobs that froze a name Tally turned out not to hold: built again, so pre-flight sends them to a person before they go
   * to Tally. Only jobs that never reached Tally (no Tally id, outcome known).
   */
  async rebuildFrozenName(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode'>, name: string, text: string, now: Date): Promise<number> {
    return (await this.buildAgain(db, conn, { state: { in: ['QUEUED', 'HELD'] }, tallyMasterId: null, outcomeUnknown: false, payloadXml: { contains: `>${esc(name)}<`, mode: 'insensitive' } }, { outcome: 'NOT_SENT', text }, now)).length;
  }

  /**
   * Held jobs not built yet, a few pages of them, the documents read with no lock and each page built under it: what a person's
   * step or a fresh list marked (buildAgain) goes at once. The scan does the rest. Never throws for an owner that cannot be read.
   */
  async buildWaiting(prisma: PrismaService, conn: TallyConnection, now: Date): Promise<void> {
    try {
      const ctx = await this.context(prisma, conn, now, { stamp: true });
      let after: bigint | null = BigInt(0);
      for (let i = 0; i < UNBUILT_PAGES && after != null; i++) {
        const page: WaitingRebuild = await this.prepareWaiting(prisma, ctx, after);
        after = page.next;
        await withCompanyLock(prisma, conn.companyId, async (db) => {
          await this.refreshContext(db, ctx);
          await this.applyWaiting(db, ctx, page);
          const fresh = await db.tallyConnection.findUnique({ where: { id: conn.id } });
          if (fresh && after == null) await this.refreshHolds(db, fresh, ctx.book.mapping, now);
        }, { wait: true, timeoutMs: 60_000 });
      }
    } catch (err) {
      this.logger.warn(`Jobs of ${conn.companyId} to be built again are left to the scan: ${(err as Error).message}`);
    }
  }

  /** The scan's next page of unbuilt jobs: each round goes on where the one before ended, then begins again. */
  async nextWaiting(db: Db, ctx: QueueContext): Promise<WaitingRebuild> {
    const key = `${ctx.conn.companyId}|${ctx.conn.mode}`;
    const page = await this.prepareWaiting(db, ctx, this.unbuiltAfter.get(key) ?? BigInt(0));
    if (page.next == null) this.unbuiltAfter.delete(key);
    else this.unbuiltAfter.set(key, page.next);
    return page;
  }

  /**
   * A page of held jobs not built yet, with their documents read in a few statements per kind (loadDocs), never one by one. Read
   * before the company's lock is taken: `db` need not be a transaction. A kind whose owner cannot be read waits for the next round.
   */
  async prepareWaiting(db: Db, ctx: QueueContext, after = BigInt(0)): Promise<WaitingRebuild> {
    const waiting = await db.$queryRaw<Pick<TallyJob, 'id' | 'kind' | 'docId' | 'seq' | 'action'>[]>`/* unbuilt */
      SELECT j.id, j.kind, j."docId", j.seq, j.action FROM tally_jobs j
       WHERE j."companyId" = ${ctx.conn.companyId} AND j.mode = ${ctx.conn.mode}::"TallyMode" AND j.state = 'HELD' AND j."payloadXml" = '' AND j."errorCode" IS NULL AND j.seq > ${after}::bigint
       ORDER BY j.seq LIMIT ${UNBUILT_PAGE}::int`;
    const docs = new Map<string, AnyDoc | null>();
    const byKind = new Map<TallyJobKind, string[]>();
    for (const j of waiting) byKind.set(j.kind as TallyJobKind, [...(byKind.get(j.kind as TallyJobKind) ?? []), j.docId]);
    for (const [kind, ids] of byKind) {
      try {
        const loaded = await this.owners.loadDocs(ctx.book, kind, await this.owners.headersByIds(kind, ctx.conn.companyId, ids));
        for (const id of ids) docs.set(`${kind}:${id}`, loaded.get(id) ?? null);
      } catch (err) {
        this.logger.warn(`Held ${kind} jobs of ${ctx.conn.companyId} not rebuilt this round: ${(err as Error).message}`);
      }
    }
    ctx.parents = new Map();
    await this.readParents(ctx, waiting.map((j) => ({ doc: docs.get(`${j.kind}:${j.docId}`), action: j.action as TallyAction })));
    return { ids: waiting.filter((j) => docs.has(`${j.kind}:${j.docId}`)).map((j) => j.id), docs, next: waiting.length < UNBUILT_PAGE ? null : BigInt(waiting[waiting.length - 1].seq) };
  }

  /** Under the company's lock: each prepared job still held and unbuilt is rebuilt with the document read for it. */
  async applyWaiting(db: Db, ctx: QueueContext, prepared: WaitingRebuild) {
    if (!prepared.ids.length) return;
    const jobs = await db.tallyJob.findMany({ where: { id: { in: prepared.ids }, state: 'HELD', payloadXml: '', errorCode: null }, orderBy: { seq: 'asc' }, take: prepared.ids.length });
    for (const j of jobs) {
      const key = `${j.kind}:${j.docId}`;
      if (prepared.docs.has(key)) await this.rebuildWith(db, ctx, j, prepared.docs.get(key) ?? null);
    }
  }

  // ---------------------------------------------------------------------------
  // Holds (demo refreshHolds), with the series' expected next number per financial year
  // ---------------------------------------------------------------------------

  /**
   * Works out which waiting jobs are held, and why, in the documented order. Writes only what changed. Every scan round and
   * whenever something moved the whole queue (a pause of the backup, the open period, a person's step), so it pages through the
   * waiting jobs, HOLDS_PAGE a statement, on the whole [companyId, mode, state, lane, seq] index, and never reads a payload. Left
   * out by the query itself: a job not built yet (held, no XML, no error), which keeps its own reason until a rebuild, and a job
   * held for what Tally did (KEPT_HOLDS), which only its own step releases.
   */
  async refreshHolds(db: Db, conn: HoldConn, mapping: MappingData, now = new Date()) {
    const { companyId, mode } = conn;
    const series: SeriesCache = { expected: new Map(), atNumber: new Map(), lowestOpen: new Map() };
    const holdTypes = await this.typeHolds(db, companyId, mapping);
    for (const state of ['QUEUED', 'HELD'] as const) {
      for (const lane of ['MASTER', 'VOUCHER'] as const) {
        let after: bigint | null = null;
        for (;;) {
          const waiting: WaitingJob[] = await db.$queryRaw<WaitingJob[]>`/* waiting-page */
            SELECT ${WAITING_COLUMNS} FROM tally_jobs j
             WHERE (j."companyId", j.mode, j.state, j.lane, j.seq) > (${companyId}, ${mode}::"TallyMode", ${state}::"TallyJobState", ${lane}::"TallyLane", ${after ?? BigInt(0)}::bigint)
               AND (j."companyId", j.mode, j.state, j.lane) <= (${companyId}, ${mode}::"TallyMode", ${state}::"TallyJobState", ${lane}::"TallyLane")
               AND (${state} <> 'HELD' OR (NOT (j."payloadXml" = '' AND j."errorCode" IS NULL) AND (j."errorCode" IS NULL OR j."errorCode" <> ALL(${KEPT_HOLDS}::text[]))))
             ORDER BY j."companyId", j.mode, j.state, j.lane, j.seq LIMIT ${HOLDS_PAGE}::int`;
          if (!waiting.length) break;
          await this.holdsPage(db, conn, mapping, now, waiting, series, holdTypes);
          if (waiting.length < HOLDS_PAGE) break;
          after = waiting[waiting.length - 1].seq;
        }
      }
    }
  }

  /**
   * After one job's result, under the lock: only the jobs that wait for it, the next ones of its series, and itself. The cost is
   * theirs, never the queue's, so a long queue drains at the pace of its sends.
   */
  async refreshAfter(db: Db, conn: HoldConn, mapping: MappingData, job: Pick<TallyJob, 'id' | 'seriesKey' | 'seriesFy' | 'state' | 'action'> & Partial<Pick<TallyJob, 'kind' | 'voucherType' | 'voucherNo'>>, now = new Date()) {
    const { companyId, mode } = conn;
    const cache: SeriesCache = { expected: new Map(), atNumber: new Map(), lowestOpen: new Map() };
    const holdTypes = await this.typeHolds(db, companyId, mapping);
    const notKept = Prisma.sql`(j.state <> 'HELD' OR (NOT (j."payloadXml" = '' AND j."errorCode" IS NULL) AND (j."errorCode" IS NULL OR j."errorCode" <> ALL(${KEPT_HOLDS}::text[]))))`;
    const own = await db.$queryRaw<WaitingJob[]>`/* waiting-itself */
      SELECT ${WAITING_COLUMNS} FROM tally_jobs j WHERE j.id = ${job.id}::uuid AND j.state IN ('QUEUED', 'HELD') AND ${notKept} LIMIT 1`;
    const series = job.seriesKey && job.action === 'CREATE' ? await db.$queryRaw<WaitingJob[]>`/* waiting-series */
      SELECT ${WAITING_COLUMNS} FROM tally_jobs j
       WHERE j."companyId" = ${companyId} AND j.mode = ${mode}::"TallyMode" AND j."seriesKey" = ${job.seriesKey} AND j."seriesFy" IS NOT DISTINCT FROM ${job.seriesFy} AND j."seriesNo" IS NOT NULL
         AND j.action = 'CREATE' AND j.state IN ('QUEUED', 'HELD', 'SENDING', 'FAILED', 'DLQ') AND j.state IN ('QUEUED', 'HELD') AND ${notKept}
       ORDER BY j."seriesNo" LIMIT ${JOBS_PER_REF}::int` : [];
    // 0.2.0 step 4-1: the next unnumbered creates of its voucher type, which wait for it in date order
    const sameType = job.action === 'CREATE' && job.voucherType && job.voucherNo == null && job.kind && !isMaster(job.kind as TallyJobKind) ? await db.$queryRaw<WaitingJob[]>`/* waiting-date-order */
      SELECT ${WAITING_COLUMNS} FROM tally_jobs j
       WHERE j."companyId" = ${companyId} AND j.mode = ${mode}::"TallyMode" AND j."voucherType" = ${job.voucherType} AND j.lane = 'VOUCHER' AND j.action = 'CREATE' AND j."voucherNo" IS NULL AND j."seriesNo" IS NULL
         AND j.state IN (${DATE_ORDER_SQL}) AND j.state IN ('QUEUED', 'HELD') AND ${notKept}
       ORDER BY j."docDate", j.seq LIMIT ${JOBS_PER_REF}::int` : [];
    const first = new Map([...own, ...series, ...sameType].map((j) => [j.id, j]));
    if (first.size) await this.holdsPage(db, conn, mapping, now, [...first.values()], cache, holdTypes);
    if (!isSeriesDone(job.state as TallyJobState)) return;
    let after = BigInt(0);
    for (;;) {
      const page: WaitingJob[] = await db.$queryRaw<WaitingJob[]>`/* waiting-after */
        SELECT ${WAITING_COLUMNS} FROM tally_jobs j
         WHERE j."dependsOn" @> ARRAY[${job.id}]::text[] AND j.state IN ('QUEUED', 'HELD') AND j.seq > ${after}::bigint AND ${notKept}
         ORDER BY j.seq LIMIT ${HOLDS_PAGE}::int`;
      const waiting = page.filter((j) => !first.has(j.id));
      if (waiting.length) await this.holdsPage(db, conn, mapping, now, waiting, cache, holdTypes);
      if (page.length < HOLDS_PAGE) return;
      after = page[page.length - 1].seq;
    }
  }

  /**
   * The voucher types that hold their jobs, by lower-case name, in one read of the company's types (its primary-key range, at most a few
   * dozen rows): those whose number series can renumber or repeat, when the company holds their jobs (P4 4.8), and, whatever typeCheck
   * says, those not active in Tally (0.2.0 step 5-6), which Tally would refuse a voucher of.
   */
  private async typeHolds(db: Db, companyId: string, mapping: MappingData): Promise<TypeHolds> {
    const hold = mapping.typeCheck === 'HOLD';
    const rows = await db.tallyVoucherType.findMany({ where: { companyId, OR: [...(hold ? [{ unsafe: { not: null } }] : []), { active: false }] }, orderBy: { nameKey: 'asc' }, take: 500, select: { nameKey: true, name: true, unsafe: true, active: true } });
    return {
      unsafe: new Map(rows.filter((r) => hold && r.unsafe).map((r) => [r.nameKey, r.unsafe!])),
      inactive: new Map(rows.filter((r) => !r.active).map((r) => [r.nameKey, r.name])),
    };
  }

  private async holdsPage(db: Db, conn: HoldConn, mapping: MappingData, now: Date, waiting: WaitingJob[], cache: SeriesCache, typeHolds: TypeHolds) {
    const { companyId, mode } = conn;
    const depIds = [...new Set(waiting.flatMap((j) => j.dependsOn).filter((d) => !d.startsWith(WAIT_PREFIX)))];
    const depById = new Map<string, { id: string; state: string; docNo: string }>();
    for (let i = 0; i < depIds.length; i += HOLDS_PAGE) {
      const part = depIds.slice(i, i + HOLDS_PAGE);
      for (const d of await db.tallyJob.findMany({ where: { id: { in: part } }, take: part.length, select: { id: true, state: true, docNo: true } })) depById.set(d.id, d);
    }

    // Parents that had no job: replaced by the job once it exists
    const waitRefs = [...new Set(waiting.flatMap((j) => j.dependsOn.map((d) => parseWait(d, companyId)).filter((w): w is NonNullable<typeof w> => !!w).map((w) => w.ref)))];
    const parentByRef = await this.readLatest(db, conn, waitRefs);

    // Only the series a waiting CREATE of this page is in (cached across pages), and for each only what its check needs: its
    // expected number, the job at that number, or the lowest not-done CREATE where no number is expected yet. One statement for
    // all the page's series of each kind (Q12, 0.2.0 step 2a-1), each series one small range of the series index, never the
    // series' history (this runs on every result, under the lock)
    const { expected: expectedBy, atNumber, lowestOpen } = cache;
    const series = new Map<string, { seriesKey: string; seriesFy: string | null }>();
    for (const j of waiting) {
      const k = `${j.seriesKey}|${j.seriesFy ?? ''}`;
      if (j.action === 'CREATE' && j.seriesKey && j.seriesNo != null && !cache.seen?.has(k)) series.set(k, { seriesKey: j.seriesKey, seriesFy: j.seriesFy });
    }
    const keys = [...new Set([...series.values()].map((s) => s.seriesKey))];
    if (keys.length) {
      for (const e of await db.seriesExpected.findMany({ where: { companyId, mode, seriesKey: { in: keys } }, take: 1000 })) expectedBy.set(`${e.seriesKey}|${e.fy}`, e.expectedNext);
    }
    cache.seen = new Set([...(cache.seen ?? []), ...series.keys()]);
    const withNumber = [...series].filter(([k]) => expectedBy.get(k) != null).map(([k, s]) => ({ ...s, k, no: expectedBy.get(k)! }));
    const withoutNumber = [...series].filter(([k]) => expectedBy.get(k) == null).map(([k, s]) => ({ ...s, k, no: 0 }));
    for (const h of await this.seriesHolders(db, companyId, mode, withNumber)) atNumber.set(`${h.k}|${h.no}`, { state: h.state, docNo: h.docNo });
    for (const low of await this.lowestOpen(db, companyId, mode, withoutNumber)) lowestOpen.set(low.k, { no: low.seriesNo, docNo: low.docNo });

    // 0.2.0 step 4-1 (date order): the types Tally numbers, read once per refresh, and for the page's unnumbered creates of those types
    // the first of each type still to go, one small range of tally_jobs_date_order per type (cached across pages)
    cache.tallyTypes ??= new Set([...(await this.mapping.numbering(db, companyId))].filter(([, by]) => by === 'TALLY').map(([name]) => name));
    const dateOrder = cache.tallyTypes;
    cache.firstOfType ??= new Map();
    const types = [...new Set(waiting.filter((j) => j.action === 'CREATE' && j.voucherNo == null && j.seriesNo == null && j.voucherType && !isMaster(j.kind as TallyJobKind) && dateOrder.has(j.voucherType.toLowerCase())).map((j) => j.voucherType!))].filter((t) => !cache.firstOfType!.has(t));
    if (types.length) {
      const firsts = await db.$queryRaw<{ voucherType: string; docDate: Date; seq: bigint; docNo: string }[]>`/* date order */
        SELECT t.vt AS "voucherType", x."docDate", x.seq, x."docNo" FROM unnest(${types}::text[]) AS t(vt)
         CROSS JOIN LATERAL (
           SELECT j."docDate", j.seq, j."docNo" FROM tally_jobs j
            WHERE j."companyId" = ${companyId} AND j.mode = ${mode}::"TallyMode" AND j."voucherType" = t.vt AND j.lane = 'VOUCHER' AND j.action = 'CREATE' AND j."voucherNo" IS NULL AND j."seriesNo" IS NULL
              AND j.state IN (${DATE_ORDER_SQL})
            ORDER BY j."docDate", j.seq LIMIT 1) x`;
      for (const t of types) cache.firstOfType.set(t, null);
      for (const f of firsts) cache.firstOfType.set(f.voucherType, { docDate: f.docDate, seq: f.seq, docNo: f.docNo });
    }
    const backup = conn.backup || inBackupWindow(mapping.backupWindows, now);
    const changes: HoldChange[] = [];
    for (const j of waiting) {
      let reason: string | null = null;
      let dependsOn: string[] | null = null;
      for (const d of j.dependsOn) {
        const w = parseWait(d, companyId);
        if (w) {
          const p = parentByRef.get(w.ref);
          if (p) {
            dependsOn = (dependsOn ?? j.dependsOn).map((x) => (x === d ? p.id : x));
            if (!isDone(p.state as TallyJobState)) reason ??= waitsFor(p);
          } else reason ??= `Waits for ${w.label}`;
          continue;
        }
        const dep = depById.get(d);
        if (dep && !isDone(dep.state as TallyJobState)) reason ??= waitsFor(dep);
      }
      if (!reason && j.action === 'CREATE' && j.seriesKey && j.seriesNo != null) {
        const k = `${j.seriesKey}|${j.seriesFy ?? ''}`;
        const e = expectedBy.get(`${j.seriesKey}|${j.seriesFy ?? ''}`);
        if (e != null) {
          const holder = atNumber.get(`${k}|${e}`);
          if (j.seriesNo > e && !(holder && isSeriesDone(holder.state as TallyJobState))) reason = `Waits for ${holder ? waitName(holder.docNo) : `number ${e}`}: this series posts in number order`;
        } else {
          const low = lowestOpen.get(k);
          if (low && low.no < j.seriesNo) reason = `Waits for ${waitName(low.docNo)}: this series posts in number order`;
        }
      }
      // 0.2.0 step 4-1 (D2-2b set aside: series sent in date order): Tally gives a type's numbers in the order its vouchers arrive, so an
      // unnumbered create of a type Tally numbers waits for an earlier one of that type still to go (by date, then by our sequence)
      if (!reason && j.action === 'CREATE' && j.voucherNo == null && j.seriesNo == null && j.voucherType && !isMaster(j.kind as TallyJobKind) && dateOrder.has(j.voucherType.toLowerCase())) {
        const firstOne = cache.firstOfType?.get(j.voucherType) ?? null;
        if (firstOne && (firstOne.docDate < j.docDate || (firstOne.docDate.getTime() === j.docDate.getTime() && firstOne.seq < j.seq))) {
          reason = `Waits for ${waitName(firstOne.docNo)}: Tally numbers ${j.voucherType} in the order they arrive, so they go in date order`;
        }
      }
      // D-N10: a sale cancelled after its voucher left is cancelled in Tally, unless the company's mapping switched that off
      if (!reason && j.kind === 'SALES' && j.action === 'CANCEL' && !mapping.sendSalesCancel) reason = 'Cancelling sales in Tally is switched off in this company’s Tally mapping (send cancelled invoices)';
      // 0.2.0 step 5-6: its voucher type is not active in Tally, which would refuse it: it waits, with the reason, until a types read shows
      // the type active again (each night, or "Read Tally's lists again"), never failing in Tally
      const inactiveName = j.voucherType && !isMaster(j.kind as TallyJobKind) ? typeHolds.inactive.get(j.voucherType.toLowerCase()) ?? null : null;
      const heldInactive = !reason && !!inactiveName;
      if (heldInactive) reason = inactiveTypeText(inactiveName!);
      // Its number could be changed or repeated in Tally: only the jobs of that type wait (P4 4.8)
      const typeUnsafe = j.voucherNo && j.voucherType ? typeHolds.unsafe.get(j.voucherType.toLowerCase()) ?? null : null;
      const heldForType = !reason && !!typeUnsafe;
      if (heldForType) reason = typeUnsafe;
      // A look-up that finds nothing there would prove nothing (the open period in Tally hides that date), so nothing is sent
      if (!reason && !isMaster(j.kind as TallyJobKind) && isHidden(conn, j.docDate, now)) reason = hiddenText(conn);
      if (!reason && backup) reason = 'Tally backup window: nothing is sent until it ends';
      const state: TallyJobState = reason ? 'HELD' : 'QUEUED';
      const code = heldInactive ? 'VOUCHER_TYPE_INACTIVE' : heldForType ? 'VOUCHER_TYPE_UNSAFE' : j.errorCode === 'VOUCHER_TYPE_UNSAFE' || j.errorCode === 'VOUCHER_TYPE_INACTIVE' ? null : j.errorCode;
      if (state === j.state && reason === j.heldReason && code === j.errorCode && !dependsOn) continue;
      changes.push({ id: j.id, state, reason, setCode: code !== j.errorCode, code, deps: dependsOn });
    }
    await this.writeHolds(db, changes);
  }

  /**
   * The page's changed holds in one statement (Q12, 0.2.0 step 2a-1), each as its own updateMany was: only while the job is still
   * QUEUED or HELD (a job leased or done meanwhile is left alone), sendNow cleared on a hold, the error code and the dependencies
   * only where they changed. At most a page of jobs (HOLDS_PAGE), by primary key: the ids are also given as an array, so
   * the plan looks each one up in tally_jobs_pkey instead of joining the change set to every QUEUED or HELD job.
   */
  private async writeHolds(db: Db, changes: HoldChange[]): Promise<void> {
    if (!changes.length) return;
    await db.$executeRaw`/* holds-write */
      UPDATE tally_jobs j
         SET state = c.state::"TallyJobState",
             "heldReason" = c.reason,
             "sendNow" = CASE WHEN c.state = 'HELD' THEN false ELSE j."sendNow" END,
             "errorCode" = CASE WHEN c."setCode" THEN c.code ELSE j."errorCode" END,
             "dependsOn" = CASE WHEN c.deps IS NULL THEN j."dependsOn" ELSE ARRAY(SELECT jsonb_array_elements_text(c.deps)) END
        FROM jsonb_to_recordset(${JSON.stringify(changes)}::jsonb) AS c(id uuid, state text, reason text, "setCode" boolean, code text, deps jsonb)
       WHERE j.id = ANY(${changes.map((c) => c.id)}::uuid[]) AND j.id = c.id AND j.state IN ('QUEUED', 'HELD')`;
  }

  /**
   * For each series with an expected number, the job at that number that holds the series: the first by seq not done, else the
   * first by seq (SUPERSEDED never). One statement for all of them, each one range of the series index (Q12).
   */
  private async seriesHolders(db: Db, companyId: string, mode: string, series: SeriesAsk[]): Promise<(SeriesAsk & { state: string; docNo: string })[]> {
    return this.perSeries(series, (keys, fys, nos, fy) => db.$queryRaw<{ i: number; state: string; docNo: string }[]>`/* series-holders */
      SELECT k.i::int AS i, h.state, h."docNo" FROM unnest(${keys}::text[], ${fys}::text[], ${nos}::int[]) WITH ORDINALITY AS k(key, fy, no, i)
       CROSS JOIN LATERAL (
         SELECT j.state::text AS state, j."docNo" FROM tally_jobs j
          WHERE j."companyId" = ${companyId} AND j.mode = ${mode}::"TallyMode" AND j."seriesKey" = k.key AND ${fy} AND j."seriesNo" = k.no
            AND j.action = 'CREATE' AND j.state <> 'SUPERSEDED'
          ORDER BY j.state = ANY(${SERIES_DONE_STATES}::"TallyJobState"[]), j.seq LIMIT 1) h`);
  }

  /** For each series with no expected number, its lowest CREATE not done, on the small index of the open numbers (Q12). */
  private async lowestOpen(db: Db, companyId: string, mode: string, series: SeriesAsk[]): Promise<(SeriesAsk & { seriesNo: number; docNo: string })[]> {
    return this.perSeries(series, (keys, fys, nos, fy) => db.$queryRaw<{ i: number; seriesNo: number; docNo: string }[]>`/* lowest-open */
      SELECT k.i::int AS i, o."seriesNo", o."docNo" FROM unnest(${keys}::text[], ${fys}::text[], ${nos}::int[]) WITH ORDINALITY AS k(key, fy, no, i)
       CROSS JOIN LATERAL (
         SELECT j."seriesNo", j."docNo" FROM tally_jobs j
          WHERE j."companyId" = ${companyId} AND j.mode = ${mode}::"TallyMode" AND j."seriesKey" = k.key AND ${fy} AND j."seriesNo" IS NOT NULL
            AND j.action = 'CREATE' AND j.state IN (${OPEN_SERIES_SQL})
          ORDER BY j."seriesNo" LIMIT 1) o`);
  }

  /**
   * One statement for the series of a year (seriesFy = k.fy, a range of the index) and one for those with no year (IS NULL, also
   * a range: IS NOT DISTINCT FROM is not), each over the arrays of their keys; the rows come back with the series they answer.
   */
  private async perSeries<R extends { i: number }>(series: SeriesAsk[], read: (keys: string[], fys: (string | null)[], nos: number[], fy: Prisma.Sql) => Promise<R[]>): Promise<(SeriesAsk & Omit<R, 'i'>)[]> {
    const out: (SeriesAsk & Omit<R, 'i'>)[] = [];
    for (const [some, fy] of [
      [series.filter((s) => s.seriesFy != null), Prisma.sql`j."seriesFy" = k.fy`],
      [series.filter((s) => s.seriesFy == null), Prisma.sql`j."seriesFy" IS NULL`],
    ] as const) {
      for (let at = 0; at < some.length; at += HOLDS_PAGE) {
        const part = some.slice(at, at + HOLDS_PAGE);
        for (const { i, ...row } of await read(part.map((s) => s.seriesKey), part.map((s) => s.seriesFy), part.map((s) => s.no), fy)) out.push({ ...part[i - 1], ...row });
      }
    }
    return out;
  }

  /**
   * After a CREATE in a series is done: when the next number already has a job, the expected number moves on at once. A gap
   * (a number not issued yet, or a legal jump) waits for the scan, which can read the issued numbers.
   */
  async advanceSeriesFast(db: Db, companyId: string, mode: string, seriesKey: string | null, fy: string | null) {
    if (!seriesKey || !fy) return;
    const row = await db.seriesExpected.findUnique({ where: { companyId_mode_seriesKey_fy: { companyId, mode: mode as any, seriesKey, fy } } });
    if (!row) return;
    let e = row.expectedNext;
    for (let i = 0; i < 1000; i++) {
      const here = await db.tallyJob.findMany({ where: { companyId, mode: mode as any, seriesKey, seriesFy: fy, seriesNo: e, action: 'CREATE', state: { not: 'SUPERSEDED' } }, select: { state: true }, take: JOBS_PER_REF });
      if (!here.length || !here.every((h) => isSeriesDone(h.state as TallyJobState))) break;
      const next = await db.tallyJob.findFirst({ where: { companyId, mode: mode as any, seriesKey, seriesFy: fy, seriesNo: e + 1, action: 'CREATE', state: { not: 'SUPERSEDED' } }, select: { id: true } });
      if (!next) break;
      e += 1;
    }
    if (e !== row.expectedNext) await db.seriesExpected.update({ where: { companyId_mode_seriesKey_fy: { companyId, mode: mode as any, seriesKey, fy } }, data: { expectedNext: e } });
  }

  /**
   * The scan's full series step (business logic section 4): sets the expected next number where none is set, and moves it to
   * the lowest issued number in the series and year that is not done. Only series with a waiting CREATE are looked at.
   */
  async advanceSeries(db: Db, ctx: QueueContext) {
    await this.applySeries(db, ctx, await this.prepareSeries(db, ctx));
  }

  /**
   * Before the lock: each series with a waiting CREATE (one grouped statement: lowest and highest open number), where it
   * starts (its expected number, or the lowest issued since the sync start), and the numbers the owner issued from there to
   * the highest open one. The owner's reads happen here, never under the lock. A series whose owner cannot be read waits.
   */
  async prepareSeries(db: Db, ctx: QueueContext): Promise<SeriesPlan[]> {
    const { companyId, mode } = ctx.conn;
    // On tally_jobs_open_series, the few open numbers alone. Its WHERE holds only for a statement that writes the action and the
    // states out: Prisma sends an enum as CAST($n::text AS ...), from which PostgreSQL cannot prove it, and reads the history
    const groups = await db.$queryRaw<{ seriesKey: string; seriesFy: string; min: number; max: number }[]>`
      SELECT "seriesKey", "seriesFy", MIN("seriesNo")::int AS min, MAX("seriesNo")::int AS max
        FROM tally_jobs
       WHERE "companyId" = ${companyId} AND mode = ${mode}::"TallyMode" AND action = 'CREATE' AND state IN (${OPEN_SERIES_SQL})
         AND "seriesNo" IS NOT NULL AND "seriesKey" IS NOT NULL AND "seriesFy" IS NOT NULL
       GROUP BY "seriesKey", "seriesFy"
       ORDER BY "seriesKey", "seriesFy"
       LIMIT 200`;
    const plans: SeriesPlan[] = [];
    for (const g of groups) {
      const key = g.seriesKey;
      const fy = g.seriesFy;
      const min = g.min;
      const max = g.max;
      try {
        const row = await db.seriesExpected.findUnique({ where: { companyId_mode_seriesKey_fy: { companyId, mode, seriesKey: key, fy } } });
        const start = row?.expectedNext ?? (await this.owners.lowestIssued(companyId, key, fy, ctx.conn.syncStart)) ?? min;
        const issued = await this.owners.issuedBetween(companyId, key, fy, start, max);
        plans.push({ key, fy, hadRow: !!row, start, max, issued: issued.map((i) => i.series_no) });
      } catch (err) {
        this.logger.warn(`Series ${key} ${fy} of ${companyId} not advanced: ${(err as Error).message}`);
      }
    }
    return plans;
  }

  /**
   * Under the lock (business logic section 4): sets the expected next number where none is set, and moves it to the lowest
   * number issued or waiting at or after it that is not done. Reads only the numbers in question: the issued ones and the
   * first 100 open ones. A series whose row appeared, vanished (the sync start moved) or rose past the plan meanwhile is left
   * for the next round, so it never moves on what the owner was not asked about.
   */
  async applySeries(db: Db, ctx: QueueContext, plans: SeriesPlan[]) {
    const { companyId, mode } = ctx.conn;
    for (const s of plans) {
      const where = { companyId_mode_seriesKey_fy: { companyId, mode, seriesKey: s.key, fy: s.fy } };
      const row = await db.seriesExpected.findUnique({ where });
      if (!!row !== s.hadRow) continue;
      const e = row?.expectedNext ?? s.start;
      if (e < s.start) continue;
      const open = await db.tallyJob.findMany({
        where: { companyId, mode, action: 'CREATE', seriesKey: s.key, seriesFy: s.fy, seriesNo: { gte: e }, state: { in: OPEN_SERIES_STATES } },
        orderBy: { seriesNo: 'asc' },
        take: 100,
        select: { seriesNo: true },
      });
      const candidates = [...new Set([...s.issued.filter((n) => n >= e), ...open.map((o) => o.seriesNo!)])].sort((a, b) => a - b);
      const done = candidates.length
        ? await db.tallyJob.findMany({
            where: { companyId, mode, action: 'CREATE', seriesKey: s.key, seriesFy: s.fy, seriesNo: { in: candidates }, state: { in: SERIES_DONE_STATES } },
            select: { seriesNo: true },
            take: candidates.length * 2,
          })
        : [];
      const doneSet = new Set(done.map((d) => d.seriesNo));
      const next = candidates.find((n) => !doneSet.has(n)) ?? Math.max(s.max, ...candidates) + 1;
      if (!row) await db.seriesExpected.create({ data: { companyId, mode, seriesKey: s.key, fy: s.fy, expectedNext: next } });
      else if (next > row.expectedNext) await db.seriesExpected.update({ where, data: { expectedNext: next } });
    }
  }

  // ---------------------------------------------------------------------------
  // Retries (demo connector.ts)
  // ---------------------------------------------------------------------------

  /**
   * The job at the head retries after 2, 4, 8, 16 seconds, up to 5 attempts, then FAILED until Tally is back. Only the step
   * as it was read: the job must still be SENDING on that attempt, so a result or a person's step that settled it meanwhile is
   * never overwritten (expireLeases runs outside the company's lock). False when it had moved on.
   */
  async retryLater(db: Db, job: LeasedStep, code: TallyErrorCode, text: string, now: Date, extra: { outcomeUnknown?: boolean; attemptId?: string | null; clientId?: string | null; step?: any; ms?: number | null; lostReplies?: number } = {}): Promise<boolean> {
    const attempts = job.attempts + 1;
    // Tally stopped on it before and no person has answered that yet: it waits for its look-up, held, whatever its tries (P4 4.2)
    const poison = job.stops > job.stopsSeen;
    // A reply that never came is counted in lostReplies, never as an outage
    const failed = !poison && code !== 'NO_REPLY' && attempts >= MAX_ATTEMPTS;
    const wait = backoffSeconds(Math.min(attempts, MAX_ATTEMPTS - 1));
    const res = await db.tallyJob.updateMany({
      where: { id: job.id, state: 'SENDING', attemptId: job.attemptId },
      data: {
        attempts, nextAttemptAt: failed ? null : new Date(now.getTime() + wait * 1000), leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, sendNow: false,
        ...(poison ? { state: 'HELD' as const, errorCode: 'TALLY_STOPPED_ON_IT' } : { errorCode: code, errorText: text, state: failed ? ('FAILED' as const) : ('QUEUED' as const) }),
        ...(extra.outcomeUnknown ? { outcomeUnknown: true } : {}),
        ...(extra.lostReplies !== undefined ? { lostReplies: extra.lostReplies } : {}),
      },
    });
    if (!res.count) return false;
    await db.tallyAttempt.create({
      data: {
        jobId: job.id, outcome: 'RETRY', code, at: now, attemptId: extra.attemptId ?? null, clientId: extra.clientId ?? null, step: extra.step ?? null, ms: extra.ms ?? null,
        text: failed ? `Attempt ${attempts} of ${MAX_ATTEMPTS}: ${text} Stopped: failed until Tally is back.` : `Attempt ${attempts}${poison ? '' : ` of ${MAX_ATTEMPTS}`}: ${text} Next try in ${wait} seconds.`,
      },
    });
    return true;
  }

  /**
   * The connector's hello says Tally does not answer, so nothing can be leased (the product is unknown and the mode check cannot
   * pass). The head job still uses its attempts as the demo's does (connector.ts retryLater): each time it is due, one attempt
   * is counted as TALLY_DOWN with the usual backoff, and after 5 it is FAILED; the rest of the queue waits without using any.
   * Nothing is sent, so outcomeUnknown is untouched. Paused or inside a backup: no attempt (a backup stays a hold). Called
   * from the connector's long poll under the company's lock. True when an attempt was counted.
   */
  async countDownAttempt(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode' | 'paused' | 'backup' | 'tallyTroubleText'>, mapping: MappingData, now: Date): Promise<boolean> {
    const { companyId, mode } = conn;
    if (conn.backup || inBackupWindow(mapping.backupWindows, now)) return false;
    const marked = await this.markedNext(db, companyId, mode);
    let head = marked;
    if (!head) {
      if (conn.paused) return false;
      if (await this.waitsForTally(db, companyId, mode)) return false;
      // The head itself, due or not: while it waits out its backoff, nothing behind it uses an attempt. The job that already met Tally
      // away is the head while it waits (0.2.0 3-3, outageHead): its tries go on counting, nobody else's start
      head = (await this.outageHead(db, companyId, mode)) ?? (await db.tallyJob.findFirst({ where: { companyId, mode, state: 'QUEUED' }, orderBy: [{ lane: 'asc' }, { seq: 'asc' }] }));
      if (head?.nextAttemptAt && head.nextAttemptAt > now) return false;
    }
    if (!head) return false;
    const attempts = head.attempts + 1;
    const failed = attempts >= MAX_ATTEMPTS;
    const wait = backoffSeconds(attempts);
    const text = `Tally does not answer on the server PC (the connector’s hello${conn.tallyTroubleText ? `: ${conn.tallyTroubleText}` : ''}).`;
    const res = await db.tallyJob.updateMany({
      where: { id: head.id, state: 'QUEUED', attempts: head.attempts },
      data: { attempts, errorCode: 'TALLY_DOWN', errorText: text, state: failed ? 'FAILED' : 'QUEUED', nextAttemptAt: failed ? null : new Date(now.getTime() + wait * 1000), sendNow: false },
    });
    if (!res.count) return false;
    await db.tallyAttempt.create({
      data: {
        jobId: head.id, outcome: 'RETRY', code: 'TALLY_DOWN', at: now, step: 'IMPORT',
        text: failed ? `Attempt ${attempts} of ${MAX_ATTEMPTS}: ${text} Nothing was sent. Stopped: failed until Tally is back.` : `Attempt ${attempts} of ${MAX_ATTEMPTS}: ${text} Nothing was sent. Next try in ${wait} seconds.`,
      },
    });
    return true;
  }

  /**
   * When Tally is reachable again, what failed only because it was away goes back in line, in its old place. Never a job Tally
   * once stopped on (stops > 0): that one waits for a person (fault F13). Never one that got no answer from a Tally that is there.
   */
  async requeueAfterOutage(db: Db, companyId: string, mode: string, now: Date): Promise<number> {
    // The breaker closes (0.2.0 3-3): the job whose tries counted while Tally was away (outageHead) starts again with all of them, due at
    // once, so the jobs behind it, which waited untouched, follow without waiting out its backoff
    const waiting = await this.outageHead(db, companyId, mode);
    if (waiting) {
      const res = await db.tallyJob.updateMany({ where: { id: waiting.id, state: 'QUEUED', stops: 0, errorCode: { in: AWAY_CODES } }, data: { attempts: 0, nextAttemptAt: null, errorCode: null, errorText: null } });
      if (res.count) await db.tallyAttempt.create({ data: { jobId: waiting.id, outcome: 'RETRY', text: 'Tally is back: in line again.', at: now } });
    }
    let n = 0;
    for (;;) {
      const failed = await db.tallyJob.findMany({ where: { companyId, mode: mode as any, state: 'FAILED', errorCode: { in: AWAY_CODES }, stops: 0 }, orderBy: { seq: 'asc' }, take: OUTAGE_PAGE, select: { id: true } });
      if (!failed.length) return n;
      const res = await db.tallyJob.updateMany({ where: { id: { in: failed.map((f) => f.id) }, state: 'FAILED', stops: 0 }, data: { state: 'QUEUED', attempts: 0, nextAttemptAt: null, errorCode: null, errorText: null } });
      await db.tallyAttempt.createMany({ data: failed.map((f) => ({ jobId: f.id, outcome: 'RETRY', text: 'Tally is back: in line again.', at: now })) });
      n += res.count;
      if (failed.length < OUTAGE_PAGE || !res.count) return n;
    }
  }

  /**
   * The circuit breaker of one company (0.2.0 3-3, TALLY-NUMBERS-AND-IDS section 6): the job that met Tally away (TALLY_DOWN, or its
   * company not open) and waits to be tried again, its tries counting. While there is one, it is the only job of the company that is
   * leased (connector.service.ts tryLease), so one outage uses the tries of one job, never a try of every job in turn. A job Tally
   * stopped on is not this (stops > 0: a person's). On its own partial index, written in SQL with the index's predicate as literals
   * (Prisma's parameters cannot prove it). Null while Tally answers.
   */
  async outageHead(db: Db, companyId: string, mode: string): Promise<TallyJob | null> {
    const [row] = await db.$queryRaw<{ id: string }[]>`/* outage-head */
      SELECT j.id FROM tally_jobs j
       WHERE j."companyId" = ${companyId} AND j.mode = ${mode}::"TallyMode" AND j.state = 'QUEUED' AND j."errorCode" IN ('TALLY_DOWN', 'COMPANY_NOT_OPEN') AND j.stops = 0
       ORDER BY j.seq LIMIT 1`;
    return row ? db.tallyJob.findFirst({ where: { id: row.id, state: 'QUEUED' } }) : null;
  }

  /**
   * A step not reported within its lease counts as a lost reply (business logic section 6, connector protocol section 7): back to
   * QUEUED with the outcome unknown, so the next send looks up first. Every step: a lookup already had it set, and an import
   * or read-back may have reached Tally. A read-back waiting out its backoff keeps its lease until the try is due
   * (connector.service.ts), so only a connector that went quiet is caught here. Each job only as it was read (retryLater). Twice;
   * the third time a person decides: a document that takes the whole PC down each time must not be sent again for ever.
   */
  async expireLeases(db: Db, now: Date) {
    const expired = await db.tallyJob.findMany({ where: { state: 'SENDING', leaseExpiresAt: { lt: now } }, orderBy: { leaseExpiresAt: 'asc' }, take: 100 });
    for (const j of expired) {
      const lost = j.lostReplies + 1;
      if (lost > MAX_LOST_REPLIES) {
        const text = 'The connector went quiet on this job for the third time. Whether Tally holds it is unknown: look in Tally first. A Retry looks it up before anything is sent.';
        const res = await db.tallyJob.updateMany({
          where: { id: j.id, state: 'SENDING', attemptId: j.attemptId },
          data: { state: 'DLQ', errorCode: 'NO_REPLY', errorText: text, outcomeUnknown: true, lostReplies: lost, leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, nextAttemptAt: null, sendNow: false },
        });
        if (res.count) await db.tallyAttempt.create({ data: { jobId: j.id, outcome: 'REJECTED', code: 'NO_REPLY', text, at: now, attemptId: j.attemptId, clientId: j.leasedBy, step: j.step } });
        continue;
      }
      await this.retryLater(db, j, 'NO_REPLY', 'The connector did not report this step in time. Whether Tally saved it is unknown: it is looked up before any re-send.', now, {
        outcomeUnknown: true, attemptId: j.attemptId, clientId: j.leasedBy, step: j.step, lostReplies: lost,
      });
    }
  }

  /** The job a person marked to go next, on its own small index; masters first, then the oldest. */
  async markedNext(db: Db, companyId: string, mode: string): Promise<TallyJob | null> {
    const [row] = await db.$queryRaw<{ id: string }[]>`/* send-next */
      SELECT j.id FROM tally_jobs j WHERE j."companyId" = ${companyId} AND j.mode = ${mode}::"TallyMode" AND j.state = 'QUEUED' AND j."sendNow" ORDER BY j.lane, j.seq LIMIT 1`;
    return row ? db.tallyJob.findFirst({ where: { id: row.id, state: 'QUEUED', sendNow: true } }) : null;
  }

  /** A job failed because Tally was away: the rest of the queue waits, using no tries. One Tally stopped on is a person's, not this. */
  async waitsForTally(db: Db, companyId: string, mode: string): Promise<boolean> {
    return !!(await db.tallyJob.findFirst({ where: { companyId, mode: mode as any, state: 'FAILED', errorCode: { in: AWAY_CODES }, stops: 0 }, select: { id: true } }));
  }

  /** A down code from the connector (Tally away). */
  isDown(code: string | null | undefined) {
    return isDownCode(code);
  }
}

/** A document as a hold names it. One with no number yet is kept under its id, which nobody can read. */
export const waitName = (docNo: string) => (isUuid(docNo) ? 'an earlier document that has no number yet' : docNo);

/** Why a job waits for one it depends on: a withdrawn one (D-N10) never reaches Tally, so a person decides what becomes of this. */
function waitsFor(dep: { docNo: string; state: string }): string {
  return dep.state === 'WITHDRAWN' ? `${isUuid(dep.docNo) ? 'The document it needs' : dep.docNo} was cancelled before it reached Tally, so this cannot go: resolve it with a note` : `Waits for ${waitName(dep.docNo)}`;
}

/** A payload read as a voucher, or null (a master, or XML the reader cannot take). */
export function safeParse(xml: string): ParsedVoucher | null {
  if (!xml.startsWith('<VOUCHER')) return null;
  try {
    return parseVoucher(xml);
  } catch {
    return null;
  }
}

function docNoOf(d: AnyDoc): string {
  switch (d.kind) {
    case 'SALES': return saleName(d.doc.h);
    case 'RECEIPT': case 'PURCHASE': case 'SUPPLIER_PAYMENT': case 'CREDIT_NOTE': case 'STOCK_TRANSFER': case 'STOCK_DOC': return d.doc.h.doc_no ?? d.doc.h.doc_id;
    case 'CN_REFUND': return `${d.doc.cn_no ?? d.doc.doc_id} refund`;
    case 'PETTY_CASH': case 'CASH_TO_MD': case 'CONTRA': return d.doc.doc_no ?? d.doc.doc_id;
    case 'LEDGER_CUSTOMER': return d.doc.tally_name ?? d.doc.name;
    case 'LEDGER_SUPPLIER': return d.doc.tally_name ?? d.doc.name;
    case 'STOCK_ITEM': case 'WM_ITEM': return d.doc.tally_name ?? d.doc.name;
  }
}

function docDateOf(d: AnyDoc, now: Date): string {
  switch (d.kind) {
    case 'SALES': return d.doc.h.invoice_date ?? businessDateOf(d.doc.h.at ?? now);
    case 'PURCHASE': return d.doc.h.bill_date;
    case 'RECEIPT': case 'SUPPLIER_PAYMENT': case 'STOCK_DOC': return businessDateOf(d.doc.h.at);
    case 'CREDIT_NOTE': case 'STOCK_TRANSFER': return businessDateOf(d.doc.h.at ?? now);
    case 'CN_REFUND': case 'PETTY_CASH': case 'CASH_TO_MD': case 'CONTRA': return businessDateOf(d.doc.at);
    default: return businessDateOf(now);
  }
}

export { isDone };
