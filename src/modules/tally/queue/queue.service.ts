import { Injectable, Logger } from '@nestjs/common';
import { Prisma, TallyConnection, TallyJob } from '@prisma/client';
import {
  AWAY_CODES, backoffSeconds, DONE_STATES, isDone, isDownCode, isMaster, isSeriesDone, KEPT_HOLDS, laneOf, MAX_ATTEMPTS, MAX_LOST_REPLIES, parseRef, parseWait, PENDING_STATES as NOT_DONE_STATES, refOf,
  SERIES_DONE_STATES, SUPERSEDABLE_STATES, TallyProblem, TallyWait, inBackupWindow, WAIT_PREFIX, waitEntry, WITHDRAWABLE_STATES,
} from '../domain/rules';
import { businessDateOf, fromDbDate, toDbDate } from '../../../common/utils/date.util';
import type { AnyDoc, Book, BuiltVoucher, MappingData, TallyAction, TallyErrorCode, TallyJobKind, TallyJobState } from '../domain/types';
import { masterFallback } from '../domain/masters';
import { buildFor, checkNamesInTally, seriesOfDocNo } from '../domain/vouchers';
import { decode, esc } from '../domain/xml';
import { KnownNames, MappingService } from '../mapping/mapping.service';
import { markDirty } from '../pull/day-marks';
import { hiddenText, isHidden } from '../pull/period';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { sameVoucher } from '../domain/reconcile';
import { ReconcileService } from '../reads/reconcile.service';
import { JobSource, OwnerReaderService } from '../sources/owner-reader.service';
import { withCompanyLock } from './company-lock';
import type { ParsedVoucher } from '../domain/xml';

type Db = Prisma.TransactionClient;

/** What one run (a scan, a rebuild, a person's fix) works with for one company. */
export interface QueueContext {
  conn: Pick<TallyConnection, 'id' | 'companyId' | 'mode' | 'syncStart' | 'baselineAt' | 'epoch'>;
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

export type LatestJob = Pick<TallyJob, 'id' | 'ref' | 'action' | 'state' | 'key' | 'seq' | 'docNo' | 'kind' | 'docDate' | 'broughtIn'> & Partial<Pick<TallyJob, 'notCheckedSince'>>;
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
}
/** The states of a CREATE still to go: the series step looks only at these. */
const OPEN_SERIES_STATES: TallyJobState[] = ['QUEUED', 'HELD', 'SENDING', 'FAILED', 'DLQ'];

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
  ) {}

  /**
   * A run's context. `stamp`: the scan builds it outside the company's lock and takes the lock once per page, so it first
   * notes when the names it is about to read last changed; refreshContext reloads them under the lock when they moved since.
   */
  async context(db: Db, conn: QueueContext['conn'], now = new Date(), opts: { stamp?: boolean } = {}): Promise<QueueContext> {
    const stamp = opts.stamp ? await this.contextStamp(db, conn.companyId) : undefined;
    const [book, known] = await Promise.all([this.mapping.book(db, conn, now), this.mapping.known(db, conn.companyId)]);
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
   * Each time the scan takes the company's lock again: the latest jobs are read afresh (a person or the agent may have moved
   * them meanwhile), and the mapping, overrides and master list too when they changed since the context read them. The
   * owners' part of the book (settings, godowns, banks, parties) stays as read at the start of the round.
   */
  async refreshContext(db: Db, ctx: QueueContext) {
    ctx.latest.clear();
    const stamp = await this.contextStamp(db, ctx.conn.companyId);
    if (stamp === ctx.stamp) return;
    const [row, overrides, known] = await Promise.all([this.mapping.ensure(db, ctx.conn.companyId), this.mapping.overrides(db, ctx.conn.companyId), this.mapping.known(db, ctx.conn.companyId)]);
    ctx.book.mapping = this.mapping.toData(row);
    ctx.book.overrides = overrides;
    ctx.known = known;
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
           SELECT t.id, t.ref, t.action, t.state, t.key, t.seq, t."docNo", t.kind, t."docDate", t."broughtIn", t."notCheckedSince" FROM tally_jobs t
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
  decide(src: JobSource, prev: LatestJob | undefined, opts: { preBaseline?: boolean; baselineKey?: string | null } = {}): TallyAction | null {
    if (!src.ready) return null;
    // Withdrawn (D-N10): the document was cancelled before its voucher left. Nothing of it ever goes to Tally again
    if (prev?.state === 'WITHDRAWN') return null;
    if (!prev) {
      if (src.tallyMasterId != null) return 'CREATE';
      if (src.cancelled) return null;
      if (opts.preBaseline) return opts.baselineKey != null && opts.baselineKey !== src.key ? 'ALTER' : null;
      return 'CREATE';
    }
    if (src.cancelled) return prev.action !== 'CANCEL' ? 'CANCEL' : null;
    return prev.key !== src.key ? 'ALTER' : null;
  }

  /**
   * One new job for a document action (demo createFor): an older waiting alteration of the same document is replaced, a
   * CREATE never; the new job waits behind the latest job of its document that is not replaced. Returns the job, or null
   * when the document needs no voucher.
   */
  async createFor(db: Db, ctx: QueueContext, src: JobSource, action: TallyAction, doc: AnyDoc | null): Promise<TallyJob | null> {
    const ref = refOf(src.kind, src.docId);
    /** The days whose totals this changes: the new job's, and those of the jobs it takes the place of. */
    const days: (Date | null)[] = [];
    /** Tally stopped on the change this one takes the place of, and no person has answered that: it is held the same way (P4 4.2). */
    let stops = 0;
    if (action !== 'CREATE') {
      const old = await db.tallyJob.findMany({
        where: { companyId: ctx.conn.companyId, mode: ctx.conn.mode, ref, action: { not: 'CREATE' }, state: { in: SUPERSEDABLE_STATES } },
        orderBy: { seq: 'asc' },
        take: JOBS_PER_REF,
        select: { id: true, docDate: true, stops: true, stopsSeen: true },
      });
      stops = Math.max(0, ...old.map((o) => o.stops - o.stopsSeen));
      if (old.length) {
        days.push(...old.map((o) => o.docDate));
        await db.tallyJob.updateMany({ where: { id: { in: old.map((o) => o.id) }, state: { in: SUPERSEDABLE_STATES } }, data: { state: 'SUPERSEDED', heldReason: null } });
        // One the agent took meanwhile was not replaced
        const gone = await db.tallyJob.findMany({ where: { id: { in: old.map((o) => o.id) }, state: 'SUPERSEDED' }, take: old.length, select: { id: true } });
        await db.tallyAttempt.createMany({ data: gone.map((o) => ({ jobId: o.id, outcome: 'NOT_SENT', text: 'Replaced by a newer alteration before it was sent.', at: ctx.now })) });
        ctx.latest.delete(ref);
      }
    }
    await this.loadLatest(db, ctx, [ref]);
    const anchor = ctx.latest.get(ref);
    if (action === 'CREATE' && !anchor && src.tallyMasterId != null) return this.linkBroughtIn(db, ctx, src, doc);
    // Cancelled before its CREATE left (D-N10): the CREATE is withdrawn and no CANCEL is made, so nothing is sent and then cancelled
    if (action === 'CANCEL' && anchor?.action === 'CREATE' && (await this.withdraw(db, ctx, anchor.id, 'Cancelled in the app before it was sent: withdrawn, nothing goes to Tally.'))) {
      if (days.length) await markDirty(db, ctx.conn.companyId, ctx.conn.mode, days);
      return null;
    }
    const outcome = doc ? await this.applyBuild(db, ctx, src.kind, action, doc, anchor ? [anchor.id] : []) : this.missing(src, anchor ? [anchor.id] : []);
    if (!outcome) return null;
    // An alteration of a ledger older than the pairing has no job before it that says what was agreed
    const fallback = action === 'ALTER' && laneOf(src.kind) === 'MASTER' ? masterFallback(src.kind, doc, ctx.book.mapping) : null;
    const job = await db.tallyJob.create({
      data: {
        companyId: ctx.conn.companyId, mode: ctx.conn.mode, ref, kind: src.kind, action, lane: laneOf(src.kind), docId: src.docId,
        docNo: outcome.docNo, docDate: toDbDate(outcome.docDate), docAt: src.at, party: outcome.party,
        seriesKey: action === 'CREATE' ? outcome.seriesKey : null, seriesFy: action === 'CREATE' ? outcome.seriesFy : null, seriesNo: action === 'CREATE' ? outcome.seriesNo : null,
        dependsOn: outcome.dependsOn, voucherType: outcome.voucherType, voucherNo: outcome.voucherNo, payloadXml: outcome.payloadXml, remoteId: outcome.remoteId, key: src.key,
        state: outcome.state, heldReason: outcome.heldReason, errorCode: outcome.errorCode, errorText: outcome.errorText, problem: outcome.problem,
        broughtIn: !!anchor?.broughtIn,
        ...(fallback ? { masterCheck: { fallback } as unknown as Prisma.InputJsonValue } : {}),
        ...(stops > 0 && (outcome.state === 'QUEUED' || outcome.state === 'HELD')
          ? { state: 'HELD' as const, errorCode: 'TALLY_STOPPED_ON_IT', heldReason: 'Tally stopped while it worked on this document’s change before. It is looked up when Tally is back, and never sent again by itself.', outcomeUnknown: true, stops, stopsSeen: 0 }
          : {}),
        createdAt: ctx.now,
      },
    });
    if (outcome.attemptText) await db.tallyAttempt.create({ data: { jobId: job.id, outcome: 'NOT_SENT', code: outcome.errorCode, text: outcome.attemptText, at: ctx.now } });
    if (job.lane === 'VOUCHER') await markDirty(db, job.companyId, job.mode, [...days, anchor?.docDate ?? null, job.docDate]);
    ctx.latest.set(ref, { id: job.id, ref, action, state: job.state, key: job.key, seq: job.seq, docNo: job.docNo, kind: job.kind, docDate: job.docDate, broughtIn: job.broughtIn });
    return job;
  }

  /**
   * Withdraws a CREATE that never left (D-N10): waiting, its outcome known, no Tally id, and Tally never stopped on it. Only as read
   * (compare-and-set on the state): one the agent took meanwhile is sending, and its cancel is made as usual. A CREATE with a lost
   * reply is looked up first (agent.service.ts onLookup), and withdrawn only when Tally does not hold it. True when withdrawn.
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
    if (job.lane === 'VOUCHER') await markDirty(db, job.companyId, job.mode, [job.docDate]);
    // Its number is never used in Tally: the series goes on past it
    await this.advanceSeriesFast(db, job.companyId, job.mode, job.seriesKey, job.seriesFy);
    const latest = ctx.latest.get(job.ref);
    if (latest?.id === job.id) ctx.latest.set(job.ref, { ...latest, state: 'WITHDRAWN' });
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
    const ref = refOf(src.kind, src.docId);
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
    if (link && link.ref !== ref) await db.tallyVoucherLink.update({ where: { id: link.id }, data: { ref } });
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
  async applyBuild(db: Db, ctx: QueueContext, kind: TallyJobKind, action: TallyAction, doc: AnyDoc, baseDeps: string[]): Promise<BuildOutcome | null> {
    const fallbackNo = docNoOf(doc);
    const fallbackDate = docDateOf(doc, ctx.now);
    try {
      const b = buildFor(ctx.book, doc, action);
      if (!b) return null;
      const dependsOn = await this.dependencies(db, ctx, b, baseDeps);
      const problem = checkNamesInTally(b.names, ctx.known, (ref) => ctx.latest.has(ref));
      if (problem) throw problem;
      return {
        docNo: b.docNo, docDate: b.docDate, party: b.party, voucherType: b.voucherType, voucherNo: payloadNumber(b.xml), payloadXml: b.xml, remoteId: b.remoteId,
        seriesKey: b.seriesKey, seriesFy: b.seriesFy, seriesNo: b.seriesNo, dependsOn, state: 'QUEUED', heldReason: null,
        errorCode: null, errorText: null, problem: Prisma.DbNull, attemptText: null,
      };
    } catch (e) {
      if (e instanceof TallyWait) {
        return {
          docNo: fallbackNo, docDate: fallbackDate, party: null, voucherType: null, voucherNo: null, payloadXml: '', remoteId: null, seriesKey: null, seriesFy: null, seriesNo: null,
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

  /** Masters and parents become dependsOn (business logic section 2). A parent with no job yet is waited for. */
  private async dependencies(db: Db, ctx: QueueContext, b: BuiltVoucher, baseDeps: string[]): Promise<string[]> {
    for (const m of b.masters) if (m.startsWith('WM_ITEM:')) await this.ensureWmJob(db, ctx, m.slice('WM_ITEM:'.length));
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
      const parsed = parseRef(p);
      if (!parsed) continue;
      let head = ctx.parents?.get(p);
      try {
        if (head === undefined) head = await this.owners.parentHeader(ctx.conn.companyId, parsed.kind, parsed.docId);
      } catch {
        // An owner that cannot be read now is no fault of the document: it waits, and is built on a later round
        throw new TallyWait(`Waits: ${b.parentLabels[p] ?? p} could not be looked up`);
      }
      // A parent from before the sync start is in Tally already; an opening document never goes
      if (!head || (head.at && head.at < ctx.conn.syncStart)) continue;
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
        const ref = parseRef(p);
        if (ref) wanted.set(ref.kind, (wanted.get(ref.kind) ?? new Set<string>()).add(ref.docId));
      }
    }
    ctx.parents ??= new Map();
    for (const [kind, ids] of wanted) {
      try {
        const heads = await this.owners.parentHeaders(ctx.conn.companyId, kind, [...ids]);
        for (const id of ids) ctx.parents.set(refOf(kind, id), heads.get(id) ?? null);
      } catch (err) {
        this.logger.warn(`Parents of kind ${kind} not read before the lock: ${(err as Error).message}`);
      }
    }
  }

  /** A product with World Market stock and no WM- item in this book: its item goes first (demo ensureWmJob). */
  async ensureWmJob(db: Db, ctx: QueueContext, itemId: string) {
    const ref = refOf('WM_ITEM', itemId);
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
      ? await this.applyBuild(db, ctx, job.kind as TallyJobKind, job.action as TallyAction, doc, base)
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
        docNo: outcome.docNo, docDate: toDbDate(outcome.docDate), party: outcome.party, voucherType: outcome.voucherType, voucherNo: outcome.voucherNo, payloadXml: outcome.payloadXml,
        remoteId: outcome.remoteId, dependsOn: outcome.dependsOn, state: outcome.state, heldReason: outcome.heldReason, errorCode: outcome.errorCode,
        errorText: outcome.errorText, problem: outcome.problem,
        ...(job.action === 'CREATE' ? { seriesKey: outcome.seriesKey, seriesFy: outcome.seriesFy, seriesNo: outcome.seriesNo } : {}),
      },
    });
    if (!res.count) return;
    if (outcome.attemptText) await db.tallyAttempt.create({ data: { jobId: job.id, outcome: 'NOT_SENT', code: outcome.errorCode, text: outcome.attemptText, at: ctx.now } });
    if (job.lane === 'VOUCHER') await markDirty(db, job.companyId, job.mode, [job.docDate, toDbDate(outcome.docDate)]);
  }

  /**
   * Marks waiting jobs to be built again: held, unbuilt, their documents read later with no lock held (buildWaiting, the scan).
   * Every one that matches, a page at a time; no owner is read here. One from the needs-a-person list starts afresh, as with
   * Retry, and one Tally may hold is looked up first. One with the agent is left alone. Returns the documents.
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
         WHERE id = ANY(${page.map((j) => j.id)}::text[]) AND state IN ('QUEUED', 'HELD', 'FAILED', 'DLQ')`;
      await db.tallyAttempt.createMany({ data: page.map((j) => ({ jobId: j.id, outcome: why.outcome, text: why.text, by: why.by ?? null, at: now })) });
      docNos.push(...page.map((j) => j.docNo));
      if (page.length < AGAIN_PAGE) return docNos;
      after = page[page.length - 1].seq;
    }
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
    return (await this.buildAgain(db, conn, { state: { in: ['QUEUED', 'HELD'] }, tallyMasterId: null, outcomeUnknown: false, payloadXml: { contains: `>${esc(name)}<` } }, { outcome: 'NOT_SENT', text }, now)).length;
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
    const unsafe = await this.unsafeTypes(db, companyId, mapping);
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
          await this.holdsPage(db, conn, mapping, now, waiting, series, unsafe);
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
  async refreshAfter(db: Db, conn: HoldConn, mapping: MappingData, job: Pick<TallyJob, 'id' | 'seriesKey' | 'seriesFy' | 'state' | 'action'>, now = new Date()) {
    const { companyId, mode } = conn;
    const cache: SeriesCache = { expected: new Map(), atNumber: new Map(), lowestOpen: new Map() };
    const unsafe = await this.unsafeTypes(db, companyId, mapping);
    const notKept = Prisma.sql`(j.state <> 'HELD' OR (NOT (j."payloadXml" = '' AND j."errorCode" IS NULL) AND (j."errorCode" IS NULL OR j."errorCode" <> ALL(${KEPT_HOLDS}::text[]))))`;
    const own = await db.$queryRaw<WaitingJob[]>`/* waiting-itself */
      SELECT ${WAITING_COLUMNS} FROM tally_jobs j WHERE j.id = ${job.id} AND j.state IN ('QUEUED', 'HELD') AND ${notKept} LIMIT 1`;
    const series = job.seriesKey && job.action === 'CREATE' ? await db.$queryRaw<WaitingJob[]>`/* waiting-series */
      SELECT ${WAITING_COLUMNS} FROM tally_jobs j
       WHERE j."companyId" = ${companyId} AND j.mode = ${mode}::"TallyMode" AND j."seriesKey" = ${job.seriesKey} AND j."seriesFy" IS NOT DISTINCT FROM ${job.seriesFy} AND j."seriesNo" IS NOT NULL
         AND j.action = 'CREATE' AND j.state IN ('QUEUED', 'HELD', 'SENDING', 'FAILED', 'DLQ') AND j.state IN ('QUEUED', 'HELD') AND ${notKept}
       ORDER BY j."seriesNo" LIMIT ${JOBS_PER_REF}::int` : [];
    const first = new Map([...own, ...series].map((j) => [j.id, j]));
    if (first.size) await this.holdsPage(db, conn, mapping, now, [...first.values()], cache, unsafe);
    if (!isSeriesDone(job.state as TallyJobState)) return;
    let after = BigInt(0);
    for (;;) {
      const page: WaitingJob[] = await db.$queryRaw<WaitingJob[]>`/* waiting-after */
        SELECT ${WAITING_COLUMNS} FROM tally_jobs j
         WHERE j."dependsOn" @> ARRAY[${job.id}]::text[] AND j.state IN ('QUEUED', 'HELD') AND j.seq > ${after}::bigint AND ${notKept}
         ORDER BY j.seq LIMIT ${HOLDS_PAGE}::int`;
      const waiting = page.filter((j) => !first.has(j.id));
      if (waiting.length) await this.holdsPage(db, conn, mapping, now, waiting, cache, unsafe);
      if (page.length < HOLDS_PAGE) return;
      after = page[page.length - 1].seq;
    }
  }

  /** Voucher types whose number series can renumber or repeat, by lower-case name, when the company holds their jobs (P4 4.8). */
  private async unsafeTypes(db: Db, companyId: string, mapping: MappingData): Promise<Map<string, string>> {
    if (mapping.typeCheck !== 'HOLD') return new Map();
    const rows = await db.tallyVoucherType.findMany({ where: { companyId, unsafe: { not: null } }, orderBy: { nameKey: 'asc' }, take: 500, select: { nameKey: true, unsafe: true } });
    return new Map(rows.map((r) => [r.nameKey, r.unsafe!]));
  }

  private async holdsPage(db: Db, conn: HoldConn, mapping: MappingData, now: Date, waiting: WaitingJob[], cache: SeriesCache, unsafe: Map<string, string>) {
    const { companyId, mode } = conn;
    const depIds = [...new Set(waiting.flatMap((j) => j.dependsOn).filter((d) => !d.startsWith(WAIT_PREFIX)))];
    const depById = new Map<string, { id: string; state: string; docNo: string }>();
    for (let i = 0; i < depIds.length; i += HOLDS_PAGE) {
      const part = depIds.slice(i, i + HOLDS_PAGE);
      for (const d of await db.tallyJob.findMany({ where: { id: { in: part } }, take: part.length, select: { id: true, state: true, docNo: true } })) depById.set(d.id, d);
    }

    // Parents that had no job: replaced by the job once it exists
    const waitRefs = [...new Set(waiting.flatMap((j) => j.dependsOn.map(parseWait).filter((w): w is NonNullable<typeof w> => !!w).map((w) => w.ref)))];
    const parentByRef = await this.readLatest(db, conn, waitRefs);

    // Only the series a waiting CREATE of this page is in (cached across pages), and for each only what its check needs: its
    // expected number, the job at that number, or the lowest not-done CREATE where no number is expected yet. One small query
    // on the series index per series, never the series' history (this runs on every result, under the lock)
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
    for (const [k, s] of series) {
      const e = expectedBy.get(k);
      if (e != null) {
        const here = await db.tallyJob.findMany({
          where: { companyId, mode, seriesKey: s.seriesKey, seriesFy: s.seriesFy, seriesNo: e, action: 'CREATE', state: { not: 'SUPERSEDED' } },
          select: { state: true, docNo: true },
          orderBy: { seq: 'asc' },
          take: 20,
        });
        const holder = here.find((h) => !isSeriesDone(h.state as TallyJobState)) ?? here[0];
        if (holder) atNumber.set(`${k}|${e}`, holder);
      } else {
        // On its own small index: only the numbers still open, never the series' history
        const [low] = await db.$queryRaw<{ seriesNo: number; docNo: string }[]>`/* lowest-open */
          SELECT j."seriesNo", j."docNo" FROM tally_jobs j
           WHERE j."companyId" = ${companyId} AND j.mode = ${mode}::"TallyMode" AND j."seriesKey" = ${s.seriesKey} AND j."seriesFy" IS NOT DISTINCT FROM ${s.seriesFy} AND j."seriesNo" IS NOT NULL
             AND j.action = 'CREATE' AND j.state IN ('QUEUED', 'HELD', 'SENDING', 'FAILED', 'DLQ')
           ORDER BY j."seriesNo" LIMIT 1`;
        if (low) lowestOpen.set(k, { no: low.seriesNo, docNo: low.docNo });
      }
    }

    const backup = conn.backup || inBackupWindow(mapping.backupWindows, now);
    for (const j of waiting) {
      let reason: string | null = null;
      let dependsOn: string[] | null = null;
      for (const d of j.dependsOn) {
        const w = parseWait(d);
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
          if (j.seriesNo > e && !(holder && isSeriesDone(holder.state as TallyJobState))) reason = `Waits for ${holder?.docNo ?? `number ${e}`}: this series posts in number order`;
        } else {
          const low = lowestOpen.get(k);
          if (low && low.no < j.seriesNo) reason = `Waits for ${low.docNo}: this series posts in number order`;
        }
      }
      // D-N10: a sale cancelled after its voucher left is cancelled in Tally, unless the company's mapping switched that off
      if (!reason && j.kind === 'SALES' && j.action === 'CANCEL' && !mapping.sendSalesCancel) reason = 'Cancelling sales in Tally is switched off in this company’s Tally mapping (send cancelled invoices)';
      // Its number could be changed or repeated in Tally: only the jobs of that type wait (P4 4.8)
      const typeUnsafe = j.voucherNo && j.voucherType ? unsafe.get(j.voucherType.toLowerCase()) ?? null : null;
      const heldForType = !reason && !!typeUnsafe;
      if (heldForType) reason = typeUnsafe;
      // A look-up that finds nothing there would prove nothing (the open period in Tally hides that date), so nothing is sent
      if (!reason && !isMaster(j.kind as TallyJobKind) && isHidden(conn, j.docDate, now)) reason = hiddenText(conn);
      if (!reason && backup) reason = 'Tally backup window: nothing is sent until it ends';
      const state: TallyJobState = reason ? 'HELD' : 'QUEUED';
      const code = heldForType ? 'VOUCHER_TYPE_UNSAFE' : j.errorCode === 'VOUCHER_TYPE_UNSAFE' ? null : j.errorCode;
      if (state === j.state && reason === j.heldReason && code === j.errorCode && !dependsOn) continue;
      await db.tallyJob.updateMany({ where: { id: j.id, state: { in: ['QUEUED', 'HELD'] } }, data: { state, heldReason: reason, ...(state === 'HELD' ? { sendNow: false } : {}), ...(code !== j.errorCode ? { errorCode: code } : {}), ...(dependsOn ? { dependsOn } : {}) } });
    }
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
      const next = await db.tallyJob.count({ where: { companyId, mode: mode as any, seriesKey, seriesFy: fy, seriesNo: e + 1, action: 'CREATE', state: { not: 'SUPERSEDED' } } });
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
    const groups = await db.tallyJob.groupBy({
      by: ['seriesKey', 'seriesFy'],
      where: { companyId, mode, action: 'CREATE', seriesKey: { not: null }, seriesFy: { not: null }, seriesNo: { not: null }, state: { in: OPEN_SERIES_STATES } },
      _min: { seriesNo: true },
      _max: { seriesNo: true },
      orderBy: [{ seriesKey: 'asc' }, { seriesFy: 'asc' }],
      take: 200,
    });
    const plans: SeriesPlan[] = [];
    for (const g of groups) {
      const key = g.seriesKey!;
      const fy = g.seriesFy!;
      const min = g._min?.seriesNo ?? 0;
      const max = g._max?.seriesNo ?? 0;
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
   * The agent's hello says Tally does not answer, so nothing can be leased (the product is unknown and the mode check cannot
   * pass). The head job still uses its attempts as the demo's does (connector.ts retryLater): each time it is due, one attempt
   * is counted as TALLY_DOWN with the usual backoff, and after 5 it is FAILED; the rest of the queue waits without using any.
   * Nothing is sent, so outcomeUnknown is untouched. Paused or inside a backup: no attempt (a backup stays a hold). Called
   * from the agent's long poll under the company's lock. True when an attempt was counted.
   */
  async countDownAttempt(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode' | 'paused' | 'backup' | 'tallyVersion'>, mapping: MappingData, now: Date): Promise<boolean> {
    const { companyId, mode } = conn;
    if (conn.backup || inBackupWindow(mapping.backupWindows, now)) return false;
    const marked = await this.markedNext(db, companyId, mode);
    let head = marked;
    if (!head) {
      if (conn.paused) return false;
      if (await this.waitsForTally(db, companyId, mode)) return false;
      // The head itself, due or not: while it waits out its backoff, nothing behind it uses an attempt
      head = await db.tallyJob.findFirst({ where: { companyId, mode, state: 'QUEUED' }, orderBy: [{ lane: 'asc' }, { seq: 'asc' }] });
      if (head?.nextAttemptAt && head.nextAttemptAt > now) return false;
    }
    if (!head) return false;
    const attempts = head.attempts + 1;
    const failed = attempts >= MAX_ATTEMPTS;
    const wait = backoffSeconds(attempts);
    const text = `Tally does not answer on the server PC (the agent’s hello${conn.tallyVersion ? `: ${conn.tallyVersion}` : ''}).`;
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
   * A step not reported within its lease counts as a lost reply (business logic section 6, agent protocol section 7): back to
   * QUEUED with the outcome unknown, so the next send looks up first. Every step: a lookup already had it set, and an import
   * or read-back may have reached Tally. A read-back waiting out its backoff keeps its lease until the try is due
   * (agent.service.ts), so only an agent that went quiet is caught here. Each job only as it was read (retryLater). Twice;
   * the third time a person decides: a document that takes the whole PC down each time must not be sent again for ever.
   */
  async expireLeases(db: Db, now: Date) {
    const expired = await db.tallyJob.findMany({ where: { state: 'SENDING', leaseExpiresAt: { lt: now } }, orderBy: { leaseExpiresAt: 'asc' }, take: 100 });
    for (const j of expired) {
      const lost = j.lostReplies + 1;
      if (lost > MAX_LOST_REPLIES) {
        const text = 'The agent went quiet on this job for the third time. Whether Tally holds it is unknown: look in Tally first. A Retry looks it up before anything is sent.';
        const res = await db.tallyJob.updateMany({
          where: { id: j.id, state: 'SENDING', attemptId: j.attemptId },
          data: { state: 'DLQ', errorCode: 'NO_REPLY', errorText: text, outcomeUnknown: true, lostReplies: lost, leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, nextAttemptAt: null, sendNow: false },
        });
        if (res.count) await db.tallyAttempt.create({ data: { jobId: j.id, outcome: 'REJECTED', code: 'NO_REPLY', text, at: now, attemptId: j.attemptId, clientId: j.leasedBy, step: j.step } });
        continue;
      }
      await this.retryLater(db, j, 'NO_REPLY', 'The agent did not report this step in time. Whether Tally saved it is unknown: it is looked up before any re-send.', now, {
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

  /** A down code from the agent (Tally away). */
  isDown(code: string | null | undefined) {
    return isDownCode(code);
  }
}

/** Why a job waits for one it depends on: a withdrawn one (D-N10) never reaches Tally, so a person decides what becomes of this. */
function waitsFor(dep: { docNo: string; state: string }): string {
  return dep.state === 'WITHDRAWN' ? `${dep.docNo} was cancelled before it reached Tally, so this cannot go: resolve it with a note` : `Waits for ${dep.docNo}`;
}

function docNoOf(d: AnyDoc): string {
  switch (d.kind) {
    case 'SALES': return d.doc.h.doc_no ?? d.doc.h.order_no ?? d.doc.h.doc_id;
    case 'RECEIPT': case 'PURCHASE': case 'SUPPLIER_PAYMENT': case 'CREDIT_NOTE': case 'STOCK_TRANSFER': case 'STOCK_DOC': return d.doc.h.doc_no ?? d.doc.h.doc_id;
    case 'CN_REFUND': return `${d.doc.cn_no ?? d.doc.doc_id} refund`;
    case 'PETTY_CASH': case 'CASH_TO_MD': case 'CONTRA': return d.doc.doc_no;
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
