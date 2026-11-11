import { Injectable, Logger } from '@nestjs/common';
import { Prisma, TallyConnection, TallyJob } from '@prisma/client';
import {
  backoffSeconds, DONE_STATES, isDone, isDownCode, istDate, laneOf, MAX_ATTEMPTS, parseRef, parseWait, PENDING_STATES as NOT_DONE_STATES, refOf, SUPERSEDABLE_STATES,
  TallyProblem, TallyWait, inBackupWindow, WAIT_PREFIX, waitEntry,
} from '../domain/rules';
import type { AnyDoc, Book, BuiltVoucher, MappingData, TallyAction, TallyErrorCode, TallyJobKind, TallyJobState } from '../domain/types';
import { buildFor, checkNamesInTally, seriesOfDocNo } from '../domain/vouchers';
import { esc } from '../domain/xml';
import { KnownNames, MappingService } from '../mapping/mapping.service';
import { JobSource, OwnerReaderService } from '../sources/owner-reader.service';

type Db = Prisma.TransactionClient;

/** What one run (a scan, a rebuild, a person's fix) works with for one company. */
export interface QueueContext {
  conn: Pick<TallyConnection, 'companyId' | 'mode' | 'syncStart' | 'baselineAt' | 'backup'>;
  book: Book;
  known: KnownNames;
  /** Latest job per ref that is not SUPERSEDED, loaded as refs come up. Emptied whenever the scan takes the lock again. */
  latest: Map<string, LatestJob>;
  now: Date;
  /** When the mapping, the overrides and Tally's master list last changed, as this context read them (refreshContext). */
  stamp?: string;
}

/** Held jobs not built yet, with their documents read before the lock: key `<kind>:<docId>`, null when the owner lacks it. */
export interface WaitingRebuild {
  ids: string[];
  docs: Map<string, AnyDoc | null>;
}

/** One series' issued numbers, read from the owner before the lock (advanceSeries). */
export interface SeriesPlan {
  key: string;
  fy: string;
  hadRow: boolean;
  start: number;
  max: number;
  issued: number[];
}

export type LatestJob = Pick<TallyJob, 'id' | 'ref' | 'action' | 'state' | 'key' | 'seq' | 'docNo' | 'kind'>;
const LATEST_SELECT = { id: true, ref: true, action: true, state: true, key: true, seq: true, docNo: true, kind: true } as const;

export const toDbDate = (iso: string) => new Date(`${iso}T00:00:00.000Z`);

/** refreshHolds reads the waiting jobs this many at a time. */
export const HOLDS_PAGE = 1000;
type WaitingJob = Pick<TallyJob, 'id' | 'seq' | 'ref' | 'kind' | 'action' | 'state' | 'heldReason' | 'dependsOn' | 'seriesKey' | 'seriesFy' | 'seriesNo'>;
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

  constructor(
    private readonly owners: OwnerReaderService,
    private readonly mapping: MappingService,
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

  /** The latest non-superseded job for each ref not in `into` yet, 500 refs a statement on the latest-job index. */
  async readLatest(db: Db, conn: QueueContext['conn'], refs: string[], into = new Map<string, LatestJob>()): Promise<Map<string, LatestJob>> {
    const missing = [...new Set(refs)].filter((r) => !into.has(r));
    for (let i = 0; i < missing.length; i += 500) {
      const part = missing.slice(i, i + 500);
      const rows = await db.tallyJob.findMany({
        where: { companyId: conn.companyId, mode: conn.mode, ref: { in: part }, state: { not: 'SUPERSEDED' } },
        orderBy: { seq: 'desc' },
        select: LATEST_SELECT,
      });
      for (const r of rows) if (!into.has(r.ref)) into.set(r.ref, r);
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
    if (action !== 'CREATE') {
      const old = await db.tallyJob.findMany({ where: { companyId: ctx.conn.companyId, mode: ctx.conn.mode, ref, action: { not: 'CREATE' }, state: { in: SUPERSEDABLE_STATES } }, select: { id: true } });
      if (old.length) {
        await db.tallyJob.updateMany({ where: { id: { in: old.map((o) => o.id) }, state: { in: SUPERSEDABLE_STATES } }, data: { state: 'SUPERSEDED', heldReason: null } });
        await db.tallyAttempt.createMany({ data: old.map((o) => ({ jobId: o.id, outcome: 'NOT_SENT', text: 'Replaced by a newer alteration before it was sent.', at: ctx.now })) });
        ctx.latest.delete(ref);
      }
    }
    await this.loadLatest(db, ctx, [ref]);
    const anchor = ctx.latest.get(ref);
    if (action === 'CREATE' && !anchor && src.tallyMasterId != null) return this.linkBroughtIn(db, ctx, src, doc);
    const outcome = doc ? await this.applyBuild(db, ctx, src.kind, action, doc, anchor ? [anchor.id] : []) : this.missing(src, anchor ? [anchor.id] : []);
    if (!outcome) return null;
    const job = await db.tallyJob.create({
      data: {
        companyId: ctx.conn.companyId, mode: ctx.conn.mode, ref, kind: src.kind, action, lane: laneOf(src.kind), docId: src.docId,
        docNo: outcome.docNo, docDate: toDbDate(outcome.docDate), docAt: src.at, party: outcome.party,
        seriesKey: action === 'CREATE' ? outcome.seriesKey : null, seriesFy: action === 'CREATE' ? outcome.seriesFy : null, seriesNo: action === 'CREATE' ? outcome.seriesNo : null,
        dependsOn: outcome.dependsOn, voucherType: outcome.voucherType, payloadXml: outcome.payloadXml, remoteId: outcome.remoteId, key: src.key,
        state: outcome.state, heldReason: outcome.heldReason, errorCode: outcome.errorCode, errorText: outcome.errorText, problem: outcome.problem,
        createdAt: ctx.now,
      },
    });
    if (outcome.attemptText) await db.tallyAttempt.create({ data: { jobId: job.id, outcome: 'NOT_SENT', code: outcome.errorCode, text: outcome.attemptText, at: ctx.now } });
    ctx.latest.set(ref, { id: job.id, ref, action, state: job.state, key: job.key, seq: job.seq, docNo: job.docNo, kind: job.kind });
    return job;
  }

  /**
   * A brought-in document is already in Tally (demo linkBroughtIn): its job is made SYNCED, origin BROUGHT_IN, with that
   * voucher's ids, judged by Tally's version of it (compareTo), with no dependencies and no attempt to send. The payload is
   * built only so the console and the XML download can show it, by the pure builder: no master job is made for it, and a
   * build that fails leaves the payload empty. The voucher's link now names this job's ref, so reads judge it as ours.
   */
  private async linkBroughtIn(db: Db, ctx: QueueContext, src: JobSource, doc: AnyDoc | null): Promise<TallyJob> {
    const ref = refOf(src.kind, src.docId);
    const masterId = src.tallyMasterId!;
    const link = await db.tallyVoucherLink.findUnique({ where: { companyId_mode_masterId: { companyId: ctx.conn.companyId, mode: ctx.conn.mode, masterId } } });
    let built: BuiltVoucher | null = null;
    try {
      built = doc ? buildFor(ctx.book, doc, 'CREATE') : null;
    } catch {
      built = null;
    }
    const parsed = (link?.parsed ?? null) as { party?: string | null } | null;
    const docNo = built?.docNo ?? link?.number ?? src.docNo;
    // A build that failed still leaves the job in its series, read from the number: a null seriesNo would leave the series
    // expecting this number for ever, and every later document of it held
    const series = built ?? seriesOfDocNo(src.kind, docNo, ctx.conn.companyId);
    const job = await db.tallyJob.create({
      data: {
        companyId: ctx.conn.companyId, mode: ctx.conn.mode, ref, kind: src.kind, action: 'CREATE', lane: laneOf(src.kind), docId: src.docId,
        docNo, docDate: toDbDate(built?.docDate ?? (link ? link.date.toISOString().slice(0, 10) : istDate(src.at))), docAt: src.at,
        party: built?.party ?? parsed?.party ?? null, seriesKey: series.seriesKey ?? null, seriesFy: series.seriesFy ?? null, seriesNo: series.seriesNo ?? null,
        dependsOn: [], voucherType: built?.voucherType ?? link?.voucherType ?? null, payloadXml: built?.xml ?? '', remoteId: built?.remoteId ?? null, key: src.key,
        state: 'SYNCED', origin: 'BROUGHT_IN', syncedAt: ctx.now, compareTo: link ? (link.parsed as Prisma.InputJsonValue) : Prisma.DbNull,
        tallyMasterId: masterId, tallyAlterId: link?.alterId ?? null, tallyGuid: link?.guid ?? null, createdAt: ctx.now,
      },
    });
    await db.tallyAttempt.create({
      data: { jobId: job.id, outcome: 'BROUGHT_IN', text: `Brought in from Tally voucher ${link?.number ?? String(masterId)}: already in Tally, never sent.`, by: src.tallyBroughtInBy ?? null, at: ctx.now },
    });
    if (link && link.ref !== ref) await db.tallyVoucherLink.update({ where: { id: link.id }, data: { ref } });
    ctx.latest.set(ref, { id: job.id, ref, action: 'CREATE', state: job.state, key: job.key, seq: job.seq, docNo: job.docNo, kind: job.kind });
    return job;
  }

  /** The owner no longer has the document: a person decides (demo buildFor's "not in the book"). */
  private missing(src: JobSource, dependsOn: string[]): BuildOutcome {
    const text = `Document ${src.docId} is not in its owner's records.`;
    return {
      docNo: src.docNo, docDate: istDate(src.at), party: null, voucherType: null, payloadXml: '', remoteId: null, seriesKey: null, seriesFy: null, seriesNo: null,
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
        docNo: b.docNo, docDate: b.docDate, party: b.party, voucherType: b.voucherType, payloadXml: b.xml, remoteId: b.remoteId,
        seriesKey: b.seriesKey, seriesFy: b.seriesFy, seriesNo: b.seriesNo, dependsOn, state: 'QUEUED', heldReason: null,
        errorCode: null, errorText: null, problem: Prisma.DbNull, attemptText: null,
      };
    } catch (e) {
      if (e instanceof TallyWait) {
        return {
          docNo: fallbackNo, docDate: fallbackDate, party: null, voucherType: null, payloadXml: '', remoteId: null, seriesKey: null, seriesFy: null, seriesNo: null,
          dependsOn: baseDeps, state: 'HELD', heldReason: e.message, errorCode: null, errorText: null, problem: Prisma.DbNull, attemptText: null,
        };
      }
      const p = e instanceof TallyProblem ? e : null;
      if (!p) this.logger.error(`Building ${kind} ${fallbackNo} failed: ${(e as Error).message}`);
      const code: TallyErrorCode = p?.code ?? 'BUILD_FAILED';
      const text = p ? p.message : `The voucher could not be built: ${(e as Error).message}`;
      return {
        docNo: fallbackNo, docDate: fallbackDate, party: null, voucherType: null, payloadXml: '', remoteId: null, seriesKey: null, seriesFy: null, seriesNo: null,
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
      if (dep) deps.add(dep.id);
    }
    for (const p of b.parents) {
      const dep = ctx.latest.get(p);
      if (dep) {
        deps.add(dep.id);
        continue;
      }
      const parsed = parseRef(p);
      if (!parsed) continue;
      const head = await this.owners.parentHeader(ctx.conn.companyId, parsed.kind, parsed.docId);
      // A parent from before the sync start is in Tally already; an opening document never goes
      if (!head || (head.at && head.at < ctx.conn.syncStart)) continue;
      deps.add(waitEntry(p, b.parentLabels[p] ?? p));
    }
    return [...deps];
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
   * Rebuilds a job's frozen payload from the document (demo rebuild): only when a person fixed a name it needed, retried a job
   * with no XML, or the parent a waiting job needed now exists.
   */
  async rebuild(db: Db, ctx: QueueContext, job: TallyJob): Promise<void> {
    const doc = await this.owners.loadOne(ctx.book, job.kind as TallyJobKind, job.docId);
    await this.rebuildWith(db, ctx, job, doc);
  }

  /** The rebuild with the document already read (null: the owner no longer has it). */
  async rebuildWith(db: Db, ctx: QueueContext, job: TallyJob, doc: AnyDoc | null): Promise<void> {
    const keep = job.dependsOn.filter((d) => !d.startsWith(WAIT_PREFIX));
    const base = keep.length ? keep : [];
    const outcome = doc
      ? await this.applyBuild(db, ctx, job.kind as TallyJobKind, job.action as TallyAction, doc, base)
      : this.missing({ kind: job.kind as TallyJobKind, docId: job.docId, docNo: job.docNo, at: job.docAt, key: job.key, ready: true, cancelled: false }, base);
    if (!outcome) {
      // The document no longer needs a voucher (a transfer now between two godowns Tally cannot tell apart)
      await db.tallyJob.update({ where: { id: job.id }, data: { state: 'RESOLVED', heldReason: null } });
      await db.tallyAttempt.create({ data: { jobId: job.id, outcome: 'NOT_SENT', text: 'Rebuilt: this document no longer needs a voucher in Tally.', at: ctx.now } });
      return;
    }
    await db.tallyJob.update({
      where: { id: job.id },
      data: {
        docNo: outcome.docNo, docDate: toDbDate(outcome.docDate), party: outcome.party, voucherType: outcome.voucherType, payloadXml: outcome.payloadXml,
        remoteId: outcome.remoteId, dependsOn: outcome.dependsOn, state: outcome.state, heldReason: outcome.heldReason, errorCode: outcome.errorCode,
        errorText: outcome.errorText, problem: outcome.problem,
        ...(job.action === 'CREATE' ? { seriesKey: outcome.seriesKey, seriesFy: outcome.seriesFy, seriesNo: outcome.seriesNo } : {}),
      },
    });
    if (outcome.attemptText) await db.tallyAttempt.create({ data: { jobId: job.id, outcome: 'NOT_SENT', code: outcome.errorCode, text: outcome.attemptText, at: ctx.now } });
  }

  /**
   * Jobs on the needs-a-person list for one error code only (UNKNOWN_UNIT once units arrive): back in line and rebuilt with
   * what is known now. A job that still cannot be built goes back to the list with the same code. Never sent before (a
   * pre-flight failure, empty XML), so nothing can post twice. The rebuild comes first: when an owner cannot be read it throws
   * before the job changes. Returns the documents requeued.
   */
  async requeueCode(db: Db, ctx: QueueContext, code: TallyErrorCode, text: string): Promise<string[]> {
    const jobs = await db.tallyJob.findMany({
      where: { companyId: ctx.conn.companyId, mode: ctx.conn.mode, state: { in: ['DLQ', 'FAILED'] }, errorCode: code, payloadXml: '', tallyMasterId: null },
      orderBy: { seq: 'asc' },
      take: 1000,
    });
    for (const j of jobs) {
      await this.rebuild(db, ctx, { ...j, state: 'QUEUED' });
      await db.tallyJob.update({ where: { id: j.id }, data: { attempts: 0, readBackTries: 0, nextAttemptAt: null, leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null } });
      await db.tallyAttempt.create({ data: { jobId: j.id, outcome: 'RETRY', text, at: ctx.now } });
    }
    return jobs.map((j) => j.docNo);
  }

  /**
   * Waiting jobs that froze a name Tally turned out not to hold: rebuilt now, so pre-flight sends them to a person before
   * they go to Tally. Only jobs that never reached Tally (no Tally id, outcome known).
   */
  async rebuildFrozenName(db: Db, ctx: QueueContext, name: string, text: string): Promise<number> {
    const jobs = await db.tallyJob.findMany({
      where: { companyId: ctx.conn.companyId, mode: ctx.conn.mode, state: { in: ['QUEUED', 'HELD'] }, tallyMasterId: null, outcomeUnknown: false, payloadXml: { contains: `>${esc(name)}<` } },
      orderBy: { seq: 'asc' },
      take: 1000,
    });
    for (const j of jobs) {
      await db.tallyAttempt.create({ data: { jobId: j.id, outcome: 'NOT_SENT', text, at: ctx.now } });
      await this.rebuild(db, ctx, j);
    }
    return jobs.length;
  }

  /** Held jobs that could not be built yet (a receipt before its invoice): tried again. */
  async rebuildWaiting(db: Db, ctx: QueueContext) {
    await this.applyWaiting(db, ctx, await this.prepareWaiting(db, ctx));
  }

  /**
   * The first 200 held jobs not built yet, with their documents read in a few statements per kind (loadDocs), never one by
   * one. Read before the company's lock is taken: `db` need not be a transaction. A kind whose owner cannot be read waits for
   * the next round.
   */
  async prepareWaiting(db: Db, ctx: QueueContext): Promise<WaitingRebuild> {
    const waiting = await db.tallyJob.findMany({
      where: { companyId: ctx.conn.companyId, mode: ctx.conn.mode, state: 'HELD', payloadXml: '', errorCode: null },
      take: 200,
      orderBy: { seq: 'asc' },
      select: { id: true, kind: true, docId: true },
    });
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
    return { ids: waiting.filter((j) => docs.has(`${j.kind}:${j.docId}`)).map((j) => j.id), docs };
  }

  /** Under the company's lock: each prepared job still held and unbuilt is rebuilt with the document read for it. */
  async applyWaiting(db: Db, ctx: QueueContext, prepared: WaitingRebuild) {
    if (!prepared.ids.length) return;
    const jobs = await db.tallyJob.findMany({ where: { id: { in: prepared.ids }, state: 'HELD', payloadXml: '', errorCode: null }, orderBy: { seq: 'asc' } });
    for (const j of jobs) {
      const key = `${j.kind}:${j.docId}`;
      if (prepared.docs.has(key)) await this.rebuildWith(db, ctx, j, prepared.docs.get(key) ?? null);
    }
  }

  // ---------------------------------------------------------------------------
  // Holds (demo refreshHolds), with the series' expected next number per financial year
  // ---------------------------------------------------------------------------

  /**
   * Works out which waiting jobs are held, and why, in the documented order. Writes only what changed. Runs on every result
   * under the lock, so it pages through the waiting jobs by seq (HOLDS_PAGE a statement on the [companyId, mode, state, lane,
   * seq] index) and never reads a payload: a job not built yet (held, no XML, no error) keeps its own reason until a rebuild,
   * so it is left out by the query itself.
   */
  async refreshHolds(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode' | 'backup'>, mapping: MappingData, now = new Date()) {
    const { companyId, mode } = conn;
    const series: SeriesCache = { expected: new Map(), atNumber: new Map(), lowestOpen: new Map() };
    let after: bigint | null = null;
    for (;;) {
      const waiting: WaitingJob[] = await db.tallyJob.findMany({
        where: {
          companyId, mode, state: { in: ['QUEUED', 'HELD'] },
          NOT: { state: 'HELD', payloadXml: '', errorCode: null },
          ...(after != null ? { seq: { gt: after } } : {}),
        },
        orderBy: { seq: 'asc' },
        take: HOLDS_PAGE,
        select: { id: true, seq: true, ref: true, kind: true, action: true, state: true, heldReason: true, dependsOn: true, seriesKey: true, seriesFy: true, seriesNo: true },
      });
      if (!waiting.length) return;
      await this.holdsPage(db, conn, mapping, now, waiting, series);
      if (waiting.length < HOLDS_PAGE) return;
      after = waiting[waiting.length - 1].seq;
    }
  }

  private async holdsPage(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode' | 'backup'>, mapping: MappingData, now: Date, waiting: WaitingJob[], cache: SeriesCache) {
    const { companyId, mode } = conn;
    const depIds = [...new Set(waiting.flatMap((j) => j.dependsOn).filter((d) => !d.startsWith(WAIT_PREFIX)))];
    const deps = depIds.length ? await db.tallyJob.findMany({ where: { id: { in: depIds } }, select: { id: true, state: true, docNo: true } }) : [];
    const depById = new Map(deps.map((d) => [d.id, d]));

    // Parents that had no job: replaced by the job once it exists
    const waitRefs = [...new Set(waiting.flatMap((j) => j.dependsOn.map(parseWait).filter((w): w is NonNullable<typeof w> => !!w).map((w) => w.ref)))];
    const parentJobs = waitRefs.length
      ? await db.tallyJob.findMany({ where: { companyId, mode, ref: { in: waitRefs }, state: { not: 'SUPERSEDED' } }, orderBy: { seq: 'desc' }, select: { id: true, ref: true, state: true, docNo: true } })
      : [];
    const parentByRef = new Map<string, (typeof parentJobs)[number]>();
    for (const p of parentJobs) if (!parentByRef.has(p.ref)) parentByRef.set(p.ref, p);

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
        const holder = here.find((h) => !isDone(h.state as TallyJobState)) ?? here[0];
        if (holder) atNumber.set(`${k}|${e}`, holder);
      } else {
        const low = await db.tallyJob.findFirst({
          where: { companyId, mode, seriesKey: s.seriesKey, seriesFy: s.seriesFy, seriesNo: { not: null }, action: 'CREATE', state: { in: NOT_DONE_STATES } },
          select: { seriesNo: true, docNo: true },
          orderBy: { seriesNo: 'asc' },
        });
        if (low) lowestOpen.set(k, { no: low.seriesNo!, docNo: low.docNo });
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
            if (!isDone(p.state as TallyJobState)) reason ??= `Waits for ${p.docNo}`;
          } else reason ??= `Waits for ${w.label}`;
          continue;
        }
        const dep = depById.get(d);
        if (dep && !isDone(dep.state as TallyJobState)) reason ??= `Waits for ${dep.docNo}`;
      }
      if (!reason && j.action === 'CREATE' && j.seriesKey && j.seriesNo != null) {
        const k = `${j.seriesKey}|${j.seriesFy ?? ''}`;
        const e = expectedBy.get(`${j.seriesKey}|${j.seriesFy ?? ''}`);
        if (e != null) {
          const holder = atNumber.get(`${k}|${e}`);
          if (j.seriesNo > e && !(holder && isDone(holder.state as TallyJobState))) reason = `Waits for ${holder?.docNo ?? `number ${e}`}: this series posts in number order`;
        } else {
          const low = lowestOpen.get(k);
          if (low && low.no < j.seriesNo) reason = `Waits for ${low.docNo}: this series posts in number order`;
        }
      }
      // Decision 2 is open (README decision 10)
      if (!reason && j.kind === 'SALES' && j.action === 'CANCEL' && !mapping.sendSalesCancel) reason = 'A cancelled or revoked invoice is not cancelled in Tally until decision 2 is made';
      if (!reason && backup) reason = 'Tally backup window: nothing is sent until it ends';
      const state: TallyJobState = reason ? 'HELD' : 'QUEUED';
      if (state === j.state && reason === j.heldReason && !dependsOn) continue;
      await db.tallyJob.updateMany({ where: { id: j.id, state: { in: ['QUEUED', 'HELD'] } }, data: { state, heldReason: reason, ...(dependsOn ? { dependsOn } : {}) } });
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
      const here = await db.tallyJob.findMany({ where: { companyId, mode: mode as any, seriesKey, seriesFy: fy, seriesNo: e, action: 'CREATE', state: { not: 'SUPERSEDED' } }, select: { state: true } });
      if (!here.length || !here.every((h) => isDone(h.state as TallyJobState))) break;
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
    });
    const plans: SeriesPlan[] = [];
    for (const g of groups.slice(0, 200)) {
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
            where: { companyId, mode, action: 'CREATE', seriesKey: s.key, seriesFy: s.fy, seriesNo: { in: candidates }, state: { in: DONE_STATES } },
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
  async retryLater(db: Db, job: Pick<TallyJob, 'id' | 'attempts' | 'attemptId'>, code: TallyErrorCode, text: string, now: Date, extra: { outcomeUnknown?: boolean; attemptId?: string | null; clientId?: string | null; step?: any; ms?: number | null } = {}): Promise<boolean> {
    const attempts = job.attempts + 1;
    const failed = attempts >= MAX_ATTEMPTS;
    const wait = backoffSeconds(attempts);
    const res = await db.tallyJob.updateMany({
      where: { id: job.id, state: 'SENDING', attemptId: job.attemptId },
      data: {
        attempts, errorCode: code, errorText: text, state: failed ? 'FAILED' : 'QUEUED', nextAttemptAt: failed ? null : new Date(now.getTime() + wait * 1000),
        leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, sendNow: false,
        ...(extra.outcomeUnknown ? { outcomeUnknown: true } : {}),
      },
    });
    if (!res.count) return false;
    await db.tallyAttempt.create({
      data: {
        jobId: job.id, outcome: 'RETRY', code, at: now, attemptId: extra.attemptId ?? null, clientId: extra.clientId ?? null, step: extra.step ?? null, ms: extra.ms ?? null,
        text: failed ? `Attempt ${attempts} of ${MAX_ATTEMPTS}: ${text} Stopped: failed until Tally is back.` : `Attempt ${attempts} of ${MAX_ATTEMPTS}: ${text} Next try in ${wait} seconds.`,
      },
    });
    return true;
  }

  /**
   * The agent's hello says Tally is not running, so nothing can be leased (the product is unknown and the mode check cannot
   * pass). The head job still uses its attempts as the demo's does (connector.ts retryLater): each time it is due, one attempt
   * is counted as TALLY_DOWN with the usual backoff, and after 5 it is FAILED; the rest of the queue waits without using any.
   * Nothing is sent, so outcomeUnknown is untouched. Paused or inside a backup: no attempt (a backup stays a hold). Called
   * from the agent's long poll under the company's lock. True when an attempt was counted.
   */
  async countDownAttempt(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode' | 'paused' | 'backup'>, mapping: MappingData, now: Date): Promise<boolean> {
    const { companyId, mode } = conn;
    if (conn.backup || inBackupWindow(mapping.backupWindows, now)) return false;
    const marked = await db.tallyJob.findFirst({ where: { companyId, mode, state: 'QUEUED', sendNow: true }, orderBy: [{ lane: 'asc' }, { seq: 'asc' }] });
    let head = marked;
    if (!head) {
      if (conn.paused) return false;
      if (await db.tallyJob.count({ where: { companyId, mode, state: 'FAILED', errorCode: { in: ['TALLY_DOWN', 'COMPANY_NOT_OPEN', 'NO_REPLY'] } } })) return false;
      // The head itself, due or not: while it waits out its backoff, nothing behind it uses an attempt
      head = await db.tallyJob.findFirst({ where: { companyId, mode, state: 'QUEUED' }, orderBy: [{ lane: 'asc' }, { seq: 'asc' }] });
      if (head?.nextAttemptAt && head.nextAttemptAt > now) return false;
    }
    if (!head) return false;
    const attempts = head.attempts + 1;
    const failed = attempts >= MAX_ATTEMPTS;
    const wait = backoffSeconds(attempts);
    const text = 'Tally is not running on the server PC (the agent’s hello).';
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

  /** When Tally is reachable again, what failed only because it was away goes back in line, in its old place. */
  async requeueAfterOutage(db: Db, companyId: string, mode: string, now: Date): Promise<number> {
    const failed = await db.tallyJob.findMany({ where: { companyId, mode: mode as any, state: 'FAILED', errorCode: { in: ['TALLY_DOWN', 'COMPANY_NOT_OPEN', 'NO_REPLY'] } }, select: { id: true } });
    if (!failed.length) return 0;
    await db.tallyJob.updateMany({ where: { id: { in: failed.map((f) => f.id) }, state: 'FAILED' }, data: { state: 'QUEUED', attempts: 0, nextAttemptAt: null, errorCode: null, errorText: null } });
    await db.tallyAttempt.createMany({ data: failed.map((f) => ({ jobId: f.id, outcome: 'RETRY', text: 'Tally is back: in line again.', at: now })) });
    return failed.length;
  }

  /**
   * A step not reported within its lease counts as a lost reply (business logic section 6, agent protocol section 7): back to
   * QUEUED with the outcome unknown, so the next send looks up first. Every step: a lookup already had it set, and an import
   * or read-back may have reached Tally. A read-back waiting out its backoff keeps its lease until the try is due
   * (agent.service.ts), so only an agent that went quiet is caught here. Each job only as it was read (retryLater).
   */
  async expireLeases(db: Db, now: Date) {
    const expired = await db.tallyJob.findMany({ where: { state: 'SENDING', leaseExpiresAt: { lt: now } }, take: 100 });
    for (const j of expired) {
      await this.retryLater(db, j, 'NO_REPLY', 'The agent did not report this step in time. Whether Tally saved it is unknown: it is looked up before any re-send.', now, {
        outcomeUnknown: true, attemptId: j.attemptId, clientId: j.leasedBy, step: j.step,
      });
    }
  }

  /** A down code from the agent (Tally away). */
  isDown(code: string | null | undefined) {
    return isDownCode(code);
  }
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
    case 'SALES': return d.doc.h.invoice_date ?? istDate(d.doc.h.at ?? now);
    case 'PURCHASE': return d.doc.h.bill_date;
    case 'RECEIPT': case 'SUPPLIER_PAYMENT': case 'STOCK_DOC': return istDate(d.doc.h.at);
    case 'CREDIT_NOTE': case 'STOCK_TRANSFER': return istDate(d.doc.h.at ?? now);
    case 'CN_REFUND': case 'PETTY_CASH': case 'CASH_TO_MD': case 'CONTRA': return istDate(d.doc.at);
    default: return istDate(now);
  }
}

export { isDone };
