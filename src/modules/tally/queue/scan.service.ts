import { Injectable, Logger, OnApplicationBootstrap, OnModuleDestroy } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Prisma, TallyConnection } from '@prisma/client';
import { randomUUID } from 'crypto';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { istDate, istMinutes, refOf } from '../domain/rules';
import type { AnyDoc, CustomerRow, TallyJobKind } from '../domain/types';
import { JobSource, OwnerReaderService, PAGE, SOURCES, sourceOf } from '../sources/owner-reader.service';
import { LockOptions, withCompanyLock } from './company-lock';
import { LatestJob, QueueContext, QueueService } from './queue.service';
import { NightlyService } from '../console/nightly.service';
import { ReadsService } from '../reads/reads.service';
import { GroupWriteBackService } from '../writeback/group-write-back.service';

type Db = Prisma.TransactionClient;
type MasterKind = 'LEDGER_CUSTOMER' | 'LEDGER_SUPPLIER' | 'STOCK_ITEM';

const DAY_MS = 24 * 60 * 60 * 1000;
const SCAN_WINDOW_DAYS = 7;
/** Read whole on every round, before the documents. */
const MASTER_KINDS: MasterKind[] = ['LEDGER_CUSTOMER', 'LEDGER_SUPPLIER', 'STOCK_ITEM'];
/** The order a round works in: masters, then each document view. A sweep's position is one of these and a row in it. */
const ORDER: TallyJobKind[] = [...MASTER_KINDS, ...SOURCES.map((s) => s.kind).filter((k) => !(MASTER_KINDS as TallyJobKind[]).includes(k))];
/** A round's lease on its company: renewed at least this often, lost to another round once it has passed. */
const LEASE_MS = 5 * 60_000;
const RENEW_AFTER_MS = 60_000;
/** A sweep asked for by a person waits this long for a round in progress, then is left to the next round. */
const WAIT_FOR_LEASE_MS = 60_000;
/** Each page's decide-and-create step: a short transaction that waits at most 10 seconds for the company's lock. */
const PAGE_LOCK: LockOptions = { wait: true, timeoutMs: 60_000, lockTimeoutMs: 10_000 };
const TAIL_LOCK: LockOptions = { wait: true, timeoutMs: 120_000, lockTimeoutMs: 10_000 };
/** The tag of a sweep the sync start moving back asked for; a 02:30 sweep's tag is its Indian date. */
const NOW_TAG = 'now';

/** A page's rows that need a job, with what was read for them before the lock. */
interface PagePlan {
  kind: TallyJobKind;
  rows: any[];
  sources: JobSource[];
  docs: Map<string, AnyDoc>;
  baselines: Map<string, string>;
}

/** Where a sweep has got to: the view, and the last row done in it ((at, id) for documents, id for masters). */
interface SweepCursor {
  sweepKind: TallyJobKind;
  sweepAfterAt: Date | null;
  sweepAfterId: string;
}

/** One round: its lease token, whether it is a sweep, and when it last renewed the lease. */
interface Round {
  conn: TallyConnection;
  token: string;
  sweep: boolean;
  renewedAt: number;
}

/** The round no longer holds its company (its lease passed and another round took it): it stops without writing more. */
class LeaseLost extends Error {
  constructor() {
    super('the scan lease was taken by another round');
  }
}

/** An owner's view could not be read: that view is skipped for this round, as before. */
class OwnerUnreadable extends Error {}

/**
 * Finding documents (business logic section 1). The demo queues a job inside every save; the ERP's owners cannot, so this
 * compares their views with the jobs:
 * - the scan, every minute, reads every customer, supplier and item master (keyset pages by id), so an edit to an older
 *   ledger queues its alteration within a minute, then each document header view from max(sync start, 7 days ago);
 * - the sweep, nightly at 02:30 India time and at once when the sync start is moved back, reads every document from the sync
 *   start; the nightly check starts after the 02:30 one.
 * Every owner read happens with no lock held. Only a page's rows that need a job take the company's advisory lock, for a
 * short transaction that reads the latest jobs again and decides and creates under it, so the agent's results and a person's
 * steps are never kept waiting behind a cross-database read. A round holds a lease on its company (tally_scan_states), so a
 * second pod skips the round instead of scanning the same company; a sweep records its position with each page, in the
 * same transaction, and resumes from there after a stop instead of starting again.
 * Each round also asks for the regular read (every minute while the agent is connected) and the daily master list,
 * parses uploads a stopped pod left behind, and retries customer group write-backs. Events are not needed for correctness:
 * many changes send none, and most document tables have no updatedAt (no master view has one either, so every round still
 * compares every master, outside the lock).
 */
@Injectable()
export class ScanService implements OnApplicationBootstrap, OnModuleDestroy {
  private readonly logger = new Logger(ScanService.name);
  private readonly enabled: boolean;
  private readonly everyMs: number;
  private readonly sweepAfterMinutes: number;
  private timer?: NodeJS.Timeout;
  private running = false;
  private readonly lastError = new Map<string, string | null>();

  constructor(
    config: ConfigService,
    private readonly prisma: PrismaService,
    private readonly owners: OwnerReaderService,
    private readonly queue: QueueService,
    private readonly nightly: NightlyService,
    private readonly reads: ReadsService,
    private readonly writeBack: GroupWriteBackService,
  ) {
    this.enabled = config.get<string>('TALLY_SCAN_ENABLED', 'true') !== 'false';
    this.everyMs = Number(config.get<string>('TALLY_SCAN_EVERY_MS', '60000'));
    this.sweepAfterMinutes = Number(config.get<string>('TALLY_SWEEP_AFTER_MINUTES_IST', '150'));
  }

  onApplicationBootstrap() {
    if (!this.enabled) {
      this.logger.log('Tally scan disabled via TALLY_SCAN_ENABLED=false');
      return;
    }
    this.timer = setInterval(() => void this.tick(), this.everyMs);
    this.timer.unref();
  }

  onModuleDestroy() {
    clearInterval(this.timer);
  }

  async tick(now = new Date()) {
    if (this.running) return;
    this.running = true;
    try {
      await this.nightly.expire(now);
      // Uploads a stopped pod left unparsed, nightly runs whose exports are all in, and group write-backs still to make
      await this.background('reads', () => this.reads.sweep(now));
      await this.background('group write-back', () => this.writeBack.flush());
      const conns = await this.prisma.tallyConnection.findMany({ where: { status: 'ACTIVE' }, take: 20 });
      for (const conn of conns) {
        const today = istDate(now);
        const state = await this.prisma.tallyScanState.findUnique({ where: { companyId_mode: { companyId: conn.companyId, mode: conn.mode } } });
        // A sweep a person asked for and not finished goes first; the 02:30 sweep once a day, resumed until it finishes
        const scheduled = istMinutes(now) >= this.sweepAfterMinutes && state?.scheduledDoneDay !== today;
        const tag = state?.sweepNow ? NOW_TAG : scheduled ? today : null;
        const finished = await this.run(conn, tag ? 'SWEEP' : 'SCAN', now, { tag: tag ?? undefined });
        // The nightly check follows the 02:30 sweep, once per company and day across pods (business logic section 12)
        if (finished && tag === today) await this.background('nightly check', () => this.nightly.startScheduled(conn, now));
        // The regular read every minute while the agent is connected, the master list daily (business logic section 10)
        await this.background('read requests', () => this.reads.schedule(conn, now));
      }
    } catch (err) {
      this.logger.warn(`Tally scan could not start: ${(err as Error).message}`);
    } finally {
      this.running = false;
    }
  }

  /** A side task of the round: its failure is logged once per new message and never stops the scan. */
  private async background(name: string, fn: () => Promise<unknown>) {
    try {
      await fn();
      this.lastError.set(`#${name}`, null);
    } catch (err) {
      const msg = (err as Error).message;
      if (this.lastError.get(`#${name}`) !== msg) this.logger.warn(`Tally ${name} failed: ${msg}`);
      this.lastError.set(`#${name}`, msg);
    }
  }

  /**
   * One company's scan or sweep. True when it ran to the end (a sweep: finished). False when another round holds the company
   * (unless `wait`: a sweep after the sync start moved back waits a minute for it, then is left to the next round), or the
   * run failed (it tries again next round; a sweep from where it stopped).
   */
  async run(conn: TallyConnection, kind: 'SCAN' | 'SWEEP', now = new Date(), opts: { wait?: boolean; tag?: string } = {}): Promise<boolean> {
    try {
      const res = await this.round(conn, kind, now, opts);
      if (this.lastError.get(conn.companyId)) this.logger.log(`Tally scan of ${conn.companyId} recovered`);
      this.lastError.set(conn.companyId, null);
      return res;
    } catch (err) {
      const msg = (err as Error).message;
      if (this.lastError.get(conn.companyId) !== msg) this.logger.warn(`Tally ${kind.toLowerCase()} of ${conn.companyId} failed: ${msg}`);
      this.lastError.set(conn.companyId, msg);
      return false;
    }
  }

  /** The round itself; throws on a failure (run() logs it). False when the company's lease is held by another round. */
  async round(conn: TallyConnection, kind: 'SCAN' | 'SWEEP', now = new Date(), opts: { wait?: boolean; tag?: string } = {}): Promise<boolean> {
    const sweep = kind === 'SWEEP';
    const tag = opts.tag ?? NOW_TAG;
    const r: Round = { conn, token: randomUUID(), sweep, renewedAt: Date.now() };
    if (!(await this.claim(r, !!opts.wait))) {
      if (sweep && tag === NOW_TAG) await this.prisma.tallyScanState.updateMany({ where: { companyId: conn.companyId, mode: conn.mode }, data: { sweepNow: true } });
      return false;
    }
    try {
      // The book's owner part and the names are read once, with no lock; the stamp lets each page see a later change
      const ctx = await this.queue.context(this.prisma, conn, now, { stamp: true });
      const windowStart = new Date(now.getTime() - SCAN_WINDOW_DAYS * DAY_MS);
      const from = sweep || conn.syncStart > windowStart ? conn.syncStart : windowStart;
      let start: SweepCursor | null = null;
      if (sweep) {
        const st = await this.prisma.tallyScanState.findUnique({ where: { companyId_mode: { companyId: conn.companyId, mode: conn.mode } } });
        const resumes = !!st && st.sweepDay === tag && !st.sweepDoneAt && !!st.sweepKind && st.sweepFrom?.getTime() === from.getTime();
        if (resumes) start = { sweepKind: st!.sweepKind as TallyJobKind, sweepAfterAt: st!.sweepAfterAt, sweepAfterId: st!.sweepAfterId ?? '' };
        else await this.renew(r, { sweepDay: tag, sweepFrom: from, sweepKind: ORDER[0], sweepAfterAt: null, sweepAfterId: null, sweepDoneAt: null, ...(tag === NOW_TAG ? { sweepNow: true } : {}) });
      }
      // Masters first (business logic section 1): every one, on every round; then each document view
      const first = start ? ORDER.indexOf(start.sweepKind) : 0;
      for (const k of ORDER.slice(Math.max(first, 0))) {
        const after = start && k === start.sweepKind ? start : null;
        try {
          if ((MASTER_KINDS as TallyJobKind[]).includes(k)) await this.scanMasters(ctx, r, k as MasterKind, after?.sweepAfterId ?? '');
          else await this.scanSource(ctx, r, k, from, after?.sweepAfterAt ? { at: after.sweepAfterAt, id: after.sweepAfterId } : null);
        } catch (err) {
          if (!(err instanceof OwnerUnreadable)) throw err;
          // An owner that cannot be read is skipped for this round; the next round reads it again
          this.logger.warn(`Tally scan of ${conn.companyId} skipped ${sourceOf(k).view}: ${err.message}`);
        }
      }
      await this.tail(ctx, r, now);
      if (sweep) {
        await this.renew(r, {
          sweepKind: null, sweepAfterAt: null, sweepAfterId: null, sweepDoneAt: new Date(),
          ...(tag === NOW_TAG ? { sweepNow: false } : { scheduledDoneDay: tag }),
        });
      }
      return true;
    } finally {
      await this.prisma.tallyScanState.updateMany({ where: { companyId: conn.companyId, mode: conn.mode, leaseToken: r.token }, data: { leaseToken: null, leaseUntil: null } });
    }
  }

  // ---------------------------------------------------------------------------
  // The lease (tally_scan_states): one round per company across pods, with no transaction held open
  // ---------------------------------------------------------------------------

  private async claim(r: Round, wait: boolean): Promise<boolean> {
    const { companyId, mode } = r.conn;
    await this.prisma.tallyScanState.createMany({ data: [{ companyId, mode }], skipDuplicates: true });
    const until = Date.now() + (wait ? WAIT_FOR_LEASE_MS : 0);
    for (;;) {
      const t = Date.now();
      const res = await this.prisma.tallyScanState.updateMany({
        where: { companyId, mode, OR: [{ leaseUntil: null }, { leaseUntil: { lt: new Date(t) } }] },
        data: { leaseToken: r.token, leaseUntil: new Date(t + LEASE_MS) },
      });
      if (res.count) {
        r.renewedAt = t;
        return true;
      }
      if (Date.now() >= until) return false;
      await new Promise((resolve) => setTimeout(resolve, 500));
    }
  }

  /** Renews the lease, with whatever else the round records (a sweep's position). Throws LeaseLost when it is gone. */
  private async renew(r: Round, data: Prisma.TallyScanStateUpdateManyMutationInput = {}, db: Db | PrismaService = this.prisma) {
    const t = Date.now();
    const res = await db.tallyScanState.updateMany({ where: { companyId: r.conn.companyId, mode: r.conn.mode, leaseToken: r.token }, data: { ...data, leaseUntil: new Date(t + LEASE_MS) } });
    if (!res.count) throw new LeaseLost();
    r.renewedAt = t;
  }

  /** After a page: the sweep's position (in the page's own transaction when it had one), else the lease when it is due. */
  private async progress(r: Round, cursor: SweepCursor, db?: Db) {
    if (r.sweep) await this.renew(r, cursor, db);
    else if (db || Date.now() - r.renewedAt > RENEW_AFTER_MS) await this.renew(r, {}, db);
  }

  // ---------------------------------------------------------------------------
  // Pages
  // ---------------------------------------------------------------------------

  /** One header view, page by page, oldest first, from `after` when a sweep resumes. */
  private async scanSource(ctx: QueueContext, r: Round, kind: TallyJobKind, from: Date, after: { at: Date; id: string } | null) {
    const { idCol } = sourceOf(kind);
    for (;;) {
      const { rows, plan } = await this.read(ctx, kind, () => this.owners.headerPage(kind, ctx.conn.companyId, from, after));
      if (!rows.length) break;
      const last = rows[rows.length - 1];
      after = { at: last.at, id: last[idCol] };
      await this.applyPage(ctx, r, plan, { sweepKind: kind, sweepAfterAt: after.at, sweepAfterId: after.id });
      if (rows.length < PAGE) break;
    }
  }

  /**
   * Every customer, supplier and item master, each round, its key compared with its latest job (or, for a ledger from before
   * the baseline, with the key recorded then): a new master is created, an edited one altered, within a minute. Keyset pages
   * of PAGE rows by id on each owner's company index, read with no lock; only a page with something to create takes it.
   */
  private async scanMasters(ctx: QueueContext, r: Round, kind: MasterKind, afterId: string) {
    const { idCol } = sourceOf(kind);
    for (;;) {
      const { rows, plan } = await this.read(ctx, kind, () => this.owners.mastersPage(kind, ctx.conn.companyId, afterId));
      if (!rows.length) break;
      afterId = rows[rows.length - 1][idCol];
      await this.applyPage(ctx, r, plan, { sweepKind: kind, sweepAfterAt: null, sweepAfterId: afterId });
      if (rows.length < PAGE) break;
    }
  }

  /** A page from the owner and its plan, all read with no lock. An owner failure skips the view (OwnerUnreadable). */
  private async read(ctx: QueueContext, kind: TallyJobKind, page: () => Promise<any[]>): Promise<{ rows: any[]; plan: PagePlan | null }> {
    try {
      const rows = await page();
      return { rows, plan: rows.length ? await this.plan(ctx, kind, rows) : null };
    } catch (err) {
      throw new OwnerUnreadable((err as Error).message);
    }
  }

  /**
   * The demo's syncOutbox for a page, first pass, with no lock: decide each row against the latest jobs as they are now, and
   * read the details of only the rows that need a job (a few statements per page). Null when none does.
   */
  async plan(ctx: QueueContext, kind: TallyJobKind, rows: any[]): Promise<PagePlan | null> {
    const { companyId } = ctx.conn;
    let keys: Map<string, string> | undefined;
    if (kind === 'SALES') keys = await this.owners.salesKeys(companyId, rows.map((r) => r.doc_id), new Map(rows.map((r) => [r.doc_id, r.doc_no])));
    const sources = rows.map((r) => this.owners.toSource(kind, r, keys?.get(r.doc_id)));
    const latest = await this.queue.readLatest(this.prisma, ctx.conn, sources.map((s) => refOf(s.kind, s.docId)));
    const isLedger = kind === 'LEDGER_CUSTOMER' || kind === 'LEDGER_SUPPLIER';
    const baselines = isLedger ? await this.baselines(this.prisma, ctx, sources) : new Map<string, string>();
    const todo = this.decideRows(ctx, kind, rows, sources, latest, baselines);
    if (!todo.length) return null;
    const docs = await this.owners.loadDocs(ctx.book, kind, todo.map((t) => t.row));
    return { kind, rows: todo.map((t) => t.row), sources: todo.map((t) => t.src), docs, baselines };
  }

  /**
   * Second pass, under the company's lock, in one short transaction: the latest jobs of the planned rows are read again and
   * each row decided again, so a job a person or another round made meanwhile is never made twice; then the jobs are created
   * with the details read in the first pass. A row the first pass skipped is never created here (its details were not read):
   * the next round sees it. A sweep's position is saved in the same transaction.
   */
  private async applyPage(ctx: QueueContext, r: Round, plan: PagePlan | null, cursor: SweepCursor) {
    if (!plan) return this.progress(r, cursor);
    const { companyId } = ctx.conn;
    const res = await withCompanyLock(this.prisma, companyId, async (db) => {
      await this.queue.refreshContext(db, ctx);
      await this.queue.loadLatest(db, ctx, plan.sources.map((s) => refOf(s.kind, s.docId)));
      const todo = this.decideRows(ctx, plan.kind, plan.rows, plan.sources, ctx.latest, plan.baselines);
      for (const t of todo) await this.queue.createFor(db, ctx, t.src, t.action, plan.docs.get(t.src.docId) ?? null);
      await this.progress(r, cursor, db);
    }, PAGE_LOCK);
    if (!res.ran) throw new Error('company lock not taken');
  }

  /** Decide each row (demo syncOutbox): CREATE, ALTER, CANCEL or nothing, against `latest`. */
  private decideRows(ctx: QueueContext, kind: TallyJobKind, rows: any[], sources: JobSource[], latest: Map<string, LatestJob>, baselines: Map<string, string>) {
    const isLedger = kind === 'LEDGER_CUSTOMER' || kind === 'LEDGER_SUPPLIER';
    const todo: { src: JobSource; row: any; action: 'CREATE' | 'ALTER' | 'CANCEL' }[] = [];
    for (let i = 0; i < sources.length; i++) {
      const src = sources[i];
      const ref = refOf(src.kind, src.docId);
      const prev = latest.get(ref);
      // A ledger that came with the book: in Tally already, wherever the sync start is moved
      const preBaseline = (isLedger || kind === 'STOCK_ITEM') && src.at <= ctx.conn.baselineAt;
      // A document brought in from Tally is linked whatever its date (demo syncOutbox: `s.at < start && !s.origin`)
      if (!preBaseline && src.at < ctx.conn.syncStart && src.tallyMasterId == null) continue;
      if (kind === 'STOCK_ITEM' && preBaseline) continue;
      // A customer whose owner change was taken back while its alteration waits: superseded at the end of the round
      // (demo syncOutbox), never replaced by another alteration
      if (kind === 'LEDGER_CUSTOMER' && !rows[i].tally_group_pending && prev?.action === 'ALTER' && (prev.state === 'QUEUED' || prev.state === 'HELD')) continue;
      const action = this.queue.decide(src, prev, { preBaseline: preBaseline && !prev, baselineKey: baselines.get(ref) ?? null });
      if (action) todo.push({ src, row: rows[i], action });
    }
    return todo;
  }

  /**
   * Each older ledger's key when the baseline was taken (README decision 7): it replaces the demo's masterEditedAt. A ledger
   * with no baseline row yet gets one now, with its current key, and no job. Written without the queue's lock: a baseline is
   * set once (skipDuplicates) and never changes.
   */
  private async baselines(db: Db | PrismaService, ctx: QueueContext, sources: JobSource[]): Promise<Map<string, string>> {
    const older = sources.filter((s) => s.at <= ctx.conn.baselineAt);
    if (!older.length) return new Map();
    const refs = older.map((s) => refOf(s.kind, s.docId));
    const rows = await db.tallyMasterBaseline.findMany({ where: { companyId: ctx.conn.companyId, ref: { in: refs } } });
    const out = new Map(rows.map((r) => [r.ref, r.key]));
    const missing = older.filter((s) => !out.has(refOf(s.kind, s.docId)));
    if (missing.length) {
      await db.tallyMasterBaseline.createMany({ data: missing.map((s) => ({ companyId: ctx.conn.companyId, ref: refOf(s.kind, s.docId), key: s.key, recordedAt: ctx.now })), skipDuplicates: true });
      const stored = await db.tallyMasterBaseline.findMany({ where: { companyId: ctx.conn.companyId, ref: { in: missing.map((s) => refOf(s.kind, s.docId)) } } });
      for (const s of stored) out.set(s.ref, s.key);
    }
    return out;
  }

  // ---------------------------------------------------------------------------
  // The end of the round: reads first, then one short locked transaction
  // ---------------------------------------------------------------------------

  private async tail(ctx: QueueContext, r: Round, now: Date) {
    const takenBack = await this.findTakenBack(ctx);
    const waiting = await this.queue.prepareWaiting(this.prisma, ctx);
    const series = await this.queue.prepareSeries(this.prisma, ctx);
    const res = await withCompanyLock(this.prisma, ctx.conn.companyId, async (db) => {
      await this.queue.refreshContext(db, ctx);
      await this.supersedeTakenBack(db, ctx, takenBack);
      await this.queue.applyWaiting(db, ctx, waiting);
      await this.queue.expireLeases(db, now);
      await this.queue.applySeries(db, ctx, series);
      await this.queue.refreshHolds(db, ctx.conn, ctx.book.mapping, now);
      await this.renew(r, {}, db);
    }, TAIL_LOCK);
    if (!res.ran) throw new Error('company lock not taken');
  }

  /** Waiting customer alterations whose owner change was taken back, read with no lock (a page of PAGE). */
  private async findTakenBack(ctx: QueueContext): Promise<{ id: string; docId: string }[]> {
    const waiting = await this.prisma.tallyJob.findMany({
      where: { companyId: ctx.conn.companyId, mode: ctx.conn.mode, kind: 'LEDGER_CUSTOMER', action: 'ALTER', state: { in: ['QUEUED', 'HELD'] } },
      select: { id: true, docId: true },
      orderBy: { seq: 'asc' },
      take: PAGE,
    });
    if (!waiting.length) return [];
    let customers: CustomerRow[];
    try {
      customers = await this.owners.headersByIds('LEDGER_CUSTOMER', ctx.conn.companyId, waiting.map((w) => w.docId));
    } catch (err) {
      this.logger.warn(`Tally scan of ${ctx.conn.companyId} could not check owner changes: ${(err as Error).message}`);
      return [];
    }
    const byId = new Map(customers.map((c) => [c.customer_id, c]));
    return waiting.filter((w) => {
      const c = byId.get(w.docId);
      return c && !c.tally_group_pending;
    });
  }

  /** A customer's group move taken back before it was sent: the waiting alteration is replaced (demo syncOutbox). */
  private async supersedeTakenBack(db: Db, ctx: QueueContext, takenBack: { id: string; docId: string }[]) {
    if (!takenBack.length) return;
    const still = await db.tallyJob.findMany({ where: { id: { in: takenBack.map((t) => t.id) }, state: { in: ['QUEUED', 'HELD'] } }, select: { id: true, docId: true } });
    if (!still.length) return;
    await db.tallyJob.updateMany({ where: { id: { in: still.map((t) => t.id) }, state: { in: ['QUEUED', 'HELD'] } }, data: { state: 'SUPERSEDED', heldReason: null } });
    await db.tallyAttempt.createMany({ data: still.map((t) => ({ jobId: t.id, outcome: 'NOT_SENT', text: 'The owner change was taken back before it was sent.', at: ctx.now })) });
    for (const t of still) ctx.latest.delete(refOf('LEDGER_CUSTOMER', t.docId));
  }
}
