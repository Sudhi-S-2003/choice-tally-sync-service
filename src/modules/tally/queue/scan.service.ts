import { Injectable, Logger, OnApplicationBootstrap, OnModuleDestroy } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Prisma, TallyConnection, TallyJob } from '@prisma/client';
import { randomUUID } from 'crypto';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { wallClock } from '../../../common/utils/date.util';
import { isTransientJobError, jobErrorCode } from '../../../common/jobs/job-runner';
import { AlertsService } from '../alerts/alerts.service';
import { parseRef, refOf, VIEW_ROUNDS } from '../domain/rules';
import { buildFor } from '../domain/vouchers';
import type { AnyDoc, CustomerRow, TallyJobKind } from '../domain/types';
import { JobSource, OwnerReaderService, PAGE, SCAN_PAGE, SOURCES, sourceOf } from '../sources/owner-reader.service';
import { LockOptions, withCompanyLock } from './company-lock';
import { LatestJob, QueueContext, QueueDecision, QueueService, UNBUILT_PAGES } from './queue.service';
import { NightlyService } from '../console/nightly.service';
import { ReadsService } from '../reads/reads.service';
import { GroupWriteBackService } from '../writeback/group-write-back.service';
import { NIL_UUID } from '../../../common/utils/uuidv7.util';

type Db = Prisma.TransactionClient;
type MasterKind = 'LEDGER_CUSTOMER' | 'LEDGER_SUPPLIER' | 'STOCK_ITEM';

const DAY_MS = 24 * 60 * 60 * 1000;
const SCAN_WINDOW_DAYS = 7;
/** Read whole on every round, before the documents. */
const MASTER_KINDS: MasterKind[] = ['LEDGER_CUSTOMER', 'LEDGER_SUPPLIER', 'STOCK_ITEM'];
const isMasterKind = (k: TallyJobKind) => (MASTER_KINDS as TallyJobKind[]).includes(k);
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
/** Documents an event may queue in one call (queueNow): the consumer cuts what it gathered into calls of this many. */
export const EVENT_IDS = 100;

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

/** One round: its lease token, whether it is a sweep, when it last renewed the lease, and what of the owners it could not read. */
interface Round {
  conn: TallyConnection;
  token: string;
  sweep: boolean;
  renewedAt: number;
  /** Views skipped whole, by the code of the failure; and documents that could not be read or queued, by view. */
  skipped: Map<TallyJobKind, string>;
  bad: Map<TallyJobKind, { code: string; ids: string[] }>;
  /** Documents set aside since the last one that could be read. */
  streak: number;
  visited: Set<string>;
}

/**
 * A customer's key (<group>|<days>|<cycle>) that differs only by a group where there was none, with no move waiting: the ERP was told
 * where Tally holds the ledger already (a customer CSV's tally_group). Nothing to alter; a move or a terms change still is.
 */
export function groupLearned(before: string | undefined, now: string, pending: string | null | undefined): boolean {
  if (before === undefined || pending) return false;
  const split = (key: string) => (key.includes('|') ? [key.slice(0, key.indexOf('|')), key.slice(key.indexOf('|'))] : [key, '']);
  const [groupWas, termsWas] = split(before);
  const [group, terms] = split(now);
  return groupWas === '' && group !== '' && termsWas === terms;
}

/** What is kept of a view not read whole (tally_scan_states.viewFails), by its kind; '#round' for a round that failed as a whole. */
interface ViewFail { since: string; rounds: number; code: string; rows: string[]; alertedAt: string | null }
const ROUND = '#round';
/** Documents in a row that cannot be read before the view counts as unreadable, and how many of them are named. */
const MAX_BAD = 10;
const ROWS_KEPT = 20;

/** The round no longer holds its company (its lease passed and another round took it): it stops without writing more. */
class LeaseLost extends Error {
  constructor() {
    super('the scan lease was taken by another round');
  }
}

/**
 * 0.2.0 step 4-1: TALLY_RENAME_WAIT_MINUTES, 1 to 1440, default 10. Unset, empty or out of range: the default, as the alert
 * settings read theirs (alert-settings.ts).
 */
export function renameWaitMinutes(config: Pick<ConfigService, 'get'>): number {
  const raw = config.get<string>('TALLY_RENAME_WAIT_MINUTES');
  if (raw === undefined || raw === null || String(raw).trim() === '') return 10;
  const n = Number(raw);
  return Number.isInteger(n) && n >= 1 && n <= 1440 ? n : 10;
}

/** An owner's view could not be read: that view is skipped for this round, and said (viewFails). */
class OwnerUnreadable extends Error {
  constructor(message: string, readonly code: string) {
    super(message);
  }
}

/**
 * Finding documents (business logic section 1). The demo queues a job inside every save; the ERP's owners cannot, so this
 * compares their views with the jobs:
 * - the scan, every minute, reads every customer, supplier and item master (keyset pages by id), so an edit to an older
 *   ledger queues its alteration within a minute, then each document header view from max(sync start, 7 days ago);
 * - the sweep, nightly at 02:30 India time and at once when the sync start is moved back, reads every document from the sync
 *   start; the nightly check starts after the 02:30 one.
 * Every owner read happens with no lock held. Only a page's rows that need a job take the company's advisory lock, for a
 * short transaction that reads the latest jobs again and decides and creates under it, so the connector's results and a person's
 * steps are never kept waiting behind a cross-database read. A round holds a lease on its company (tally_scan_states), so a
 * second pod skips the round instead of scanning the same company; a sweep records its position with each page, in the
 * same transaction, and resumes from there after a stop instead of starting again.
 * A view that cannot be read, or a document in it, holds up no other: it is counted by view, shown with freshness, alerted after
 * some rounds, and a sweep that missed a view goes on with it until then. Nothing is skipped silently.
 * Each round also looks whether Tally's counter is past what was read, asks for the daily names and voucher types, works the
 * pull's cursors, reads uploads a stopped pod left behind, and retries customer group write-backs. Events are not needed for correctness:
 * many changes send none, and most document tables have no updatedAt (no master view has one either, so every round still
 * compares every master, outside the lock).
 */
@Injectable()
export class ScanService implements OnApplicationBootstrap, OnModuleDestroy {
  private readonly logger = new Logger(ScanService.name);
  private readonly enabled: boolean;
  private readonly everyMs: number;
  private readonly sweepAfterMinutes: number;
  /** 0.2.0 step 4-1: how long the bill's rename waits for compliance's number, IRN and e-Way Bill after Tally numbered it (renameKeys). */
  private readonly renameWaitMs: number;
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
    private readonly alerts: AlertsService,
  ) {
    this.enabled = config.get<string>('TALLY_SCAN_ENABLED', 'true') !== 'false';
    this.everyMs = Number(config.get<string>('TALLY_SCAN_EVERY_MS', '60000'));
    this.sweepAfterMinutes = Number(config.get<string>('TALLY_SWEEP_AFTER_MINUTES_IST', '150'));
    this.renameWaitMs = renameWaitMinutes(config) * 60_000;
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
      await this.background('late night checks', () => this.nightly.expire(now));
      // Uploads a stopped pod left unparsed, nightly runs whose exports are all in, and group write-backs still to make
      await this.background('reads', () => this.reads.sweep(now));
      await this.background('group write-back', () => this.writeBack.flush());
      const conns = await this.prisma.tallyConnection.findMany({ where: { status: 'ACTIVE' }, orderBy: { companyId: 'asc' }, take: 20 });
      for (const conn of conns) {
        // The business zone's clock (date.util wallClock): its date tags the day's sweep, its minutes decide when it starts
        const { date: today, minutes } = wallClock(undefined, now);
        const state = await this.prisma.tallyScanState.findUnique({ where: { companyId_mode: { companyId: conn.companyId, mode: conn.mode } } });
        // A sweep a person asked for and not finished goes first; the 02:30 sweep once a day, resumed until it finishes
        const scheduled = minutes >= this.sweepAfterMinutes && state?.scheduledDoneDay !== today;
        const tag = state?.sweepNow ? NOW_TAG : scheduled ? today : null;
        const finished = await this.run(conn, tag ? 'SWEEP' : 'SCAN', now, { tag: tag ?? undefined });
        // The nightly check follows the 02:30 sweep, once per company and day across pods (business logic section 12)
        if (finished && tag === today) await this.background('nightly check', () => this.nightly.startScheduled(conn, now));
        // Changes in Tally not read yet, names and voucher types daily, and the pull's work (P4 section 5)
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
      if (!(err instanceof LeaseLost)) await this.tell(conn, new Map([[ROUND, { code: jobErrorCode(err), ids: [] }]]), new Set([ROUND]), now).catch(() => undefined);
      return false;
    }
  }

  /**
   * What this round could not read or queue, kept by view with since when and for how many rounds; a view read whole is dropped, one
   * not visited stays. The house alert once a view, after VIEW_ROUNDS. Codes and document ids only. Returns the views alerted.
   */
  private async tell(conn: TallyConnection, fails: Map<string, { code: string; ids: string[] }>, visited: Set<string>, now: Date): Promise<Set<string>> {
    const where = { companyId_mode: { companyId: conn.companyId, mode: conn.mode } };
    // Nothing failed, and nothing had: the usual round
    if (!fails.size && !Object.keys(((await this.prisma.tallyScanState.findUnique({ where, select: { viewFails: true } }))?.viewFails ?? {}) as object).length) return new Set();
    return this.prisma.$transaction(async (db) => {
      const before = ((await db.tallyScanState.findUnique({ where, select: { viewFails: true } }))?.viewFails ?? {}) as unknown as Record<string, ViewFail>;
      const after: Record<string, ViewFail> = {};
      for (const [view, f] of Object.entries(before)) if (!visited.has(view)) after[view] = f;
      for (const [view, f] of fails) {
        const b = before[view];
        after[view] = { since: b?.since ?? now.toISOString(), rounds: (b?.rounds ?? 0) + 1, code: f.code, rows: f.ids.slice(0, ROWS_KEPT), alertedAt: b?.alertedAt ?? null };
        if (after[view].rounds < VIEW_ROUNDS || after[view].alertedAt) continue;
        after[view].alertedAt = now.toISOString();
        await this.alerts.unread(db, conn.companyId, conn.mode, view, after[view].rounds, f.code, now);
      }
      if (Object.keys(before).length || Object.keys(after).length) await db.tallyScanState.updateMany({ where: { companyId: conn.companyId, mode: conn.mode }, data: { viewFails: after as unknown as Prisma.InputJsonValue } });
      return new Set(Object.entries(after).filter(([, f]) => f.alertedAt).map(([view]) => view));
    });
  }

  /** The round itself; throws on a failure (run() logs it). False when the company's lease is held by another round. */
  async round(conn: TallyConnection, kind: 'SCAN' | 'SWEEP', now = new Date(), opts: { wait?: boolean; tag?: string } = {}): Promise<boolean> {
    const sweep = kind === 'SWEEP';
    const tag = opts.tag ?? NOW_TAG;
    const r: Round = { conn, token: randomUUID(), sweep, renewedAt: Date.now(), skipped: new Map(), bad: new Map(), streak: 0, visited: new Set([ROUND]) };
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
        if (resumes) start = { sweepKind: st!.sweepKind as TallyJobKind, sweepAfterAt: st!.sweepAfterAt, sweepAfterId: st!.sweepAfterId ?? NIL_UUID };
        else await this.renew(r, { sweepDay: tag, sweepFrom: from, sweepKind: ORDER[0], sweepAfterAt: null, sweepAfterId: null, sweepDoneAt: null, ...(tag === NOW_TAG ? { sweepNow: true } : {}) });
      }
      // Masters first (business logic section 1): every one, on every round; then each document view
      const first = start ? ORDER.indexOf(start.sweepKind) : 0;
      for (const k of ORDER.slice(Math.max(first, 0))) {
        const after = start && k === start.sweepKind ? start : null;
        r.visited.add(k);
        try {
          if ((MASTER_KINDS as TallyJobKind[]).includes(k)) await this.scanMasters(ctx, r, k as MasterKind, after?.sweepAfterId ?? NIL_UUID);
          else await this.scanSource(ctx, r, k, from, after?.sweepAfterAt ? { at: after.sweepAfterAt, id: after.sweepAfterId } : null);
        } catch (err) {
          if (err instanceof LeaseLost) throw err;
          // A view that cannot be read, or whose documents cannot be queued, is skipped for this round; the next one tries it again
          r.skipped.set(k, err instanceof OwnerUnreadable ? err.code : jobErrorCode(err));
          this.logger.warn(`Tally scan of ${conn.companyId} skipped ${sourceOf(k).view}: ${err instanceof OwnerUnreadable ? err.message : jobErrorCode(err)}`);
        }
      }
      await this.tail(ctx, r, now);
      const alerted = await this.tell(conn, new Map<string, { code: string; ids: string[] }>([...r.bad, ...[...r.skipped].map(([k, code]) => [k, { code, ids: r.bad.get(k)?.ids ?? [] }] as [string, { code: string; ids: string[] }])]), r.visited, now);
      if (!sweep) return true;
      // A view it missed is done on the next rounds, until it is read or people have been told
      const again = [...r.skipped.keys()].find((k) => !alerted.has(k));
      await this.renew(r, again ? { sweepKind: again, sweepAfterAt: null, sweepAfterId: null } : {
        sweepKind: null, sweepAfterAt: null, sweepAfterId: null, sweepDoneAt: new Date(),
        ...(tag === NOW_TAG ? { sweepNow: false } : { scheduledDoneDay: tag }),
      });
      return !again;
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
  private async progress(r: Round, cursor: SweepCursor | null, db?: Db) {
    if (r.sweep && cursor) await this.renew(r, cursor, db);
    else if (db || Date.now() - r.renewedAt > RENEW_AFTER_MS) await this.renew(r, {}, db);
  }

  // ---------------------------------------------------------------------------
  // Pages
  // ---------------------------------------------------------------------------

  /** One header view, page by page, oldest first, from `after` when a sweep resumes. */
  private async scanSource(ctx: QueueContext, r: Round, kind: TallyJobKind, from: Date, after: { at: Date; id: string } | null) {
    const { idCol } = sourceOf(kind);
    for (;;) {
      const { rows, plan } = await this.read(ctx, r, kind, () => this.owners.headerPage(kind, ctx.conn.companyId, from, after));
      if (!rows.length) break;
      const last = rows[rows.length - 1];
      after = { at: last.changed_at, id: last[idCol] };
      await this.applyRows(ctx, r, plan, { sweepKind: kind, sweepAfterAt: after.at, sweepAfterId: after.id });
      if (rows.length < SCAN_PAGE) break;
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
      const { rows, plan } = await this.read(ctx, r, kind, () => this.owners.mastersPage(kind, ctx.conn.companyId, afterId));
      if (!rows.length) break;
      afterId = rows[rows.length - 1][idCol];
      await this.applyRows(ctx, r, plan, { sweepKind: kind, sweepAfterAt: null, sweepAfterId: afterId });
      if (rows.length < PAGE) break;
    }
  }

  /**
   * A page from the owner and its plan, all read with no lock. An owner failure skips the view (OwnerUnreadable). One document whose
   * details cannot be read is set aside and said, and the rest of its page goes on.
   */
  private async read(ctx: QueueContext, r: Round, kind: TallyJobKind, page: () => Promise<any[]>): Promise<{ rows: any[]; plan: PagePlan | null }> {
    let rows: any[];
    try {
      rows = await page();
    } catch (err) {
      throw new OwnerUnreadable((err as Error).message, jobErrorCode(err));
    }
    ctx.parents = new Map();
    return { rows, plan: rows.length ? await this.planRows(ctx, r, kind, rows) : null };
  }

  private async planRows(ctx: QueueContext, r: Round, kind: TallyJobKind, rows: any[]): Promise<PagePlan | null> {
    try {
      const plan = await this.plan(ctx, kind, rows);
      r.streak = 0;
      return plan;
    } catch (err) {
      if (rows.length === 1) {
        this.setAside(r, kind, rows[0][sourceOf(kind).idCol], err);
        return null;
      }
      const half = Math.ceil(rows.length / 2);
      const a = await this.planRows(ctx, r, kind, rows.slice(0, half));
      const b = await this.planRows(ctx, r, kind, rows.slice(half));
      if (!a || !b) return a ?? b;
      return { kind, rows: [...a.rows, ...b.rows], sources: [...a.sources, ...b.sources], docs: new Map([...a.docs, ...b.docs]), baselines: new Map([...a.baselines, ...b.baselines]) };
    }
  }

  /** One document that could not be read or queued. Some in a row, and it is the view that cannot be read. */
  private setAside(r: Round, kind: TallyJobKind, id: string, err: unknown) {
    const bad = r.bad.get(kind) ?? { code: jobErrorCode(err), ids: [] };
    bad.ids.push(String(id));
    r.bad.set(kind, bad);
    if (++r.streak >= MAX_BAD) throw new OwnerUnreadable((err as Error).message, jobErrorCode(err));
  }

  /** A page under the lock; one document that cannot be queued is set aside, found by halves, and the rest is. */
  private async applyRows(ctx: QueueContext, r: Round, plan: PagePlan | null, cursor: SweepCursor | null): Promise<void> {
    try {
      await this.applyPage(ctx, r, plan, cursor);
      r.streak = 0;
    } catch (err) {
      if (!plan || err instanceof LeaseLost || isTransientJobError(err)) throw err;
      if (plan.rows.length === 1) {
        this.setAside(r, plan.kind, plan.sources[0].docId, err);
        return this.progress(r, cursor);
      }
      const half = Math.ceil(plan.rows.length / 2);
      await this.applyRows(ctx, r, { ...plan, rows: plan.rows.slice(0, half), sources: plan.sources.slice(0, half) }, null);
      await this.applyRows(ctx, r, { ...plan, rows: plan.rows.slice(half), sources: plan.sources.slice(half) }, cursor);
    }
  }

  /**
   * The demo's syncOutbox for a page, first pass, with no lock: decide each row against the latest jobs as they are now, and
   * read the details of only the rows that need a job (a few statements per page). Null when none does.
   */
  async plan(ctx: QueueContext, kind: TallyJobKind, rows: any[]): Promise<PagePlan | null> {
    const { companyId } = ctx.conn;
    const settling = kind === 'SALES' || kind === 'CREDIT_NOTE' ? new Set<string>() : undefined;
    const keys = await this.owners.ownerKeys(kind, companyId, rows, settling);
    const sources = rows.map((r) => this.owners.toSource(kind, r, keys?.get(r.doc_id)));
    const latest = await this.queue.readLatest(this.prisma, ctx.conn, sources.map((s) => refOf(ctx.conn.companyId, s.kind, s.docId)));
    if (settling) await this.renameKeys(ctx, sources, latest, settling);
    const isLedger = kind === 'LEDGER_CUSTOMER' || kind === 'LEDGER_SUPPLIER';
    const baselines = isLedger ? await this.baselines(this.prisma, ctx, sources) : new Map<string, string>();
    const todo = this.decideRows(ctx, kind, rows, sources, latest, baselines);
    if (!todo.length) return null;
    const docs = await this.owners.loadDocs(ctx.book, kind, todo.map((t) => t.row));
    await this.queue.readParents(ctx, todo.map((t) => ({ doc: docs.get(t.src.docId), action: t.action === 'TAKE_BACK' ? 'ALTER' : t.action })));
    return { kind, rows: todo.map((t) => t.row), sources: todo.map((t) => t.src), docs, baselines };
  }

  /**
   * 0.2.0 step 4-1 (TALLY-NUMBERS-AND-IDS): the bill's rename. A sale or credit note whose CREATE went without a number (Tally numbers
   * its type) went with its bill named by the document id (T0: an empty bill name is refused). Once Tally's number is read back
   * (tallyNumber), one follow-up alteration renames the bill to it and carries the IRN, Ack and e-Way Bill compliance made with that
   * number, and VOUCHERNUMBER unchanged: `|N:<number>` joins the key, so decide makes it an ALTER. While compliance still works on
   * the document (settling: its number, IRN or e-Way Bill pending), and for at most TALLY_RENAME_WAIT_MINUTES after the number, it
   * waits (renameWait), so one alteration carries everything; after that it goes without them, and their arrival alters it again.
   * Once queued, the suffix stays on every later key, so it is never made twice; a number later changed in Tally changes nothing here
   * (tallyNumber is never overwritten: reconcile raises it). A brought-in document, or one the ERP numbered, has nothing to rename.
   * 0.2.0 step 5-1: nor has one whose number from Tally lacks its own financial year as a suffix (queue.service.ts renameNumbers): its
   * bill keeps the document id, as a number is unique only within its year.
   */
  private async renameKeys(ctx: QueueContext, sources: JobSource[], latest: Map<string, LatestJob>, settling: Set<string>) {
    const numbered = await this.queue.renameNumbers(this.prisma, ctx.conn, sources.map((s) => refOf(ctx.conn.companyId, s.kind, s.docId)));
    for (const s of sources) {
      const ref = refOf(ctx.conn.companyId, s.kind, s.docId);
      const n = numbered.get(ref);
      if (!n) continue;
      const suffix = `|N:${n.number}`;
      const queued = latest.get(ref)?.key.endsWith(suffix) ?? false;
      if (!queued && settling.has(s.docId) && ctx.now.getTime() < (n.at ?? ctx.now).getTime() + this.renameWaitMs) {
        s.renameWait = true;
        continue;
      }
      s.key += suffix;
    }
  }

  /**
   * Second pass, under the company's lock, in one short transaction: the latest jobs of the planned rows are read again and
   * each row decided again, so a job a person or another round made meanwhile is never made twice; then the jobs are created
   * with the details read in the first pass. A row the first pass skipped is never created here (its details were not read):
   * the next round sees it. A sweep's position is saved in the same transaction.
   */
  private async applyPage(ctx: QueueContext, r: Round, plan: PagePlan | null, cursor: SweepCursor | null) {
    if (!plan) return this.progress(r, cursor);
    const { companyId } = ctx.conn;
    const res = await withCompanyLock(this.prisma, companyId, async (db) => {
      await this.queue.refreshContext(db, ctx);
      await this.queue.loadLatest(db, ctx, plan.sources.map((s) => refOf(ctx.conn.companyId, s.kind, s.docId)));
      const todo = this.decideRows(ctx, plan.kind, plan.rows, plan.sources, ctx.latest, plan.baselines);
      for (const t of todo) await this.queue.act(db, ctx, t.src, t.action, plan.docs.get(t.src.docId) ?? null);
      await this.progress(r, cursor, db);
    }, PAGE_LOCK);
    if (!res.ran) throw new Error('company lock not taken');
  }

  /** Decide each row (demo syncOutbox): CREATE, ALTER, CANCEL, a cancel taken back (0.2.0 piece 13a) or nothing, against `latest`. */
  private decideRows(ctx: QueueContext, kind: TallyJobKind, rows: any[], sources: JobSource[], latest: Map<string, LatestJob>, baselines: Map<string, string>) {
    const isLedger = kind === 'LEDGER_CUSTOMER' || kind === 'LEDGER_SUPPLIER';
    const todo: { src: JobSource; row: any; action: QueueDecision }[] = [];
    for (let i = 0; i < sources.length; i++) {
      const src = sources[i];
      const ref = refOf(ctx.conn.companyId, src.kind, src.docId);
      const prev = latest.get(ref);
      // A ledger that came with the book: in Tally already, wherever the sync start is moved
      const preBaseline = (isLedger || kind === 'STOCK_ITEM') && src.at <= ctx.conn.baselineAt;
      // A document brought in from Tally is linked whatever its date (demo syncOutbox: `s.at < start && !s.origin`). A document is
      // compared by when it last changed (0.2.0 piece 12): one created before the sync start and made ready after it is no longer skipped
      // for ever. A master by its own time
      if (!preBaseline && (isMasterKind(kind) ? src.at : src.changedAt ?? src.at) < ctx.conn.syncStart && src.tallyMasterId == null) continue;
      if (kind === 'STOCK_ITEM' && preBaseline) continue;
      // A customer whose change was taken back (or changed again) while its alteration waits: superseded at the end of the
      // round (demo syncOutbox, findTakenBack), never replaced by another alteration here; the next round queues afresh
      if (kind === 'LEDGER_CUSTOMER' && !rows[i].tally_group_pending && prev?.action === 'ALTER' && (prev.state === 'QUEUED' || prev.state === 'HELD')) continue;
      if (kind === 'LEDGER_CUSTOMER' && groupLearned(prev?.key ?? baselines.get(ref), src.key, rows[i].tally_group_pending)) continue;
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
    const refs = older.map((s) => refOf(ctx.conn.companyId, s.kind, s.docId));
    const rows = await db.tallyMasterBaseline.findMany({ where: { companyId: ctx.conn.companyId, ref: { in: refs } }, take: refs.length });
    const out = new Map(rows.map((r) => [r.ref, r.key]));
    const missing = older.filter((s) => !out.has(refOf(ctx.conn.companyId, s.kind, s.docId)));
    if (missing.length) {
      await db.tallyMasterBaseline.createMany({ data: missing.map((s) => ({ companyId: ctx.conn.companyId, ref: refOf(ctx.conn.companyId, s.kind, s.docId), key: s.key, recordedAt: ctx.now })), skipDuplicates: true });
      const stored = await db.tallyMasterBaseline.findMany({ where: { companyId: ctx.conn.companyId, ref: { in: missing.map((s) => refOf(ctx.conn.companyId, s.kind, s.docId)) } }, take: missing.length });
      for (const s of stored) out.set(s.ref, s.key);
    }
    return out;
  }

  // ---------------------------------------------------------------------------
  // Documents an owner's event named (D-N5): the round's own steps, for these documents only
  // ---------------------------------------------------------------------------

  /**
   * Documents an owner's event says are ready (events.consumer.ts), queued now instead of at the next round, by the round's own steps
   * and nothing else: read from their view by id with no lock (headersByIds, plan), then decided again against the latest jobs and made
   * under the company's lock (decideRows, createFor), so a job a round or another pod made meanwhile is never made twice. The masters
   * they need that have no job yet go first, as in a round, so a sale for a new customer does not reach Tally before its ledger. The
   * holds of what was made are worked out in the same transaction (refreshAfter: what it waits for, its series), so nothing goes out of
   * order before the round's tail. At most EVENT_IDS documents a call; the round is the safety net for anything an event missed. An event
   * names a sale by its order: an order with several invoices (one per godown) has all of them looked at, a cancel's too.
   * Returns the jobs made or withdrawn.
   */
  async queueNow(companyId: string, kind: TallyJobKind, docIds: string[], now = new Date()): Promise<number> {
    const ids = [...new Set(docIds.filter((d) => typeof d === 'string' && d.length > 0 && d.length <= 100))].slice(0, EVENT_IDS);
    if (!ids.length || (MASTER_KINDS as TallyJobKind[]).includes(kind)) return 0;
    const conn = await this.prisma.tallyConnection.findFirst({ where: { companyId, status: 'ACTIVE' } });
    if (!conn) return 0;
    const ctx = await this.queue.context(this.prisma, conn, now, { stamp: true });
    const named = await this.owners.headersByIds(kind, companyId, ids);
    const rows = kind === 'SALES' ? await this.owners.allInvoices(companyId, named) : named;
    if (!rows.length) return 0;
    ctx.parents = new Map();
    const plan = await this.plan(ctx, kind, rows);
    if (!plan) return 0;
    const masters = await this.mastersFirst(ctx, plan);
    const res = await withCompanyLock(this.prisma, companyId, async (db) => {
      await this.queue.refreshContext(db, ctx);
      const touched: Pick<TallyJob, 'id' | 'seriesKey' | 'seriesFy' | 'state' | 'action'>[] = [];
      for (const p of [...masters, plan]) {
        await this.queue.loadLatest(db, ctx, p.sources.map((s) => refOf(ctx.conn.companyId, s.kind, s.docId)));
        for (const t of this.decideRows(ctx, p.kind, p.rows, p.sources, ctx.latest, p.baselines)) {
          const job = await this.queue.act(db, ctx, t.src, t.action, p.docs.get(t.src.docId) ?? null);
          if (job) touched.push(job);
          // A cancel that withdrew its CREATE (D-N10) made no job: what waited for that CREATE, and its series, are looked at again
          const latest = ctx.latest.get(refOf(ctx.conn.companyId, t.src.kind, t.src.docId));
          if (!job && t.action === 'CANCEL' && latest?.state === 'WITHDRAWN') touched.push({ id: latest.id, seriesKey: null, seriesFy: null, state: 'WITHDRAWN', action: 'CREATE' });
        }
      }
      if (!touched.length) return 0;
      const fresh = (await db.tallyConnection.findUnique({ where: { id: conn.id } })) ?? conn;
      for (const j of touched) {
        const full = j.state === 'WITHDRAWN' ? await db.tallyJob.findUnique({ where: { id: j.id }, select: { id: true, seriesKey: true, seriesFy: true, state: true, action: true } }) : j;
        if (full) await this.queue.refreshAfter(db, fresh, ctx.book.mapping, full, now);
      }
      return touched.length;
    }, PAGE_LOCK);
    if (!res.ran) throw new Error('company lock not taken');
    return res.value;
  }

  /** The plans of the masters these documents need that have no job yet, read with no lock, in a round's order (customers, suppliers, items). */
  private async mastersFirst(ctx: QueueContext, plan: PagePlan): Promise<PagePlan[]> {
    const refs = new Set<string>();
    for (const src of plan.sources) {
      const doc = plan.docs.get(src.docId);
      if (!doc) continue;
      try {
        for (const m of buildFor(ctx.book, doc, 'CREATE')?.masters ?? []) refs.add(m);
      } catch {
        // What cannot be built says so when its job is made
      }
    }
    const latest = await this.queue.readLatest(this.prisma, ctx.conn, [...refs]);
    const plans: PagePlan[] = [];
    for (const kind of MASTER_KINDS) {
      const ids = [...refs].filter((r) => !latest.has(r)).map((r) => parseRef(r, ctx.conn.companyId)).filter((r): r is NonNullable<typeof r> => !!r && r.kind === kind).map((r) => r.docId).slice(0, EVENT_IDS);
      if (!ids.length) continue;
      const rows = await this.owners.headersByIds(kind, ctx.conn.companyId, ids);
      const p = rows.length ? await this.plan(ctx, kind, rows) : null;
      if (p) plans.push(p);
    }
    return plans;
  }

  // ---------------------------------------------------------------------------
  // The end of the round: reads first, then one short locked transaction
  // ---------------------------------------------------------------------------

  private async tail(ctx: QueueContext, r: Round, now: Date) {
    const takenBack = await this.findTakenBack(ctx);
    // Jobs held unbuilt, a few pages of them, each in its own short step; the next round goes on where this one ended
    for (let i = 0; i < UNBUILT_PAGES; i++) {
      const waiting = await this.queue.nextWaiting(this.prisma, ctx);
      if (waiting.ids.length) {
        await withCompanyLock(this.prisma, ctx.conn.companyId, async (db) => {
          await this.queue.refreshContext(db, ctx);
          await this.queue.applyWaiting(db, ctx, waiting);
        }, PAGE_LOCK);
      }
      if (waiting.next == null) break;
    }
    const series = await this.queue.prepareSeries(this.prisma, ctx);
    const res = await withCompanyLock(this.prisma, ctx.conn.companyId, async (db) => {
      await this.queue.refreshContext(db, ctx);
      await this.supersedeTakenBack(db, ctx, takenBack);
      await this.queue.expireLeases(db, now);
      await this.queue.applySeries(db, ctx, series);
      const fresh = await db.tallyConnection.findUnique({ where: { id: ctx.conn.id } });
      await this.queue.refreshHolds(db, fresh ?? r.conn, ctx.book.mapping, now);
      await this.renew(r, {}, db);
    }, TAIL_LOCK);
    if (!res.ran) throw new Error('company lock not taken');
  }

  /**
   * Waiting customer alterations whose change was taken back, read with no lock (a page of PAGE): no group move pending, and
   * the ledger's key moved on from the job's. A terms change (S2: the key holds the credit days and cycle) keeps the key it
   * was queued with, so it stays; one changed again or back is dropped, and the next round compares with what Tally holds.
   */
  private async findTakenBack(ctx: QueueContext): Promise<{ id: string; docId: string }[]> {
    const waiting = await this.prisma.tallyJob.findMany({
      where: { companyId: ctx.conn.companyId, mode: ctx.conn.mode, kind: 'LEDGER_CUSTOMER', action: 'ALTER', state: { in: ['QUEUED', 'HELD'] } },
      select: { id: true, docId: true, key: true },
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
      return c && !c.tally_group_pending && (c.key ?? '') !== w.key;
    });
  }

  /** A customer's change taken back (or changed again) before it was sent: the waiting alteration is replaced (demo syncOutbox). */
  private async supersedeTakenBack(db: Db, ctx: QueueContext, takenBack: { id: string; docId: string }[]) {
    if (!takenBack.length) return;
    const still = await db.tallyJob.findMany({ where: { id: { in: takenBack.map((t) => t.id) }, state: { in: ['QUEUED', 'HELD'] } }, take: takenBack.length, select: { id: true, docId: true } });
    if (!still.length) return;
    await db.tallyJob.updateMany({ where: { id: { in: still.map((t) => t.id) }, state: { in: ['QUEUED', 'HELD'] } }, data: { state: 'SUPERSEDED', heldReason: null } });
    await db.tallyAttempt.createMany({ data: still.map((t) => ({ jobId: t.id, outcome: 'NOT_SENT', text: 'The change was taken back, or changed again, before it was sent.', at: ctx.now })) });
    for (const t of still) ctx.latest.delete(refOf(ctx.conn.companyId, 'LEDGER_CUSTOMER', t.docId));
  }
}
