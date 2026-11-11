import { ConflictException, Injectable, Logger, NotFoundException } from '@nestjs/common';
import { Prisma, TallyConnection, TallyJob, TallyNightlyRun, TallyReadRequest } from '@prisma/client';
import { ERROR_CODES } from '../../../common/constants/business.constants';
import { RequestUser } from '../../../common/decorators/current-user.decorator';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { TALLY_AUDIT, TallyAuditService } from '../audit/tally-audit.service';
import { ConnectionsService } from '../connections/connections.service';
import { round2, round3 } from '../domain/calc';
import { Names } from '../domain/mapping';
import {
  buckets, CauseBook, causeFor, Effects, exportDates, isClean, SPLIT_NOTE, NightlyItemRow, NightlyPartyRow, NightlyVoucherRow, readVouchers, sameVoucher,
} from '../domain/reconcile';
import { istDate, OPEN_DIFFERENCE_STATES, PENDING_STATES } from '../domain/rules';
import type { ExportedVoucher } from '../domain/tally-reply';
import type { CustomerRow, GodownRow, ItemRow, SupplierRow } from '../domain/types';
import { ParsedVoucher, voucherTotal } from '../domain/xml';
import { MappingService } from '../mapping/mapping.service';
import { withCompanyLock, withNamedLock } from '../queue/company-lock';
import { toDbDate } from '../queue/queue.service';
import { ReconcileService } from '../reads/reconcile.service';
import { CustomerBalanceRow, ItemQuantityRow, OwnerReaderService, SupplierBalanceRow } from '../sources/owner-reader.service';
import { parsedOf } from './presenters';

type Db = Prisma.TransactionClient;
type Actor = RequestUser | { id: string; roleCode?: string | null };

/** Vouchers compared by day for the last 31 days; balances and quantities from the sync start (README decision 14, approved). */
const WINDOW_DAYS = 31;
/** A run waits for the agent's exports this long, then fails with the reason. */
const MAX_WAIT_MS = 2 * 60 * 60 * 1000;
const DAY_MS = 24 * 60 * 60 * 1000;
/** Only the latest runs per company are kept (business logic section 12). */
const KEEP_RUNS = 30;
/** The run's own lists are capped so one row stays a reasonable size. */
const MAX_ROWS = 2000;
const CHUNK = 300;
/** Jobs and voucher links are read this many rows a statement, by keyset. */
const PAGE_ROWS = 1000;
const PRUNE_BATCH = 100;
const RESOLVED_NOTE = 'Resolved with a note: ';
const SYSTEM = 'system';

const chunks = <T>(xs: T[], n = CHUNK): T[][] => {
  const out: T[][] = [];
  for (let i = 0; i < xs.length; i += n) out.push(xs.slice(i, i + n));
  return out;
};
const day = (d: Date) => d.toISOString().slice(0, 10);

/** What the owners hold, read before the company's lock is taken. A part that could not be read is named in `skipped`. */
interface OwnerSide {
  customers: CustomerRow[];
  customerBalances: Map<string, CustomerBalanceRow>;
  suppliers: SupplierRow[];
  supplierBalances: Map<string, SupplierBalanceRow>;
  items: Map<string, ItemRow>;
  quantities: ItemQuantityRow[];
  godowns: Map<string, GodownRow>;
  settings: Awaited<ReturnType<OwnerReaderService['loadBase']>>['settings'] | null;
  skipped: string[];
}

type LightJob = Pick<TallyJob, 'id' | 'ref' | 'seq' | 'state' | 'action' | 'docDate' | 'docNo' | 'tallyMasterId' | 'origin'>;
const LIGHT = { id: true, ref: true, seq: true, state: true, action: true, docDate: true, docNo: true, tallyMasterId: true, origin: true } as const;

/**
 * The nightly check (business logic section 12, demo reconcile.ts runNightly). A run asks the agent for every export it needs
 * and waits for them; when the last one is in, the app is compared with Tally: vouchers missing from Tally, jobs still
 * matching (VERIFIED), entries only in Tally, count and total per voucher type and date, and each party's balance and each
 * item's quantity as the ERP documents moved them since the sync start against what Tally accepted (demo runNightly: stock in
 * transit, stock assigned before its invoice and opening balances are never differences), each row with its likely cause, and the documents a person closed with a note. Runs at 02:30 India time after the
 * sweep (once across pods, under an advisory lock) and on POST /tally/nightly. Only the latest 30 runs are kept.
 */
@Injectable()
export class NightlyService {
  private readonly logger = new Logger(NightlyService.name);
  private readonly finishing = new Map<string, Promise<void>>();

  constructor(
    private readonly prisma: PrismaService,
    private readonly connections: ConnectionsService,
    private readonly audit: TallyAuditService,
    private readonly reconcile: ReconcileService,
    private readonly owners: OwnerReaderService,
    private readonly mapping: MappingService,
  ) {}

  /** POST /tally/nightly: a run now. */
  async start(companyId: string, user: Actor, now = new Date()) {
    const conn = await this.connections.active(companyId);
    if (!conn) throw new NotFoundException({ error: ERROR_CODES.CONNECTION_NOT_FOUND, message: 'No connection is paired for this company.' });
    const out = await this.prisma.$transaction((db) => this.create(db, conn, user, now));
    if (!out) throw new ConflictException({ error: ERROR_CODES.NIGHTLY_RUNNING, message: 'A nightly check is already waiting for Tally.' });
    return out;
  }

  /**
   * The scheduled run, after the 02:30 sweep: once per company and Indian day, whichever pod gets there first. Null when it
   * already ran today or another pod is starting it.
   */
  async startScheduled(conn: TallyConnection, now = new Date()) {
    const res = await withNamedLock(this.prisma, `tally-nightly:${conn.companyId}`, async (db) => {
      const dayStart = new Date(`${istDate(now)}T00:00:00+05:30`);
      if (await db.tallyNightlyRun.count({ where: { companyId: conn.companyId, by: SYSTEM, at: { gte: dayStart } } })) return null;
      return this.create(db, conn, { id: SYSTEM }, now);
    }, { wait: false });
    return res.ran ? res.value : null;
  }

  /** A run and its read requests. No agent: saved FAILED at once. Null when a run is already waiting. */
  private async create(db: Db, conn: TallyConnection, user: Actor, now: Date) {
    const companyId = conn.companyId;
    if (await db.tallyNightlyRun.findFirst({ where: { companyId, mode: conn.mode, state: 'WAITING_FOR_TALLY' } })) return null;
    const today = istDate(now);
    const windowFrom = istDate(new Date(toDbDate(today).getTime() - (WINDOW_DAYS - 1) * DAY_MS));
    const empty = { compared: {}, vouchers: [], parties: [], items: [] } as const;
    if (!this.connections.agentAlive(conn, now)) {
      const r = await db.tallyNightlyRun.create({ data: { companyId, mode: conn.mode, state: 'FAILED', by: user.id, at: now, windowFrom: toDbDate(windowFrom), ...empty, failedReason: 'No agent connected.', finishedAt: now } });
      await this.audit.log(db, companyId, user, TALLY_AUDIT.NIGHTLY, 'Nightly check could not start: no agent connected.', { runId: r.id });
      await this.prune(db, companyId);
      return { runId: r.id, state: r.state, requests: 0 };
    }
    const r = await db.tallyNightlyRun.create({ data: { companyId, mode: conn.mode, state: 'WAITING_FOR_TALLY', by: user.id, at: now, windowFrom: toDbDate(windowFrom), ...empty } });
    // The window's vouchers in one range: an export too large for an upload is asked for again in halves, down to one day.
    // No closing balance or stock export: balances and quantities compare documents with what Tally accepted (demo runNightly)
    const requests: Prisma.TallyReadRequestCreateManyInput[] = [
      { companyId, kind: 'EXPORT_DAY', params: { from: windowFrom, to: today }, reason: 'NIGHTLY', runId: r.id },
    ];
    await db.tallyReadRequest.createMany({ data: requests });
    return { runId: r.id, state: r.state, requests: requests.length };
  }

  /** A run that has waited too long fails with the reason (called by the scan each round). */
  async expire(now = new Date()) {
    const stale = await this.prisma.tallyNightlyRun.findMany({ where: { state: 'WAITING_FOR_TALLY', at: { lt: new Date(now.getTime() - MAX_WAIT_MS) } }, take: 20 });
    for (const r of stale) {
      await this.prisma.$transaction(async (db) => {
        await db.tallyNightlyRun.update({ where: { id: r.id }, data: { state: 'FAILED', failedReason: 'Tally did not send every export within 2 hours.', finishedAt: now } });
        await db.tallyReadRequest.updateMany({ where: { runId: r.id, state: { in: ['PENDING', 'LEASED'] } }, data: { state: 'FAILED', error: 'The nightly check gave up waiting.' } });
        const ids = (await db.tallyReadRequest.findMany({ where: { runId: r.id }, select: { id: true } })).map((x) => x.id);
        await db.tallyUpload.updateMany({ where: { requestId: { in: ids } }, data: { body: null, parsedAt: now, error: 'The nightly check gave up waiting.' } });
        await this.audit.log(db, r.companyId, { id: r.by }, TALLY_AUDIT.NIGHTLY, 'Nightly check failed: Tally did not send every export within 2 hours.', { runId: r.id });
        await this.prune(db, r.companyId);
      });
    }
  }

  /** An export the run needs cannot be made even at its smallest: the run fails now, with the reason. */
  async failForExport(runId: string, reason: string, now = new Date()) {
    await this.prisma.$transaction(async (db) => {
      const run = await db.tallyNightlyRun.findUnique({ where: { id: runId } });
      if (!run || run.state !== 'WAITING_FOR_TALLY') return;
      await db.tallyReadRequest.updateMany({ where: { runId, state: { in: ['PENDING', 'LEASED'] } }, data: { state: 'FAILED', error: 'The nightly check failed: another export was too large.' } });
      await this.fail(db, run, reason, await db.tallyReadRequest.findMany({ where: { runId } }), now);
      await this.prune(db, run.companyId);
    });
  }

  /** The scan's recovery: any waiting run whose exports are all in. */
  async finishWaiting(now = new Date()) {
    const waiting = await this.prisma.tallyNightlyRun.findMany({ where: { state: 'WAITING_FOR_TALLY' }, select: { id: true }, take: 10 });
    for (const r of waiting) {
      try {
        await this.finishIfReady(r.id, now);
      } catch (err) {
        this.logger.warn(`Nightly run ${r.id} not compared yet: ${(err as Error).message}`);
      }
    }
  }

  /** Compares a run once every export it asked for is in. A second call while one compares waits for the same work. */
  finishIfReady(runId: string, now = new Date()): Promise<void> {
    const running = this.finishing.get(runId);
    if (running) return running;
    const p = this.finish(runId, now).finally(() => this.finishing.delete(runId));
    this.finishing.set(runId, p);
    return p;
  }

  private async finish(runId: string, now: Date) {
    const run = await this.prisma.tallyNightlyRun.findUnique({ where: { id: runId } });
    if (!run || run.state !== 'WAITING_FOR_TALLY') return;
    // A request split in two is replaced by its halves
    const requests = (await this.prisma.tallyReadRequest.findMany({ where: { runId } })).filter((r) => !(r.state === 'FAILED' && r.error === SPLIT_NOTE));
    if (!requests.length || requests.some((r) => r.state !== 'DONE')) return;
    const conn = await this.connections.active(run.companyId);
    if (!conn || conn.mode !== run.mode) {
      await this.fail(this.prisma, run, 'The connection changed while the check waited for Tally.', requests, now);
      return;
    }
    // The owners' side first, outside the lock: reading the views takes time and changes nothing here
    const owner = await this.readOwners(conn.companyId);
    const res = await withCompanyLock(this.prisma, conn.companyId, (db) => this.compare(db, run, conn, requests, owner, now), { wait: true, timeoutMs: 600_000 });
    if (!res.ran) throw new Error('company lock not taken');
  }

  private async readOwners(companyId: string): Promise<OwnerSide> {
    const skipped: string[] = [];
    const part = async <T>(name: string, fn: () => Promise<T>, fallback: T): Promise<T> => {
      try {
        return await fn();
      } catch (err) {
        this.logger.warn(`Nightly check of ${companyId}: ${name} could not be read: ${(err as Error).message}`);
        skipped.push(name);
        return fallback;
      }
    };
    const customers = await part('customers', () => this.owners.allMasters('LEDGER_CUSTOMER', companyId) as Promise<CustomerRow[]>, []);
    const customerBalances = await part('customer balances', () => this.owners.customerBalances(companyId), []);
    const suppliers = await part('suppliers', () => this.owners.allMasters('LEDGER_SUPPLIER', companyId) as Promise<SupplierRow[]>, []);
    const supplierBalances = await part('supplier balances', () => this.owners.supplierBalances(companyId), []);
    const items = await part('items', () => this.owners.allItems(companyId), []);
    const quantities = await part('item quantities', () => this.owners.itemQuantities(companyId), []);
    const base = await part('godowns and settings', () => this.owners.loadBase(companyId), null);
    return {
      customers, suppliers, quantities,
      customerBalances: new Map(customerBalances.map((b) => [b.customer_id, b])),
      supplierBalances: new Map(supplierBalances.map((b) => [b.supplier_id, b])),
      items: new Map(items.map((i) => [i.item_id, i])),
      godowns: base?.godowns ?? new Map(),
      settings: base?.settings ?? null,
      skipped,
    };
  }

  private async fail(db: Db | PrismaService, run: TallyNightlyRun, reason: string, requests: TallyReadRequest[], now: Date) {
    await db.tallyNightlyRun.update({ where: { id: run.id }, data: { state: 'FAILED', failedReason: reason, finishedAt: now } });
    await db.tallyUpload.updateMany({ where: { requestId: { in: requests.map((r) => r.id) } }, data: { body: null, parsedAt: now, error: reason.slice(0, 200) } });
    await this.audit.log(db as Db, run.companyId, { id: run.by }, TALLY_AUDIT.NIGHTLY, `Nightly check failed: ${reason}`, { runId: run.id });
  }

  /** Every body of a request, one part at a time. */
  private async *bodies(db: Db, requestId: string): AsyncGenerator<string> {
    const parts = await db.tallyUpload.findMany({ where: { requestId }, orderBy: { part: 'asc' }, select: { id: true } });
    for (const p of parts) yield (await db.tallyUpload.findUnique({ where: { id: p.id }, select: { body: true } }))?.body ?? '';
  }

  private async compare(db: Db, staleRun: TallyNightlyRun, conn: TallyConnection, requests: TallyReadRequest[], owner: OwnerSide, now: Date) {
    const run = await db.tallyNightlyRun.findUnique({ where: { id: staleRun.id } });
    if (!run || run.state !== 'WAITING_FOR_TALLY') return;
    const { companyId, mode } = conn;
    const syncDay = istDate(conn.syncStart);

    // 1. What Tally sent: the window's vouchers
    const dayReqs = requests.filter((r) => r.kind === 'EXPORT_DAY');
    const days = new Set(dayReqs.flatMap((r) => exportDates(r.params)));
    const byMaster = new Map<string, ExportedVoucher>();
    const loose: ExportedVoucher[] = [];
    let unreadable = 0;
    const wrongCompany = (c: string | null) => !!c && c !== conn.tallyCompanyName;
    for (const r of dayReqs) {
      for await (const body of this.bodies(db, r.id)) {
        const part = readVouchers(body);
        if (wrongCompany(part.company)) return this.fail(db, run, `An export came from ${part.company}, not ${conn.tallyCompanyName}.`, requests, now);
        unreadable += part.skipped;
        for (const v of part.vouchers) {
          if (v.masterId != null) byMaster.set(String(v.masterId), v);
          else loose.push(v);
        }
      }
    }
    const tallyVouchers = [...byMaster.values(), ...loose];
    // No regular read yet: the highest alteration id in the window's exports starts it (business logic 10)
    const highest = tallyVouchers.reduce((m, v) => Math.max(m, v.alterId ?? 0), 0);
    if (highest > 0) await db.tallyConnection.updateMany({ where: { id: conn.id, readWatermark: BigInt(0) }, data: { readWatermark: BigInt(highest) } });
    const before = await db.tallyDifference.count({ where: { companyId, mode } });

    // 2. Every voucher of the window: ours checked again, entries only in Tally the regular read missed (demo runNightly)
    const ix = await this.reconcile.index(db, conn, tallyVouchers);
    for (const v of tallyVouchers) await this.reconcile.consider(db, conn, ix, v, 'NIGHTLY', now);

    // 3. The latest job per document: without RESOLVED (what went to Tally), and with it (what the app holds). Light columns
    // only, PAGE_ROWS a statement by seq, so no statement grows with the history
    const latestSent = new Map<string, LightJob>();
    const latestApp = new Map<string, LightJob>();
    let afterSeq: bigint | null = null;
    for (;;) {
      const page: LightJob[] = await db.tallyJob.findMany({
        where: { companyId, mode, lane: 'VOUCHER', state: { not: 'SUPERSEDED' }, ...(afterSeq != null ? { seq: { gt: afterSeq } } : {}) },
        select: LIGHT,
        orderBy: { seq: 'asc' },
        take: PAGE_ROWS,
      });
      for (const j of page) {
        latestApp.set(j.ref, j);
        if (j.state !== 'RESOLVED') latestSent.set(j.ref, j);
      }
      if (page.length < PAGE_ROWS) break;
      afterSeq = page[page.length - 1].seq;
    }
    const resolvedIds = [...latestApp.values()].filter((j) => j.state === 'RESOLVED').map((j) => j.id);
    const notes = new Map<string, string>();
    for (const part of chunks(resolvedIds)) {
      for (const a of await db.tallyAttempt.findMany({ where: { jobId: { in: part }, outcome: 'PERSON' }, orderBy: { at: 'asc' }, select: { jobId: true, text: true } })) {
        if (a.text.startsWith(RESOLVED_NOTE)) notes.set(a.jobId, a.text.slice(RESOLVED_NOTE.length));
      }
    }

    // 4. Missing from Tally, and still matching (VERIFIED)
    const present = new Set(byMaster.keys());
    const sent = [...latestSent.values()].filter((j) => j.action !== 'CANCEL' && j.tallyMasterId != null && ['SYNCED', 'VERIFIED', 'DRIFT'].includes(j.state));
    let verified = 0;
    // Most jobs are judged on their light columns; the whole row (payload included) is read only for the few that need it:
    // missing from Tally, or outside the window
    const needsRow = (j: LightJob) => {
      const d = day(j.docDate);
      const inWindow = days.has(d) && d >= syncDay;
      if (inWindow && !present.has(String(j.tallyMasterId))) return j.state !== 'DRIFT' && !unreadable;
      return j.state === 'SYNCED' && !inWindow;
    };
    for (const part of chunks(sent)) {
      const wanted = part.filter(needsRow).map((j) => j.id);
      const full = new Map(wanted.length ? (await db.tallyJob.findMany({ where: { id: { in: wanted } } })).map((j) => [j.id, j]) : []);
      for (const lj of part) {
        const mid = String(lj.tallyMasterId);
        const d = day(lj.docDate);
        const inWindow = days.has(d) && d >= syncDay;
        if (inWindow && !present.has(mid)) {
          // An entry that could not be read might be this one: nothing is called missing on a partial read
          if (lj.state === 'DRIFT' || unreadable) continue;
          const j = full.get(lj.id);
          if (!j) continue;
          const link = await this.missingLink(db, conn, j, now);
          if (!link) continue;
          await db.tallyJob.update({ where: { id: j.id }, data: { state: 'DRIFT' } });
          await this.reconcile.raise(db, conn, link, 'DELETED', j, 'NIGHTLY', link.parsed as unknown as ParsedVoucher, now);
          continue;
        }
        if (lj.state !== 'SYNCED') continue;
        if (!inWindow) {
          // Outside the window: judged by what Tally last showed, when it still shows it
          const j = full.get(lj.id);
          if (!j) continue;
          const link = await db.tallyVoucherLink.findUnique({ where: { companyId_mode_masterId: { companyId, mode, masterId: j.tallyMasterId! } } });
          const expected = parsedOf(j);
          if (!link || link.deleted || !expected || !sameVoucher(expected, link.parsed as unknown as ParsedVoucher)) continue;
        }
        await db.tallyJob.update({ where: { id: lj.id }, data: { state: 'VERIFIED', verifiedAt: now } });
        verified++;
      }
    }

    // Any other voucher this service knew in the window and Tally no longer holds (a removed direct entry) is marked gone
    const windowDates = [...days].filter((d) => d >= syncDay).map((d) => toDbDate(d));
    if (windowDates.length && !unreadable) {
      await db.tallyVoucherLink.updateMany({
        where: { companyId, mode, deleted: false, date: { in: windowDates }, masterId: { notIn: [...present].map((m) => BigInt(m)) } },
        data: { deleted: true, lastReadAt: now },
      });
    }

    // 5. The app's vouchers (a document a person closed with a note still counts: the app holds it) and their effects
    const names = await this.names(db, conn, owner);
    const ledgerName = (n: string) => names.ledger(n) ?? n;
    const itemName = (n: string) => names.item(n) ?? n;
    const ea = new Effects(ledgerName, itemName);
    const appInWindow: ParsedVoucher[] = [];
    const appJobs = [...latestApp.values()].filter((j) => j.action !== 'CANCEL' && day(j.docDate) >= syncDay && (j.state !== 'RESOLVED' || notes.has(j.id)));
    // Only what the effects need, CHUNK jobs a statement: the payload is the app's voucher here, so it is read, nothing else
    for (const part of chunks(appJobs)) {
      for (const j of await db.tallyJob.findMany({ where: { id: { in: part.map((x) => x.id) } }, select: { origin: true, compareTo: true, payloadXml: true, docDate: true } })) {
        const p = j.origin === 'BROUGHT_IN' ? parsedOf(j) : parsedOf({ compareTo: null, payloadXml: j.payloadXml });
        if (!p) continue;
        ea.add(p);
        if (days.has(day(j.docDate))) appInWindow.push(p);
      }
    }
    // What Tally accepted since the sync start: every voucher it holds that this service has seen. Keyset by Tally's master
    // id on the unique [companyId, mode, masterId] index, the date and flags filtered on the way
    const eb = new Effects(ledgerName, itemName);
    let afterMaster: bigint | null = null;
    for (;;) {
      const links: { masterId: bigint; parsed: Prisma.JsonValue }[] = await db.tallyVoucherLink.findMany({
        where: { companyId, mode, deleted: false, cancelled: false, date: { gte: toDbDate(syncDay) }, ...(afterMaster != null ? { masterId: { gt: afterMaster } } : {}) },
        orderBy: { masterId: 'asc' },
        take: PAGE_ROWS,
        select: { masterId: true, parsed: true },
      });
      for (const l of links) eb.add(l.parsed as unknown as ParsedVoucher);
      if (links.length < PAGE_ROWS) break;
      afterMaster = links[links.length - 1].masterId;
    }

    // 6. The likely causes
    const causes = await this.causeBook(db, conn, latestApp, notes, ledgerName, itemName);

    // 7. Count and total per voucher type and date, inside the window and from the sync start
    const inWindow = (date: string) => days.has(date) && date >= syncDay;
    const a = buckets(appInWindow.filter((p) => inWindow(p.date)), voucherTotal);
    const b = buckets(tallyVouchers.filter((v) => !v.cancelled && inWindow(v.parsed.date)).map((v) => v.parsed), voucherTotal);
    const vouchers: NightlyVoucherRow[] = [];
    for (const k of new Set([...a.keys(), ...b.keys()])) {
      const x = a.get(k);
      const y = b.get(k);
      if (x?.count === y?.count && round2(x?.total ?? 0) === round2(y?.total ?? 0)) continue;
      const type = (x ?? y)!.type;
      const date = (x ?? y)!.date;
      vouchers.push({ voucherType: type, date, appCount: x?.count ?? 0, appTotal: x?.total ?? 0, tallyCount: y?.count ?? 0, tallyTotal: y?.total ?? 0, cause: causeFor(causes, { type, date }) });
    }
    vouchers.sort((p, q) => p.date.localeCompare(q.date) || p.voucherType.localeCompare(q.voucherType));

    // 8. Balances: what Tally holds is the app now, less what the documents moved since the sync start, plus what Tally
    // accepted since then (demo runNightly). Only what differs between the two sides of the same documents shows: an opening
    // balance, stock in transit or stock assigned before its invoice moves neither side, so it is never a difference.
    const parties: NightlyPartyRow[] = [];
    for (const c of owner.customers) {
      if (c.sister_company) continue; // one ledger for both sales and purchases in Tally: not comparable to either side
      const ledger = names.customer(c);
      if (!ledger) continue;
      const app = round2(owner.customerBalances.get(c.customer_id)?.current_outstanding ?? 0);
      const tally = round2(app + eb.ledger(ledger) - ea.ledger(ledger));
      if (round2(tally - app)) parties.push({ kind: 'CUSTOMER', name: c.name, ledger, app, tally, cause: causeFor(causes, { ledger }) });
    }
    for (const s of owner.suppliers) {
      if (s.sister_company) continue;
      const ledger = names.supplier(s);
      if (!ledger) continue;
      const app = round2(owner.supplierBalances.get(s.supplier_id)?.pending ?? 0);
      const tally = round2(app + ea.ledger(ledger) - eb.ledger(ledger));
      if (round2(tally - app)) parties.push({ kind: 'SUPPLIER', name: s.name, ledger, app, tally, cause: causeFor(causes, { ledger }) });
    }

    // 9. Quantities per Tally stock item, the same way: World Market stock as its WM- item
    const appQty = new Map<string, { name: string; unit: string; qty: number }>();
    for (const q of owner.quantities) {
      const it = owner.items.get(q.item_id);
      if (!it) continue;
      const name = names.itemAt(it, owner.godowns.get(q.godown_id));
      if (!name) continue;
      const row = appQty.get(name) ?? { name: it.name, unit: it.primary_uom, qty: 0 };
      appQty.set(name, { ...row, qty: round3(row.qty + Number(q.qty_physical ?? 0)) });
    }
    const items: NightlyItemRow[] = [];
    for (const name of new Set([...appQty.keys(), ...ea.stock.keys(), ...eb.stock.keys()])) {
      const row = appQty.get(name) ?? { name, unit: '', qty: 0 };
      const tally = round3(row.qty + eb.item(name) - ea.item(name));
      if (!round3(tally - row.qty)) continue;
      items.push({ name: row.name, stockItem: name, app: row.qty, tally, unit: row.unit, cause: causeFor(causes, { item: name }) });
    }
    items.sort((x, y) => x.stockItem.localeCompare(y.stockItem));

    // 10. Documents a person closed with a note, clean, saved, older runs removed, audited
    const unsent = [...latestApp.values()].filter((j) => notes.has(j.id)).map((j) => ({ docNo: j.docNo, note: notes.get(j.id)! }));
    const open = await db.tallyDifference.count({ where: { companyId, mode, state: { in: OPEN_DIFFERENCE_STATES } } });
    const rows = [...vouchers, ...parties, ...items];
    const clean = !owner.skipped.length && isClean(rows, open);
    const newDifferences = (await db.tallyDifference.count({ where: { companyId, mode } })) - before;
    const compared = {
      voucherBuckets: new Set([...a.keys(), ...b.keys()]).size,
      customers: owner.customers.length,
      suppliers: owner.suppliers.length,
      items: appQty.size,
      tallyVouchers: tallyVouchers.length,
      unreadable,
      notRead: owner.skipped,
    };
    await db.tallyNightlyRun.update({
      where: { id: run.id },
      data: {
        state: 'DONE', compared, vouchers: vouchers.slice(0, MAX_ROWS) as unknown as Prisma.InputJsonValue, parties: parties.slice(0, MAX_ROWS) as unknown as Prisma.InputJsonValue,
        items: items.slice(0, MAX_ROWS) as unknown as Prisma.InputJsonValue, verified, newDifferences, unsent: unsent.slice(0, MAX_ROWS), clean, finishedAt: now,
      },
    });
    await db.tallyUpload.updateMany({ where: { requestId: { in: requests.map((r) => r.id) } }, data: { body: null, parsedAt: now } });
    await this.prune(db, companyId);
    const n = rows.length;
    const notRead = owner.skipped.length ? ` Not read: ${owner.skipped.join(', ')}.` : '';
    await this.audit.log(db, companyId, { id: run.by }, TALLY_AUDIT.NIGHTLY, `Nightly check: ${clean ? 'clean' : `${n} difference${n === 1 ? '' : 's'}`}, ${verified} verified, ${unsent.length} not sent.${notRead}`, { runId: run.id });
  }

  /** Names as the builders resolve them: overrides, the owners' Tally names, and renames Tally made. */
  private async names(db: Db, conn: TallyConnection, owner: OwnerSide): Promise<Names> {
    const [row, overrides] = await Promise.all([this.mapping.ensure(db, conn.companyId), this.mapping.overrides(db, conn.companyId)]);
    const settings = owner.settings ?? { officeCashLedger: null, mdCashLedger: null, discountLedger: null, freightLedger: null, companyStateCode: null };
    return new Names({ companyId: conn.companyId, mapping: this.mapping.toData(row), settings, overrides });
  }

  /** The voucher a missing job stood for: its link, kept as deleted, or one made from what was sent. */
  private async missingLink(db: Db, conn: TallyConnection, j: TallyJob, now: Date) {
    const where = { companyId_mode_masterId: { companyId: conn.companyId, mode: conn.mode, masterId: j.tallyMasterId! } };
    const found = await db.tallyVoucherLink.findUnique({ where });
    if (found) return db.tallyVoucherLink.update({ where: { id: found.id }, data: { deleted: true, lastReadAt: now } });
    const p = parsedOf(j);
    if (!p) return null;
    return db.tallyVoucherLink.create({
      data: {
        companyId: conn.companyId, mode: conn.mode, masterId: j.tallyMasterId!, alterId: j.tallyAlterId ?? BigInt(0), guid: j.tallyGuid, remoteId: j.remoteId, ref: j.ref,
        voucherType: p.voucherType, number: p.number, date: new Date(`${p.date}T00:00:00.000Z`), parsed: p as unknown as Prisma.InputJsonValue, deleted: true, lastReadAt: now,
      },
    });
  }

  /** The queue, the differences and the documents closed with a note, as causeFor reads them. */
  private async causeBook(db: Db, conn: TallyConnection, latestApp: Map<string, LightJob>, notes: Map<string, string>, ledgerName: (n: string) => string, itemName: (n: string) => string): Promise<CauseBook> {
    const { companyId, mode } = conn;
    const pendingJobs = await db.tallyJob.findMany({ where: { companyId, mode, lane: 'VOUCHER', state: { in: PENDING_STATES } }, orderBy: { seq: 'asc' }, take: 5000 });
    const diffs = await db.tallyDifference.findMany({ where: { companyId, mode, state: { in: [...OPEN_DIFFERENCE_STATES, 'ACCEPTED', 'RESOLVED'] } }, take: 20000 });
    const resolvedOthers = diffs.filter((d) => d.state === 'RESOLVED' && d.kind !== 'EDITED');
    const gone = new Set<string>();
    for (const part of chunks(resolvedOthers.map((d) => d.voucherLinkId))) {
      for (const l of await db.tallyVoucherLink.findMany({ where: { id: { in: part }, deleted: true }, select: { id: true } })) gone.add(l.id);
    }
    const unsentIds = [...latestApp.values()].filter((j) => notes.has(j.id)).map((j) => j.id);
    const unsent: CauseBook['unsent'] = [];
    for (const part of chunks(unsentIds)) {
      for (const j of await db.tallyJob.findMany({ where: { id: { in: part } } })) unsent.push({ docNo: j.docNo, p: parsedOf(j) });
    }
    const p = (d: { tally: unknown }) => d.tally as unknown as ParsedVoucher;
    return {
      ledgerName, itemName,
      pending: pendingJobs.map((j) => ({ docNo: j.docNo, p: parsedOf(j) })),
      open: diffs.filter((d) => (OPEN_DIFFERENCE_STATES as string[]).includes(d.state)).map((d) => ({ kind: d.kind, p: p(d) })),
      accepted: diffs.filter((d) => d.state === 'ACCEPTED').map(p),
      leftOut: resolvedOthers.filter((d) => !gone.has(d.voucherLinkId)).map(p),
      unsent,
    };
  }

  /** Only the latest 30 runs per company are kept, with their read requests. */
  private async prune(db: Db, companyId: string) {
    // Only the runs past the latest 30, at most PRUNE_BATCH a time: one is added per run, so a batch keeps up
    const runs = await db.tallyNightlyRun.findMany({ where: { companyId }, orderBy: [{ at: 'desc' }, { id: 'desc' }], select: { id: true }, skip: KEEP_RUNS, take: PRUNE_BATCH });
    const old = runs.map((r) => r.id);
    if (!old.length) return;
    await db.tallyReadRequest.deleteMany({ where: { runId: { in: old } } });
    await db.tallyNightlyRun.deleteMany({ where: { id: { in: old } } });
  }
}
