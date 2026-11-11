import { Injectable, Logger } from '@nestjs/common';
import { Prisma, TallyConnection, TallyReadRequest } from '@prisma/client';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { ConnectionsService } from '../connections/connections.service';
import { NightlyService } from '../console/nightly.service';
import { UNCHECKED_RENAME } from '../domain/mapping';
import { exportDates, MasterEntry, readMasterList, readVouchers, SPLIT_NOTE } from '../domain/reconcile';
import type { ExportedVoucher } from '../domain/tally-reply';
import { withCompanyLock } from '../queue/company-lock';
import { QueueService } from '../queue/queue.service';
import { MappingService } from '../mapping/mapping.service';
import { ReconcileService } from './reconcile.service';

type Db = Prisma.TransactionClient;

/** The regular read is asked for every minute while the agent is connected, and after each Send next (business logic 10). */
const READ_EVERY_MS = 60 * 1000;
/** The scan's round is about a minute: a read asked for a little under a minute ago is due again. */
const READ_SLACK_MS = 5 * 1000;
/** The master list is read again once a day (agent protocol section 9). */
const MASTERS_EVERY_MS = 24 * 60 * 60 * 1000;
/** Finished requests and their emptied uploads are kept this long for the console's history, then removed. */
const KEEP_REQUESTS_MS = 7 * 24 * 60 * 60 * 1000;
const MAX_ERROR = 200;

/**
 * The agent's uploads, once every part of a request is in (agent protocol section 10): the regular read becomes differences,
 * the master export becomes TallyMasterName, and a nightly run is compared when its last export arrives. Parsed after the
 * upload's answer, and again by the scan for anything a stopped pod left. Bodies are cleared once parsed. Automatic reads
 * write no audit lines (data models section 4).
 */
@Injectable()
export class ReadsService {
  private readonly logger = new Logger(ReadsService.name);
  private readonly inFlight = new Map<string, Promise<void>>();

  constructor(
    private readonly prisma: PrismaService,
    private readonly connections: ConnectionsService,
    private readonly reconcile: ReconcileService,
    private readonly nightly: NightlyService,
    private readonly queue: QueueService,
    private readonly mapping: MappingService,
  ) {}

  /** Parses one finished request. A second call while it runs waits for the same work. */
  process(requestId: string, now = new Date()): Promise<void> {
    const running = this.inFlight.get(requestId);
    if (running) return running;
    const p = this.run(requestId, now).finally(() => this.inFlight.delete(requestId));
    this.inFlight.set(requestId, p);
    return p;
  }

  private async run(requestId: string, now: Date): Promise<void> {
    const r = await this.prisma.tallyReadRequest.findUnique({ where: { id: requestId } });
    if (!r || r.state !== 'DONE') return;
    if (r.runId) return this.nightly.finishIfReady(r.runId, now);
    const waiting = await this.prisma.tallyUpload.count({ where: { requestId, parsedAt: null } });
    if (!waiting) return;
    if (r.kind === 'EXPORT_ALTERED_SINCE') return this.regularRead(r, now);
    if (r.kind === 'EXPORT_MASTERS') return this.masters(r, now);
    // A day, balance or stock export outside a nightly run has nothing to be compared with
    await this.markParsed(this.prisma, requestId, now, 'Not part of a nightly check: nothing to compare.');
  }

  private async markParsed(db: Db | PrismaService, requestId: string, now: Date, error: string | null): Promise<void> {
    await db.tallyUpload.updateMany({ where: { requestId }, data: { parsedAt: now, body: null, error: error ? error.slice(0, MAX_ERROR) : null } });
  }

  /** The parts of a request, one body at a time. */
  private async *bodies(db: Db, requestId: string): AsyncGenerator<string> {
    const parts = await db.tallyUpload.findMany({ where: { requestId }, orderBy: { part: 'asc' }, select: { id: true } });
    for (const p of parts) {
      const u = await db.tallyUpload.findUnique({ where: { id: p.id }, select: { body: true } });
      yield u?.body ?? '';
    }
  }

  /** The regular read (business logic section 10): edits and direct entries become differences; the watermark moves on. */
  private async regularRead(r: TallyReadRequest, now: Date): Promise<void> {
    const conn = await this.connections.active(r.companyId);
    if (!conn) return this.markParsed(this.prisma, r.id, now, 'No active connection.');
    const res = await withCompanyLock(this.prisma, r.companyId, async (db) => {
      if (!(await db.tallyUpload.count({ where: { requestId: r.id, parsedAt: null } }))) return;
      const fresh = (await db.tallyConnection.findUnique({ where: { id: conn.id } })) ?? conn;
      const vouchers: ExportedVoucher[] = [];
      let skipped = 0;
      for await (const body of this.bodies(db, r.id)) {
        const part = readVouchers(body);
        if (part.company && part.company !== fresh.tallyCompanyName) {
          await this.markParsed(db, r.id, now, `The export came from ${part.company}, not ${fresh.tallyCompanyName}: nothing was read.`);
          return;
        }
        vouchers.push(...part.vouchers);
        skipped += part.skipped;
      }
      const out = await this.reconcile.regularRead(db, fresh, vouchers, now);
      await db.tallyConnection.update({ where: { id: fresh.id }, data: { readWatermark: out.watermark, lastReadAt: now } });
      await this.markParsed(db, r.id, now, skipped ? `${skipped} entries could not be read and were left out.` : null);
      if (out.found) this.logger.log(`Regular read of ${r.companyId}: ${out.found} new difference(s)`);
    }, { wait: true, timeoutMs: 120_000 });
    if (!res.ran) throw new Error('company lock not taken');
  }

  /** Tally's master list replaces the stored one (data models: TallyMasterName). */
  private async masters(r: TallyReadRequest, now: Date): Promise<void> {
    const conn = await this.connections.active(r.companyId);
    await withCompanyLock(this.prisma, r.companyId, async (db) => {
      if (!(await db.tallyUpload.count({ where: { requestId: r.id, parsedAt: null } }))) return;
      const all: MasterEntry[] = [];
      let skipped = 0;
      for await (const body of this.bodies(db, r.id)) {
        const part = readMasterList(body);
        if (conn && part.company && part.company !== conn.tallyCompanyName) {
          await this.markParsed(db, r.id, now, `The export came from ${part.company}, not ${conn.tallyCompanyName}: nothing was read.`);
          return;
        }
        all.push(...part.masters);
        skipped += part.skipped;
      }
      const first = await db.tallyUpload.findFirst({ where: { requestId: r.id }, orderBy: { part: 'asc' }, select: { id: true } });
      const saved = await this.reconcile.saveMasters(db, r.companyId, first?.id ?? r.id, all, now);
      await this.markParsed(db, r.id, now, !saved ? 'The master export held no names: the stored list is kept.' : skipped ? `${skipped} entries could not be read and were left out.` : null);
      if (saved) await this.afterMasters(db, r.companyId, now);
    }, { wait: true, timeoutMs: 120_000 });
  }

  /**
   * What a fresh master list settles, in the same transaction: the units (each ERP unit to the Tally unit of the same name),
   * then the jobs that waited only for a unit; renames a person gave before any list existed are confirmed, or taken back
   * with the waiting jobs that froze them rebuilt, so pre-flight sends those to a person before they reach Tally.
   */
  private async afterMasters(db: Db, companyId: string, now: Date) {
    const units = await this.mapping.applyTallyUnits(db, companyId);
    const unchecked = await db.tallyNameOverride.findMany({ where: { companyId, source: UNCHECKED_RENAME }, take: 1000 });
    const conn = await this.connections.active(companyId, db);
    const confirmed: string[] = [];
    const notHeld: { kind: string; name: string }[] = [];
    for (const o of unchecked) {
      const type = o.subjectKind === 'ITEM_NAME' ? 'STOCKITEM' : 'LEDGER';
      const listed = await db.tallyMasterName.count({ where: { companyId, type } });
      if (!listed) continue;
      const hit = await db.tallyMasterName.findUnique({ where: { companyId_type_name: { companyId, type, name: o.tallyName } } });
      if (hit) {
        await db.tallyNameOverride.update({ where: { id: o.id }, data: { source: 'RENAMED' } });
        confirmed.push(o.tallyName);
      } else {
        await db.tallyNameOverride.deleteMany({ where: { id: o.id } });
        notHeld.push({ kind: o.subjectKind, name: o.tallyName });
      }
    }
    if (notHeld.length) this.logger.warn(`${companyId}: ${notHeld.length} rename(s) given before Tally's list was read are not in Tally and were taken back`);
    if (!conn || (!units && !notHeld.length)) return;
    try {
      const ctx = await this.queue.context(db, conn, now);
      for (const n of notHeld) await this.queue.rebuildFrozenName(db, ctx, n.name, `Tally's master list has no "${n.name}": the name a person gave is taken back, and this job is checked again.`);
      if (units) {
        const freed = await this.queue.requeueCode(db, ctx, 'UNKNOWN_UNIT', 'Tally’s units were read: in line again with the unit Tally holds.');
        if (freed.length) this.logger.log(`${companyId}: ${freed.length} job(s) held for a unit are back in line`);
      }
      await this.queue.refreshHolds(db, conn, ctx.book.mapping, now);
    } catch (err) {
      // An owner that cannot be read: the list and the units are kept; those jobs wait for Retry or the next list
      this.logger.warn(`${companyId}: jobs not rebuilt after the master list: ${(err as Error).message}`);
    }
  }

  /**
   * The agent's export was larger than an upload may be (EXPORT_TOO_LARGE). A day export over a range is asked for again as
   * two half ranges, down to one day; one day, or an export with no range, fails with the reason, and a nightly run it
   * belongs to fails with it at once.
   */
  async tooLarge(r: TallyReadRequest, now = new Date()) {
    const dates = r.kind === 'EXPORT_DAY' ? exportDates(r.params) : [];
    if (dates.length > 1) {
      const mid = Math.ceil(dates.length / 2);
      const halves = [[dates[0], dates[mid - 1]], [dates[mid], dates[dates.length - 1]]];
      await this.prisma.$transaction(async (db) => {
        const res = await db.tallyReadRequest.updateMany({ where: { id: r.id, state: 'LEASED' }, data: { state: 'FAILED', error: SPLIT_NOTE, doneAt: now } });
        if (!res.count) return;
        await db.tallyReadRequest.createMany({ data: halves.map(([from, to]) => ({ companyId: r.companyId, kind: r.kind, params: { from, to }, reason: r.reason, runId: r.runId })) });
      });
      return;
    }
    const label: Record<string, string> = {
      EXPORT_DAY: `vouchers of ${dates[0] ?? 'that day'}`, EXPORT_ALTERED_SINCE: 'changes since the last read', EXPORT_MASTERS: 'master list',
    };
    const reason = `Tally’s export of the ${label[r.kind] ?? r.kind} is larger than an upload may be${r.kind === 'EXPORT_DAY' ? ', even for one day' : ''}.`;
    await this.prisma.tallyReadRequest.update({ where: { id: r.id }, data: { state: 'FAILED', error: reason.slice(0, MAX_ERROR), doneAt: now } });
    if (r.runId) await this.nightly.failForExport(r.runId, reason, now);
    else this.logger.warn(`${r.companyId}: ${reason}`);
  }

  // ---------------------------------------------------------------------------
  // Asking for reads
  // ---------------------------------------------------------------------------

  /**
   * Asks for the regular read now, unless one is already waiting for the agent. Never from watermark 0: that would ask Tally
   * for every voucher ever altered, which no upload can carry. The watermark is first set from what was already read (a
   * synced job's read-back, or the first nightly check); until then the nightly check finds edits (business logic 10).
   */
  async requestRegularRead(db: Db | PrismaService, conn: Pick<TallyConnection, 'companyId' | 'readWatermark'>): Promise<boolean> {
    if (BigInt(conn.readWatermark ?? 0) <= BigInt(0)) return false;
    const open = await db.tallyReadRequest.count({ where: { companyId: conn.companyId, kind: 'EXPORT_ALTERED_SINCE', state: { in: ['PENDING', 'LEASED'] } } });
    if (open) return false;
    await db.tallyReadRequest.create({ data: { companyId: conn.companyId, kind: 'EXPORT_ALTERED_SINCE', params: { alterIdAfter: Number(conn.readWatermark) }, reason: 'READ' } });
    return true;
  }

  /** Asks for the master list, unless one is already waiting. */
  async requestMasters(db: Db | PrismaService, companyId: string): Promise<boolean> {
    const open = await db.tallyReadRequest.count({ where: { companyId, kind: 'EXPORT_MASTERS', state: { in: ['PENDING', 'LEASED'] } } });
    if (open) return false;
    await db.tallyReadRequest.create({ data: { companyId, kind: 'EXPORT_MASTERS', params: {}, reason: 'MASTERS' } });
    return true;
  }

  /** The scan's round: every minute while the agent is connected, the regular read; once a day, the master list. */
  async schedule(conn: TallyConnection, now = new Date()) {
    if (!this.connections.agentAlive(conn, now)) return;
    const last = await this.prisma.tallyReadRequest.findFirst({ where: { companyId: conn.companyId, kind: 'EXPORT_ALTERED_SINCE' }, orderBy: { createdAt: 'desc' }, select: { createdAt: true } });
    if (!last || now.getTime() - last.createdAt.getTime() >= READ_EVERY_MS - READ_SLACK_MS) await this.requestRegularRead(this.prisma, conn);
    const masters = await this.prisma.tallyReadRequest.findFirst({ where: { companyId: conn.companyId, kind: 'EXPORT_MASTERS', state: { not: 'FAILED' } }, orderBy: { createdAt: 'desc' }, select: { createdAt: true } });
    if (!masters || now.getTime() - masters.createdAt.getTime() >= MASTERS_EVERY_MS) await this.requestMasters(this.prisma, conn.companyId);
  }

  /**
   * The scan's recovery: requests whose parts were all uploaded but never parsed (a pod stopped), nightly runs whose exports
   * are all in, and old finished requests removed.
   */
  async sweep(now = new Date()) {
    const left = await this.prisma.tallyUpload.findMany({ where: { parsedAt: null }, select: { requestId: true }, take: 200 });
    for (const id of new Set(left.map((u) => u.requestId))) {
      try {
        await this.process(id, now);
      } catch (err) {
        this.logger.warn(`Upload ${id} not parsed yet: ${(err as Error).message}`);
      }
    }
    await this.nightly.finishWaiting(now);
    await this.prisma.tallyReadRequest.deleteMany({ where: { state: { in: ['DONE', 'FAILED'] }, runId: null, createdAt: { lt: new Date(now.getTime() - KEEP_REQUESTS_MS) } } });
  }
}
