import { Injectable, Logger, OnModuleInit } from '@nestjs/common';
import { Prisma, TallyConnection, TallyReadRequest } from '@prisma/client';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { ConnectionsService } from '../connections/connections.service';
import { NightlyService, SPLIT_BY_MONTH } from '../console/nightly.service';
import { UNCHECKED_RENAME } from '../domain/mapping';
import { MasterEntry, numberingOf, readLedgerBalance, readLightRows, readMasterList, readOpenBills, readVouchers, readVoucherTypes, TypeSeries, unsafeSeries } from '../domain/reconcile';
import { failOpenBills, finishOpenBills, OPEN_BILLS_KIND, runOfRequest, storeOpenBills } from './opening-bills';
import { MAX_BUSY, MAX_FAILURES, NO_COUNTER_MS, READ_PAUSE_MS, SILENCE_MS } from '../domain/rules';
import { isTransientJobError, jobErrorCode } from '../../../common/jobs/job-runner';
import { decode } from '../domain/xml';
import type { ExportedVoucher } from '../domain/tally-reply';
import { fromDbDate } from '../../../common/utils/date.util';
import { withCompanyLock } from '../queue/company-lock';
import { QueueService } from '../queue/queue.service';
import { MappingService } from '../mapping/mapping.service';
import { tallySpelling } from '../mapping/tally-spelling';
import { EXPORT_SHAPE, PullService } from '../pull/pull.service';
import { CountersService, NO_COUNTER } from '../pull/counters.service';
import { DAILY_MS, hasKind, MASTER_TYPES, MasterType, PullRequestsService } from '../pull/requests.service';
import { LedgerBalancesService } from './ledger-balances.service';
import { ReconcileService } from './reconcile.service';
import { ensureTemplates } from '../pull/read-templates';

/** Parts of one export that could not be read are counted up to this (the most parts an export has, connector MAX_PARTS). */
const PARTS_COUNTED = 10_000;

type Db = Prisma.TransactionClient;

/** Finished requests and their emptied uploads are kept this long for the console's history, then removed. */
const KEEP_REQUESTS_MS = 7 * 24 * 60 * 60 * 1000;
const PRUNE_REQUESTS = 500;
const MAX_ERROR = 200;
/** An export the connector could not make is asked for again this often, then a person looks. */
const MAX_READ_ATTEMPTS = 5;
/** Tally's answer was an error, five times. */
const EXPORT_ERROR = 'EXPORT_ERROR';
/** Names written, or old ones removed, in one statement. */
const NAMES_PAGE = 500;
/** Tally is away, or the read is not for now: it waits its turn again and no try is counted. */
const AWAY = ['TALLY_DOWN', 'COMPANY_NOT_OPEN', 'BACKUP_WINDOW', 'OFFICE_HOURS'];

/**
 * The connector's uploads, once every part of a request is in (connector protocol section 10). Each part is read by itself, in its own
 * transaction, and its body cleared with it, so memory holds one part and a stop in the middle goes on at the next one. A list
 * or window lands in the stage and the pull worker compares it; whole vouchers are compared as they are read; the master list
 * and the voucher types replace what was stored by a run id. Parsed after the upload's answer, and again by the scan for
 * anything a stopped pod left. Automatic reads write no audit lines (data models section 4).
 */
@Injectable()
export class ReadsService implements OnModuleInit {
  private readonly logger = new Logger(ReadsService.name);
  private readonly inFlight = new Map<string, Promise<void>>();

  constructor(
    private readonly prisma: PrismaService,
    private readonly connections: ConnectionsService,
    private readonly reconcile: ReconcileService,
    private readonly nightly: NightlyService,
    private readonly queue: QueueService,
    private readonly mapping: MappingService,
    private readonly requests: PullRequestsService,
    private readonly pull: PullService,
    private readonly counters: CountersService,
    private readonly balances: LedgerBalancesService,
  ) {}

  /** Every kind of read has its template row, with its T0 timing (0.2.0 step 5-4): a new install is not "unknown" for the reads it always made. */
  async onModuleInit() {
    await ensureTemplates(this.prisma as unknown as Prisma.TransactionClient).catch((err) => this.logger.warn(`The read templates were not checked at start: ${(err as Error).message}`));
  }

  /** Reads one finished request. A second call while it runs waits for the same work. */
  process(requestId: string, now = new Date()): Promise<void> {
    const running = this.inFlight.get(requestId);
    if (running) return running;
    const p = this.run(requestId, now)
      .catch(async (err) => {
        await this.failed(requestId, err, now).catch((e) => this.logger.warn(`A failure of read ${requestId} was not counted: ${jobErrorCode(e)}`));
        throw err;
      })
      .finally(() => this.inFlight.delete(requestId));
    this.inFlight.set(requestId, p);
    return p;
  }

  /** Its answer could not be worked here: counted, and after some tries given up, so its cursor parks with the alert and never waits for ever. */
  private async failed(requestId: string, err: unknown, now: Date): Promise<void> {
    const res = await this.prisma.tallyReadRequest.updateMany({ where: { id: requestId, state: 'DONE', stagedAt: null }, data: { failures: { increment: 1 } } });
    const r = res.count ? await this.prisma.tallyReadRequest.findUnique({ where: { id: requestId } }) : null;
    if (!r || r.failures < (isTransientJobError(err) ? MAX_BUSY : MAX_FAILURES)) return;
    await this.refuse(r, 'Tally’s answer could not be worked.', now, jobErrorCode(err));
  }

  private async run(requestId: string, now: Date): Promise<void> {
    const r = await this.prisma.tallyReadRequest.findUnique({ where: { id: requestId } });
    if (!r || r.state !== 'DONE' || r.stagedAt) return;
    const conn = await this.connections.active(r.companyId);
    if (!conn || conn.mode !== r.mode || conn.epoch !== r.epoch) return this.refuse(r, 'The connection changed, or Tally went back, since this was asked.', now);
    if (r.reason === 'HISTORY') return this.history(r, conn, now);
    // Read of a Tally whose history is not checked yet: it waits for that, and the next sweep reads it
    if (conn.recheckSince) return;
    switch (r.kind) {
      case 'EXPORT_LIST_BY_TYPE':
        await this.list(r, conn, now);
        break;
      case 'EXPORT_ALTERED_WINDOW':
        if ((r.params as { full?: boolean }).full) await this.vouchers(r, conn, now);
        else await this.list(r, conn, now);
        break;
      case 'EXPORT_VOUCHERS_BY_MASTERIDS':
        await this.vouchers(r, conn, now);
        break;
      case 'EXPORT_MASTERS':
        await this.masters(r, conn, now);
        break;
      case 'EXPORT_VOUCHER_TYPES':
        await this.types(r, conn, now);
        break;
      case 'EXPORT_OPEN_BILLS':
        await this.openBills(r, conn, now);
        break;
      case 'EXPORT_MASTERS_ALTERED':
        await this.mastersAltered(r, conn, now);
        break;
      case 'EXPORT_MASTER_BY_NAME':
        await this.setupNames(r, conn, now);
        break;
      case 'EXPORT_LEDGER_BALANCE':
        await this.balance(r, conn, now);
        break;
    }
    const fresh = await this.connections.active(r.companyId);
    if (fresh) await this.pull.work(fresh, now);
  }

  /** A request's parts in order, one body at a time; a body is null once its part was read. */
  private async *parts(requestId: string): AsyncGenerator<{ id: string; part: number; body: string | null }> {
    for (let part = 0; ; ) {
      const u: { id: string; part: number; body: string | null; parsedAt: Date | null } | null = await this.prisma.tallyUpload.findFirst({ where: { requestId, part: { gt: part } }, orderBy: { part: 'asc' }, select: { id: true, part: true, body: true, parsedAt: true } });
      if (!u) return;
      part = u.part;
      yield { id: u.id, part, body: u.parsedAt ? null : u.body ?? '' };
    }
  }

  private locked<T>(companyId: string, fn: (db: Db) => Promise<T>): Promise<T> {
    return withCompanyLock(this.prisma, companyId, fn, { wait: true, timeoutMs: 120_000 }).then((res) => {
      if (!res.ran) throw new Error('company lock not taken');
      return res.value;
    });
  }

  /** Takes a part, in the transaction that uses it: false when another pod took it first, so a part's rows are written once. */
  private async takePart(db: Db, id: string, now: Date, error: string | null = null): Promise<boolean> {
    const res = await db.tallyUpload.updateMany({ where: { id, parsedAt: null }, data: { parsedAt: now, body: null, error: error ? error.slice(0, MAX_ERROR) : null } });
    return res.count === 1;
  }

  /** Nothing of this read is used: its rows leave the stage, its bodies go, and what asked for it is told. */
  private async refuse(r: TallyReadRequest, reason: string, now: Date, code?: string): Promise<void> {
    await this.locked(r.companyId, async (db) => {
      await db.tallyUpload.updateMany({ where: { requestId: r.id }, data: { parsedAt: now, body: null, error: reason.slice(0, MAX_ERROR) } });
      await this.pull.unstage(db, r.id);
      const res = await db.tallyReadRequest.updateMany({ where: { id: r.id, stagedAt: null }, data: { state: 'FAILED', error: reason.slice(0, MAX_ERROR), stagedAt: now, doneAt: r.doneAt ?? now } });
      // 0.2.0 step 4-4: the opening-bills run it answers fails with it (a person may ask again)
      if (res.count && r.kind === OPEN_BILLS_KIND) await failOpenBills(db, r, reason, now);
      if (res.count && code) await this.gaveUp(db, r, reason, code, now);
      // Asked of another history or mode: nothing is wrong with its cursor, which waits there for the next time it is asked
      else if (res.count && r.cursorId) await db.tallyPullCursor.updateMany({ where: { id: r.cursorId, runId: r.id, state: 'WAITING' }, data: { state: 'IDLE', upper: null, runId: null } });
    });
    this.logger.warn(`${r.companyId}: a ${r.kind} read was refused: ${code ?? 'not of this connection'}`);
  }

  /**
   * Tally answered with an error, or with no whole document: nothing may be concluded from it ("no vouchers" least of all), so
   * nothing of it is used and it is asked for again. After five tries, a person.
   */
  private async noAnswer(r: TallyReadRequest, problem: string, now: Date): Promise<void> {
    if (r.attempts + 1 >= MAX_READ_ATTEMPTS) return this.refuse(r, problem, now, EXPORT_ERROR);
    await this.locked(r.companyId, async (db) => {
      const res = await db.tallyReadRequest.updateMany({
        where: { id: r.id, state: 'DONE', stagedAt: null },
        data: { state: 'PENDING', attempts: { increment: 1 }, error: problem.slice(0, MAX_ERROR), leasedBy: null, leasedAt: null, exportId: null, parts: null, ms: null, doneAt: null, notBefore: new Date(now.getTime() + READ_PAUSE_MS) },
      });
      if (!res.count) return;
      await this.pull.unstage(db, r.id);
      await db.tallyUpload.deleteMany({ where: { requestId: r.id } });
    });
    this.logger.warn(`${r.companyId}: a ${r.kind} read was answered with an error and is asked for again`);
  }

  /** A read that will not come: its cursor parks (the park alert), a night run fails, wanted vouchers stay wanted. */
  private async gaveUp(db: Db, r: TallyReadRequest, reason: string, code: string, now: Date): Promise<void> {
    if (r.kind === OPEN_BILLS_KIND) return void (await failOpenBills(db, r, reason, now));
    if (r.runId) return this.nightly.failForExport(db, r.runId, reason, now);
    await db.tallyWantedBody.updateMany({ where: { requestId: r.id }, data: { requestId: null } });
    if (!r.cursorId && (r.reason === 'RECHECK' || r.reason === 'HISTORY')) {
      // What Tally confirmed just before it stopped could not be read back: sending goes on, and each of those is shown as not checked
      // again until Tally shows it (a read, the night list; a person's resume asks again). Its history could not be checked: nothing is sent until it is. Either way a person is told: the change reads park
      const conn = await this.connections.active(r.companyId, db);
      if (!conn || conn.epoch !== r.epoch || conn.mode !== r.mode) return;
      if (r.reason === 'RECHECK') {
        const n = await this.requests.notChecked(db, conn, this.requests.checkedBy(r.params), r.createdAt);
        if (n) this.logger.warn(`${r.companyId}: ${n} confirmed job(s) could not be read back after Tally stopped and are shown as not checked again`);
      }
      await this.requests.park(db, (await this.requests.cursor(db, conn, 'CHANGES', '', conn.vchCounter ?? BigInt(0))).id, code, now);
      return;
    }
    if (!r.cursorId) return;
    // A window or a name list waits on its cursor: back to rest where it stood, and parked, so a person sees it stopped
    await db.tallyPullCursor.updateMany({ where: { id: r.cursorId, runId: r.id }, data: { state: 'IDLE', upper: null, runId: null, page: BigInt(0) } });
    await this.requests.park(db, r.cursorId, code, now);
  }

  // ---------------------------------------------------------------------------
  // Light rows
  // ---------------------------------------------------------------------------

  /** A list of a voucher type, or a window of changes, into the stage, part by part. */
  private async list(r: TallyReadRequest, conn: TallyConnection, now: Date): Promise<void> {
    let skipped = 0;
    for await (const p of this.parts(r.id)) {
      if (p.body === null) continue;
      const read = readLightRows(p.body);
      if (read.problem) return this.noAnswer(r, read.problem, now);
      if (read.company && read.company !== conn.tallyCompanyName) return this.refuse(r, `The export came from ${read.company}, not ${conn.tallyCompanyName}: nothing was read.`, now, 'WRONG_COMPANY');
      skipped += read.skipped + (read.truncated ? 1 : 0);
      await this.prisma.$transaction(async (db) => {
        if (await this.takePart(db, p.id, now, read.skipped || read.truncated ? `${read.skipped || 1} entries could not be read and were left out.` : null)) await this.pull.stage(db, r, read.rows);
      }, { timeout: 60_000 });
    }
    if (await this.pull.stageLacksReference(r)) return this.refuse(r, 'A voucher of the app was listed without its reference: the answer has the wrong shape.', now, EXPORT_SHAPE);
    // Counted before the lock: the parts are all in, and only this read writes its rows
    const listed = r.runId ? await this.prisma.tallyListingRow.count({ where: { requestId: r.id } }) : 0;
    await this.locked(r.companyId, async (db) => {
      const fresh = await db.tallyReadRequest.findUnique({ where: { id: r.id } });
      if (!fresh || fresh.stagedAt) return;
      const bad = skipped || (await db.tallyUpload.count({ where: { requestId: r.id, error: { not: null } }, orderBy: { part: 'asc' }, take: PARTS_COUNTED }));
      await db.tallyReadRequest.updateMany({ where: { id: r.id }, data: { stagedAt: now } });
      if (r.runId) await this.nightly.listStaged(db, r, listed, bad);
      else if (bad) {
        // A change that cannot be read is not skipped: the position stays before it, and a person looks
        await this.pull.unstage(db, r.id);
        await this.gaveUp(db, r, 'Some entries of the window could not be read.', 'UNREADABLE', now);
      } else await db.tallyPullCursor.updateMany({ where: { id: r.cursorId!, runId: r.id, state: 'WAITING' }, data: { state: 'STAGED', page: BigInt(0), lastMs: r.ms } });
    });
  }

  /** What Tally holds of the vouchers it must hold (P4 5.5). Only their ids, change numbers, GUIDs and dates are looked at. */
  private async history(r: TallyReadRequest, conn: TallyConnection, now: Date): Promise<void> {
    // An answer is as old as its arrival, not as its lease: it may have waited long behind a slow request. Not so when the connector was
    // not heard either: it may have kept the answer while the server could not be reached, and Tally been restored meanwhile. Asked
    // again then, and no try is used: nothing is wrong with it
    const heard = !!conn.lastHelloAt && !!r.doneAt && r.doneAt.getTime() - conn.lastHelloAt.getTime() <= SILENCE_MS;
    if (!heard || now.getTime() - r.doneAt!.getTime() > SILENCE_MS) return this.locked(r.companyId, (db) => this.counters.askAgain(db, conn, r.id));
    const seen = new Map<number, { alterId: number | null; guid: string | null; reference: string | null; date: string }>();
    for await (const p of this.parts(r.id)) {
      if (p.body === null) continue;
      const read = readVouchers(p.body);
      if (read.problem) return this.noAnswer(r, read.problem, now);
      if (read.company && read.company !== conn.tallyCompanyName) return this.refuse(r, `The export came from ${read.company}, not ${conn.tallyCompanyName}: nothing was read.`, now, 'WRONG_COMPANY');
      if (read.skipped || read.truncated) return this.refuse(r, 'Some vouchers of the answer could not be read.', now, 'UNREADABLE');
      // One of ours, recognisable, without its reference: the answer left it out, which is no sign of a restore
      if (await this.reconcile.lacksOurReference(this.prisma, conn, read.vouchers)) return this.refuse(r, 'A voucher of the app came without its reference: the answer has the wrong shape.', now, EXPORT_SHAPE);
      for (const v of read.vouchers) if (v.masterId != null) seen.set(v.masterId, { alterId: v.alterId, guid: v.guid, reference: v.remoteId, date: v.parsed.date });
    }
    await this.locked(r.companyId, async (db) => {
      // Not when Tally stopped after it answered this: it is asked again then (mustCheck)
      const res = await db.tallyReadRequest.updateMany({ where: { id: r.id, state: 'DONE', exportId: r.exportId, stagedAt: null }, data: { stagedAt: now } });
      if (!res.count) return;
      await db.tallyUpload.updateMany({ where: { requestId: r.id, parsedAt: null }, data: { parsedAt: now, body: null } });
      await this.counters.historyAnswered(db, conn.id, r, seen, now);
    });
    const fresh = await this.connections.active(r.companyId);
    if (fresh) await this.pull.work(fresh, now);
  }

  // ---------------------------------------------------------------------------
  // Whole vouchers: a small window, or the ones wanted, or the ones read back after a restart
  // ---------------------------------------------------------------------------

  private async vouchers(r: TallyReadRequest, conn: TallyConnection, now: Date): Promise<void> {
    // The guard looks at the whole answer before anything of it is used
    for await (const p of this.parts(r.id)) {
      if (p.body === null) continue;
      const read = readVouchers(p.body);
      if (read.problem) return this.noAnswer(r, read.problem, now);
      if (read.company && read.company !== conn.tallyCompanyName) return this.refuse(r, `The export came from ${read.company}, not ${conn.tallyCompanyName}: nothing was read.`, now, 'WRONG_COMPANY');
      if (await this.reconcile.lacksOurReference(this.prisma, conn, read.vouchers)) return this.refuse(r, 'A voucher of the app came without its reference: the answer has the wrong shape.', now, EXPORT_SHAPE);
      if (read.skipped || read.truncated) return this.refuse(r, 'Some vouchers of the answer could not be read.', now, 'UNREADABLE');
    }
    const foundBy = r.reason === 'RECHECK' ? ('RECHECK' as const) : 'READ';
    for await (const p of this.parts(r.id)) {
      if (p.body === null) continue;
      const read = readVouchers(p.body);
      // At most 50 are asked for, or 100 changes: a part is one transaction
      const opened = await this.locked(r.companyId, async (db) => {
        // Tally went back, or the pairing changed, while this answer was on its way: its ids belong to another history
        const fresh = await db.tallyConnection.findUnique({ where: { id: conn.id } });
        if (!fresh || fresh.status !== 'ACTIVE' || fresh.epoch !== r.epoch || fresh.mode !== r.mode) return -1;
        if (!(await this.takePart(db, p.id, now))) return 0;
        const n = await this.pull.takeBodies(db, fresh, read.vouchers, foundBy, now);
        await this.settlePart(db, r, conn, read.vouchers);
        await this.requests.shown(db, fresh, read.vouchers.map((v) => v.parsed.date));
        return n;
      });
      if (opened < 0) return this.refuse(r, 'The connection changed, or Tally went back, since this was asked.', now);
      if (opened) this.logger.log(`${r.companyId}: ${opened} new difference(s) read from Tally`);
    }
    await this.locked(r.companyId, async (db) => {
      const res = await db.tallyReadRequest.updateMany({ where: { id: r.id, stagedAt: null }, data: { stagedAt: now } });
      if (!res.count) return;
      if (r.reason === 'RECHECK') {
        const check = this.requests.checkedBy(r.params);
        const unseen = await this.recheckMissing(db, r, conn, now);
        await this.requests.checked(db, conn, check.filter((id) => !unseen.ids.includes(id)));
        if (unseen.ids.length) {
          // The open period does not show their dates: nothing is called missing. Asked again, then shown as not checked until Tally shows them
          const last = r.attempts + 1 >= MAX_READ_ATTEMPTS;
          const until = await this.requests.hidden(db, conn, unseen.date!, unseen.sides, unseen.shown, now, { alert: last });
          if (!last) return this.requests.askedAgain(db, r.id, `The period open in Tally does not show ${unseen.date}: what was confirmed could not be read again.`, until);
          await this.requests.notChecked(db, conn, unseen.ids, r.createdAt);
        }
      }
      const cur = r.cursorId ? await db.tallyPullCursor.findUnique({ where: { id: r.cursorId } }) : null;
      if (cur) await db.tallyPullCursor.updateMany({ where: { id: cur.id }, data: { lastMs: r.ms ?? cur.lastMs } });
      // What was asked and is not there any more: the night list proves whether it was deleted
      if (r.reason === 'BODY') await db.tallyWantedBody.deleteMany({ where: { requestId: r.id } });
      else if (r.kind === 'EXPORT_ALTERED_WINDOW' && cur?.runId === r.id && cur.upper != null) await this.requests.moveTo(db, cur, cur.upper);
      const fresh = await db.tallyConnection.findUnique({ where: { id: conn.id } });
      if (fresh) await this.requests.askChanges(db, fresh, now);
    });
  }

  /**
   * The bodies of a part settle what they were wanted for, in the part's own transaction, so a stop between parts asks none
   * twice and loses none. One read older than what is wanted (it changed again meanwhile) is asked for again.
   */
  private async settlePart(db: Db, r: TallyReadRequest, conn: TallyConnection, vouchers: ExportedVoucher[]): Promise<void> {
    for (const v of vouchers) {
      if (v.masterId == null) continue;
      const row = { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, masterId: BigInt(v.masterId) };
      await db.tallyWantedBody.deleteMany({ where: { ...row, alterId: { lte: BigInt(v.alterId ?? 0) } } });
      await db.tallyWantedBody.updateMany({ where: { ...row, requestId: r.id }, data: { requestId: null } });
    }
    await this.requests.checked(db, conn, vouchers.flatMap((v) => (v.masterId == null ? [] : [v.masterId])));
  }

  /**
   * Confirmed before Tally stopped, and not there now: its data lost it. A person re-sends it; nothing goes by itself. Said only of a
   * date that Tally showed vouchers on both sides of, since this was asked; the rest are answered as not seen.
   */
  private async recheckMissing(db: Db, r: TallyReadRequest, conn: TallyConnection, now: Date): Promise<{ ids: number[]; date: string | null; shown: string[]; sides: { before: boolean; after: boolean } }> {
    const p = r.params as { ids?: number[]; before?: boolean; after?: boolean };
    const sides = { before: !!p.before, after: !!p.after };
    const asked = (p.ids ?? []).map((i) => BigInt(i));
    const read = await db.tallyVoucherLink.findMany({ where: { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, masterId: { in: asked }, deleted: false, lastReadAt: { gte: r.createdAt } }, take: asked.length, select: { date: true } });
    const shown = read.map((l) => fromDbDate(l.date));
    const unseen = { ids: [] as number[], date: null as string | null, shown, sides };
    for (const id of this.requests.checkedBy(r.params)) {
      const link = await db.tallyVoucherLink.findUnique({ where: { companyId_mode_epoch_masterId: { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, masterId: BigInt(id) } } });
      // Read since this was asked: it is there (a stop between two parts forgets nothing)
      if (!link || link.deleted || link.lastReadAt >= r.createdAt) continue;
      if (await db.tallyDifference.findFirst({ where: { voucherLinkId: link.id, kind: 'IDENTITY_MISMATCH', state: 'OPEN' }, select: { id: true } })) continue;
      const date = fromDbDate(link.date);
      if (!this.requests.covers(shown, date, sides)) {
        unseen.ids.push(id);
        unseen.date ??= date;
        continue;
      }
      await this.reconcile.missing(db, conn, link, 'RECHECK', now);
    }
    return unseen;
  }

  // ---------------------------------------------------------------------------
  // Names and voucher types, replaced by a run id (P4 5.8)
  // ---------------------------------------------------------------------------

  /**
   * Tally's master list (data models: TallyMasterName): names written or refreshed page by page with this read's id, then the
   * names no longer in it removed page by page. Never emptied first: pre-flight always finds a whole list. An export with no
   * names changes nothing.
   */
  private async masters(r: TallyReadRequest, conn: TallyConnection, now: Date): Promise<void> {
    let names = 0;
    for await (const p of this.parts(r.id)) {
      if (p.body === null) continue;
      const read = readMasterList(p.body);
      if (read.problem) return this.noAnswer(r, read.problem, now);
      if (read.company && read.company !== conn.tallyCompanyName) return this.refuse(r, `The export came from ${read.company}, not ${conn.tallyCompanyName}: nothing was read.`, now, 'WRONG_COMPANY');
      names += read.masters.length;
      await this.prisma.$transaction(async (db) => {
        if (!(await this.takePart(db, p.id, now, read.skipped || read.truncated ? `${read.skipped || 1} entries could not be read and were left out.` : null))) return;
        for (let i = 0; i < read.masters.length; i += NAMES_PAGE) await this.writeNames(db, r, read.masters.slice(i, i + NAMES_PAGE), now);
      }, { timeout: 60_000 });
    }
    const seen = names || (await this.prisma.tallyMasterName.findFirst({ where: { companyId: r.companyId, runId: r.id }, select: { name: true } }));
    const unread = await this.prisma.tallyUpload.count({ where: { requestId: r.id, error: { not: null } }, orderBy: { part: 'asc' }, take: PARTS_COUNTED });
    // Nothing is removed on a list that could not be read whole: a name left out of it may still be in Tally
    while (seen && !unread && (await this.dropOldNames(r))) {
      // page by page
    }
    const build = await this.locked(r.companyId, async (db) => {
      const res = await db.tallyReadRequest.updateMany({ where: { id: r.id, stagedAt: null }, data: { stagedAt: now, ...(seen ? {} : { error: 'The master export held no names: the stored list is kept.' }) } });
      if (!res.count) return false;
      const cur = r.cursorId ? await db.tallyPullCursor.findFirst({ where: { id: r.cursorId, runId: r.id } }) : null;
      // A name changed since this was asked is still to be read
      const read = !!seen && !!cur?.movedAt && !!cur.lastAt && cur.movedAt <= cur.lastAt;
      if (cur) await db.tallyPullCursor.update({ where: { id: cur.id }, data: { state: 'IDLE', runId: null, lastMs: r.ms, rows: names, skipped: unread, ...(read ? { movedAt: null } : {}) } });
      if (!seen) return false;
      await this.mastersChecked(db, r, conn);
      return this.afterMasters(db, r.companyId, now);
    });
    // What the list settles is built in its own short steps, with the owners read before the lock
    const fresh = build ? await this.connections.active(r.companyId) : null;
    if (fresh) await this.queue.buildWaiting(this.prisma, fresh, now);
  }

  /** Ledgers and items made just before Tally stopped: there, when a list of names asked for since shows them. */
  private async mastersChecked(db: Db, r: TallyReadRequest, conn: TallyConnection): Promise<void> {
    const jobs = await db.tallyJob.findMany({ where: { companyId: conn.companyId, mode: conn.mode, lane: 'MASTER', notCheckedSince: { lte: r.createdAt } }, orderBy: [{ companyId: 'desc' }, { mode: 'desc' }, { seq: 'desc' }], take: NAMES_PAGE, select: { id: true, docNo: true, payloadXml: true } });
    const there: string[] = [];
    for (const j of jobs) {
      const name = /\sNAME="([^"]*)"/.exec(j.payloadXml.slice(0, 1000))?.[1];
      const type = j.payloadXml.startsWith('<STOCKITEM') ? 'STOCKITEM' : 'LEDGER';
      const hit = await db.tallyMasterName.findUnique({ where: { companyId_type_name: { companyId: conn.companyId, type, name: name ? decode(name) : j.docNo } } });
      if (hit?.runId === r.id) there.push(j.id);
    }
    if (there.length) await db.tallyJob.updateMany({ where: { id: { in: there } }, data: { notCheckedSince: null } });
  }

  /** No null in a text list: '' and NULLIF. Prisma keeps the types of a statement's first use, and a list of nulls only made the next one fail (22P03). */
  private async writeNames(db: Db, r: TallyReadRequest, masters: MasterEntry[], now: Date): Promise<void> {
    const byKey = new Map(masters.map((m) => [`${m.type}|${m.name}`, m]));
    const rows = [...byKey.values()];
    await db.$executeRaw`/* write-names */
      INSERT INTO tally_master_names ("companyId", type, name, parent, decimals, "runId", "seenAt", guid)
      SELECT ${r.companyId}, x.type, x.name, NULLIF(x.parent, ''), x.decimals, ${r.id}::uuid, ${now}::timestamptz, NULLIF(x.guid, '')
        FROM unnest(${rows.map((m) => m.type)}::text[], ${rows.map((m) => m.name)}::text[], ${rows.map((m) => m.parent ?? '')}::text[], ${rows.map((m) => m.decimals)}::int[], ${rows.map((m) => m.guid ?? '')}::text[]) AS x(type, name, parent, decimals, guid)
      ON CONFLICT ("companyId", type, name) DO UPDATE SET parent = EXCLUDED.parent, decimals = EXCLUDED.decimals, "runId" = EXCLUDED."runId", "seenAt" = EXCLUDED."seenAt", guid = COALESCE(EXCLUDED.guid, tally_master_names.guid)`;
  }

  /**
   * One page of names an older read left, by primary key. True while there may be more. A name seen after this list was asked (a read by
   * change number, a read-back, the setup's check: 0.2.0 step 5-5) is newer than the list and stays.
   */
  private async dropOldNames(r: TallyReadRequest): Promise<boolean> {
    const old = await this.prisma.tallyMasterName.findMany({ where: { companyId: r.companyId, runId: { not: r.id }, seenAt: { lt: r.createdAt } }, orderBy: [{ companyId: 'asc' }, { type: 'asc' }, { name: 'asc' }], take: NAMES_PAGE, select: { type: true, name: true } });
    for (const type of new Set(old.map((o) => o.type))) {
      await this.prisma.tallyMasterName.deleteMany({ where: { companyId: r.companyId, type, runId: { not: r.id }, seenAt: { lt: r.createdAt }, name: { in: old.filter((o) => o.type === type).map((o) => o.name) } } });
    }
    return old.length === NAMES_PAGE;
  }

  /** Other names of the same Tally ids, by (companyId, type, guid): the masters were renamed in Tally (0.2.0 step 5-5). */
  private async renamed(db: Db, companyId: string, masters: MasterEntry[]): Promise<void> {
    const ids = masters.filter((m) => !!m.guid);
    if (!ids.length) return;
    await db.$executeRaw`/* names-renamed */
      DELETE FROM tally_master_names n USING unnest(${ids.map((m) => m.type)}::text[], ${ids.map((m) => m.guid)}::text[], ${ids.map((m) => m.name)}::text[]) AS x(type, guid, name)
       WHERE n."companyId" = ${companyId} AND n.type = x.type AND n.guid = x.guid AND n.name <> x.name`;
  }

  /**
   * One type's masters changed in a window of Tally's master counter (EXPORT_MASTERS_ALTERED, 0.2.0 step 5-5): each name written with its
   * Tally id, and another name of the same id removed (it was renamed there). Nothing else is removed: a deletion shows on no change number,
   * and the daily list removes it. The next type is asked for the same window; after the last, the cursor moves to the window's top, and
   * what the names settle (units, renames a person gave, jobs waiting for a unit) is built as after a list, with nothing taken back.
   */
  private async mastersAltered(r: TallyReadRequest, conn: TallyConnection, now: Date): Promise<void> {
    const p = r.params as { type: MasterType; after: number; upTo: number };
    for await (const part of this.parts(r.id)) {
      if (part.body === null) continue;
      const read = readMasterList(part.body);
      if (read.problem) return this.noAnswer(r, read.problem, now);
      if (read.company && read.company !== conn.tallyCompanyName) return this.refuse(r, `The export came from ${read.company}, not ${conn.tallyCompanyName}: nothing was read.`, now, 'WRONG_COMPANY');
      // A change that cannot be read is not passed over: the position stays before it, and a person looks
      if (read.skipped || read.truncated) return this.refuse(r, 'Some masters of the answer could not be read.', now, 'UNREADABLE');
      const masters = read.masters.filter((m) => m.type === p.type);
      await this.prisma.$transaction(async (db) => {
        if (!(await this.takePart(db, part.id, now))) return;
        for (let i = 0; i < masters.length; i += NAMES_PAGE) {
          const page = masters.slice(i, i + NAMES_PAGE);
          await this.writeNames(db, r, page, now);
          await this.renamed(db, r.companyId, page);
        }
      }, { timeout: 60_000 });
    }
    const build = await this.locked(r.companyId, async (db) => {
      const res = await db.tallyReadRequest.updateMany({ where: { id: r.id, stagedAt: null }, data: { stagedAt: now } });
      if (!res.count) return false;
      await this.mastersChecked(db, r, conn);
      const cur = r.cursorId ? await db.tallyPullCursor.findFirst({ where: { id: r.cursorId, runId: r.id, state: 'WAITING' } }) : null;
      if (!cur || cur.upper == null) return false;
      // The window's time is its reads' together, for the office hours' pacing
      const ms = (p.type === MASTER_TYPES[0] ? 0 : cur.lastMs ?? 0) + (r.ms ?? 0);
      const next = MASTER_TYPES[MASTER_TYPES.indexOf(p.type) + 1];
      if (next) {
        const n = await this.requests.askMasterType(db, r, cur.id, next, cur.position, cur.upper);
        await db.tallyPullCursor.updateMany({ where: { id: cur.id, runId: r.id }, data: { runId: n.id, lastMs: ms } });
        return false;
      }
      await this.requests.moveTo(db, cur, cur.upper);
      await db.tallyPullCursor.updateMany({ where: { id: cur.id }, data: { lastMs: ms } });
      const built = await this.afterMasters(db, r.companyId, now, { partial: true });
      // The counter may have moved on meanwhile: the next window, as the budget allows
      const fresh = await db.tallyConnection.findUnique({ where: { id: conn.id } });
      if (fresh && fresh.status === 'ACTIVE' && fresh.epoch === r.epoch) await this.requests.askMasterChanges(db, fresh, now);
      return built;
    });
    const fresh = build ? await this.connections.active(r.companyId) : null;
    if (fresh) await this.queue.buildWaiting(this.prisma, fresh, now);
  }

  /**
   * The setup's check of one ledger or group by its name (EXPORT_MASTER_BY_NAME, 0.2.0 step 5-5): found, its name is written as Tally holds
   * it, with its Tally id; not found, that name is removed from the list, so the setup and pre-flight say it is missing.
   */
  private async setupNames(r: TallyReadRequest, conn: TallyConnection, now: Date): Promise<void> {
    const p = r.params as { type: 'LEDGER' | 'GROUP'; name: string };
    const found: MasterEntry[] = [];
    for await (const part of this.parts(r.id)) {
      if (part.body === null) continue;
      const read = readMasterList(part.body);
      if (read.problem) return this.noAnswer(r, read.problem, now);
      if (read.company && read.company !== conn.tallyCompanyName) return this.refuse(r, `The export came from ${read.company}, not ${conn.tallyCompanyName}: nothing was read.`, now, 'WRONG_COMPANY');
      if (read.skipped || read.truncated) return this.refuse(r, 'The master of the answer could not be read.', now, 'UNREADABLE');
      found.push(...read.masters.filter((m) => m.type === p.type && m.name.toLowerCase() === String(p.name).toLowerCase()));
    }
    await this.locked(r.companyId, async (db) => {
      const res = await db.tallyReadRequest.updateMany({ where: { id: r.id, stagedAt: null }, data: { stagedAt: now } });
      if (!res.count) return;
      await db.tallyUpload.updateMany({ where: { requestId: r.id, parsedAt: null }, data: { parsedAt: now, body: null } });
      if (found.length) {
        await this.writeNames(db, r, found.slice(0, 1), now);
        await this.renamed(db, r.companyId, found.slice(0, 1));
      } else await db.tallyMasterName.deleteMany({ where: { companyId: r.companyId, type: p.type, name: p.name } });
    });
  }

  /** One ledger's balance (EXPORT_LEDGER_BALANCE, 0.2.0 step 5-5): kept beside the app's balance of that customer or supplier, read before the lock. */
  private async balance(r: TallyReadRequest, conn: TallyConnection, now: Date): Promise<void> {
    const ledgers: ReturnType<typeof readLedgerBalance>['ledgers'] = [];
    for await (const part of this.parts(r.id)) {
      if (part.body === null) continue;
      const read = readLedgerBalance(part.body);
      if (read.problem) return this.noAnswer(r, read.problem, now);
      if (read.company && read.company !== conn.tallyCompanyName) return this.refuse(r, `The export came from ${read.company}, not ${conn.tallyCompanyName}: nothing was read.`, now, 'WRONG_COMPANY');
      if (read.skipped || read.truncated) return this.refuse(r, 'The ledger of the answer could not be read.', now, 'UNREADABLE');
      ledgers.push(...read.ledgers);
    }
    const { app } = await this.balances.appBalanceOf(r);
    await this.locked(r.companyId, async (db) => {
      const res = await db.tallyReadRequest.updateMany({ where: { id: r.id, stagedAt: null }, data: { stagedAt: now } });
      if (!res.count) return;
      await db.tallyUpload.updateMany({ where: { requestId: r.id, parsedAt: null }, data: { parsedAt: now, body: null } });
      await this.balances.answered(db, r, ledgers, app, now);
    });
  }

  /** Voucher types and their number series: what an unsafe one does is the company's setting (P4 4.8). A night run lists them next. */
  private async types(r: TallyReadRequest, conn: TallyConnection, now: Date): Promise<void> {
    // Types whose numbering changed (Manual, so the app's number goes, or Tally's own): their unsent jobs are built again (step 3)
    const renumbered: string[] = [];
    for await (const p of this.parts(r.id)) {
      if (p.body === null) continue;
      const read = readVoucherTypes(p.body);
      if (read.problem) return this.noAnswer(r, read.problem, now);
      if (read.company && read.company !== conn.tallyCompanyName) return this.refuse(r, `The export came from ${read.company}, not ${conn.tallyCompanyName}: nothing was read.`, now, 'WRONG_COMPANY');
      if (read.skipped || read.truncated) return this.refuse(r, 'Some voucher types could not be read.', now, 'UNREADABLE');
      await this.prisma.$transaction(async (db) => {
        if (!(await this.takePart(db, p.id, now))) return;
        const keys = read.types.map((t) => t.name.trim().toLowerCase());
        const before = new Map((await db.tallyVoucherType.findMany({ where: { companyId: r.companyId, nameKey: { in: keys } }, take: keys.length, select: { nameKey: true, series: true } }))
          .map((x) => [x.nameKey, numberingOf({ series: (Array.isArray(x.series) ? x.series : []) as unknown as TypeSeries[] })]));
        // A type first listed now had no job built under it (its jobs were held, VOUCHER_TYPE_NOT_READ: typesRead releases them)
        for (const t of read.types) { const was = before.get(t.name.trim().toLowerCase()); if (was && was !== numberingOf(t)) renumbered.push(t.name); }
        for (const t of read.types) {
          const data = { name: t.name, parent: t.parent, series: t.series as unknown as Prisma.InputJsonValue, unsafe: unsafeSeries(t), active: t.active, runId: r.id, seenAt: now };
          const key = { companyId: r.companyId, nameKey: t.name.trim().toLowerCase() };
          await db.tallyVoucherType.upsert({ where: { companyId_nameKey: key }, create: { ...key, ...data }, update: data });
        }
      }, { timeout: 60_000 });
    }
    const released = await this.locked(r.companyId, async (db) => {
      const res = await db.tallyReadRequest.updateMany({ where: { id: r.id, stagedAt: null }, data: { stagedAt: now } });
      if (!res.count) return 0;
      const some = await db.tallyVoucherType.findFirst({ where: { companyId: r.companyId, runId: r.id }, select: { nameKey: true } });
      if (some) await db.tallyVoucherType.deleteMany({ where: { companyId: r.companyId, runId: { not: r.id } } });
      if (r.runId) await this.nightly.askLists(db, conn, r, now);
      else if (r.cursorId) await db.tallyPullCursor.updateMany({ where: { id: r.cursorId, runId: r.id }, data: { state: 'IDLE', runId: null, lastMs: r.ms } });
      // A job built under the old numbering would send a number Tally now gives itself, or none where the app's must go: built again.
      // Never one that may be in Tally (a Tally id, or a lost reply)
      if (renumbered.length)
        await this.queue.buildAgain(db, conn, { action: 'CREATE', state: { in: ['QUEUED', 'HELD'] }, tallyMasterId: null, outcomeUnknown: false, voucherType: { in: renumbered, mode: 'insensitive' } }, { outcome: 'NOT_SENT', text: `Tally numbers ${renumbered.join(', ')} differently now: built again.` }, now);
      // 0.2.0 step 3-1 (D2-51): the jobs held for a type not known are released, or handed to a person when this read still lacks it;
      // one held after this read was asked waits for the next, asked now (askTypes asks once, when the stream is idle)
      const held = await this.queue.typesRead(db, conn, r.createdAt, now);
      if (held.released || held.toPerson) this.logger.log(`${r.companyId}: voucher types read, ${held.released} job(s) released, ${held.toPerson} to a person`);
      await this.queue.refreshHolds(db, conn, this.mapping.toData(await this.mapping.ensure(db, r.companyId)), now);
      if (held.waiting && !r.runId) await this.requests.askTypes(db, conn, now);
      return held.released + renumbered.length;
    });
    // What was released is built at once, in its own short steps, with the owners read before the lock (the scan would within a round)
    const fresh = released ? await this.connections.active(r.companyId) : null;
    if (fresh) await this.queue.buildWaiting(this.prisma, fresh, now);
  }

  /**
   * The opening bills (0.2.0 step 4-4, reads/opening-bills.ts): each part read by itself and written in its own transaction with its
   * takePart, so a part's bills are written once whatever pod reads it; the whole answer checked as it goes (an error or a cut-off answer is
   * asked again, another company's refused). Then, under the company's lock, the run is finished once and the jobs held for a bill Tally
   * now shows open are released; what was released is built at once, as after a types read.
   */
  private async openBills(r: TallyReadRequest, conn: TallyConnection, now: Date): Promise<void> {
    const run = await runOfRequest(this.prisma, r.id);
    let skipped = 0;
    if (run?.state === 'WAITING') {
      for await (const p of this.parts(r.id)) {
        if (p.body === null) continue;
        const read = readOpenBills(p.body);
        if (read.problem) return this.noAnswer(r, read.problem, now);
        if (read.company && read.company !== conn.tallyCompanyName) return this.refuse(r, `The export came from ${read.company}, not ${conn.tallyCompanyName}: nothing was read.`, now, 'WRONG_COMPANY');
        skipped += read.skipped + (read.truncated ? 1 : 0);
        await this.prisma.$transaction(async (db) => {
          if (await this.takePart(db, p.id, now, read.skipped || read.truncated ? `${read.skipped || 1} entries could not be read and were left out.` : null)) await storeOpenBills(db, run, read.bills, now);
        }, { timeout: 60_000 });
      }
    }
    const released = await this.locked(r.companyId, async (db) => {
      const res = await db.tallyReadRequest.updateMany({ where: { id: r.id, stagedAt: null }, data: { stagedAt: now } });
      if (!res.count) return 0;
      await db.tallyUpload.updateMany({ where: { requestId: r.id, parsedAt: null }, data: { parsedAt: now, body: null } });
      // Parts another pod read count too: their errors are on the uploads
      const bad = skipped || (await db.tallyUpload.count({ where: { requestId: r.id, error: { not: null } }, orderBy: { part: 'asc' }, take: PARTS_COUNTED }));
      const n = await finishOpenBills(db, this.queue, r, conn, bad, now);
      if (n >= 0) this.logger.log(`${r.companyId}: Tally's open bills read at cut-over, ${n} held job(s) released`);
      return Math.max(0, n);
    });
    const fresh = released ? await this.connections.active(r.companyId) : null;
    if (fresh) await this.queue.buildWaiting(this.prisma, fresh, now);
  }

  /**
   * What a fresh master list settles, in the same transaction: the units (each ERP unit to the Tally unit of the same name),
   * then the jobs that waited only for a unit; renames a person gave before any list existed are confirmed, or taken back
   * with the waiting jobs that froze them marked to be built again, so pre-flight sends those to a person before they reach
   * Tally. True: something was marked.
   */
  private async afterMasters(db: Db, companyId: string, now: Date, opts: { partial?: boolean } = {}): Promise<boolean> {
    const units = await this.mapping.applyTallyUnits(db, companyId);
    const unchecked = await db.tallyNameOverride.findMany({ where: { companyId, source: UNCHECKED_RENAME }, orderBy: { id: 'asc' }, take: 1000 });
    const conn = await this.connections.active(companyId, db);
    const notHeld: { kind: string; name: string }[] = [];
    const listed = new Map<string, boolean>();
    for (const o of unchecked) {
      const type = o.subjectKind === 'ITEM_NAME' ? 'STOCKITEM' : 'LEDGER';
      if (!listed.has(type)) listed.set(type, !!(await db.tallyMasterName.findFirst({ where: { companyId, type }, select: { name: true } })));
      if (!listed.get(type)) continue;
      const held = (await tallySpelling(db, companyId, type, [o.tallyName])).get(o.tallyName);
      if (held) await db.tallyNameOverride.update({ where: { id: o.id }, data: { source: 'RENAMED', tallyName: held } });
      // A read of some names only (by change number, 0.2.0 step 5-5) proves nothing of a name it does not show: the next whole list does
      else if (!opts.partial) {
        await db.tallyNameOverride.deleteMany({ where: { id: o.id } });
        notHeld.push({ kind: o.subjectKind, name: o.tallyName });
      }
    }
    if (notHeld.length) this.logger.warn(`${companyId}: ${notHeld.length} rename(s) given before Tally's list was read are not in Tally and were taken back`);
    if (!conn || (!units && !notHeld.length)) return false;
    let marked = 0;
    for (const n of notHeld) marked += await this.queue.rebuildFrozenName(db, conn, n.name, `Tally's master list has no "${n.name}": the name a person gave is taken back, and this job is checked again.`, now);
    if (units) {
      const freed = await this.queue.requeueCode(db, conn, 'UNKNOWN_UNIT', 'Tally’s units were read: in line again with the unit Tally holds.', now);
      if (freed.length) this.logger.log(`${companyId}: ${freed.length} job(s) held for a unit are built again`);
      marked += freed.length;
    }
    return marked > 0;
  }

  // ---------------------------------------------------------------------------
  // An export the connector could not make
  // ---------------------------------------------------------------------------

  /**
   * The connector's word for an export that was not made. Tally away, or office hours: it waits its turn again. Too large for an upload: a list is
   * asked again month by month, a window in halves, and bodies in halves. Tally stopped on it: never asked again by itself, and
   * it counts for the breaker (`onStopped`, the connector service's, in the same commit). Anything else: five tries, then a person.
   */
  async notMade(request: TallyReadRequest, code: string, error: string, now: Date, onStopped?: (db: Db) => Promise<void>): Promise<{ stopped: boolean }> {
    const text = error.slice(0, MAX_ERROR);
    return this.locked(request.companyId, async (db) => {
      const r = await db.tallyReadRequest.findUnique({ where: { id: request.id } });
      if (!r || r.state !== 'LEASED') return { stopped: false };
      if (AWAY.includes(code)) {
        await db.tallyReadRequest.updateMany({ where: { id: r.id, state: 'LEASED' }, data: { state: 'PENDING', leasedBy: null, leasedAt: null, exportId: null, error: text, notBefore: new Date(now.getTime() + READ_PAUSE_MS) } });
        return { stopped: false };
      }
      if (code === 'EXPORT_TOO_LARGE' && (await this.smaller(db, r, now))) return { stopped: false };
      const stopped = code === 'TALLY_STOPPED';
      const last = stopped || code === 'EXPORT_TOO_LARGE' || r.attempts + 1 >= MAX_READ_ATTEMPTS;
      await db.tallyReadRequest.updateMany({
        where: { id: r.id, state: 'LEASED' },
        data: last ? { state: 'FAILED', error: text, doneAt: now, stagedAt: now, attempts: { increment: 1 } } : { state: 'PENDING', leasedBy: null, leasedAt: null, exportId: null, error: text, attempts: { increment: 1 }, notBefore: new Date(now.getTime() + READ_PAUSE_MS) },
      });
      if (last) await this.gaveUp(db, r, stopped ? 'Tally stopped while it made this export: it is not asked for again by itself.' : `The export could not be made: ${text}`, code, now);
      // 0.2.0 step 5-4: nor is any read of its kind, until a person turns the kind back on (the read templates)
      if (stopped) await this.requests.suspect(db, r, `Tally stopped while it made this export (read ${r.id} of ${r.companyId}).`, now);
      if (stopped) await onStopped?.(db);
      return { stopped };
    });
  }

  /** A smaller question for the same answer. False when it cannot be made smaller. */
  private async smaller(db: Db, r: TallyReadRequest, now: Date): Promise<boolean> {
    const conn = await this.connections.active(r.companyId, db);
    if (!conn || conn.epoch !== r.epoch || conn.mode !== r.mode) return false;
    const done = { state: 'FAILED' as const, doneAt: now, stagedAt: now };
    if (r.kind === 'EXPORT_LIST_BY_TYPE') {
      const p = r.params as { voucherType: string; month?: string };
      const run = r.runId ? await db.tallyNightlyRun.findUnique({ where: { id: r.runId }, select: { id: true, inBudget: true } }) : null;
      if (p.month || !run) return false;
      await db.tallyReadRequest.updateMany({ where: { id: r.id }, data: { ...done, error: SPLIT_BY_MONTH } });
      await this.nightly.askMonths(db, conn, run, p.voucherType, now);
      return true;
    }
    // The history check is one answer; the connector cuts an answer between vouchers, so this is one voucher over the limit: a person's
    if (r.reason === 'HISTORY') return false;
    if (r.kind === 'EXPORT_VOUCHERS_BY_MASTERIDS') {
      const p = r.params as { ids: number[]; check?: number[]; before?: boolean; after?: boolean };
      const ids = this.requests.checkedBy(p);
      // The witnesses go with each half
      const also = p.ids.filter((i) => !ids.includes(i));
      if (ids.length < 2) return false;
      await db.tallyReadRequest.updateMany({ where: { id: r.id }, data: { ...done, error: 'Asked again in halves: larger than an upload may be.' } });
      const mid = Math.ceil(ids.length / 2);
      for (const half of [ids.slice(0, mid), ids.slice(mid)]) {
        const next = await this.requests.ask(db, r, { kind: r.kind, params: p.check ? { ...p, ids: [...half, ...also], check: half } : { ids: half }, reason: r.reason, priority: r.priority, inBudget: r.inBudget, cursorId: r.cursorId });
        await db.tallyWantedBody.updateMany({ where: { requestId: r.id, masterId: { in: half.map((i) => BigInt(i)) } }, data: { requestId: next.id } });
      }
      return true;
    }
    if (r.kind === 'EXPORT_ALTERED_WINDOW' && r.cursorId) {
      const p = r.params as { after: number; upTo: number; full: boolean };
      // Whole vouchers first become light rows; light rows become half the window
      if (!p.full && p.upTo - p.after < 2) return false;
      const upTo = p.full ? p.upTo : p.after + Math.ceil((p.upTo - p.after) / 2);
      await db.tallyReadRequest.updateMany({ where: { id: r.id }, data: { ...done, error: 'Asked again smaller: larger than an upload may be.' } });
      const next = await this.requests.ask(db, r, { kind: r.kind, params: { after: p.after, upTo, full: false }, reason: r.reason, priority: r.priority, inBudget: r.inBudget, cursorId: r.cursorId });
      await db.tallyPullCursor.updateMany({ where: { id: r.cursorId, runId: r.id }, data: { runId: next.id, upper: BigInt(upTo) } });
      return true;
    }
    return false;
  }

  // ---------------------------------------------------------------------------
  // Asking for reads
  // ---------------------------------------------------------------------------

  /** The scan's round, while the connector is connected: changes not read yet, and once a day the names and the voucher types. */
  async schedule(conn: TallyConnection, now = new Date()) {
    if (!this.connections.connectorAlive(conn, now) || conn.breakerAt) return;
    await withCompanyLock(this.prisma, conn.companyId, async (db) => {
      const fresh = await db.tallyConnection.findUnique({ where: { id: conn.id } });
      if (!fresh || fresh.status !== 'ACTIVE') return;
      await this.requests.askChanges(db, fresh, now);
      await this.nightly.paced(db, fresh, now);
      // 0.2.0 step 5-5: masters by change number (a window the counter's report could not ask for: paced, or a push in hand), and the next
      // chunk of the weekly outstanding check, off hours
      if (hasKind(fresh, 'EXPORT_MASTERS_ALTERED')) await this.requests.askMasterChanges(db, fresh, now);
      await this.balances.askDue(db, fresh, now);
      for (const [stream, ask] of [['MASTERS', 'askMasters'], ['TYPES', 'askTypes']] as const) {
        const cur = await this.requests.cursor(db, fresh, stream);
        const age = cur.lastAt ? now.getTime() - cur.lastAt.getTime() : Infinity;
        // Once a day, outside the office hours; in them only when the night was missed. A change of a name not read yet: in the budget
        const daily = age >= 2 * DAILY_MS || (age >= DAILY_MS && !this.requests.inOfficeHours(now));
        // 0.2.0 step 3-1: a job held for a voucher type not read yet asks for the types (in the budget: a short list, and it waits for it)
        const typeWait = stream === 'TYPES' && (await this.queue.waitsForTypes(db, fresh));
        if (daily || typeWait || (cur.movedAt && this.requests.mayScan(cur, now, await this.requests.p95Of(db, fresh.mode, stream === 'MASTERS' ? 'EXPORT_MASTERS' : 'EXPORT_VOUCHER_TYPES')))) await this.requests[ask](db, fresh, now);
      }
      // Tally, open, gives no change counter: nothing it changes can be read. Parked with the alert, until it gives one
      if (fresh.noCounterSince && now.getTime() - fresh.noCounterSince.getTime() >= NO_COUNTER_MS) await this.requests.park(db, (await this.requests.cursor(db, fresh, 'CHANGES', '', fresh.vchCounter ?? BigInt(0))).id, NO_COUNTER, now);
    }, { wait: false });
    // Once a week, off hours: every customer's and supplier's ledger due for its balance (read page by page, no lock held)
    await this.balances.markWeek(conn, now).catch((err) => this.logger.warn(`${conn.companyId}: the weekly outstanding check was not set going: ${(err as Error).message}`));
    await this.pull.work(conn, now);
  }

  /**
   * The scan's recovery: requests whose parts were all uploaded but never read (a pod stopped), and old finished requests
   * removed a page at a time.
   */
  async sweep(now = new Date()) {
    // Leases that ran out with no answer: their kinds are suspect (0.2.0 step 5-4), whether or not a connector asks for work meanwhile
    await this.requests.lateReads(this.prisma, now);
    const left =await this.prisma.tallyReadRequest.findMany({ where: { state: 'DONE', stagedAt: null }, orderBy: { createdAt: 'asc' }, take: 50, select: { id: true } });
    for (const r of left) {
      try {
        await this.process(r.id, now);
      } catch (err) {
        this.logger.warn(`Upload ${r.id} not read yet: ${(err as Error).message}`);
      }
    }
    // Finished long ago. One still waited for is never removed: its cursor waits for it
    const old = await this.prisma.tallyReadRequest.findMany({ where: { runId: null, state: { in: ['DONE', 'FAILED'] }, stagedAt: { not: null }, createdAt: { lt: new Date(now.getTime() - KEEP_REQUESTS_MS) } }, orderBy: { createdAt: 'asc' }, take: PRUNE_REQUESTS, select: { id: true } });
    if (old.length) await this.prisma.tallyReadRequest.deleteMany({ where: { id: { in: old.map((o) => o.id) } } });
  }
}
