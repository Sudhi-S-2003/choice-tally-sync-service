import { ConflictException, Injectable, Logger, NotFoundException } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Prisma, TallyConnection, TallyJob, TallyNightlyRun, TallyPullCursor, TallyReadRequest } from '@prisma/client';
import { ERROR_CODES } from '../../../common/constants/business.constants';
import { RequestUser } from '../../../common/decorators/current-user.decorator';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { AlertsService } from '../alerts/alerts.service';
import { TALLY_AUDIT, TallyAuditService } from '../audit/tally-audit.service';
import { ConnectionsService } from '../connections/connections.service';
import { round2, round3 } from '../domain/calc';
import { Names } from '../domain/mapping';
import { causeKey, CauseTally, isClean, monthsBetween, nightCheckFrom, NightlyItemRow, NightlyPartyRow, NightlyVoucherRow } from '../domain/reconcile';
import { OPEN_DIFFERENCE_STATES, PENDING_STATES, TILE_ROWS } from '../domain/rules';
import type { CustomerRow, GodownRow, ItemRow, SupplierRow } from '../domain/types';
import { ParsedVoucher } from '../domain/xml';
import { MappingService, spellingOf } from '../mapping/mapping.service';
import { QueueService } from '../queue/queue.service';
import { withCompanyLock } from '../queue/company-lock';
import { addDays, addMonths, businessDateOf, businessToday, fromDbDate, startOfBusinessDay, toDbDate } from '../../../common/utils/date.util';
import { DayTotalsService } from '../pull/day-totals.service';
import { FIRST_DAY, LAST_DAY } from '../pull/period';
import { PullRequestsService } from '../pull/requests.service';
import { auditNumberGaps, gapText } from '../pull/number-gaps';
import { ReconcileService } from '../reads/reconcile.service';
import { OwnerReaderService, PAGE } from '../sources/owner-reader.service';
import { parsedOf } from './presenters';
import { NIL_UUID } from '../../../common/utils/uuidv7.util';

type Db = Prisma.TransactionClient;
type Actor = RequestUser | { id: string; roleCode?: string | null };

/** Vouchers compared by day for the last 31 days; balances and quantities from the sync start (README decision 14, approved). */
const WINDOW_DAYS = 31;
/** A run a person asked for waits for Tally's lists this long, then fails with the reason. */
const MAX_WAIT_MS = 2 * 60 * 60 * 1000;
/** The night's own run waits on (the Tally PC may be off at night): said once after this long, given up after a week. */
const LATE_MS = 3 * 24 * 60 * 60 * 1000;
const GIVE_UP_MS = 7 * 24 * 60 * 60 * 1000;
/** What a run whose lists are late is called in the house alert. */
const UNFINISHED = 'NIGHT_CHECK_UNFINISHED';
/** A run whose lists are in is worked to the end; one that is still not at its end by the next morning is given up. */
const MAX_WORK_MS = 12 * 60 * 60 * 1000;
/** Only the latest runs per company are kept (business logic section 12). */
const KEEP_RUNS = 30;
/** The run's own lists are capped so one row stays a reasonable size. */
const MAX_ROWS = 2000;
/** After a restore, a change this near the counter first heard may be one that was made since: it is looked for only where the lists show its date. */
const FLOOR_MARGIN = BigInt(100);
/** Links checked against the stage, and jobs and differences read for the causes, in one statement. */
const LINKS_PAGE = 1000;
const CAUSE_PAGE = 500;
const PRUNE_BATCH = 100;
/** A company has some tens of voucher types; a run asks for one list per type, or per type and month. */
const MAX_TYPES = 500;
const MAX_REQUESTS = 5000;
/** One pod works a report out at a time; another may once this passes. */
const REPORT_CLAIM_MS = 10 * 60 * 1000;
const SYSTEM = 'system';

/** Coverage of a run's lists: every date Tally listed (null), or the months asked of a type over TILE_ROWS. By lower-case type name. */
type Coverage = Map<string, Set<string> | null>;

export interface RunOptions {
  /** RESTORE: Tally's counters went back, so everything is listed again at once (P4 5.5). */
  reason?: 'NIGHTLY' | 'RESTORE';
  /** The lists may be made in office hours: a person asked, or a restore. */
  inBudget?: boolean;
}

/**
 * The nightly check (business logic section 12, P4 section 6). A run asks Tally for its voucher types, then for a light list of
 * every type (month by month when a type holds over TILE_ROWS), one request at a time. The lists land in the stage
 * (tally_listing_rows): what differs is read whole and compared by the pull worker (pull.service.ts), what Tally no longer holds
 * is found by an anti-join on the stage, the dirty days are counted again, and balances are sums of day rows. Nothing here holds
 * the history in memory, and no list of ids goes to the database as bind values (faults F16, F18).
 *
 * Runs at 02:30 India time after the sweep (once across pods, under an advisory lock), on POST /tally/nightly, and at once when
 * Tally's counters went back. Only the latest 30 runs are kept.
 */
@Injectable()
export class NightlyService {
  private readonly logger = new Logger(NightlyService.name);
  /** What becomes of a night check the night did not finish: PACED goes on in office hours, WAIT waits for the next night. */
  private readonly missedNight: 'PACED' | 'WAIT';

  constructor(
    private readonly prisma: PrismaService,
    private readonly connections: ConnectionsService,
    private readonly audit: TallyAuditService,
    private readonly reconcile: ReconcileService,
    private readonly owners: OwnerReaderService,
    private readonly mapping: MappingService,
    private readonly requests: PullRequestsService,
    private readonly totals: DayTotalsService,
    private readonly queue: QueueService,
    private readonly alerts: AlertsService,
    config: ConfigService,
  ) {
    this.missedNight = config.get<string>('TALLY_MISSED_NIGHT', 'PACED').trim().toUpperCase() === 'WAIT' ? 'WAIT' : 'PACED';
  }

  // ---------------------------------------------------------------------------
  // Starting and giving up
  // ---------------------------------------------------------------------------

  /**
   * POST /tally/nightly: a run now. A person asked, so its lists may be made in office hours too. When the night's own run still
   * waits for the evening (Tally was closed at night), it is that run that goes on now.
   */
  async start(companyId: string, user: Actor, now = new Date()) {
    const conn = await this.connections.active(companyId);
    if (!conn) throw new NotFoundException({ error: ERROR_CODES.CONNECTION_NOT_FOUND, message: 'No connection is paired for this company.' });
    const res = await withCompanyLock(this.prisma, companyId, async (db) => (await this.create(db, conn, user, now, { inBudget: true })) ?? this.now(db, conn, user, now), { wait: true, refuseWhenBusy: true });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The queue is busy: try again in a moment.' });
    if (!res.value) throw new ConflictException({ error: ERROR_CODES.NIGHTLY_RUNNING, message: 'A nightly check is already waiting for Tally.' });
    return res.value;
  }

  /** The waiting run's reads that wait for the end of the office hours are let through. Null when none does. */
  private async now(db: Db, conn: TallyConnection, user: Actor, at: Date) {
    if (!this.requests.inOfficeHours(at)) return null;
    const run = await db.tallyNightlyRun.findFirst({ where: { companyId: conn.companyId, mode: conn.mode, state: 'WAITING_FOR_TALLY' }, orderBy: { at: 'desc' } });
    if (!run) return null;
    if (run.inBudget) return null;
    await db.tallyNightlyRun.update({ where: { id: run.id }, data: { inBudget: true } });
    const res = await db.tallyReadRequest.updateMany({ where: { runId: run.id, state: { in: ['PENDING', 'LEASED'] } }, data: { inBudget: true } });
    await this.audit.log(db, conn.companyId, user, TALLY_AUDIT.NIGHTLY, 'The waiting check with Tally was asked for now, in office hours.', { runId: run.id });
    return { runId: run.id, state: run.state, requests: res.count };
  }

  /**
   * The scheduled run, after the 02:30 sweep: once per company and Indian day, whichever pod gets there first (the company's lock).
   * Null when it already ran today or a run is waiting.
   */
  async startScheduled(conn: TallyConnection, now = new Date()) {
    const res = await withCompanyLock(this.prisma, conn.companyId, async (db) => {
      // Today on the business zone's clock, and the instant it started there (date.util): never a fixed offset
      const dayStart = startOfBusinessDay(businessToday(undefined, now));
      if (await db.tallyNightlyRun.findFirst({ where: { companyId: conn.companyId, mode: conn.mode, by: SYSTEM, at: { gte: dayStart } }, select: { id: true } })) return null;
      return this.create(db, conn, { id: SYSTEM }, now, {});
    }, { wait: true });
    return res.ran ? res.value : null;
  }

  /** A run and its first request. No connector: saved FAILED at once. Null when a run is already waiting. */
  async create(db: Db, conn: TallyConnection, user: Actor, now: Date, opts: RunOptions) {
    const companyId = conn.companyId;
    const waiting = await db.tallyNightlyRun.findFirst({ where: { companyId, mode: conn.mode, state: 'WAITING_FOR_TALLY' }, orderBy: { at: 'desc' } });
    // One begun before the pairing changed, or Tally went back, will get no list: it gives way
    if (waiting && waiting.epoch !== conn.epoch) await this.fail(db, waiting, 'The connection changed while the check waited for Tally.', now);
    else if (waiting) return null;
    const windowFrom = addDays(businessToday(undefined, now), -(WINDOW_DAYS - 1));
    const empty = { compared: {}, vouchers: [], parties: [], items: [] } as const;
    // The night's own run waits for the connector; a person is told at once
    const waits = opts.reason === 'RESTORE' || (user.id === SYSTEM && !!conn.clientId);
    if (!waits && !this.connections.connectorAlive(conn, now)) {
      const r = await db.tallyNightlyRun.create({ data: { companyId, mode: conn.mode, epoch: conn.epoch, state: 'FAILED', by: user.id, at: now, windowFrom: toDbDate(windowFrom), ...empty, failedReason: 'No connector connected.', finishedAt: now } });
      await this.audit.log(db, companyId, user, TALLY_AUDIT.NIGHTLY, 'Nightly check could not start: no connector connected.', { runId: r.id });
      await this.prune(db, companyId);
      return { runId: r.id, state: r.state, requests: 0 };
    }
    const r = await db.tallyNightlyRun.create({ data: { companyId, mode: conn.mode, epoch: conn.epoch, state: 'WAITING_FOR_TALLY', by: user.id, at: now, windowFrom: toDbDate(windowFrom), ...empty, compared: { reason: opts.reason ?? 'NIGHTLY' }, inBudget: !!opts.inBudget } });
    const cur = await this.requests.cursor(db, conn, 'NIGHT_LIST');
    // An earlier run's rows not all cleared yet: they go now, so none is left that no cursor names
    if (cur.runId && cur.state === 'CLEAN') await db.tallyListingRow.deleteMany({ where: { runId: cur.runId } });
    await db.tallyPullCursor.updateMany({ where: { id: cur.id }, data: { state: 'WAITING', runId: r.id, page: BigInt(0), upper: null, rows: 0, skipped: 0, lastAt: now, parkedAt: null, alertedAt: null, attempts: 0, lastErrorCode: null } });
    await this.requests.ask(db, conn, { kind: 'EXPORT_VOUCHER_TYPES', params: {}, reason: 'NIGHTLY', priority: 'HEAVY', inBudget: !!opts.inBudget, runId: r.id, cursorId: cur.id });
    return { runId: r.id, state: r.state, requests: 1 };
  }

  /**
   * A run that has waited too long (called by the scan each round). One a person asked for fails after 2 hours, with the reason. The
   * night's own, and a restore's, wait on: the house alert once after three days, given up after a week.
   */
  async expire(now = new Date()) {
    const stale = await this.prisma.tallyNightlyRun.findMany({ where: { state: 'WAITING_FOR_TALLY', at: { lt: new Date(now.getTime() - MAX_WAIT_MS) } }, orderBy: { at: 'asc' }, take: 20 });
    for (const r of stale) {
      // Its lists are in and being compared: only a run still waiting for Tally gives up, or one whose work parked
      const cur = await this.prisma.tallyPullCursor.findFirst({ where: { runId: r.id, stream: 'NIGHT_LIST', tile: '' } });
      const since = cur?.lastAt && cur.lastAt > r.at ? cur.lastAt : r.at;
      if (cur && cur.state !== 'WAITING' && !cur.parkedAt && now.getTime() - since.getTime() < MAX_WORK_MS) continue;
      const age = now.getTime() - r.at.getTime();
      if (r.by !== SYSTEM) await this.prisma.$transaction((db) => this.fail(db, r, 'Tally did not send every list within 2 hours.', now));
      else if (age >= GIVE_UP_MS) await this.prisma.$transaction((db) => this.fail(db, r, 'Tally did not send every list within 7 days.', now));
      else if (age >= LATE_MS && !r.alertedAt) {
        await this.prisma.$transaction(async (db) => {
          const res = await db.tallyNightlyRun.updateMany({ where: { id: r.id, alertedAt: null }, data: { alertedAt: now } });
          if (res.count) await this.alerts.late(db, r, UNFINISHED, now);
        });
      }
    }
  }

  /**
   * A night check the night did not finish goes on in office hours (TALLY_MISSED_NIGHT=PACED): one more of its lists, when it has
   * none under way, at the pace of any scan and after every other: no job or look-up waits, every change heard of is read, nothing
   * stopped, and Tally answers as it should. The next night takes over what is left. Called by the scan, under the company's lock.
   */
  async paced(db: Db, conn: TallyConnection, now: Date): Promise<boolean> {
    if (this.missedNight !== 'PACED' || !this.requests.inOfficeHours(now)) return false;
    if (conn.breakerAt || conn.heldCode || conn.recheckSince || !conn.tallyReachable || !conn.companyOpen || conn.backup || conn.wrongCompany || conn.tallyTrouble === 'SLOW') return false;
    const { companyId, mode, epoch } = conn;
    const run = await db.tallyNightlyRun.findFirst({ where: { companyId, mode, state: 'WAITING_FOR_TALLY' }, orderBy: { at: 'desc' } });
    // Its night is over
    if (!run || run.epoch !== epoch || run.at >= this.requests.officeStart(now)) return false;
    if (await db.tallyReadRequest.findFirst({ where: { runId: run.id, OR: [{ state: 'LEASED' }, { state: 'PENDING', inBudget: true }, { state: 'DONE', stagedAt: null }] }, select: { id: true } })) return false;
    const next = await db.tallyReadRequest.findFirst({ where: { runId: run.id, state: 'PENDING', inBudget: false }, orderBy: [{ createdAt: 'asc' }, { id: 'asc' }], select: { id: true } });
    if (!next || !(await this.inStep(db, conn)) || (await this.requests.lookUpWaits(db, conn))) return false;
    const changes = await this.requests.cursor(db, conn, 'CHANGES', '', conn.vchCounter ?? BigInt(0));
    const main = await this.requests.cursor(db, conn, 'NIGHT_LIST');
    if (changes.state !== 'IDLE' || !this.requests.mayScan(changes, now, await this.requests.p95Of(db, mode, 'EXPORT_ALTERED_WINDOW')) || !this.requests.mayScan(main, now, await this.requests.p95Of(db, mode, 'EXPORT_LIST_BY_TYPE'))) return false;
    if (await db.tallyJob.findFirst({ where: { companyId, mode, state: { in: ['QUEUED', 'SENDING'] }, OR: [{ nextAttemptAt: null }, { nextAttemptAt: { lte: now } }] }, select: { id: true } })) return false;
    await db.tallyReadRequest.updateMany({ where: { id: next.id, state: 'PENDING' }, data: { inBudget: true } });
    await db.tallyPullCursor.updateMany({ where: { id: main.id }, data: { lastAt: now } });
    return true;
  }

  /** Every change of Tally's heard of has been read, the bodies wanted for it too. */
  private async inStep(db: Db, conn: TallyConnection): Promise<boolean> {
    const cur = await db.tallyPullCursor.findUnique({ where: { companyId_mode_epoch_stream_tile: { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, stream: 'CHANGES', tile: '' } }, select: { position: true } });
    if (cur && conn.vchCounter != null && cur.position < conn.vchCounter) return false;
    return !(await db.tallyWantedBody.findFirst({ where: { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, reason: 'CHANGES' }, select: { masterId: true } }));
  }

  /** A list the run needs cannot be made: the run fails now, with the reason. */
  async failForExport(db: Db, runId: string, reason: string, now = new Date()) {
    const run = await db.tallyNightlyRun.findUnique({ where: { id: runId } });
    if (run?.state === 'WAITING_FOR_TALLY') await this.fail(db, run, reason, now);
  }

  async fail(db: Db, run: Pick<TallyNightlyRun, 'id' | 'companyId' | 'mode' | 'epoch' | 'by' | 'state'>, reason: string, now: Date) {
    const res = await db.tallyNightlyRun.updateMany({ where: { id: run.id, state: 'WAITING_FOR_TALLY' }, data: { state: 'FAILED', failedReason: reason, finishedAt: now } });
    if (!res.count) return;
    await db.tallyReadRequest.updateMany({ where: { runId: run.id, state: { in: ['PENDING', 'LEASED'] } }, data: { state: 'FAILED', error: reason.slice(0, 200), doneAt: now } });
    const ids = (await db.tallyReadRequest.findMany({ where: { runId: run.id }, orderBy: { id: 'asc' }, take: MAX_REQUESTS, select: { id: true } })).map((x) => x.id);
    await db.tallyUpload.updateMany({ where: { requestId: { in: ids }, parsedAt: null }, data: { body: null, parsedAt: now, error: reason.slice(0, 200) } });
    // The stage rows go a page at a time; the tiles stand where they were
    await db.tallyPullCursor.updateMany({ where: { runId: run.id, tile: { not: '' } }, data: { state: 'IDLE' } });
    await db.tallyPullCursor.updateMany({ where: { runId: run.id, tile: '' }, data: { state: 'CLEAN' } });
    await this.audit.log(db, run.companyId, { id: run.by }, TALLY_AUDIT.NIGHTLY, `Nightly check failed: ${reason}`, { runId: run.id });
    if (run.by === SYSTEM) await this.sayLate(db, run, now);
    await this.prune(db, run.companyId);
  }

  /** The night's check failed, and none was finished for three days: the house alert, once in three days. Deletions are not found meanwhile. */
  private async sayLate(db: Db, run: Pick<TallyNightlyRun, 'id' | 'companyId' | 'mode' | 'epoch'>, now: Date) {
    const of = { companyId: run.companyId, mode: run.mode };
    const done = await db.tallyNightlyRun.findFirst({ where: { ...of, state: 'DONE' }, orderBy: { at: 'desc' }, select: { at: true } });
    const since = done ?? (await db.tallyNightlyRun.findFirst({ where: of, orderBy: { at: 'asc' }, select: { at: true } }));
    const ago = new Date(now.getTime() - LATE_MS);
    if (!since || since.at > ago || (await db.tallyNightlyRun.findFirst({ where: { ...of, alertedAt: { gt: ago } }, select: { id: true } }))) return;
    await db.tallyNightlyRun.update({ where: { id: run.id }, data: { alertedAt: now } });
    await this.alerts.late(db, run, UNFINISHED, now);
  }

  // ---------------------------------------------------------------------------
  // The lists
  // ---------------------------------------------------------------------------

  /** Tally's voucher types are in: one list per type, or per type and month when the last list of it held over TILE_ROWS. */
  async askLists(db: Db, conn: TallyConnection, types: Request, now: Date) {
    const run = await db.tallyNightlyRun.findUnique({ where: { id: types.runId! } });
    if (!run || run.state !== 'WAITING_FOR_TALLY') return;
    const rows = await db.tallyVoucherType.findMany({ where: { companyId: conn.companyId, runId: types.id }, orderBy: { nameKey: 'asc' }, take: MAX_TYPES, select: { name: true } });
    if (!rows.length) return this.fail(db, run, 'Tally listed no voucher types.', now);
    for (const t of rows) {
      const tile = await this.requests.cursor(db, conn, 'NIGHT_LIST', t.name);
      if (tile.rows > TILE_ROWS) await this.askMonths(db, conn, run, t.name, now);
      else await this.askTile(db, conn, run, t.name, null, now);
    }
  }

  /** A type too large to list at once: each month still checked (nightCheckFrom) to the month after this one. */
  async askMonths(db: Db, conn: TallyConnection, run: Pick<TallyNightlyRun, 'id' | 'inBudget'>, voucherType: string, now: Date) {
    const today = businessToday(undefined, now);
    for (const month of monthsBetween(nightCheckFrom(businessDateOf(conn.syncStart), today), addMonths(today, 1))) await this.askTile(db, conn, run, voucherType, month, now);
  }

  /** In budget by the run's own word, never by the read that led to it: one list let through in office hours lets no other through. */
  private async askTile(db: Db, conn: TallyConnection, run: Pick<TallyNightlyRun, 'id' | 'inBudget'>, voucherType: string, month: string | null, now: Date) {
    const tile = await this.requests.cursor(db, conn, 'NIGHT_LIST', month ? `${voucherType}|${month}` : voucherType);
    await db.tallyPullCursor.updateMany({ where: { id: tile.id }, data: { state: 'WAITING', runId: run.id, lastAt: now } });
    await this.requests.ask(db, conn, { kind: 'EXPORT_LIST_BY_TYPE', params: { voucherType, ...(month ? { month } : {}) }, reason: 'NIGHTLY', priority: 'HEAVY', inBudget: run.inBudget, runId: run.id, cursorId: tile.id });
  }

  /** A list is in the stage. When it was the run's last, the rows are compared. */
  async listStaged(db: Db, request: Pick<TallyReadRequest, 'id' | 'runId' | 'cursorId' | 'ms'>, rows: number, skipped: number, now = new Date()) {
    if (request.cursorId) await db.tallyPullCursor.updateMany({ where: { id: request.cursorId, runId: request.runId }, data: { state: 'IDLE', rows, skipped, lastMs: request.ms ?? null } });
    // The pace of the next one in office hours, and since when the run has had all its lists
    await db.tallyPullCursor.updateMany({ where: { runId: request.runId, stream: 'NIGHT_LIST', tile: '' }, data: { lastAt: now, ...(request.ms != null ? { lastMs: request.ms } : {}) } });
    const left = await db.tallyReadRequest.findFirst({ where: { runId: request.runId, id: { not: request.id }, OR: [{ state: { in: ['PENDING', 'LEASED'] } }, { state: 'DONE', stagedAt: null }] }, select: { id: true } });
    if (!left) await db.tallyPullCursor.updateMany({ where: { runId: request.runId, stream: 'NIGHT_LIST', tile: '', state: 'WAITING' }, data: { state: 'STAGED', page: BigInt(0), upper: null } });
  }

  // ---------------------------------------------------------------------------
  // What Tally no longer holds (P4 6.1): an anti-join on the stage
  // ---------------------------------------------------------------------------

  /**
   * One page of links against the run's lists. A link is missing when a whole run does not list its voucher, and only for dates
   * the lists cover: a list covering fewer dates proves nothing for the others. A voucher read or sent after the run began may
   * be newer than its list, so it is left alone. `upper` null: this epoch's links; else the older epoch whose links are looked
   * at, after a restore, by reference (or all of master id, type, number and date), which gives the console's "sent and not in
   * Tally now". Every run does that until one has done it whole (priorToCheck). What was sent after the backup was made, its
   * change number above the counter Tally went back to, is gone by that alone, whatever dates the lists hold: a backup has
   * nothing dated after it. False: it waits for the changes heard of to be read.
   */
  async missingStep(db: Db, cur: TallyPullCursor, conn: TallyConnection, now: Date): Promise<boolean> {
    const run = await this.runOf(db, cur);
    if (!run) return this.go(db, cur, 'CLEAN');
    const coverage = await this.coverage(db, run);
    // A list that could not be read whole, or a type not listed at all: nothing is called missing
    if (!coverage) return this.go(db, cur, 'TOTALS', conn, now);
    // Lists made hours apart can both miss a voucher moved to another type between them: what changed since is read first, and a
    // voucher read after the run began is left alone
    if (!(await this.inStep(db, conn))) return false;
    const { companyId, mode } = conn;
    const prior = cur.upper != null;
    const epoch = prior ? Number(cur.upper) : conn.epoch;
    const rows = prior
      ? await db.$queryRaw<MissingRow[]>`/* missing-prior */
          WITH page AS (
            SELECT l.id, l."masterId", l."alterId", l.date, l."voucherType", l.number, l."remoteId", l.deleted, l."lastReadAt" FROM tally_voucher_links l
             WHERE (l."companyId", l.mode, l.epoch, l."masterId") > (${companyId}, ${mode}::"TallyMode", ${epoch}::int, ${cur.page}::bigint)
               AND (l."companyId", l.mode, l.epoch) <= (${companyId}, ${mode}::"TallyMode", ${epoch}::int)
             ORDER BY l."companyId", l.mode, l.epoch, l."masterId" LIMIT ${LINKS_PAGE}::int),
          last AS (SELECT MAX("masterId") AS last, COUNT(*)::int AS n FROM page)
          SELECT p.id, p."masterId", p."alterId", p.date, p."voucherType", p.deleted, p."lastReadAt", last.last, last.n FROM last LEFT JOIN page p
              ON NOT p.deleted AND NOT EXISTS (
                   SELECT 1 FROM tally_listing_rows r WHERE r."runId" = ${run.id}::uuid AND p."remoteId" IS NOT NULL AND r."remoteId" = p."remoteId")
             AND NOT EXISTS (
                   SELECT 1 FROM tally_listing_rows r WHERE r."runId" = ${run.id}::uuid AND p."remoteId" IS NULL AND r."masterId" = p."masterId"
                      AND lower(r."voucherType") = lower(p."voucherType") AND r.number IS NOT DISTINCT FROM p.number AND r.date = p.date)`
      : await db.$queryRaw<MissingRow[]>`/* missing-page */
          WITH page AS (
            SELECT l.id, l."masterId", l."alterId", l.date, l."voucherType", l.deleted, l."lastReadAt" FROM tally_voucher_links l
             WHERE (l."companyId", l.mode, l.epoch, l."masterId") > (${companyId}, ${mode}::"TallyMode", ${epoch}::int, ${cur.page}::bigint)
               AND (l."companyId", l.mode, l.epoch) <= (${companyId}, ${mode}::"TallyMode", ${epoch}::int)
             ORDER BY l."companyId", l.mode, l.epoch, l."masterId" LIMIT ${LINKS_PAGE}::int),
          last AS (SELECT MAX("masterId") AS last, COUNT(*)::int AS n FROM page)
          SELECT p.id, p."masterId", p."alterId", p.date, p."voucherType", p.deleted, p."lastReadAt", last.last, last.n FROM last LEFT JOIN page p
              ON NOT p.deleted AND NOT EXISTS (SELECT 1 FROM tally_listing_rows r WHERE r."runId" = ${run.id}::uuid AND r."masterId" = p."masterId")`;
    const n = rows[0]?.n ?? 0;
    const last = rows[0]?.last ?? null;
    const syncDay = businessDateOf(conn.syncStart);
    // A closed year is left out, but not after a restore: what Tally lost is told whatever its date
    const from = prior ? syncDay : nightCheckFrom(syncDay, businessDateOf(run.at));
    const floor = prior && conn.epochFloor != null ? BigInt(conn.epochFloor) : null;
    const before = ((run.compared as { outside?: Outside } | null)?.outside ?? { notShown: 0, unsure: 0 }) as Outside;
    const outside = { ...before };
    let found = 0;
    for (const r of rows) {
      if (!r.id || r.deleted || r.lastReadAt! >= run.at) continue;
      const date = fromDbDate(r.date!);
      if (date < from) continue;
      const lost = floor != null && BigInt(r.alterId!) > floor;
      if (!lost && !this.covers(coverage, r.voucherType!, date)) {
        // Dates the period open in Tally does not show: nothing is concluded, and it is said
        if (date < coverage.from || date > coverage.to) {
          if (!prior) outside.notShown += 1;
          else if (floor == null || BigInt(r.alterId!) > floor - FLOOR_MARGIN) outside.unsure += 1;
        }
        continue;
      }
      const link = await db.tallyVoucherLink.findUnique({ where: { id: r.id } });
      if (link && !link.deleted) found += await this.reconcile.missing(db, conn, link, prior ? 'RESTORE' : 'NIGHTLY', now);
    }
    if (found) await db.tallyNightlyRun.updateMany({ where: { id: run.id }, data: { newDifferences: { increment: found } } });
    if (outside.notShown !== before.notShown || outside.unsure !== before.unsure) await db.tallyNightlyRun.updateMany({ where: { id: run.id }, data: { compared: { ...(run.compared as object), outside } } });
    if (n >= LINKS_PAGE && last != null) {
      await db.tallyPullCursor.updateMany({ where: { id: cur.id }, data: { page: BigInt(last) } });
      return true;
    }
    const nextEpoch = prior ? epoch + 1 : 0;
    if (conn.priorToCheck && nextEpoch < conn.epoch) {
      await db.tallyPullCursor.updateMany({ where: { id: cur.id }, data: { page: BigInt(0), upper: BigInt(nextEpoch) } });
      return true;
    }
    // Every list was whole, and every voucher known of was looked for: what was deleted in Tally before the run began is found. With
    // vouchers dated outside what Tally listed, only that span is
    const listed = coverage.from <= coverage.to;
    await db.tallyConnection.updateMany({
      where: { id: conn.id },
      data: {
        ...(outside.notShown ? (listed ? { deletionsFrom: toDbDate(coverage.from), deletionsUpTo: toDbDate(coverage.to) } : {}) : listed ? { deletionsTo: toDbDate(businessDateOf(run.at)), deletionsFrom: null, deletionsUpTo: null } : {}),
        ...(conn.priorToCheck && !outside.unsure ? { priorToCheck: false } : {}),
      },
    });
    return this.go(db, cur, 'TOTALS', conn, now);
  }

  private async go(db: Db, cur: TallyPullCursor, state: 'TOTALS' | 'CLEAN', conn?: TallyConnection, now?: Date): Promise<true> {
    await this.next(db, cur, state, conn, now);
    return true;
  }

  private async runOf(db: Db, cur: TallyPullCursor): Promise<TallyNightlyRun | null> {
    const run = cur.runId ? await db.tallyNightlyRun.findUnique({ where: { id: cur.runId } }) : null;
    return run?.state === 'WAITING_FOR_TALLY' ? run : null;
  }

  /**
   * The dates a run's lists cover, from the first to the last one Tally listed (the period open in Tally is the company's, so it
   * is the same for every type), and by type the months asked. Null when anything asked did not come, or could not be read whole.
   */
  private async coverage(db: Db, run: TallyNightlyRun): Promise<{ from: string; to: string; types: Coverage } | null> {
    const asked = await db.tallyReadRequest.findMany({ where: { runId: run.id, kind: 'EXPORT_LIST_BY_TYPE' }, orderBy: { id: 'asc' }, take: MAX_REQUESTS, select: { state: true, error: true, params: true } });
    if (!asked.length || asked.length === MAX_REQUESTS) return null;
    const types: Coverage = new Map();
    for (const a of asked) {
      if (a.state === 'FAILED' && a.error === SPLIT_BY_MONTH) continue;
      if (a.state !== 'DONE') return null;
      const p = a.params as { voucherType: string; month?: string };
      const key = p.voucherType.toLowerCase();
      if (!p.month) types.set(key, null);
      else if (types.get(key) !== null) types.set(key, (types.get(key) ?? new Set<string>()).add(p.month));
    }
    const unread = await db.tallyPullCursor.findFirst({ where: { runId: run.id, skipped: { gt: 0 } }, select: { id: true } });
    if (unread) return null;
    // Nothing at all was listed: no date is shown
    const span = (await this.listedDates(db, run.id)) ?? { from: LAST_DAY, to: FIRST_DAY };
    return { ...span, types };
  }

  /** The first and last date a run's lists hold: two entries of (runId, date). */
  private async listedDates(db: Db | PrismaService, runId: string): Promise<{ from: string; to: string } | null> {
    const [first] = await db.tallyListingRow.findMany({ where: { runId }, orderBy: [{ runId: 'asc' }, { date: 'asc' }], take: 1, select: { date: true } });
    const [last] = await db.tallyListingRow.findMany({ where: { runId }, orderBy: [{ runId: 'desc' }, { date: 'desc' }], take: 1, select: { date: true } });
    return first && last ? { from: fromDbDate(first.date), to: fromDbDate(last.date) } : null;
  }

  private covers(c: { from: string; to: string; types: Coverage }, voucherType: string, date: string): boolean {
    if (date < c.from || date > c.to) return false;
    const months = c.types.get(voucherType.toLowerCase());
    // A type Tally no longer lists: its vouchers went with it, or it was renamed; nothing is concluded
    if (months === undefined) return false;
    return months === null || months.has(date.slice(0, 7));
  }

  /** The run's next phase. Entering TOTALS, post-dated vouchers whose date has come are read whole: they count from now on. */
  private async next(db: Db, cur: TallyPullCursor, state: 'TOTALS' | 'REPORT' | 'CLEAN', conn?: TallyConnection, now?: Date): Promise<void> {
    if (state === 'TOTALS' && conn && now) {
      // On tally_voucher_links_post_dated, the few post-dated links alone. Its WHERE holds only for a statement that writes the
      // mark out: Prisma sends an enum as CAST($n::text AS ...), from which PostgreSQL cannot prove it
      const due = await db.$queryRaw<{ masterId: bigint; alterId: bigint }[]>`
        SELECT "masterId", "alterId"
          FROM tally_voucher_links
         WHERE "companyId" = ${conn.companyId} AND mode = ${conn.mode}::"TallyMode" AND epoch = ${conn.epoch}::int
           AND mark = 'POST_DATED' AND NOT deleted AND date <= ${businessToday(undefined, now)}::date
         ORDER BY date
         LIMIT ${LINKS_PAGE}::int`;
      await this.requests.want(db, conn, due, 'POST_DATED', cur.runId);
      await this.requests.askBodies(db, conn, now);
    }
    await db.tallyPullCursor.updateMany({ where: { id: cur.id }, data: { state, page: BigInt(0), upper: null, claimedUntil: null } });
  }

  /** The rows are compared: what is missing next, or the totals when the lists cannot prove it. */
  async compared(db: Db, cur: TallyPullCursor): Promise<void> {
    await db.tallyPullCursor.updateMany({ where: { id: cur.id }, data: { state: 'MISSING', page: BigInt(0), upper: null } });
  }

  /**
   * One dirty day counted again; when none is left, the report. Vouchers of this run still to be read whole come first, so what
   * was made or changed in Tally is compared before anything is said of it; after two hours the run says what it knows. False:
   * nothing to do yet.
   */
  async totalsStep(db: Db, cur: TallyPullCursor, conn: TallyConnection, now: Date): Promise<boolean> {
    const run = await this.runOf(db, cur);
    if (!run) {
      await this.next(db, cur, 'CLEAN');
      return true;
    }
    if (await this.totals.recountOne(db, conn)) return true;
    const since = cur.lastAt && cur.lastAt > run.at ? cur.lastAt : run.at;
    const bodies = now.getTime() - since.getTime() < MAX_WAIT_MS && (await db.tallyWantedBody.findFirst({ where: { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, runId: run.id }, select: { masterId: true } }));
    if (bodies) return false;
    await this.next(db, cur, 'REPORT');
    return true;
  }

  // ---------------------------------------------------------------------------
  // The report: what differs, and why
  // ---------------------------------------------------------------------------

  /** One pod at a time takes a report; the claim runs out if it stops. */
  async claimReport(db: Db, cur: TallyPullCursor, now: Date): Promise<boolean> {
    const res = await db.tallyPullCursor.updateMany({ where: { id: cur.id, state: 'REPORT', OR: [{ claimedUntil: null }, { claimedUntil: { lt: now } }] }, data: { claimedUntil: new Date(now.getTime() + REPORT_CLAIM_MS) } });
    return res.count === 1;
  }

  /**
   * Balances, quantities, counts and their likely causes, read in pages with no lock and no transaction held; then saved in one
   * short transaction, if the run still waits. Memory holds the differences (at most MAX_ROWS of each), never the history.
   */
  async report(cur: TallyPullCursor, conn: TallyConnection, now = new Date()): Promise<void> {
    const run = cur.runId ? await this.prisma.tallyNightlyRun.findUnique({ where: { id: cur.runId } }) : null;
    if (!run || run.state !== 'WAITING_FOR_TALLY') return;
    const { companyId, mode } = conn;
    const syncDay = businessDateOf(conn.syncStart);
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
    const base = await part('godowns and settings', () => this.owners.loadBase(companyId), null);
    const names = await this.names(conn, base?.settings ?? null);
    const ledgerName = (n: string) => names.ledger(n) ?? n;
    const itemName = (n: string) => names.item(n) ?? n;

    // 1. Count and total per voucher type and date, inside the window, from the sync start, and only for dates Tally listed
    const today = businessToday(undefined, now);
    const listed = await this.listedDates(this.prisma, run.id);
    const start = [fromDbDate(run.windowFrom), syncDay, listed?.from ?? today].sort().pop()!;
    const end = [today, listed?.to ?? today].sort()[0];
    const typeDiffs = start <= end ? await this.totals.typeDifferences(this.prisma, conn, start, end, MAX_ROWS) : [];

    // 2. Ledgers and items whose two sides differ since the sync start, under the names the renames lead to
    const ledgers = await this.sides('LEDGER', conn, syncDay, ledgerName);
    const items = await this.sides('ITEM', conn, syncDay, itemName);

    // 3. The parties among them: what Tally holds is the app now, less what the documents moved, plus what Tally accepted. Only
    // what differs between the two sides of the same documents shows: an opening balance, stock in transit or stock assigned
    // before its invoice moves neither side, so it is never a difference
    const parties: Omit<NightlyPartyRow, 'cause'>[] = [];
    let customers = 0;
    let suppliers = 0;
    const wantedC = new Map<string, { name: string; ledger: string }>();
    customers = await part('customers', () => this.eachMaster('LEDGER_CUSTOMER', companyId, (c: CustomerRow) => {
      const ledger = c.sister_company ? null : names.customer(c); // one ledger for both sides in Tally: not comparable to either
      if (ledger && ledgers.has(ledger) && wantedC.size < MAX_ROWS) wantedC.set(c.customer_id, { name: c.name, ledger });
    }), 0);
    const wantedS = new Map<string, { name: string; ledger: string }>();
    suppliers = await part('suppliers', () => this.eachMaster('LEDGER_SUPPLIER', companyId, (s: SupplierRow) => {
      const ledger = s.sister_company ? null : names.supplier(s);
      if (ledger && ledgers.has(ledger) && wantedS.size < MAX_ROWS) wantedS.set(s.supplier_id, { name: s.name, ledger });
    }), 0);
    const owed = wantedC.size ? await part('customer balances', () => this.owners.customerBalancesOf(companyId, wantedC), new Map<string, number>()) : new Map<string, number>();
    const due = wantedS.size ? await part('supplier balances', () => this.owners.supplierBalancesOf(companyId, wantedS), new Map<string, number>()) : new Map<string, number>();
    for (const [id, c] of wantedC) {
      const app = round2(owed.get(id) ?? 0);
      parties.push({ kind: 'CUSTOMER', name: c.name, ledger: c.ledger, app, tally: round2(app + ledgers.get(c.ledger)!) });
    }
    for (const [id, s] of wantedS) {
      const app = round2(due.get(id) ?? 0);
      parties.push({ kind: 'SUPPLIER', name: s.name, ledger: s.ledger, app, tally: round2(app - ledgers.get(s.ledger)!) });
    }

    // 4. Quantities per Tally stock item, the same way: World Market stock as its WM- item
    const itemRows = await part('items', () => this.itemRows(companyId, items, names, base?.godowns ?? new Map(), part), [] as Omit<NightlyItemRow, 'cause'>[]);

    // 5. The likely causes of what differs, and the documents a person closed with a note
    const keys = [...typeDiffs.map((t) => causeKey.type(t.key, t.day)), ...parties.map((p) => causeKey.ledger(p.ledger)), ...itemRows.map((i) => causeKey.item(i.stockItem))];
    const causes = new CauseTally(keys, ledgerName, itemName);
    const unsent = await this.gatherCauses(conn, causes, keys.length > 0);

    const vouchers: NightlyVoucherRow[] = typeDiffs.map((t) => ({ voucherType: t.key, date: t.day, appCount: t.appCount, appTotal: t.appAmount, tallyCount: t.tallyCount, tallyTotal: t.tallyAmount, cause: causes.text(causeKey.type(t.key, t.day)) }));
    const partyRows: NightlyPartyRow[] = parties.map((p) => ({ ...p, cause: causes.text(causeKey.ledger(p.ledger)) }));
    const items2: NightlyItemRow[] = itemRows.map((i) => ({ ...i, cause: causes.text(causeKey.item(i.stockItem)) }));
    items2.sort((x, y) => x.stockItem.localeCompare(y.stockItem));
    // 6. The voucher types whose numbers Tally gives, for the number-gap audit (step 3, section 6b): the app's own types, less Manual ones
    const gapTypes = await part('voucher types', () => this.gapTypes(conn), [] as string[]);

    const res = await withCompanyLock(this.prisma, companyId, async (db) => {
      const open = await db.tallyDifference.findFirst({ where: { companyId, mode, state: { in: OPEN_DIFFERENCE_STATES } }, select: { id: true } });
      const still = await db.tallyWantedBody.findFirst({ where: { companyId, mode, epoch: conn.epoch }, select: { masterId: true } });
      const rows = [...vouchers, ...partyRows, ...items2];
      // Vouchers listed and not read whole yet may still differ: not clean until they are
      const clean = !skipped.length && !still && isClean(rows, open ? 1 : 0);
      const tiles = await db.tallyPullCursor.aggregate({ where: { runId: run.id, tile: { not: '' } }, _sum: { rows: true, skipped: true } });
      const fresh = await db.tallyNightlyRun.findUnique({ where: { id: run.id } });
      const compared = {
        ...(run.compared as object), voucherBuckets: typeDiffs.length, customers, suppliers, items: itemRows.length, tallyVouchers: tiles._sum?.rows ?? 0, unreadable: tiles._sum?.skipped ?? 0, notRead: skipped,
        bodiesWaiting: !!still,
      };
      const saved = await db.tallyNightlyRun.updateMany({
        where: { id: run.id, state: 'WAITING_FOR_TALLY' },
        data: {
          state: 'DONE', compared, vouchers: vouchers as unknown as Prisma.InputJsonValue, parties: partyRows.slice(0, MAX_ROWS) as unknown as Prisma.InputJsonValue,
          items: items2.slice(0, MAX_ROWS) as unknown as Prisma.InputJsonValue, unsent: unsent as unknown as Prisma.InputJsonValue, clean, finishedAt: now,
        },
      });
      if (!saved.count) return;
      await db.tallyPullCursor.updateMany({ where: { id: cur.id }, data: { state: 'CLEAN', page: BigInt(0), upper: null, claimedUntil: null } });
      await this.prune(db, companyId);
      // In the run's own finish, which one pod wins: each hole recorded and alerted once, never looked up in Tally
      const gaps = await auditNumberGaps(db, conn, gapTypes, today, run.id, now);
      if (gaps.length) await this.alerts.numberGaps(db, conn, gaps.length, now);
      const n = rows.length;
      const notRead = skipped.length ? ` Not read: ${skipped.join(', ')}.` : '';
      const holes = gaps.length ? ` Numbers not found in Tally (deleted there, or dated outside what Tally has loaded): ${gaps.slice(0, 3).map(gapText).join('; ')}${gaps.length > 3 ? `, and ${gaps.length - 3} more` : ''}.` : '';
      await this.audit.log(db, companyId, { id: run.by }, TALLY_AUDIT.NIGHTLY, `Nightly check: ${clean ? 'clean' : `${n} difference${n === 1 ? '' : 's'}`}, ${fresh?.verified ?? 0} verified, ${unsent.length} not sent.${notRead}${holes}`, { runId: run.id, numberGaps: gaps.length });
    }, { wait: true, timeoutMs: 60_000 });
    if (!res.ran) throw new Error('company lock not taken');
  }

  /** Tally's side less the app's, per name after the renames; names where the two agree are left out. */
  private async sides(dimension: 'LEDGER' | 'ITEM', conn: TallyConnection, from: string, follow: (n: string) => string): Promise<Map<string, number>> {
    const round = dimension === 'ITEM' ? round3 : round2;
    const out = new Map<string, number>();
    for await (const page of this.totals.keyDifferences(this.prisma, conn, dimension, from)) {
      for (const k of page) {
        const name = follow(k.key);
        out.set(name, round((out.get(name) ?? 0) + k.tally - k.app));
      }
    }
    for (const [k, v] of out) if (!v) out.delete(k);
    return out;
  }

  /** Every master of a kind, PAGE a statement on the owner's (company, id) index; the caller keeps only the few it wants. */
  private async eachMaster(kind: 'LEDGER_CUSTOMER' | 'LEDGER_SUPPLIER' | 'STOCK_ITEM', companyId: string, take: (row: any) => void): Promise<number> {
    const idCol = kind === 'LEDGER_CUSTOMER' ? 'customer_id' : kind === 'LEDGER_SUPPLIER' ? 'supplier_id' : 'item_id';
    let after = NIL_UUID;
    let n = 0;
    for (;;) {
      const rows = await this.owners.mastersPage(kind, companyId, after);
      rows.forEach(take);
      n += rows.length;
      if (rows.length < PAGE) return n;
      after = rows[rows.length - 1][idCol];
    }
  }

  private async itemRows(companyId: string, sides: Map<string, number>, names: Names, godowns: Map<string, GodownRow>, part: <T>(name: string, fn: () => Promise<T>, fallback: T) => Promise<T>): Promise<Omit<NightlyItemRow, 'cause'>[]> {
    if (!sides.size) return [];
    const known = new Map<string, { name: string; unit: string }>();
    const wanted = new Map<string, ItemRow>();
    await this.eachMaster('STOCK_ITEM', companyId, (it: ItemRow) => {
      const own = [names.mainItem(it), names.wmItem(it)].filter((n): n is string => !!n && sides.has(n));
      if (!own.length || wanted.size >= MAX_ROWS) return;
      wanted.set(it.item_id, it);
      for (const n of own) known.set(n, known.get(n) ?? { name: it.name, unit: it.primary_uom });
    });
    const qty = new Map<string, number>();
    const rows = wanted.size ? await part('item quantities', () => this.owners.itemQuantitiesOf(companyId, [...wanted.keys()]), []) : [];
    for (const q of rows) {
      const it = wanted.get(q.item_id);
      const name = it ? names.itemAt(it, godowns.get(q.godown_id)) : null;
      if (name) qty.set(name, round3((qty.get(name) ?? 0) + Number(q.qty_physical ?? 0)));
    }
    const out: Omit<NightlyItemRow, 'cause'>[] = [];
    for (const [name, diff] of [...sides].slice(0, MAX_ROWS)) {
      const app = qty.get(name) ?? 0;
      const k = known.get(name);
      out.push({ name: k?.name ?? name, stockItem: name, app, tally: round3(app + diff), unit: k?.unit ?? '' });
    }
    return out;
  }

  /** Names as the builders resolve them: overrides, the owners' Tally names, and renames Tally made. */
  /** The app's voucher types (the mapping) whose numbers Tally gives: a Manual one carries the app's number, its holes are the app's. */
  private async gapTypes(conn: TallyConnection): Promise<string[]> {
    const [row, numbering] = await Promise.all([this.mapping.ensure(this.prisma, conn.companyId), this.mapping.numbering(this.prisma, conn.companyId)]);
    const types = Object.values(this.mapping.toData(row).voucherTypes as Record<string, string>);
    // Only a type read as Tally's (step 3-1: one not read is not known, and none of its vouchers was sent)
    return [...new Set(types)].filter((t) => numbering.get(t.toLowerCase()) === 'TALLY');
  }

  private async names(conn: TallyConnection, settings: Awaited<ReturnType<OwnerReaderService['loadBase']>>['settings'] | null): Promise<Names> {
    const [row, overrides, known] = await Promise.all([this.mapping.ensure(this.prisma, conn.companyId), this.mapping.overrides(this.prisma, conn.companyId), this.mapping.known(this.prisma, conn.companyId, conn.mode)]);
    // Both sides under Tally's spelling, so a name that differs only in capitals is one row, not two that differ
    return new Names({ spelling: spellingOf(known), companyId: conn.companyId, mapping: this.mapping.toData(row), settings: settings ?? { officeCashLedger: null, mdCashLedger: null, discountLedger: null, freightLedger: null, companyStateCode: null }, overrides });
  }

  /** The queue, the differences and the documents closed with a note, CAUSE_PAGE a statement, counted as they pass. */
  private async gatherCauses(conn: TallyConnection, causes: CauseTally, wanted: boolean): Promise<{ docNo: string; note: string }[]> {
    const { companyId, mode } = conn;
    if (wanted) {
      for (const state of PENDING_STATES) {
        let after = BigInt(0);
        for (;;) {
          const page = await this.prisma.$queryRaw<Pick<TallyJob, 'seq' | 'docNo' | 'compareTo' | 'payloadXml'>[]>`/* pending-page */
            SELECT j.seq, j."docNo", j."compareTo", j."payloadXml" FROM tally_jobs j
             WHERE (j."companyId", j.mode, j.state, j.lane, j.seq) > (${companyId}, ${mode}::"TallyMode", ${state}::"TallyJobState", 'VOUCHER'::"TallyLane", ${after}::bigint)
               AND (j."companyId", j.mode, j.state, j.lane) <= (${companyId}, ${mode}::"TallyMode", ${state}::"TallyJobState", 'VOUCHER'::"TallyLane")
             ORDER BY j."companyId", j.mode, j.state, j.lane, j.seq LIMIT ${CAUSE_PAGE}::int`;
          for (const j of page) causes.add('pending', parsedOf(j), j.docNo);
          if (page.length < CAUSE_PAGE) break;
          after = BigInt(page[page.length - 1].seq);
        }
      }
      for (const state of [...OPEN_DIFFERENCE_STATES, 'ACCEPTED', 'RESOLVED'] as const) {
        let at: { foundAt: Date; id: string } | null = null;
        for (;;) {
          const page: { id: string; kind: string; foundAt: Date; tally: Prisma.JsonValue; voucherLinkId: string }[] = await this.prisma.tallyDifference.findMany({
            where: { companyId, mode, state, ...(at ? { foundAt: { lte: at.foundAt }, OR: [{ foundAt: { lt: at.foundAt } }, { foundAt: at.foundAt, id: { lt: at.id } }] } : {}) },
            orderBy: [{ foundAt: 'desc' }, { id: 'desc' }],
            take: CAUSE_PAGE,
            select: { id: true, kind: true, foundAt: true, tally: true, voucherLinkId: true },
          });
          const left = state === 'RESOLVED' ? page.filter((d) => d.kind !== 'EDITED') : [];
          const gone = left.length
            ? new Set((await this.prisma.tallyVoucherLink.findMany({ where: { id: { in: left.map((d) => d.voucherLinkId) }, deleted: true }, take: left.length, select: { id: true } })).map((l) => l.id))
            : new Set<string>();
          for (const d of page) {
            const p = d.tally as unknown as ParsedVoucher;
            if (state === 'ACCEPTED') causes.add('accepted', p);
            else if (state === 'RESOLVED') {
              if (d.kind !== 'EDITED' && !gone.has(d.voucherLinkId)) causes.add('leftOut', p);
            } else causes.add(({ EDITED: 'edited', DIRECT: 'direct', DELETED: 'deleted', SAME_REFERENCE: 'sameReference', IDENTITY_MISMATCH: 'mismatch' } as const)[d.kind as 'EDITED'], p);
          }
          if (page.length < CAUSE_PAGE) break;
          at = page[page.length - 1];
        }
      }
    }
    const unsent: { docNo: string; note: string }[] = [];
    let after = BigInt(0);
    for (;;) {
      const page = await this.prisma.tallyJob.findMany({
        where: { companyId, mode, resolvedNote: { not: null }, lane: 'VOUCHER', state: 'RESOLVED', seq: { gt: after } },
        orderBy: [{ companyId: 'asc' }, { mode: 'asc' }, { seq: 'asc' }],
        take: CAUSE_PAGE,
        select: { id: true, ref: true, seq: true, docNo: true, resolvedNote: true, compareTo: true, payloadXml: true },
      });
      // Only where nothing newer of the document exists: a later change is what the app holds
      const latest = page.length ? await this.queue.readLatest(this.prisma, conn, page.map((j) => j.ref)) : new Map();
      for (const j of page) {
        if (latest.get(j.ref)?.id !== j.id) continue;
        if (unsent.length < MAX_ROWS) unsent.push({ docNo: j.docNo, note: j.resolvedNote! });
        if (wanted) causes.add('unsent', parsedOf(j as Pick<TallyJob, 'compareTo' | 'payloadXml'>), j.docNo);
      }
      if (page.length < CAUSE_PAGE) return unsent;
      after = page[page.length - 1].seq;
    }
  }

  /** Only the latest 30 runs per company are kept, with their read requests. One is added per run, so a batch keeps up. */
  private async prune(db: Db, companyId: string) {
    // Older than the oldest of the newest KEEP_RUNS (a keyset edge, read from the index), a batch of those not waiting for
    // Tally: the edge, the filter, the order and the limit in the database. Fewer runs than KEEP_RUNS: nothing is older
    const old = (
      await db.$queryRaw<{ id: string }[]>`
        SELECT r.id FROM tally_nightly_runs r
         WHERE r."companyId" = ${companyId} AND r.state <> 'WAITING_FOR_TALLY'
           AND (r.at, r.id) < (SELECT at, id FROM (SELECT at, id FROM tally_nightly_runs WHERE "companyId" = ${companyId}
                                                    ORDER BY at DESC, id DESC LIMIT ${KEEP_RUNS}::int) newest
                                ORDER BY at, id LIMIT 1)
         ORDER BY r.at DESC, r.id DESC
         LIMIT ${PRUNE_BATCH}::int`
    ).map((r) => r.id);
    if (!old.length) return;
    await db.tallyReadRequest.deleteMany({ where: { runId: { in: old } } });
    await db.tallyNightlyRun.deleteMany({ where: { id: { in: old } } });
  }
}

type Request = Pick<TallyReadRequest, 'id' | 'runId'>;
/** Links not listed and dated outside the lists: of this epoch, and (after a restore) of an older one that may have been lost with it. */
interface Outside { notShown: number; unsure: number }
interface MissingRow { id: string | null; masterId: bigint | null; alterId: bigint | null; date: Date | null; voucherType: string | null; deleted: boolean | null; lastReadAt: Date | null; last: bigint | null; n: number }

/** The error on a list the service asked again month by month because it was larger than an upload may be. */
export const SPLIT_BY_MONTH = 'Asked again month by month: larger than an upload may be.';
