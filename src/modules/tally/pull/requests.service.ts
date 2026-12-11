import { Injectable } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Prisma, TallyConnection, TallyMode, TallyPullCursor, TallyPullStream, TallyReadKind, TallyReadPriority, TallyReadRequest, TallyVoucherLink } from '@prisma/client';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { addDays, fromDbDate, startOfBusinessDay, toDbDate, wallClock } from '../../../common/utils/date.util';
import { AlertsService } from '../alerts/alerts.service';
import { BODIES_PER_READ, FULL_WINDOW, HIDDEN_ALERT_MS, HIDDEN_MAX_PAUSE_MS, HIDDEN_PAUSE_MS, inBackupWindow, officeHours, READ_LEASE_SECONDS, RECHECK_BEFORE_MS, SCAN_BUDGET, WITNESSES_A_SIDE } from '../domain/rules';
import { gateOf, handoutMoved, lateLeases, markSuspect, p95Of, ReadGate, recordTiming, templatesOf } from './read-templates';
import { reauditLookAgain } from './number-gaps';
import { covers, hiddenDates } from './period';

type Db = Prisma.TransactionClient;
export type PullConn = Pick<TallyConnection, 'id' | 'companyId' | 'mode' | 'epoch' | 'vchCounter' | 'breakerAt' | 'recheckSince'>;
/** What the masters-by-change-number read needs of a connection. */
export type MasterConn = Pick<TallyConnection, 'companyId' | 'mode' | 'epoch' | 'mstCounter' | 'breakerAt' | 'recheckSince'>;

/** What the history check keeps of a voucher. */
const HISTORY_LINK = { masterId: true, alterId: true, guid: true, remoteId: true, date: true } as const;
type HistoryLink = Pick<TallyVoucherLink, keyof typeof HISTORY_LINK>;

/** The history check: this many vouchers of the highest change numbers, and further back one at each doubled distance. With the witnesses, 50 at most. */
const HISTORY_TOP = 30;
const HISTORY_BACK = BODIES_PER_READ - HISTORY_TOP - 2 * WITNESSES_A_SIDE;
/** Looked at again after a stop in one read, beside the witnesses. */
const RECHECK_IDS = BODIES_PER_READ - 2 * WITNESSES_A_SIDE;
const FIRST_STEP_BACK = BigInt(64);

/** The counters are asked for this often in office hours, and outside them (P4 3.1). */
const COUNTER_SECONDS = { office: 5, rest: 60 };
/** A span longer than this is not counted against our own changes: it is simply listed. */
const COUNT_AT_MOST = 10_000;
/** A push in hand moves the counter before its read-back accounts for it: the span is looked at again, for at most this long. */
const IN_HAND_MS = 60 * 1000;
/** Own changes at or under the position are done with: removed this many at a time. */
const PRUNE_OWN = 1000;
/** Read back after a restart at most this many jobs: ten minutes of one job at a time are well under it. */
const RECHECK_JOBS = 1000;
/** The voucher types are read, and the master list, once a day. */
export const DAILY_MS = 24 * 60 * 60 * 1000;
/** The master types read by change number, in this order (0.2.0 step 5-5): the busiest first. */
export const MASTER_TYPES = ['LEDGER', 'STOCKITEM', 'GROUP', 'UNIT'] as const;
export type MasterType = (typeof MASTER_TYPES)[number];
/** The reasons of the reads of 0.2.0 step 5-5: masters by change number, and the setup's names. */
export const MASTER_CHANGES = 'MASTER_CHANGES';
export const SETUP_NAME = 'SETUP_NAME';
/** The kinds of 0.2.0 step 5-5 are asked only of a connector that says it has them (hello tally.kinds): an older one refuses them. */
export const hasKind = (conn: Pick<TallyConnection, 'connectorKinds'>, kind: string): boolean => conn.connectorKinds.includes(kind);

/**
 * What is asked of Tally, and when (P4 sections 3.4, 5 and 6): one small request at a time, a scan only when Tally's counter
 * moved for a reason that is not ours, and in office hours never sooner than 100 times the last one's length. Every method takes
 * the caller's transaction under the company's lock, so a company has one window and one body read at a time.
 */
@Injectable()
export class PullRequestsService {
  private readonly office: { from: string; to: string };

  constructor(config: ConfigService, private readonly alerts: AlertsService) {
    this.office = officeHours(config.get<string>('TALLY_OFFICE_HOURS'));
  }

  inOfficeHours(now: Date): boolean {
    return inBackupWindow([this.office], now);
  }

  /** When the office hours that `now` is in began. */
  officeStart(now: Date): Date {
    const { date, minutes } = wallClock(undefined, now);
    const [h, m] = this.office.from.split(':').map(Number);
    const from = h * 60 + m;
    // Hours that go past midnight began the day before
    const day = minutes >= from ? date : addDays(date, -1);
    return new Date(startOfBusinessDay(day).getTime() + from * 60_000);
  }

  counterSeconds(now: Date): number {
    return this.inOfficeHours(now) ? COUNTER_SECONDS.office : COUNTER_SECONDS.rest;
  }

  /**
   * The reads the connector may be given now, by the read templates' gate of the connection's mode (0.2.0 step 5-4,
   * read-templates.ts). One given back because Tally was away waits a little (notBefore). A suspect kind is never given. In office
   * hours a kind with no timing at all waits for the evening (unknown counts as heavy), and a HEAVY kind (its cost grows with the
   * books, or its measured p95 says so) is not given unless it is in the budget: the connector would give it back (P4 3.4).
   */
  mayBeMade(now: Date, connectorKinds: string[], gate: ReadGate): Prisma.TallyReadRequestWhereInput {
    // Only kinds the connector says it has on; one that has not said takes them all
    const kinds = connectorKinds.length ? { kind: { in: connectorKinds.filter((k): k is TallyReadKind => k in TallyReadKind) } } : {};
    const notSuspect = gate.suspect.length ? { kind: { notIn: gate.suspect } } : {};
    const due: Prisma.TallyReadRequestWhereInput = { AND: [{ OR: [{ notBefore: null }, { notBefore: { lte: now } }] }, kinds, notSuspect] };
    if (!this.inOfficeHours(now)) return due;
    const timed = gate.untimed.length ? { kind: { notIn: gate.untimed } } : {};
    return { AND: [due, timed, { OR: [{ inBudget: true }, { priority: { not: 'HEAVY' }, kind: { notIn: gate.heavy } }] }] };
  }

  // ---------------------------------------------------------------------------
  // The read templates (0.2.0 step 5-4, read-templates.ts)
  // ---------------------------------------------------------------------------

  /** The gate of each mode, from one read of the templates (a fixed set of rows). */
  async gates(db: Db | PrismaService): Promise<(mode: TallyMode) => ReadGate> {
    const rows = await templatesOf(db as Db);
    return (mode) => gateOf(rows, mode);
  }

  /** A finished read's time, in the transaction that records its result. */
  recordTiming(db: Db, r: Pick<TallyReadRequest, 'mode' | 'kind'>, ms: number, now: Date): Promise<void> {
    return recordTiming(db, r.mode, r.kind, ms, now);
  }

  /** A read that timed out or stopped Tally: its kind is suspect, with the house alert the first time, in the caller's transaction. */
  async suspect(db: Db, r: Pick<TallyReadRequest, 'id' | 'mode' | 'kind'>, reason: string, now: Date): Promise<boolean> {
    const set = await markSuspect(db, r.mode, r.kind, reason, r.id, now);
    if (set) await this.alerts.readSuspect(db, r.mode, r.kind, now);
    return set;
  }

  /** The connector sent something of this read: the others it took with it are waiting their turn, not late (read-templates.ts). */
  handoutMoved(db: Db | PrismaService, r: Pick<TallyReadRequest, 'leasedBy' | 'leasedAt'>, now: Date): Promise<void> {
    return handoutMoved(db as Db, r, now);
  }

  /**
   * Leases the connector held past their time with no answer: each marks its kind suspect, and the lease is left as it is, so a
   * late answer is still taken. Nothing of a suspect kind is handed out again (mayBeMade) until a person turns it back on.
   */
  async lateReads(prisma: PrismaService, now: Date): Promise<number> {
    const late = await lateLeases(prisma as unknown as Db, now);
    let marked = 0;
    for (const r of late) {
      const set = await prisma.$transaction((tx) => this.suspect(tx, r, `Not answered within ${READ_LEASE_SECONDS / 60} minutes (read ${r.id} of ${r.companyId}): it may still be with Tally.`, now));
      if (set) marked++;
    }
    return marked;
  }

  /** A kind's p95 in a mode, or null with no timing at all: what mayScan falls back on for a cursor with no time of its own. */
  p95Of(db: Db, mode: TallyMode, kind: TallyReadKind): Promise<number | null> {
    return p95Of(db, mode, kind);
  }

  /** Tally answers again, or its company is open again: the reads that waited for it are asked for at once. */
  async tallyIsBack(db: Db, conn: Pick<PullConn, 'companyId' | 'mode' | 'epoch'>): Promise<void> {
    await db.tallyReadRequest.updateMany({ where: { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, state: 'PENDING', notBefore: { not: null } }, data: { notBefore: null } });
  }

  /**
   * Whether a scan may be asked for now: at night at once; in office hours not before 100 times the last one's length. A cursor with
   * no time of its own goes by its kind's template (`known`, its p95): with no timing at all it waits for the evening (0.2.0 step
   * 5-4: unknown timing counts as heavy; before, a read with no timing went through).
   */
  mayScan(cur: Pick<TallyPullCursor, 'lastMs' | 'lastAt'>, now: Date, known: number | null): boolean {
    if (!this.inOfficeHours(now)) return true;
    if (!cur.lastMs) return !!known;
    if (!cur.lastAt) return true;
    return now.getTime() - cur.lastAt.getTime() >= cur.lastMs * SCAN_BUDGET;
  }

  /** A stream's cursor in this epoch, made when it is first needed. */
  async cursor(db: Db, conn: Pick<PullConn, 'companyId' | 'mode' | 'epoch'>, stream: TallyPullStream, tile = '', position = BigInt(0)): Promise<TallyPullCursor> {
    const key = { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, stream, tile };
    await db.tallyPullCursor.createMany({ data: [{ ...key, position }], skipDuplicates: true });
    return (await db.tallyPullCursor.findUnique({ where: { companyId_mode_epoch_stream_tile: key } }))!;
  }

  async ask(
    db: Db, conn: Pick<PullConn, 'companyId' | 'mode' | 'epoch'>,
    x: { kind: TallyReadKind; params: Prisma.InputJsonObject; reason: string; priority: TallyReadPriority; inBudget: boolean; runId?: string | null; cursorId?: string | null },
  ): Promise<TallyReadRequest> {
    return db.tallyReadRequest.create({
      data: { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, kind: x.kind, params: x.params, reason: x.reason, priority: x.priority, inBudget: x.inBudget, runId: x.runId ?? null, cursorId: x.cursorId ?? null },
    });
  }

  // ---------------------------------------------------------------------------
  // The period open in Tally: whether an answer says anything of a date (period.ts)
  // ---------------------------------------------------------------------------

  readonly covers = covers;

  /** Known vouchers on or before a date and on or after it, the nearest ones, to be asked for in the same request: no scan more. */
  async witnesses(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode' | 'epoch'>, date: Date, exceptRef: string): Promise<{ ids: number[]; before: boolean; after: boolean }> {
    return this.around(db, conn, date, date, { OR: [{ ref: null }, { ref: { not: exceptRef } }] });
  }

  private async around(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode' | 'epoch'>, from: Date, to: Date, which: Prisma.TallyVoucherLinkWhereInput): Promise<{ ids: number[]; before: boolean; after: boolean; known: HistoryLink[] }> {
    const base = { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, deleted: false, mark: null, ...which };
    const order = (dir: 'asc' | 'desc') => [{ companyId: dir }, { mode: dir }, { epoch: dir }, { date: dir }, { id: dir }];
    const before = await db.tallyVoucherLink.findMany({ where: { ...base, date: { lte: from } }, orderBy: order('desc'), take: WITNESSES_A_SIDE, select: HISTORY_LINK });
    const after = await db.tallyVoucherLink.findMany({ where: { ...base, date: { gte: to } }, orderBy: order('asc'), take: WITNESSES_A_SIDE, select: HISTORY_LINK });
    const known = [...new Map([...before, ...after].map((l) => [String(l.masterId), l])).values()];
    return { ids: known.map((l) => Number(l.masterId)), before: before.length > 0, after: after.length > 0, known };
  }

  /**
   * An answer that found nothing, and does not show this date: the period open in Tally may hide it. Nothing dated in what is hidden
   * is sent meanwhile; it is looked at again after as long as it has been so, 15 minutes at most; after half an hour the house
   * alert, once. Returns when it is looked at again.
   */
  async hidden(db: Db, conn: Pick<TallyConnection, 'id'>, date: string, sides: { before: boolean; after: boolean }, shown: string[], now: Date, opts: { alert?: boolean } = {}): Promise<Date> {
    const c = (await db.tallyConnection.findUnique({ where: { id: conn.id } }))!;
    const goesOn = !!c.hiddenSince && !!c.hiddenUntil && now.getTime() - c.hiddenUntil.getTime() < HIDDEN_ALERT_MS;
    const span = hiddenDates(shown, date);
    const from = goesOn && c.hiddenFrom! < toDbDate(span.from) ? c.hiddenFrom! : toDbDate(span.from);
    const to = goesOn && c.hiddenTo! > toDbDate(span.to) ? c.hiddenTo! : toDbDate(span.to);
    const since = goesOn ? c.hiddenSince! : now;
    const until = new Date(now.getTime() + Math.min(HIDDEN_MAX_PAUSE_MS, Math.max(HIDDEN_PAUSE_MS, now.getTime() - since.getTime())));
    const alerted = goesOn ? c.hiddenAlertedAt : null;
    const alert = !alerted && (!!opts.alert || now.getTime() - since.getTime() >= HIDDEN_ALERT_MS);
    await db.tallyConnection.update({ where: { id: c.id }, data: { hiddenFrom: from, hiddenTo: to, hiddenSince: since, hiddenUntil: until, hiddenAlertedAt: alert ? now : alerted } });
    if (alert) await this.alerts.unseen(db, c, 'PERIOD_NOT_SHOWN', now);
    return until;
  }

  /** Tally showed these dates: what was hidden and is among them is not any more, and what waited for it goes at once. */
  async shown(db: Db, conn: Pick<TallyConnection, 'id' | 'companyId' | 'mode' | 'hiddenFrom' | 'hiddenTo'>, dates: string[]): Promise<void> {
    if (!conn.hiddenFrom || !conn.hiddenTo) return;
    const from = fromDbDate(conn.hiddenFrom);
    const to = fromDbDate(conn.hiddenTo);
    if (!dates.some((d) => d >= from && d <= to)) return;
    await db.tallyConnection.update({ where: { id: conn.id }, data: { hiddenFrom: null, hiddenTo: null, hiddenSince: null, hiddenUntil: null, hiddenAlertedAt: null } });
    await db.tallyJob.updateMany({ where: { companyId: conn.companyId, mode: conn.mode, state: { in: ['QUEUED', 'HELD'] }, errorCode: 'PERIOD_NOT_SHOWN' }, data: { nextAttemptAt: null, errorCode: null, errorText: null } });
  }

  /** A look-up read that proved nothing, or an answer that must not be used: asked again from then on, its parts dropped. */
  async askedAgain(db: Db, id: string, text: string, notBefore: Date): Promise<void> {
    await db.tallyReadRequest.update({ where: { id }, data: { state: 'PENDING', stagedAt: null, attempts: { increment: 1 }, error: text.slice(0, 200), leasedBy: null, leasedAt: null, exportId: null, parts: null, ms: null, doneAt: null, notBefore } });
    await db.tallyUpload.deleteMany({ where: { requestId: id } });
  }

  // ---------------------------------------------------------------------------
  // Changes (P4 5.2 to 5.4)
  // ---------------------------------------------------------------------------

  /**
   * The counter first: not moved, nothing. A span that is all our own changes (each number of it accounted for, so nothing else
   * can be in it) moves the position with no request. Otherwise one window, inside the budget; whole vouchers when it holds at
   * most 100 changes, light rows otherwise.
   */
  async askChanges(db: Db, conn: PullConn, now: Date): Promise<void> {
    if (conn.breakerAt || conn.vchCounter == null || conn.recheckSince) return;
    const upTo = BigInt(conn.vchCounter);
    const cur = await this.cursor(db, conn, 'CHANGES', '', upTo);
    if (cur.state !== 'IDLE' || cur.parkedAt) return;
    if (cur.position < upTo) {
      const span = upTo - cur.position;
      if (span <= BigInt(COUNT_AT_MOST)) {
        // The span is at most COUNT_AT_MOST change numbers, one row each at most: the count stops there whatever the table holds
        const own = await db.tallyOwnChange.count({ where: { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, alterId: { gt: cur.position, lte: upTo } }, take: COUNT_AT_MOST + 1 });
        if (BigInt(own) === span) {
          await this.moveTo(db, cur, upTo);
          return void (await this.askBodies(db, conn, now));
        }
      }
      // A push still in hand is about to account for its own change: looked at again, but not for ever while pushes follow pushes
      const since = cur.movedAt ?? now;
      if (!cur.movedAt) await db.tallyPullCursor.updateMany({ where: { id: cur.id }, data: { movedAt: now } });
      const inHand = now.getTime() - since.getTime() < IN_HAND_MS && !!(await db.tallyJob.findFirst({ where: { companyId: conn.companyId, mode: conn.mode, state: 'SENDING' }, select: { id: true } }));
      if (inHand || !this.mayScan(cur, now, await this.p95Of(db, conn.mode, 'EXPORT_ALTERED_WINDOW'))) return void (await this.askBodies(db, conn, now));
      // Windows and wanted vouchers take turns: with a counter that keeps moving, a window would take every turn of the budget
      if (cur.bodiesNext && (await this.askBodies(db, conn, now))) return;
      const full = span <= BigInt(FULL_WINDOW);
      const r = await this.ask(db, conn, { kind: 'EXPORT_ALTERED_WINDOW', params: { after: Number(cur.position), upTo: Number(upTo), full }, reason: 'CHANGES', priority: 'HEAVY', inBudget: true, cursorId: cur.id });
      await db.tallyPullCursor.updateMany({ where: { id: cur.id, state: 'IDLE' }, data: { state: 'WAITING', upper: upTo, runId: r.id, lastAt: now, page: BigInt(0), bodiesNext: true } });
      return;
    }
    await this.askBodies(db, conn, now);
  }

  /**
   * The window is read, or was all ours: the position moves, and what accounted for it is removed, a page at a time. A move that took
   * effect (the compare-and-set won) re-audits the number gaps a person asked to look at again before it (0.2.0 step 4-4: number-gaps.ts
   * reauditLookAgain, one chunk in this transaction).
   */
  async moveTo(db: Db, cur: TallyPullCursor, position: bigint): Promise<void> {
    const moved = await db.tallyPullCursor.updateMany({ where: { id: cur.id, position: cur.position }, data: { position, state: 'IDLE', upper: null, runId: null, page: BigInt(0), movedAt: null, attempts: 0, lastErrorCode: null } });
    const where = { companyId: cur.companyId, mode: cur.mode, epoch: cur.epoch };
    if (moved.count && cur.stream === 'CHANGES' && position > cur.position) await reauditLookAgain(db, where, position, new Date());
    // The master counter's own changes are apart (0.2.0 step 5-5): Tally counts masters and vouchers on two counters
    if (cur.stream === 'MASTER_CHANGES') {
      const own = await db.tallyOwnMasterChange.findMany({ where: { ...where, alterId: { lte: position } }, orderBy: { alterId: 'asc' }, take: PRUNE_OWN, select: { alterId: true } });
      if (own.length) await db.tallyOwnMasterChange.deleteMany({ where: { ...where, alterId: { lte: own[own.length - 1].alterId } } });
      return;
    }
    const old = await db.tallyOwnChange.findMany({ where: { ...where, alterId: { lte: position } }, orderBy: { alterId: 'asc' }, take: PRUNE_OWN, select: { alterId: true } });
    if (old.length) await db.tallyOwnChange.deleteMany({ where: { ...where, alterId: { lte: old[old.length - 1].alterId } } });
  }

  // ---------------------------------------------------------------------------
  // Whole vouchers, 50 at a time (P4 3.6.3)
  // ---------------------------------------------------------------------------

  /** Wants these vouchers' bodies: a newer change replaces the one wanted before, and a read already in hand for it is not enough. */
  async want(db: Db, conn: Pick<PullConn, 'companyId' | 'mode' | 'epoch'>, rows: { masterId: bigint; alterId: bigint }[], reason: string, runId: string | null = null): Promise<void> {
    if (!rows.length) return;
    const base = { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch };
    const known = await db.tallyWantedBody.findMany({ where: { ...base, masterId: { in: rows.map((r) => r.masterId) } }, take: rows.length, select: { masterId: true, alterId: true } });
    const have = new Map(known.map((k) => [String(k.masterId), k.alterId]));
    const fresh = rows.filter((r) => !have.has(String(r.masterId)));
    if (fresh.length) await db.tallyWantedBody.createMany({ data: fresh.map((r) => ({ ...base, masterId: r.masterId, alterId: r.alterId, reason, runId })), skipDuplicates: true });
    for (const r of rows) {
      const old = have.get(String(r.masterId));
      if (old != null && r.alterId > old) await db.tallyWantedBody.updateMany({ where: { ...base, masterId: r.masterId, alterId: { lt: r.alterId } }, data: { alterId: r.alterId } });
    }
  }

  /** One read of at most 50 wanted vouchers, when none is in hand and the budget allows a scan. True when it was asked. */
  async askBodies(db: Db, conn: PullConn, now: Date): Promise<boolean> {
    if (conn.breakerAt || conn.recheckSince) return false;
    const base = { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch };
    const next = await db.tallyWantedBody.findMany({ where: { ...base, requestId: null }, orderBy: { masterId: 'asc' }, take: BODIES_PER_READ, select: { masterId: true, reason: true } });
    if (!next.length) return false;
    if (await db.tallyReadRequest.findFirst({ where: { ...base, state: { in: ['PENDING', 'LEASED'] }, priority: 'PULL_ONE' }, select: { id: true } })) return false;
    const cur = await this.cursor(db, conn, 'CHANGES', '', conn.vchCounter ?? BigInt(0));
    if (cur.parkedAt || !this.mayScan(cur, now, await this.p95Of(db, conn.mode, 'EXPORT_VOUCHERS_BY_MASTERIDS'))) return false;
    const r = await this.ask(db, conn, { kind: 'EXPORT_VOUCHERS_BY_MASTERIDS', params: { ids: next.map((n) => Number(n.masterId)) }, reason: 'BODY', priority: 'PULL_ONE', inBudget: true, cursorId: cur.id });
    await db.tallyWantedBody.updateMany({ where: { ...base, masterId: { in: next.map((n) => n.masterId) }, requestId: null }, data: { requestId: r.id } });
    await db.tallyPullCursor.updateMany({ where: { id: cur.id }, data: { lastAt: now, bodiesNext: false } });
    return true;
  }

  // ---------------------------------------------------------------------------
  // After a restart (P4 4.4)
  // ---------------------------------------------------------------------------

  /**
   * What Tally confirmed in the ten minutes before it stopped (or fell silent) is read back again, some tens a read, before anything
   * new is sent: a crash can lose what it had answered, a cancellation and a change too. Each read also asks for known vouchers on
   * both sides of their dates. Nothing is asked twice while one such read waits. A ledger or item made then is not checked again
   * until the next list of names shows it: that list is asked for.
   */
  async recheck(db: Db, conn: Pick<PullConn, 'companyId' | 'mode' | 'epoch'>, since: Date, now: Date): Promise<number> {
    if (await this.lookUpWaits(db, conn)) return 0;
    const from = new Date(since.getTime() - RECHECK_BEFORE_MS);
    const jobs = await db.tallyJob.findMany({
      where: { companyId: conn.companyId, mode: conn.mode, syncedAt: { gte: from, lte: now }, lane: 'VOUCHER', state: { in: ['SYNCED', 'VERIFIED', 'DRIFT'] }, origin: 'APP', tallyEpoch: conn.epoch, tallyMasterId: { not: null } },
      orderBy: { syncedAt: 'desc' },
      take: RECHECK_JOBS,
      select: { tallyMasterId: true, docDate: true },
    });
    await this.askRecheck(db, conn, jobs.map((j) => ({ masterId: j.tallyMasterId!, date: j.docDate })));
    const masters = await db.tallyJob.updateMany({ where: { companyId: conn.companyId, mode: conn.mode, syncedAt: { gte: from, lte: now }, lane: 'MASTER', action: 'CREATE', state: { in: ['SYNCED', 'VERIFIED'] }, origin: 'APP' }, data: { notCheckedSince: since } });
    if (masters.count) await this.namesBehind(db, conn, now);
    return jobs.length;
  }

  /** Asks for these vouchers by their Tally ids, before anything new is sent: what is not there any more is found missing. */
  async askRecheck(db: Db, conn: Pick<PullConn, 'companyId' | 'mode' | 'epoch'>, vouchers: { masterId: bigint; date: Date }[]): Promise<void> {
    const dates = new Map(vouchers.map((v) => [Number(v.masterId), v.date]));
    const ids = [...dates.keys()];
    for (let i = 0; i < ids.length; i += RECHECK_IDS) {
      const check = ids.slice(i, i + RECHECK_IDS);
      const times = check.map((id) => dates.get(id)!.getTime());
      const w = await this.around(db, conn, new Date(Math.min(...times)), new Date(Math.max(...times)), { masterId: { notIn: check.map((id) => BigInt(id)) } });
      await this.ask(db, conn, { kind: 'EXPORT_VOUCHERS_BY_MASTERIDS', params: { ids: [...check, ...w.ids], check, before: w.before, after: w.after }, reason: 'RECHECK', priority: 'LOOK_UP', inBudget: true });
    }
  }

  /** The vouchers a RECHECK asks about: the other ids of the request only show the open period. */
  checkedBy(params: unknown): number[] {
    const p = (params ?? {}) as { ids?: number[]; check?: number[] };
    return p.check ?? p.ids ?? [];
  }

  /** A ledger or item changed in Tally, or may have been lost: the names are read as soon as the budget allows, not forgotten. */
  async namesBehind(db: Db, conn: Pick<PullConn, 'companyId' | 'mode' | 'epoch'>, now: Date): Promise<TallyPullCursor> {
    const cur = await this.cursor(db, conn, 'MASTERS');
    await db.tallyPullCursor.updateMany({ where: { id: cur.id }, data: { movedAt: now } });
    return cur;
  }

  /** What was confirmed before a stop could not be read back after it: it says so, wherever it is shown, until Tally shows it. */
  async notChecked(db: Db, conn: Pick<PullConn, 'companyId' | 'mode' | 'epoch'>, ids: number[], since: Date): Promise<number> {
    if (!ids.length) return 0;
    const res = await db.tallyJob.updateMany({
      where: { companyId: conn.companyId, mode: conn.mode, tallyEpoch: conn.epoch, tallyMasterId: { in: ids.map((i) => BigInt(i)) }, lane: 'VOUCHER', state: { in: ['SYNCED', 'VERIFIED'] } },
      data: { notCheckedSince: since },
    });
    return res.count;
  }

  /** Tally was read and said what it holds of these: checked. */
  async checked(db: Db, conn: Pick<PullConn, 'companyId' | 'mode' | 'epoch'>, ids: number[]): Promise<void> {
    if (!ids.length) return;
    await db.tallyJob.updateMany({ where: { companyId: conn.companyId, mode: conn.mode, tallyEpoch: conn.epoch, tallyMasterId: { in: ids.map((i) => BigInt(i)) }, lane: 'VOUCHER', notCheckedSince: { not: null } }, data: { notCheckedSince: null } });
  }

  /** A person resumed the reads: what could not be read back after a stop is asked for again. */
  async recheckNotChecked(db: Db, conn: Pick<PullConn, 'companyId' | 'mode' | 'epoch'>): Promise<void> {
    const jobs = await db.tallyJob.findMany({
      where: { companyId: conn.companyId, mode: conn.mode, notCheckedSince: { not: null }, lane: 'VOUCHER', tallyEpoch: conn.epoch, tallyMasterId: { not: null }, state: { in: ['SYNCED', 'VERIFIED'] } },
      orderBy: [{ companyId: 'desc' }, { mode: 'desc' }, { seq: 'desc' }],
      take: RECHECK_JOBS,
      select: { tallyMasterId: true, docDate: true },
    });
    await this.askRecheck(db, conn, jobs.map((j) => ({ masterId: j.tallyMasterId!, date: j.docDate })));
  }

  /**
   * Whether Tally's data is still the one known (P4 5.5): the vouchers of the highest change numbers this service knows, and some
   * further back, read in one request before anything is sent or moved, with known ones on both sides of the dates of the first. What
   * was known of each goes with the request, so nothing read meanwhile is taken for it. False when nothing is known yet.
   */
  async askHistory(db: Db, conn: Pick<PullConn, 'companyId' | 'mode' | 'epoch'>): Promise<boolean> {
    const base = { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, deleted: false };
    const orderBy = [{ companyId: 'desc' as const }, { mode: 'desc' as const }, { epoch: 'desc' as const }, { alterId: 'desc' as const }];
    const select = HISTORY_LINK;
    const top = await db.tallyVoucherLink.findMany({ where: { ...base, alterId: { gt: 0 } }, orderBy, take: HISTORY_TOP, select });
    if (!top.length) return false;
    const all = [...top];
    const last = top[top.length - 1].alterId;
    for (let step = FIRST_STEP_BACK, i = 0; i < HISTORY_BACK && last > step; step *= BigInt(2), i++) {
      const one = await db.tallyVoucherLink.findFirst({ where: { ...base, alterId: { gt: 0, lte: last - step } }, orderBy, select });
      if (!one) break;
      if (!all.some((x) => x.masterId === one.masterId)) all.push(one);
    }
    const times = top.map((x) => x.date.getTime());
    const w = await this.around(db, conn, new Date(Math.min(...times)), new Date(Math.max(...times)), { alterId: { gt: 0 }, masterId: { notIn: top.map((x) => x.masterId) } });
    for (const one of w.known) if (!all.some((x) => x.masterId === one.masterId)) all.push(one);
    const known = all.map((x) => ({ id: Number(x.masterId), alterId: Number(x.alterId), guid: x.guid, reference: x.remoteId, date: fromDbDate(x.date) }));
    await this.ask(db, conn, { kind: 'EXPORT_VOUCHERS_BY_MASTERIDS', params: { ids: known.map((k) => k.id), top: top.length, known }, reason: 'HISTORY', priority: 'LOOK_UP', inBudget: true });
    return true;
  }

  /** A look-up read waits for Tally: nothing new is sent for the company until it is done. */
  async lookUpWaits(db: Db, conn: Pick<PullConn, 'companyId' | 'mode' | 'epoch'>): Promise<boolean> {
    return !!(await db.tallyReadRequest.findFirst({ where: { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, state: { in: ['PENDING', 'LEASED'] }, priority: 'LOOK_UP' }, select: { id: true } }));
  }

  // ---------------------------------------------------------------------------
  // Masters by change number (0.2.0 step 5-5, TALLY-DATA-CHECK 6k)
  // ---------------------------------------------------------------------------

  /**
   * Tally's master counter moved: the ledgers, items, groups and units changed in (position, counter], read type by type with the light
   * template (EXPORT_MASTERS_ALTERED, under a second from change 0 on the client's books), instead of the whole master list (85 to 153
   * s). A span that is all our own pushes (read back, tally_own_master_changes) moves the position with no read; one with a push still in
   * hand waits for its read-back, at most IN_HAND_MS. Paced like a window in office hours. The daily list stays: it also removes names
   * deleted in Tally, which no change number shows. `from`: where the cursor starts when it is first made (the counter heard before).
   * True when a read was asked.
   */
  async askMasterChanges(db: Db, conn: MasterConn, now: Date, from?: bigint | null): Promise<boolean> {
    if (conn.breakerAt || conn.mstCounter == null || conn.recheckSince) return false;
    const upTo = BigInt(conn.mstCounter);
    const cur = await this.cursor(db, conn, 'MASTER_CHANGES', '', from ?? upTo);
    if (cur.state !== 'IDLE' || cur.parkedAt || cur.position >= upTo) return false;
    const span = upTo - cur.position;
    const where = { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch };
    if (span <= BigInt(COUNT_AT_MOST)) {
      // At most COUNT_AT_MOST change numbers, one row each at most: the count stops there whatever the table holds
      const own = await db.tallyOwnMasterChange.count({ where: { ...where, alterId: { gt: cur.position, lte: upTo } }, take: COUNT_AT_MOST + 1 });
      if (BigInt(own) === span) {
        await this.moveTo(db, cur, upTo);
        return false;
      }
    }
    const since = cur.movedAt ?? now;
    if (!cur.movedAt) await db.tallyPullCursor.updateMany({ where: { id: cur.id }, data: { movedAt: now } });
    const inHand = now.getTime() - since.getTime() < IN_HAND_MS && !!(await db.tallyJob.findFirst({ where: { companyId: conn.companyId, mode: conn.mode, state: 'SENDING' }, select: { id: true } }));
    if (inHand || !this.mayScan(cur, now, await this.p95Of(db, conn.mode, 'EXPORT_MASTERS_ALTERED'))) return false;
    const r = await this.askMasterType(db, conn, cur.id, MASTER_TYPES[0], cur.position, upTo);
    await db.tallyPullCursor.updateMany({ where: { id: cur.id, state: 'IDLE' }, data: { state: 'WAITING', upper: upTo, runId: r.id, lastAt: now, page: BigInt(0) } });
    return true;
  }

  /** One type's read of a window of master changes, on the MASTER_CHANGES cursor: light, small, in the budget. */
  askMasterType(db: Db, conn: Pick<PullConn, 'companyId' | 'mode' | 'epoch'>, cursorId: string, type: MasterType, after: bigint, upTo: bigint): Promise<TallyReadRequest> {
    return this.ask(db, conn, { kind: 'EXPORT_MASTERS_ALTERED', params: { type, after: Number(after), upTo: Number(upTo) }, reason: MASTER_CHANGES, priority: 'PULL_ONE', inBudget: true, cursorId });
  }

  /**
   * The setup's check of the ledgers and groups it needs (0.2.0 step 5-5): one EXPORT_MASTER_BY_NAME read for each, tens of milliseconds
   * each, instead of the whole master list. One batch waits at most: none is asked while one of an earlier batch still waits. The number
   * asked.
   */
  async askNames(db: Db, conn: Pick<PullConn, 'companyId' | 'mode' | 'epoch'>, names: { type: 'LEDGER' | 'GROUP'; name: string }[]): Promise<number> {
    if (!names.length || (await this.namesWaiting(db, conn))) return 0;
    for (const n of names) await this.ask(db, conn, { kind: 'EXPORT_MASTER_BY_NAME', params: { type: n.type, name: n.name }, reason: SETUP_NAME, priority: 'PULL_ONE', inBudget: true });
    return names.length;
  }

  /** A read of the setup's names still waits for the connector, or for its answer to be read. */
  async namesWaiting(db: Db | PrismaService, conn: Pick<PullConn, 'companyId' | 'mode' | 'epoch'>): Promise<boolean> {
    return !!(await db.tallyReadRequest.findFirst({ where: { companyId: conn.companyId, state: { in: ['PENDING', 'LEASED', 'DONE'] }, mode: conn.mode, epoch: conn.epoch, reason: SETUP_NAME, stagedAt: null }, select: { id: true } }));
  }

  // ---------------------------------------------------------------------------
  // Names and voucher types
  // ---------------------------------------------------------------------------

  /** The master list, unless one is already waiting. */
  async askMasters(db: Db, conn: Pick<PullConn, 'companyId' | 'mode' | 'epoch'>, now: Date): Promise<boolean> {
    return this.askOnce(db, conn, 'MASTERS', 'EXPORT_MASTERS', now);
  }

  /** The voucher types and their number series, unless one is already waiting. */
  async askTypes(db: Db, conn: Pick<PullConn, 'companyId' | 'mode' | 'epoch'>, now: Date): Promise<boolean> {
    return this.askOnce(db, conn, 'TYPES', 'EXPORT_VOUCHER_TYPES', now);
  }

  private async askOnce(db: Db, conn: Pick<PullConn, 'companyId' | 'mode' | 'epoch'>, stream: 'MASTERS' | 'TYPES', kind: TallyReadKind, now: Date): Promise<boolean> {
    const cur = await this.cursor(db, conn, stream);
    if (cur.state !== 'IDLE' || cur.parkedAt) return false;
    const r = await this.ask(db, conn, { kind, params: {}, reason: stream, priority: 'HEAVY', inBudget: true, cursorId: cur.id });
    await db.tallyPullCursor.updateMany({ where: { id: cur.id, state: 'IDLE' }, data: { state: 'WAITING', runId: r.id, lastAt: now } });
    return true;
  }

  // ---------------------------------------------------------------------------
  // Failures
  // ---------------------------------------------------------------------------

  /** Parks a cursor with its alert, in one transaction: its position stays, nothing parked is skipped, a person resumes it. */
  async park(db: Db | PrismaService, cursorId: string, code: string, now: Date): Promise<void> {
    const res = await db.tallyPullCursor.updateMany({ where: { id: cursorId, parkedAt: null }, data: { parkedAt: now, lastErrorCode: code, attempts: { increment: 1 }, alertedAt: now } });
    if (!res.count) return;
    const cur = await db.tallyPullCursor.findUnique({ where: { id: cursorId } });
    if (cur) await this.alerts.parked(db, cur);
  }
}
