import { BadRequestException, ConflictException, Injectable, NotFoundException } from '@nestjs/common';
import { Prisma, TallyConnection, TallyJob } from '@prisma/client';
import { ERROR_CODES, MAX_NOTE_LENGTH } from '../../../common/constants/business.constants';
import { RequestUser } from '../../../common/decorators/current-user.decorator';
import { businessDateOf, isRealDate, startOfBusinessDay } from '../../../common/utils/date.util';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { TALLY_AUDIT, TallyAuditService } from '../audit/tally-audit.service';
import { assertCompanyFree } from '../connections/company-guard';
import { ConnectionsService } from '../connections/connections.service';
import { maskBank, maskDigits, UNCHECKED_RENAME } from '../domain/mapping';
import type { MasterCheck } from '../domain/masters';
import { isDone, PERSON_STATES, WAIT_PREFIX } from '../domain/rules';
import type { BankMode, ProblemSubject, TallyErrorCode, TallyJobState } from '../domain/types';
import { esc } from '../domain/xml';
import { MappingService } from '../mapping/mapping.service';
import { tallySpelling } from '../mapping/tally-spelling';
import { withCompanyLock } from '../queue/company-lock';
import { QueueService } from '../queue/queue.service';
import { OwnerReaderService, REQUEUE_COUNT_CAP, SOURCES } from '../sources/owner-reader.service';
import { MappingEditDto, SeriesExpectedDto } from './dto/console.dto';
import { jobRow } from './presenters';
import { ConsoleReadService } from './console-read.service';
import { markDirty } from '../pull/day-marks';
import { ScanService } from '../queue/scan.service';

type Db = Prisma.TransactionClient;

const BANK_MODES: BankMode[] = ['UPI', 'BANK', 'CARD', 'CHEQUE'];
/** Not yet in Tally, or waiting for a person: a company change waits until none is left (0.2.0 piece 12). */
const WAITING_FOR_TALLY: TallyJobState[] = ['QUEUED', 'HELD', 'SENDING', 'FAILED', 'DLQ'];
/** Documents named in one audit line. */
const AUDIT_DOCS = 50;

/** A real calendar date as YYYY-MM-DD: the instant that business day starts in the business zone (date.util); else null. */
export function businessDayStart(date: string | undefined): Date | null {
  return isRealDate(date) ? startOfBusinessDay(date) : null;
}

/** A master that is not as it should be in Tally: what a person chooses is kept with the job. */
const MASTER_CODES: TallyErrorCode[] = ['MASTER_CHANGED', 'MASTER_DIFFERS'];

export function requireNote(note: string | undefined): string {
  const n = (note ?? '').trim();
  if (!n) throw new BadRequestException({ error: ERROR_CODES.NOTE_REQUIRED, message: 'Write a note.' });
  if (n.length > MAX_NOTE_LENGTH) throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: `A note has at most ${MAX_NOTE_LENGTH} characters.` });
  return n;
}

/**
 * The console's commands (demo console.ts): running the queue, the needs-a-person list and the settings. tally:manage only.
 * Every step takes the company's lock, so it never races the scan or the connector, and is audited in the same transaction.
 */
@Injectable()
export class ConsoleActionsService {
  constructor(
    private readonly prisma: PrismaService,
    private readonly connections: ConnectionsService,
    private readonly mapping: MappingService,
    private readonly queue: QueueService,
    private readonly owners: OwnerReaderService,
    private readonly audit: TallyAuditService,
    private readonly read: ConsoleReadService,
    private readonly scan: ScanService,
  ) {}

  private async locked<T>(companyId: string, fn: (db: Db) => Promise<T>): Promise<T> {
    const res = await withCompanyLock(this.prisma, companyId, fn, { wait: true, timeoutMs: 60_000, refuseWhenBusy: true });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The queue is busy: try again in a moment.' });
    return res.value;
  }

  private async requireConnection(companyId: string, db?: Db): Promise<TallyConnection> {
    const conn = await this.connections.active(companyId, db);
    if (!conn) throw new NotFoundException({ error: ERROR_CODES.CONNECTION_NOT_FOUND, message: 'No connection is paired for this company.' });
    return conn;
  }

  private async personJob(db: Db, companyId: string, id: string): Promise<TallyJob> {
    const j = await db.tallyJob.findFirst({ where: { id, companyId } });
    if (!j) throw new NotFoundException({ error: ERROR_CODES.TALLY_JOB_NOT_FOUND, message: `Tally job ${id} not found.` });
    if (!PERSON_STATES.includes(j.state as TallyJobState)) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: `${j.docNo} is not waiting for a person.` });
    return j;
  }

  /**
   * A job a person may close with a note: one on the needs-a-person list, or one that waits for something that may never come (a
   * parent with no job, a document that cannot be built yet) and that Tally has never been sent.
   */
  private async closable(db: Db, companyId: string, id: string): Promise<TallyJob> {
    const j = await db.tallyJob.findFirst({ where: { id, companyId } });
    const unsent = j?.state === 'HELD' && !j.outcomeUnknown && j.tallyMasterId == null;
    const waits = unsent && ((!j!.payloadXml && !j!.errorCode) || j!.dependsOn.some((d) => d.startsWith(WAIT_PREFIX)));
    if (j && waits) return j;
    // It waits for a job that was withdrawn (D-N10): that one never reaches Tally, so this can only be closed with a note
    const deps = unsent ? j!.dependsOn.filter((d) => !d.startsWith(WAIT_PREFIX)) : [];
    if (j && deps.length && (await db.tallyJob.findFirst({ where: { id: { in: deps }, state: 'WITHDRAWN' }, select: { id: true } }))) return j;
    return this.personJob(db, companyId, id);
  }

  private async refresh(db: Db, conn: TallyConnection, now: Date) {
    const row = await this.mapping.ensure(db, conn.companyId);
    await this.queue.refreshHolds(db, conn, this.mapping.toData(row), now);
  }

  // ---------------------------------------------------------------------------
  // Running the queue
  // ---------------------------------------------------------------------------

  /**
   * Pause stops sending for this company only; Send next and reading go on, and the other company of the same connector carries on.
   * Resume carries on in queue order. Each says why (0.2.0 step 3-5, D2-56): the reason is required and kept in the audit.
   */
  async pause(companyId: string, user: RequestUser, paused: boolean, rawNote?: string) {
    const note = requireNote(rawNote);
    return this.locked(companyId, async (db) => {
      const conn = await this.requireConnection(companyId, db);
      await db.tallyConnection.update({ where: { id: conn.id }, data: { paused } });
      await this.audit.log(db, companyId, user, TALLY_AUDIT.PAUSED, paused ? `Tally sync paused: nothing goes until Resume or Send next. ${note}` : `Tally sync resumed. ${note}`);
      return { paused };
    });
  }

  /**
   * Marks the next job to go now, ignoring backoff and pause for that one job (README decision 18): with a real connector the
   * service hands the job over and the result shows on the console.
   */
  async sendNext(companyId: string, now = new Date()) {
    return this.locked(companyId, async (db) => {
      const conn = await this.requireConnection(companyId, db);
      if (!this.connections.connectorAlive(conn, now)) return { did: 'WAITING' as const, text: 'No connector connected.' };
      // Nothing is handed out while one of these holds the company, whoever asks: said, not marked
      if (conn.breakerAt || conn.heldCode || conn.recheckSince || conn.wrongCompany || conn.backup) return { did: 'WAITING' as const, text: this.connections.healthText(conn, now) ?? 'Nothing can be sent now.' };
      const inFlight = await db.tallyJob.findFirst({ where: { state: 'SENDING', leasedBy: conn.clientId } });
      if (inFlight) return { did: 'WAITING' as const, text: `A job is already in flight: ${inFlight.docNo}.`, jobId: inFlight.id };
      await this.refresh(db, conn, now);
      const marked = await this.queue.markedNext(db, companyId, conn.mode);
      const next = marked ?? (await db.tallyJob.findFirst({ where: { companyId, mode: conn.mode, state: 'QUEUED' }, orderBy: [{ lane: 'asc' }, { seq: 'asc' }] }));
      if (!next) {
        const stuck = await db.tallyJob.findFirst({ where: { companyId, mode: conn.mode, state: { in: ['HELD', 'FAILED', 'DLQ', 'SENDING'] } }, select: { id: true } });
        return { did: 'NOTHING' as const, text: stuck ? 'Nothing can go yet: see what is held or on the needs-a-person list.' : 'Nothing to send: the queue is empty.' };
      }
      await db.tallyJob.update({ where: { id: next.id }, data: { sendNow: true } });
      return { did: 'LEASED' as const, text: `${next.docNo}: given to the connector.`, jobId: next.id };
    });
  }

  // ---------------------------------------------------------------------------
  // Needs a person: Retry, Fix mapping and retry, Resolve with a note
  // ---------------------------------------------------------------------------

  /**
   * Back in line, attempts and read-back tries reset. Never twice (business logic section 8): a job Tally may hold (its
   * outcome unknown, or Tally's id known) keeps outcomeUnknown, so the Retry starts with a lookup and never posts again. One
   * Tally stopped on may be sent again only now, because a person said so (stopsSeen).
   */
  private async requeue(db: Db, j: Pick<TallyJob, 'id' | 'outcomeUnknown' | 'tallyMasterId' | 'stops'>, user: RequestUser, text: string, now: Date) {
    await db.tallyJob.update({
      where: { id: j.id },
      data: {
        state: 'QUEUED', attempts: 0, readBackTries: 0, stopsSeen: j.stops, lostReplies: 0, outcomeUnknown: j.outcomeUnknown || j.tallyMasterId != null, nextAttemptAt: null, errorCode: null, errorText: null,
        problem: Prisma.DbNull, lookupBy: null, leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null,
      },
    });
    await db.tallyAttempt.create({ data: { jobId: j.id, outcome: 'PERSON', text, by: user.id, at: now } });
  }

  async retry(companyId: string, user: RequestUser, id: string, now = new Date()) {
    const row = await this.locked(companyId, async (db) => {
      const j = await this.personJob(db, companyId, id);
      const conn = await this.requireConnection(companyId, db);
      // They saw what Tally holds of it, and chose the app's version: it goes over exactly that
      const check = (j.masterCheck ?? null) as MasterCheck | null;
      if (check?.seen && MASTER_CODES.includes(j.errorCode as TallyErrorCode)) await db.tallyJob.update({ where: { id: j.id }, data: { masterCheck: { ...check, over: check.seen, seen: undefined, diffs: undefined } as unknown as Prisma.InputJsonValue } });
      // They checked the same-named master in Tally and chose to link it (0.2.0 step 3, masters by GUID): exactly the one they were shown
      if (check?.seenGuid && j.errorCode === 'MASTER_NAME_TAKEN') await db.tallyJob.update({ where: { id: j.id }, data: { masterCheck: { ...check, link: check.seenGuid, linkBy: user.id, seenGuid: undefined } as unknown as Prisma.InputJsonValue } });
      // Tally no longer has the master linked by its GUID (0.2.0 3-2), and they checked it there: looked up by its name from now on, as one
      // never linked is, until a read-back links it again
      if (j.errorCode === 'MASTER_NOT_IN_TALLY') {
        const link = await db.tallyMasterLink.findUnique({ where: { companyId_mode_ref: { companyId: j.companyId, mode: j.mode, ref: j.ref } }, select: { guid: true } });
        if (link) await db.tallyJob.update({ where: { id: j.id }, data: { masterCheck: { ...(check ?? {}), guidGone: link.guid } as unknown as Prisma.InputJsonValue } });
      }
      if (j.payloadXml) await this.requeue(db, j, user, 'Retried by a person.', now);
      else await this.queue.buildAgain(db, conn, { id: j.id }, { outcome: 'PERSON', text: 'Retried by a person.', by: user.id }, now);
      await this.refresh(db, conn, now);
      await this.audit.log(db, companyId, user, TALLY_AUDIT.RETRY, `${j.docNo}: retried.`, { jobId: j.id, ref: j.ref, docNo: j.docNo });
      return jobRow((await db.tallyJob.findUnique({ where: { id: j.id } }))!);
    });
    return row.state === 'HELD' ? this.built(companyId, id, now, row) : row;
  }

  /** What a person's step marked to be built again, built now, the owners read with no lock held; one that cannot be read leaves it to the scan. */
  private async built<T>(companyId: string, id: string, now: Date, row: T): Promise<T | ReturnType<typeof jobRow>> {
    const conn = await this.requireConnection(companyId);
    await this.queue.buildWaiting(this.prisma, conn, now);
    const j = await this.prisma.tallyJob.findFirst({ where: { id, companyId } });
    return j ? jobRow(j) : row;
  }

  /**
   * What the job needed gets its name (demo fixMappingAndRetry), then every waiting job with the same problem, and every job
   * not done that froze the old name, is requeued and rebuilt (business logic 7.2). A missing name (NO_TALLY_NAME) is taken at
   * once, as the demo does: pre-flight then checks it against Tally's master list when there is one. A rename (UNKNOWN_LEDGER,
   * UNKNOWN_ITEM) is refused when Tally's list is known and lacks the name; before any list it is taken, and checked when the
   * list next arrives (reads.service.ts afterMasters).
   */
  async fix(companyId: string, user: RequestUser, id: string, rawName: string | undefined, now = new Date()) {
    const name = (rawName ?? '').trim();
    if (!name) throw new BadRequestException({ error: ERROR_CODES.NAME_REQUIRED, message: 'Enter the name Tally holds.' });
    // The owner's banks, only when a bank is what is asked for, before the lock
    const asked = await this.prisma.tallyJob.findFirst({ where: { id, companyId }, select: { problem: true } });
    const base = (asked?.problem as ProblemSubject | null | undefined)?.kind === 'TENDER' ? await this.owners.loadBase(companyId) : null;
    const res = await this.locked(companyId, async (db) => {
      const j = await this.personJob(db, companyId, id);
      const conn = await this.requireConnection(companyId, db);
      const p = j.problem as unknown as ProblemSubject | null;
      if (!p) throw new ConflictException({ error: ERROR_CODES.NOTHING_TO_MAP, message: 'This problem is not a missing name: use Retry, or resolve it with a note.' });
      let label = p.name;
      let from: string | null = null;
      if (p.kind === 'TENDER') {
        const bank = [...(base?.banks.values() ?? [])].find((b) => b.bank_id === name || b.name === name || b.tally_name === name);
        if (!bank) throw new ConflictException({ error: ERROR_CODES.NOT_A_BANK, message: `"${maskBank(name)}" is not on this company's bank list.` });
        const row = await this.mapping.ensure(db, companyId);
        const tenderBanks = { ...this.mapping.toData(row).tenderBanks, [p.id as BankMode]: bank.bank_id };
        await db.tallyMapping.update({ where: { companyId }, data: { tenderBanks, updatedBy: user.id } });
        label = `${p.id} payments → ${maskBank(bank.name)}`;
      } else {
        if (p.kind === 'RENAMED') {
          const type = j.errorCode === 'UNKNOWN_ITEM' ? 'STOCKITEM' : 'LEDGER';
          const checked = await this.renameInTally(db, companyId, type, name);
          from = p.id;
          await this.saveOverride(db, companyId, type === 'STOCKITEM' ? 'ITEM_NAME' : 'LEDGER_NAME', p.id, checked ?? name, checked ? 'RENAMED' : UNCHECKED_RENAME, j.id, user);
          if (!checked) label = `${p.name} (checked against Tally when its master list is next read)`;
        } else if (p.kind === 'LEDGER_SETTING' && p.id.startsWith('MAPPING:')) {
          const key = p.id.slice('MAPPING:'.length);
          const row = await this.mapping.ensure(db, companyId);
          await db.tallyMapping.update({ where: { companyId }, data: { ledgers: { ...this.mapping.toData(row).ledgers, [key]: await this.spelled(db, companyId, 'LEDGER', name) }, updatedBy: user.id } });
        } else {
          await this.saveOverride(db, companyId, p.kind, p.id, await this.spelled(db, companyId, p.kind === 'ITEM' || p.kind === 'WM_ITEM' ? 'STOCKITEM' : 'LEDGER', name), 'FIXED', j.id, user);
        }
        if (p.kind === 'BANK') label = maskBank(p.name);
      }
      // The fix may free other jobs: anything that failed on the same name, and anything frozen with the old one
      const why = { outcome: 'PERSON', text: maskDigits(`Mapping fixed by a person: ${label}.`), by: user.id };
      const freed = await this.queue.buildAgain(db, conn, { state: { in: PERSON_STATES }, errorCode: j.errorCode, problem: { equals: j.problem as Prisma.InputJsonValue } }, why, now);
      if (from) freed.push(...(await this.queue.buildAgain(db, conn, { payloadXml: { contains: `>${esc(from)}<` } }, why, now)));
      const shown = p.kind === 'BANK' || p.kind === 'TENDER' ? label : maskDigits(`${p.name} → ${name}`);
      const many = freed.length > AUDIT_DOCS ? ` and ${freed.length - AUDIT_DOCS} more` : '';
      await this.audit.log(db, companyId, user, TALLY_AUDIT.MAPPING_FIXED, `${shown}; ${freed.slice(0, AUDIT_DOCS).join(', ') || 'nothing'}${many} back in the queue.`, { jobId: j.id, ref: j.ref, docNo: j.docNo });
      return { freed };
    });
    await this.queue.buildWaiting(this.prisma, await this.requireConnection(companyId), now);
    return res;
  }

  /**
   * A rename must be a name Tally holds once its master list is known (NOT_IN_TALLY otherwise), whatever its capitals: the name as
   * Tally spells it. Null when no list has been read yet, so the name is taken and checked at the next read.
   */
  private async renameInTally(db: Db, companyId: string, type: 'LEDGER' | 'STOCKITEM', name: string): Promise<string | null> {
    const known = await db.tallyMasterName.findFirst({ where: { companyId, type }, select: { name: true } });
    if (!known) return null;
    const held = (await tallySpelling(db, companyId, type, [name])).get(name);
    if (!held) throw new ConflictException({ error: ERROR_CODES.NOT_IN_TALLY, message: `Tally has no "${name}".` });
    return held;
  }

  /** The name as Tally spells it, when its list holds it whatever its capitals; else as given (pre-flight checks it). */
  private async spelled(db: Db, companyId: string, type: 'LEDGER' | 'STOCKITEM', name: string): Promise<string> {
    return (await tallySpelling(db, companyId, type, [name])).get(name) ?? name;
  }

  private async saveOverride(db: Db, companyId: string, subjectKind: string, subjectId: string, tallyName: string, source: string, jobId: string | null, user: { id: string }) {
    await db.tallyNameOverride.upsert({
      where: { companyId_subjectKind_subjectId: { companyId, subjectKind, subjectId } },
      create: { companyId, subjectKind, subjectId, tallyName, source, jobId, createdBy: user.id },
      update: { tallyName, source, jobId },
    });
  }

  /** The job goes no further; its series can go on (demo resolveJob). The nightly check lists the document as unsent. */
  async resolve(companyId: string, user: RequestUser, id: string, rawNote: string | undefined, now = new Date()) {
    const note = requireNote(rawNote);
    return this.locked(companyId, async (db) => {
      const j = await this.closable(db, companyId, id);
      const conn = await this.requireConnection(companyId, db);
      // A ledger or item left as Tally holds it: that is what was agreed on, from now on
      const check = (j.masterCheck ?? null) as MasterCheck | null;
      const kept = check?.seen && MASTER_CODES.includes(j.errorCode as TallyErrorCode) ? { ...check, accepted: check.seen } : null;
      await db.tallyJob.update({ where: { id: j.id }, data: { state: 'RESOLVED', resolvedNote: note, heldReason: null, ...(kept ? { masterCheck: kept as unknown as Prisma.InputJsonValue } : {}), leasedBy: null, leasedAt: null, leaseExpiresAt: null, step: null, attemptId: null } });
      await db.tallyAttempt.create({ data: { jobId: j.id, outcome: 'PERSON', code: j.errorCode, text: `Resolved with a note: ${note}`, by: user.id, at: now } });
      // The app still holds the document: its day is counted with it
      if (j.lane === 'VOUCHER') await markDirty(db, companyId, j.mode, [j.docDate]);
      if (j.action === 'CREATE') await this.queue.advanceSeriesFast(db, companyId, j.mode, j.seriesKey, j.seriesFy);
      await this.refresh(db, conn, now);
      await this.audit.log(db, companyId, user, TALLY_AUDIT.JOB_RESOLVED, `${j.docNo}: resolved with a note, not sent: ${note}`, { jobId: j.id, ref: j.ref, docNo: j.docNo });
      return jobRow((await db.tallyJob.findUnique({ where: { id: j.id } }))!);
    });
  }

  // ---------------------------------------------------------------------------
  // Settings
  // ---------------------------------------------------------------------------

  /**
   * The sync start (Indian business date). Moving it back runs a sweep from the new start at once, under the company's lock,
   * so the older documents are queued now (demo setSyncStart queues them in the same save); queuedOlder is how many, counted
   * first from the owners' views, and swept says whether the sweep ran (if it failed, the 02:30 sweep queues them). Opening
   * bills never go: their views leave them out.
   */
  async setSyncStart(companyId: string, user: RequestUser, date: string | undefined, rawNote?: string, now = new Date()) {
    const start = businessDayStart(date);
    if (!start) throw new BadRequestException({ error: ERROR_CODES.DATE, message: 'Choose a date.' });
    const conn = await this.requireConnection(companyId);
    const back = start < conn.syncStart;
    // Moving it back (0.2.0 piece 12): a note, kept in the audit, and never before the floor
    const note = back ? requireNote(rawNote) : rawNote?.trim() || null;
    if (back) this.checkFloor(conn, start);
    const { queued: queuedOlder, queuedCapped: olderCapped, uncounted } = back ? await this.countRequeued(companyId, start, conn.syncStart) : { queued: 0, queuedCapped: false, uncounted: [] as string[] };
    const saved = await this.locked(companyId, async (db) => {
      const fresh = (await db.tallyConnection.findUnique({ where: { id: conn.id } })) ?? conn;
      if (start < fresh.syncStart) this.checkFloor(fresh, start);
      // What it queues now and is dated before the start it had is looked up by its number first: a voucher typed in Tally meanwhile has
      // no reference of ours. Kept at the latest start it was moved back from
      const before = start < fresh.syncStart ? (fresh.numberFirstBefore && fresh.numberFirstBefore > fresh.syncStart ? fresh.numberFirstBefore : fresh.syncStart) : fresh.numberFirstBefore;
      const updated = await db.tallyConnection.update({ where: { id: conn.id }, data: { syncStart: start, numberFirstBefore: before } });
      // Each series' expected number starts again from the lowest issued since the new start
      await db.seriesExpected.deleteMany({ where: { companyId, mode: conn.mode } });
      const moved = start < fresh.syncStart ? ` Moved back from ${businessDateOf(fresh.syncStart)}: ${queuedOlder}${olderCapped ? ' or more' : ''} documents to queue${uncounted.length ? ` (not counted: ${uncounted.join(', ')})` : ''}, each looked up by its number in Tally first.` : '';
      await this.audit.log(db, companyId, user, TALLY_AUDIT.SYNC_START, `Tally sync start set to ${date}.${moved}${note ? ` Note: ${note}` : ''}`);
      return updated;
    });
    // The sweep waits up to a minute for a round in progress (its lease), reads everything from the new start with no lock, and
    // takes the company's lock per page to create; not finished here, the next round carries it on from where it stopped
    const swept = back ? await this.scan.run(saved, 'SWEEP', now, { wait: true }) : false;
    return { syncStart: start.toISOString(), queuedOlder, swept };
  }

  /**
   * What moving the sync start to `date` would do, without doing it (0.2.0 piece 12): the documents it queues for Tally (ready ones last
   * changed between the new start and the current one, counted in the owners' views as the sweep reads them), the views that could not
   * be counted, and the floor it may not go before.
   */
  async previewSyncStart(companyId: string, date: string | undefined) {
    const start = businessDayStart(date);
    if (!start) throw new BadRequestException({ error: ERROR_CODES.DATE, message: 'Choose a date.' });
    const conn = await this.requireConnection(companyId);
    const back = start < conn.syncStart;
    const floor = this.floorOf(conn);
    const { queued, queuedCapped, uncounted } = back && start >= floor ? await this.countRequeued(companyId, start, conn.syncStart) : { queued: 0, queuedCapped: false, uncounted: [] as string[] };
    return { syncStart: conn.syncStart.toISOString(), date: start.toISOString(), back, floor: floor.toISOString(), allowed: !back || start >= floor, noteRequired: back, queued, queuedCapped, uncounted };
  }

  /** The earliest sync start allowed: the one the connection was paired (or switched mode) with. Before it, Tally had the documents already. */
  private floorOf(conn: TallyConnection): Date {
    return conn.syncStartFloor ?? conn.baselineAt;
  }

  private checkFloor(conn: TallyConnection, start: Date) {
    const floor = this.floorOf(conn);
    if (start < floor) {
      throw new ConflictException({
        error: ERROR_CODES.SYNC_START_FLOOR,
        message: `The sync start cannot go before ${businessDateOf(floor)}, the date this connection was paired with: documents before it were in Tally already, and sending them could post them twice.`,
        details: { floor: floor.toISOString() },
      });
    }
  }

  /**
   * Ready documents last changed in [from, to), view by view; a view that cannot be read is named, never guessed (the sweep still
   * reads it). Each view is counted up to REQUEUE_COUNT_CAP: past it queuedCapped says the figure is "at least" (0.2.0 step 2a-1).
   */
  private async countRequeued(companyId: string, from: Date, to: Date): Promise<{ queued: number; queuedCapped: boolean; uncounted: string[] }> {
    let queued = 0;
    let queuedCapped = false;
    const uncounted: string[] = [];
    for (const s of SOURCES) {
      if (s.kind === 'LEDGER_CUSTOMER' || s.kind === 'LEDGER_SUPPLIER' || s.kind === 'STOCK_ITEM') continue;
      try {
        const n = await this.owners.countBetween(s.kind, companyId, from, to);
        queued += Math.min(n, REQUEUE_COUNT_CAP);
        queuedCapped ||= n > REQUEUE_COUNT_CAP;
      } catch {
        uncounted.push(s.view);
      }
    }
    return { queued, queuedCapped, uncounted };
  }

  async setTenderBank(companyId: string, user: RequestUser, mode: string, bankId: string | null | undefined) {
    if (!BANK_MODES.includes(mode as BankMode)) throw new BadRequestException({ error: ERROR_CODES.INVALID_MODE, message: `Mode must be one of ${BANK_MODES.join(', ')}.` });
    let label = 'no bank (a job needing one waits for a person)';
    if (bankId) {
      const base = await this.owners.loadBase(companyId);
      const bank = base.banks.get(bankId);
      if (!bank) throw new NotFoundException({ error: ERROR_CODES.BANK_NOT_FOUND, message: `Bank ${bankId} not found.` });
      label = maskBank(bank.name);
    }
    return this.locked(companyId, async (db) => {
      const row = await this.mapping.ensure(db, companyId);
      const tenderBanks = { ...this.mapping.toData(row).tenderBanks, [mode]: bankId ?? null };
      await db.tallyMapping.update({ where: { companyId }, data: { tenderBanks, updatedBy: user.id } });
      await this.audit.log(db, companyId, user, TALLY_AUDIT.MAPPING_FIXED, `${mode} payments now go to ${label}.`);
      return tenderBanks;
    });
  }

  /** A partial mapping. Nothing already frozen changes: only new builds and rebuilds use it. */
  async editMapping(companyId: string, user: RequestUser, body: MappingEditDto) {
    const strings = (o: unknown, field: string, keys: string[]) => {
      if (o === undefined) return undefined;
      const obj = o as Record<string, unknown>;
      for (const [k, v] of Object.entries(obj)) {
        if (!keys.includes(k) || typeof v !== 'string' || !v.trim() || v.length > 100) throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: `${field}.${k} must be a known key with a name of 1 to 100 characters.` });
      }
      return obj as Record<string, string>;
    };
    const voucherTypes = strings(body.voucherTypes, 'voucherTypes', ['salesInstitutional', 'salesRetail', 'salesLulu', 'creditNote', 'purchase', 'receipt', 'payment', 'contra', 'stockJournal']);
    const ledgers = strings(body.ledgers, 'ledgers', ['sales', 'purchaseLocal', 'purchaseInterstate', 'cgst', 'sgst', 'igst', 'roundOff', 'creditNoteWithoutRef']);
    const badErp = (e: unknown) => e !== undefined && e !== null && (typeof e !== 'string' || !e.trim() || e.length > 40);
    if (body.units !== undefined && (!Array.isArray(body.units) || body.units.length > 200 || body.units.some((u) => typeof u?.name !== 'string' || !u.name.trim() || u.name.length > 40 || !Number.isInteger(u.decimals) || u.decimals < 0 || u.decimals > 4 || badErp(u.erp)))) {
      throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'units must be a list of { name, decimals, erp? } with 0 to 4 decimals.' });
    }
    const time = /^([01]\d|2[0-3]):[0-5]\d$/;
    if (body.backupWindows !== undefined && (!Array.isArray(body.backupWindows) || body.backupWindows.length > 10 || body.backupWindows.some((w) => !time.test(w?.from ?? '') || !time.test(w?.to ?? '')))) {
      throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'backupWindows must be a list of { from: "HH:MM", to: "HH:MM" } in Indian time.' });
    }
    // The text a level carries is the level's own (inventory)
    const udf = body.priceUdf as Record<string, unknown> | undefined;
    if (udf !== undefined && (Object.keys(udf).some((k) => k !== 'tag' && k !== 'index') || (udf.tag !== undefined && !(typeof udf.tag === 'string' && /^[A-Za-z0-9_]{1,60}$/.test(udf.tag))) || (udf.index !== undefined && !Number.isInteger(udf.index)))) {
      throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'priceUdf must be { tag, index }.' });
    }
    const view = await this.locked(companyId, async (db) => {
      for (const [k, v] of Object.entries(ledgers ?? {})) ledgers![k] = await this.checkIfKnown(db, companyId, 'LEDGER', v, `ledgers.${k}`);
      for (const [k, v] of Object.entries(voucherTypes ?? {})) voucherTypes![k] = await this.checkIfKnown(db, companyId, 'VOUCHERTYPE', v, `voucherTypes.${k}`);
      for (const u of body.units ?? []) u.name = await this.checkIfKnown(db, companyId, 'UNIT', u.name, 'units');
      const row = await this.mapping.ensure(db, companyId);
      const cur = this.mapping.toData(row);
      const data: Prisma.TallyMappingUpdateInput = { updatedBy: user.id };
      if (voucherTypes) data.voucherTypes = { ...cur.voucherTypes, ...voucherTypes };
      if (ledgers) data.ledgers = { ...cur.ledgers, ...ledgers };
      if (body.priceUdf) data.priceUdf = { ...cur.priceUdf, ...body.priceUdf };
      // A person's units replace their earlier ones; the units read from Tally's master list stay
      if (body.units) data.units = [...body.units.map((u) => ({ name: u.name.trim(), decimals: u.decimals, ...(u.erp?.trim() ? { erp: u.erp.trim() } : {}) })), ...cur.units.filter((u) => u.auto)];
      if (body.backupWindows) data.backupWindows = body.backupWindows.map((w) => ({ from: w.from, to: w.to }));
      for (const k of ['batch', 'godown', 'wmPrefix', 'wmStockGroup', 'debtorsGroup', 'creditorsGroup'] as const) {
        const v = body[k];
        if (v !== undefined) {
          if (!v.trim()) throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: `${k} cannot be empty.` });
          data[k] = v;
        }
      }
      if (body.sendSalesCancel !== undefined) data.sendSalesCancel = body.sendSalesCancel;
      if (body.typeCheck !== undefined) data.typeCheck = body.typeCheck;
      if (body.tallyCompany !== undefined && body.tallyCompany.trim() !== cur.tallyCompany) data.tallyCompany = await this.moveCompany(db, companyId, body, cur.tallyCompany);
      await db.tallyMapping.update({ where: { companyId }, data });
      const fields = Object.keys(data).filter((k) => k !== 'updatedBy');
      await this.audit.log(db, companyId, user, TALLY_AUDIT.MAPPING_FIXED, `Tally mapping changed: ${fields.join(', ') || 'nothing'}.`);
      const conn = await this.connections.active(companyId, db);
      // Jobs that waited only for a unit go again with the units as now set
      if (conn && body.units) await this.queue.requeueCode(db, conn, 'UNKNOWN_UNIT', 'The units were changed by a person: in line again.', new Date());
      if (conn) await this.queue.refreshHolds(db, conn, this.mapping.toData((await db.tallyMapping.findUnique({ where: { companyId } }))!), new Date());
      return this.read.mappingView(companyId);
    });
    const conn = body.units ? await this.connections.active(companyId) : null;
    if (conn) await this.queue.buildWaiting(this.prisma, conn, new Date());
    return view;
  }

  /**
   * The Tally company vouchers post to (P6 M8). It moves where they go, so it is confirmed by the caller and refused while any
   * voucher waits to go. The other company's ids and counters are its own: a new epoch begins, and the connector's next hello must
   * find that company open before anything is sent.
   */
  private async moveCompany(db: Db, companyId: string, body: MappingEditDto, from: string): Promise<string> {
    const name = body.tallyCompany!.trim();
    if (!name) throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'tallyCompany cannot be empty.' });
    if (body.confirmTallyCompany !== name) throw new BadRequestException({ error: ERROR_CODES.TALLY_COMPANY_CONFIRM, message: `Vouchers will post to "${name}" instead of "${from}": repeat the name in confirmTallyCompany to go on.` });
    const conn = await this.connections.active(companyId, db);
    // Anything not yet in Tally counts, on either lane and with a person too (0.2.0 piece 12): a ledger or item waiting, or a job in the
    // needs-a-person list, would otherwise go to the other company or be lost
    const waiting = await db.tallyJob.findFirst({ where: { companyId, ...(conn ? { mode: conn.mode } : {}), state: { in: WAITING_FOR_TALLY } }, select: { id: true } });
    if (waiting) throw new ConflictException({ error: ERROR_CODES.TALLY_QUEUE_NOT_EMPTY, message: 'Vouchers, ledgers or items are waiting to go to Tally, or wait for a person: change the company when the queue and the needs-a-person list are empty.' });
    if (conn) {
      // One Tally company never posts for two books (the pairing guard)
      await assertCompanyFree(db, companyId, name, conn.tallyCompanyGuid);
      await db.tallyConnection.update({
        where: { id: conn.id },
        // The GUID learned is kept (0.2.0 piece 12): the new name must be the same company in Tally (renamed), or the first hello refuses
        // it. Another company is paired again, naming its GUID
        data: { tallyCompanyName: name, epoch: conn.epoch + 1, epochFloor: null, vchCounter: null, mstCounter: null, changeFloor: null, deletionsTo: null, deletionsFrom: null, deletionsUpTo: null, priorToCheck: false, counterAt: null, openAt: null, counterSaidAt: null, noCounterSince: null, hiddenFrom: null, hiddenTo: null, hiddenSince: null, hiddenUntil: null, hiddenAlertedAt: null, companyOpen: false, wrongCompany: false },
      });
      await db.tallyWantedBody.deleteMany({ where: { companyId, mode: conn.mode } });
      // What was asked of the other company answers nothing now
      await db.tallyReadRequest.updateMany({ where: { companyId, mode: conn.mode, state: { in: ['PENDING', 'LEASED'] } }, data: { state: 'FAILED', error: 'The Tally company was changed since this was asked.', doneAt: new Date(), stagedAt: new Date() } });
    }
    return name;
  }

  /** Only when Tally's master list is known: a mapping name Tally does not hold is refused. The name as Tally spells it, else as given. */
  private async checkIfKnown(db: Db, companyId: string, type: 'LEDGER' | 'VOUCHERTYPE' | 'UNIT', name: string, field: string): Promise<string> {
    const known = await db.tallyMasterName.findFirst({ where: { companyId, type }, select: { name: true } });
    if (!known) return name;
    const held = (await tallySpelling(db, companyId, type, [name])).get(name);
    if (!held) throw new ConflictException({ error: ERROR_CODES.NOT_IN_TALLY, message: `Tally has no "${name}".`, details: { field } });
    return held;
  }

  /** Raises a series' expected next number, never lowers it (README decision 11). */
  async raiseSeries(companyId: string, user: RequestUser, body: SeriesExpectedDto, now = new Date()) {
    const note = requireNote(body.note);
    return this.locked(companyId, async (db) => {
      const conn = await this.requireConnection(companyId, db);
      const where = { companyId_mode_seriesKey_fy: { companyId, mode: conn.mode, seriesKey: body.seriesKey, fy: body.fy } };
      const row = await db.seriesExpected.findUnique({ where });
      if (!row) throw new NotFoundException({ error: ERROR_CODES.SERIES_NOT_FOUND, message: `No expected number is kept for ${body.seriesKey} ${body.fy}.` });
      if (body.next <= row.expectedNext) throw new ConflictException({ error: ERROR_CODES.SERIES_NOT_HIGHER, message: `${body.seriesKey} ${body.fy} already expects ${row.expectedNext}: the number can only go up.` });
      await db.seriesExpected.update({ where, data: { expectedNext: body.next, updatedBy: user.id } });
      await this.refresh(db, conn, now);
      await this.audit.log(db, companyId, user, TALLY_AUDIT.MAPPING_FIXED, `${body.seriesKey} ${body.fy}: expected next number raised from ${row.expectedNext} to ${body.next}: ${note}`);
      return { seriesKey: body.seriesKey, fy: body.fy, expectedNext: body.next };
    });
  }

  /** Whether a job is done, for callers outside the queue. */
  isDone(state: string) {
    return isDone(state as TallyJobState);
  }
}
