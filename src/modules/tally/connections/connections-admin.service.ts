import { BadRequestException, ConflictException, ForbiddenException, Injectable, Logger, NotFoundException, Optional } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Prisma, TallyConnection, TallyReadKind } from '@prisma/client';
import { ERROR_CODES } from '../../../common/constants/business.constants';
import { nextBatch } from '../../../common/dto/bounded-list';
import { cursorPage, decodeCursor } from '../../../common/dto/cursor';
import { RequestUser } from '../../../common/decorators/current-user.decorator';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { TALLY_AUDIT, TallyAuditService } from '../audit/tally-audit.service';
import { connectionView, pullView, readTemplateView } from '../console/presenters';
import { businessDayStart, requireNote } from '../console/console-actions.service';
import { CreateConnectionDto } from '../console/dto/console.dto';
import { businessDateOf, businessToday } from '../../../common/utils/date.util';
import { refOf } from '../domain/rules';
import { MappingService } from '../mapping/mapping.service';
import { PullRequestsService } from '../pull/requests.service';
import { READ_KIND_LABEL, releaseSuspect } from '../pull/read-templates';
import { withCompanyLock } from '../queue/company-lock';
import { OwnerReaderService, PAGE } from '../sources/owner-reader.service';
import { assertCompanyFree, takenRefusal } from './company-guard';
import { ConnectionsService } from './connections.service';
import { NIL_UUID } from '../../../common/utils/uuidv7.util';
import { DEFAULT_MIN_CONNECTOR_VERSION, minConnectorVersionOf } from '../connector/connector-version';

/** The auth service's external app ids are UUIDv7 (D2-22b; ext_ and hex until 0.2.0). */
const CLIENT_ID = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
/** auth's EXTERNAL_CLIENT_TYPES key for the Tally connector. */
const TALLY_CONNECTOR_TYPE = 'TALLY_CONNECTOR';

/**
 * Pairing an external app (the Tally connector's clientId from POST /auth/external-clients) with a company and Tally's company
 * identity (API section 9). Since 0.2.0 step 3-4 pairing reads the app from auth's v_tally_external_apps and refuses one that is
 * unknown, disabled or not allowed the book (README decision 21 kept: the connector guard still checks the client on every call).
 */
@Injectable()
export class ConnectionsAdminService {
  private readonly logger = new Logger(ConnectionsAdminService.name);

  constructor(
    private readonly prisma: PrismaService,
    private readonly connections: ConnectionsService,
    private readonly mapping: MappingService,
    private readonly owners: OwnerReaderService,
    private readonly audit: TallyAuditService,
    private readonly requests: PullRequestsService,
    @Optional() config?: ConfigService,
  ) {
    this.minimum = config ? minConnectorVersionOf(config) : DEFAULT_MIN_CONNECTOR_VERSION;
  }

  /** MIN_CONNECTOR_VERSION, for each connection's "update required / available" (0.2.0 step 3-4). */
  private readonly minimum: string;
  private view(c: TallyConnection) {
    return connectionView(c, this.minimum);
  }

  /** Newest first on (companyId, createdAt, id): tally_connections_companyId_createdAt_id_idx, by bounded-list.ts's exact ranges. */
  async list(companyId: string, q: { cursor?: string; limit?: number } = {}) {
    const limit = q.limit ?? 25;
    const position = q.cursor ? decodeCursor(q.cursor, 'createdAt', 'desc') : null;
    const where: Prisma.TallyConnectionWhereInput = { companyId };
    const rows = await nextBatch({ sortBy: 'createdAt', sortOrder: 'desc', date: true }, where, position ? ({ id: position.id, createdAt: position.value } as unknown as TallyConnection) : null, limit + 1, (args) =>
      this.prisma.tallyConnection.findMany({ ...(args as Prisma.TallyConnectionFindManyArgs) }),
    );
    const page = cursorPage(rows, limit, 'createdAt', 'desc', (r) => r.createdAt.toISOString());
    return { ...page, items: page.items.map((c) => this.view(c)) };
  }

  async create(companyId: string, user: RequestUser, body: CreateConnectionDto, now = new Date()) {
    const mode = body.mode ?? 'SIMULATED';
    const clientId = body.clientId?.trim() || null;
    if (clientId && !CLIENT_ID.test(clientId)) throw new BadRequestException({ error: ERROR_CODES.INVALID_CLIENT_ID, message: 'clientId must be the external app id (a UUID) from the External apps screen.' });
    if (mode === 'REAL' && !clientId) throw new BadRequestException({ error: ERROR_CODES.CLIENT_REQUIRED, message: 'A REAL connection needs the connector’s clientId.' });
    const syncStart = body.syncStart === undefined ? now : businessDayStart(body.syncStart);
    if (!syncStart) throw new BadRequestException({ error: ERROR_CODES.DATE, message: 'Choose a date.' });
    if (await this.connections.active(companyId)) throw new ConflictException({ error: ERROR_CODES.CONNECTION_EXISTS, message: 'This company already has an active connection.' });
    if (clientId) await this.assertAppMayPair(companyId, clientId);
    // Left empty: the company under Names, as the form says and the setup checks compare. Never the company master's own Tally name
    // (16 Dec 2026: it said "Choice Food Solutions" while Names and Tally said FOOD SOLUTIONS, so the company was never found open)
    const tallyCompanyName = body.tallyCompanyName?.trim() || (await this.mapping.ensure(this.prisma, companyId)).tallyCompany;
    const baseline = await this.readBaseline(companyId, now);
    const res = await withCompanyLock(this.prisma, companyId, async (db) => {
      try {
        // Paired again with the same Tally company: the same ids and counters go on. Another one's ids are its own: a new epoch
        const before = await db.tallyConnection.findFirst({ where: { companyId }, orderBy: { createdAt: 'desc' } });
        const typed = body.tallyCompanyGuid?.trim() || null;
        const same = !!before && before.mode === mode && before.tallyCompanyName === tallyCompanyName && (!typed || !before.tallyCompanyGuid || typed === before.tallyCompanyGuid);
        // The GUID learned is kept when the same company is paired again (0.2.0 piece 12): a copy under the same name is still refused.
        // Another company under that name is paired by naming its GUID, which starts a new epoch. One Tally never showed (typed wrong) is
        // not kept: an empty box then learns it from Tally (0.3.0 part E, T1; CTL on staging, 22 Dec 2026)
        const guid = typed ?? (same && (await this.shownByTally(db, companyId, before!.tallyCompanyGuid)) ? before!.tallyCompanyGuid : null);
        await assertCompanyFree(db, companyId, tallyCompanyName!, guid);
        const history = !before ? {} : same ? {
          epoch: before.epoch, epochFloor: before.epochFloor, vchCounter: before.vchCounter, mstCounter: before.mstCounter, changeFloor: before.changeFloor, deletionsTo: before.deletionsTo, deletionsFrom: before.deletionsFrom,
          deletionsUpTo: before.deletionsUpTo, priorToCheck: before.priorToCheck, heldCode: before.heldCode, heldAt: before.heldAt, heldReason: before.heldReason,
          // Nobody listened meanwhile: a backup may have been restored, so its history is checked before anything is sent, as after any
          // silence. What stopped it before a person resumed it still does
          counterAt: before.counterAt, processStartedAt: before.processStartedAt, recheckSince: before.recheckSince ?? before.counterAt ?? before.disabledAt,
          stopTimes: before.stopTimes, breakerAt: before.breakerAt, breakerReason: before.breakerReason,
        } : { epoch: before.epoch + 1 };
        const conn = await db.tallyConnection.create({
          data: { companyId, clientId, tallyCompanyName: tallyCompanyName!, tallyCompanyGuid: guid, mode, syncStart, syncStartFloor: syncStart, baselineAt: now, createdBy: user.id, ...history },
        });
        await this.mapping.ensure(db, companyId);
        // Every ledger's key now: an older ledger is altered in Tally only when its key moves from this (README decision 7)
        await db.tallyMasterBaseline.deleteMany({ where: { companyId } });
        for (let i = 0; i < baseline.length; i += 1000) await db.tallyMasterBaseline.createMany({ data: baseline.slice(i, i + 1000).map((b) => ({ companyId, ref: b.ref, key: b.key, recordedAt: now })), skipDuplicates: true });
        // Tally's names, for pre-flight and Fix mapping: the upload is parsed into TallyMasterName (reads.service.ts)
        await this.requests.askMasters(db, conn, now);
        // The voucher types and their number series, at pairing and daily (P4 4.8)
        await this.requests.askTypes(db, conn, now);
        await this.audit.log(db, companyId, user, TALLY_AUDIT.CONNECTION_CHANGED, `Paired ${clientId ?? 'no connector yet'} with ${tallyCompanyName} (${mode}), sync start ${businessDateOf(syncStart)}.`, { connectionId: conn.id });
        return conn;
      } catch (err) {
        // A partial unique index: another request paired this company first, or another book took this Tally company meanwhile
        if (err instanceof Prisma.PrismaClientKnownRequestError && err.code === 'P2002') {
          if (await this.connections.active(companyId)) throw new ConflictException({ error: ERROR_CODES.CONNECTION_EXISTS, message: 'This company already has an active connection.' });
          throw takenRefusal(tallyCompanyName!);
        }
        throw err;
      }
    }, { wait: true, timeoutMs: 120_000, refuseWhenBusy: true });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The queue is busy: try again in a moment.' });
    return this.view(res.value);
  }

  /**
   * The external app must be a Tally connector, not disabled, and allowed this book (auth v_tally_external_apps, 0.2.0 step 3-4).
   * PENDING (not enrolled yet) may be paired: the guided setup shows it. Auth unreadable fails closed (503 DOWNSTREAM_UNAVAILABLE).
   */
  private async assertAppMayPair(companyId: string, clientId: string) {
    const app = await this.owners.externalApp(clientId);
    if (!app || app.type !== TALLY_CONNECTOR_TYPE) throw new NotFoundException({ error: ERROR_CODES.EXTERNAL_APP_NOT_FOUND, message: 'No Tally connector app has that client id. Create one on External apps first.' });
    if (app.status === 'DISABLED') throw new ConflictException({ error: ERROR_CODES.EXTERNAL_APP_DISABLED, message: 'That external app is disabled. Enable it on External apps, or create a new one.' });
    if (!(app.companies ?? []).includes(companyId)) throw new ForbiddenException({ error: ERROR_CODES.EXTERNAL_APP_COMPANY_NOT_ALLOWED, message: `That external app may not use ${companyId}. Add the book to the app on External apps first.` });
  }

  /** Whether a company with this id was ever found open in Tally by a pairing of this book: the id is then Tally's own, not a typing slip. */
  private async shownByTally(db: Prisma.TransactionClient, companyId: string, guid: string | null): Promise<boolean> {
    return !!guid && !!(await db.tallyConnection.findFirst({ where: { companyId, tallyCompanyGuid: guid, openAt: { not: null } }, select: { id: true } }));
  }

  /** Every customer's and supplier's key, read in pages. An owner that cannot be read now is filled in lazily by the scan. */
  private async readBaseline(companyId: string, now: Date): Promise<{ ref: string; key: string }[]> {
    const out: { ref: string; key: string }[] = [];
    for (const kind of ['LEDGER_CUSTOMER', 'LEDGER_SUPPLIER'] as const) {
      const idCol = kind === 'LEDGER_CUSTOMER' ? 'customer_id' : 'supplier_id';
      try {
        let after = NIL_UUID;
        for (;;) {
          const rows = await this.owners.mastersPage(kind, companyId, after);
          for (const r of rows) if (r.at <= now) out.push({ ref: refOf(companyId, kind, r[idCol]), key: r.key ?? '' });
          if (rows.length < PAGE) break;
          after = rows[rows.length - 1][idCol];
        }
      } catch (err) {
        this.logger.warn(`Baseline of ${kind} for ${companyId} left to the scan: ${(err as Error).message}`);
      }
    }
    return out;
  }

  private async find(companyId: string, id: string) {
    const conn = await this.prisma.tallyConnection.findFirst({ where: { id, companyId } });
    if (!conn) throw new NotFoundException({ error: ERROR_CODES.CONNECTION_NOT_FOUND, message: `Connection ${id} not found.` });
    return conn;
  }

  /** Stops leasing to it at once; jobs stay. The app itself is disabled in auth. */
  async disable(companyId: string, user: RequestUser, id: string, rawNote: string | undefined, now = new Date()) {
    const note = requireNote(rawNote);
    const res = await withCompanyLock(this.prisma, companyId, async (db) => {
      const conn = await this.find(companyId, id);
      if (conn.status === 'DISABLED') throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'This connection is already disabled.' });
      await db.tallyConnection.update({ where: { id }, data: { status: 'DISABLED', disabledBy: user.id, disabledAt: now } });
      // A step in flight is taken back: the connector's next call gets LEASE_LOST, and the next send looks up first
      // One connector holds one job: the partial unique index on leasedBy
      const sending = await db.tallyJob.findMany({ where: { companyId, state: 'SENDING', leasedBy: conn.clientId ?? '__none__' }, take: 10 });
      for (const j of sending) {
        await db.tallyJob.update({
          where: { id: j.id },
          data: {
            ...(j.stops > j.stopsSeen ? { state: 'HELD' as const, errorCode: 'TALLY_STOPPED_ON_IT' } : { state: 'QUEUED' as const }),
            outcomeUnknown: j.step === 'IMPORT' || j.outcomeUnknown || j.step === 'READ_BACK', lookupBy: null, leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, sendNow: false,
          },
        });
        await db.tallyAttempt.create({ data: { jobId: j.id, outcome: 'RETRY', text: 'The connection was disabled while this was with the connector: it is looked up before any re-send.', at: now, clientId: conn.clientId } });
      }
      // Reads it held are asked for again by whoever is paired next: a leased look-up would keep sending waiting till its lease ran out
      const reads = await db.tallyReadRequest.findMany({ where: { companyId, mode: conn.mode, state: 'LEASED' }, orderBy: { createdAt: 'asc' }, take: 100, select: { id: true } });
      const ids = reads.map((r) => r.id);
      await db.tallyReadRequest.updateMany({ where: { id: { in: ids }, state: 'LEASED' }, data: { state: 'PENDING', leasedBy: null, leasedAt: null, exportId: null, parts: null, ms: null } });
      await db.tallyUpload.deleteMany({ where: { requestId: { in: ids } } });
      await this.audit.log(db, companyId, user, TALLY_AUDIT.CONNECTION_CHANGED, `Connection with ${conn.clientId ?? 'no connector'} disabled: ${note}`, { connectionId: id });
      return db.tallyConnection.findUnique({ where: { id } });
    }, { wait: true, refuseWhenBusy: true });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The queue is busy: try again in a moment.' });
    return this.view(res.value!);
  }

  /**
   * The switch between SIMULATED and REAL needs a new sync start, never earlier than today, and nothing in flight. Simulated
   * jobs stay as history and never count as posted: every read filters on the current mode (plan section 8).
   */
  async setMode(companyId: string, user: RequestUser, id: string, mode: 'SIMULATED' | 'REAL', date: string | undefined, now = new Date()) {
    const start = businessDayStart(date);
    if (!start || date! < businessToday(undefined, now)) throw new BadRequestException({ error: ERROR_CODES.DATE, message: 'Choose a new sync start, today or later.' });
    const res = await withCompanyLock(this.prisma, companyId, async (db) => {
      const conn = await this.find(companyId, id);
      if (conn.status !== 'ACTIVE' || conn.mode === mode) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: `This connection is already ${conn.mode}, or not active.` });
      if (mode === 'REAL' && !conn.clientId) throw new BadRequestException({ error: ERROR_CODES.CLIENT_REQUIRED, message: 'A REAL connection needs the connector’s clientId.' });
      const sending = await db.tallyJob.findFirst({ where: { companyId, state: 'SENDING' }, select: { id: true } });
      if (sending) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'A job is with the connector: switch when it has finished.' });
      // The other Tally counts for itself: what was heard of this one says nothing there. Each mode's cursors stay where they were
      const moved = await db.tallyConnection.update({
        where: { id },
        data: {
          // The other Tally is another company: its GUID is learned again, and the sync start set now is its floor (0.2.0 piece 12)
          mode, syncStart: start, syncStartFloor: start, numberFirstBefore: null, tallyCompanyGuid: null, guidRefused: null, guidRefusedAt: null, vchCounter: null, mstCounter: null, changeFloor: null, deletionsTo: null, deletionsFrom: null, deletionsUpTo: null, priorToCheck: false, counterAt: null, openAt: null, counterSaidAt: null, noCounterSince: null, epochFloor: null,
          hiddenFrom: null, hiddenTo: null, hiddenSince: null, hiddenUntil: null, hiddenAlertedAt: null, stopTimes: [], breakerAt: null, breakerReason: null, heldCode: null, heldAt: null, heldReason: null,
        },
      });
      // What was asked of the other Tally answers nothing here
      await db.tallyReadRequest.updateMany({ where: { companyId, mode: conn.mode, state: { in: ['PENDING', 'LEASED'] } }, data: { state: 'FAILED', error: 'The connection was switched since this was asked.', doneAt: now, stagedAt: now } });
      await db.tallyPullCursor.updateMany({ where: { companyId, mode: conn.mode, state: 'WAITING' }, data: { state: 'IDLE', upper: null, runId: null } });
      await db.tallyWantedBody.updateMany({ where: { companyId, mode: conn.mode, requestId: { not: null } }, data: { requestId: null } });
      await this.requests.askMasters(db, moved, now);
      await this.requests.askTypes(db, moved, now);
      await this.audit.log(db, companyId, user, TALLY_AUDIT.CONNECTION_CHANGED, `Connection switched from ${conn.mode} to ${mode}, sync start ${date}.`, { connectionId: id });
      return db.tallyConnection.findUnique({ where: { id } });
    }, { wait: true, refuseWhenBusy: true });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The queue is busy: try again in a moment.' });
    return this.view(res.value!);
  }

  // ---------------------------------------------------------------------------
  // What stopped, gone on by a person (P4 4.3, 5.5): audited, with a note
  // ---------------------------------------------------------------------------

  /** The breaker, off: for every company of that connector, since it is one Tally. The stops counted so far are behind it. */
  async resume(companyId: string, user: RequestUser, id: string, rawNote: string | undefined) {
    const note = requireNote(rawNote);
    const conn = await this.find(companyId, id);
    const res = await withCompanyLock(this.prisma, companyId, async (db) => {
      const own = await db.tallyConnection.updateMany({ where: { id, breakerAt: { not: null } }, data: { breakerAt: null, breakerReason: null, stopTimes: [] } });
      if (!own.count) throw new ConflictException({ error: ERROR_CODES.NOT_HELD, message: 'This connection is not stopped.' });
      const others = conn.clientId ? await db.tallyConnection.findMany({ where: { clientId: conn.clientId, status: 'ACTIVE', id: { not: id }, breakerAt: { not: null } }, orderBy: { companyId: 'asc' }, take: 10 }) : [];
      // One Tally holds them all: whoever resumes it resumes each, and must have access to each
      const closed = others.filter((o) => !(user.companies ?? []).includes(o.companyId));
      if (closed.length) throw new ForbiddenException({ error: 'COMPANY_NOT_ALLOWED', message: `This Tally also holds ${closed.map((o) => o.companyId).join(', ')}: someone with access to it too must resume it.` });
      for (const o of others) {
        await db.tallyConnection.updateMany({ where: { id: o.id }, data: { breakerAt: null, breakerReason: null, stopTimes: [] } });
        await this.audit.log(db, o.companyId, user, TALLY_AUDIT.CONNECTION_CHANGED, `Sending and reading resumed after Tally stopped (resumed for ${companyId}): ${note}`, { connectionId: o.id });
      }
      await this.audit.log(db, companyId, user, TALLY_AUDIT.CONNECTION_CHANGED, `Sending and reading resumed after Tally stopped: ${note}`, { connectionId: id });
      return db.tallyConnection.findUnique({ where: { id } });
    }, { wait: true, refuseWhenBusy: true });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The queue is busy: try again in a moment.' });
    return this.view(res.value!);
  }

  /**
   * After a backup was restored in Tally: sending goes on, once everything was listed again in the new epoch, so what is missing
   * and what is doubled is known before anything is added to it.
   */
  async release(companyId: string, user: RequestUser, id: string, rawNote: string | undefined) {
    const note = requireNote(rawNote);
    await this.find(companyId, id);
    const res = await withCompanyLock(this.prisma, companyId, async (db) => {
      const conn = await db.tallyConnection.findUnique({ where: { id } });
      if (!conn?.heldCode) throw new ConflictException({ error: ERROR_CODES.NOT_HELD, message: 'This connection is not held.' });
      const listed = await db.tallyNightlyRun.findFirst({ where: { companyId, mode: conn.mode, epoch: conn.epoch, state: 'DONE' }, select: { id: true } });
      const unread = await db.tallyWantedBody.findFirst({ where: { companyId, mode: conn.mode, epoch: conn.epoch }, select: { masterId: true } });
      if (!listed || unread) throw new ConflictException({ error: ERROR_CODES.RESTORE_NOT_READ, message: 'Tally’s vouchers are still being read again: release it when that is done.' });
      // A list failed, could not be read whole, or the open period does not show all the dates: what was lost is not known yet
      if (conn.priorToCheck) throw new ConflictException({ error: ERROR_CODES.RESTORE_NOT_READ, message: 'What was sent before the restore is not compared with whole lists of Tally yet. Set the period in Tally to the whole financial year (Alt+F2), press Check now, and release it when that check is done.' });
      await db.tallyConnection.update({ where: { id }, data: { heldCode: null, heldAt: null, heldReason: null } });
      await this.audit.log(db, companyId, user, TALLY_AUDIT.CONNECTION_CHANGED, `Sending released after a backup was restored in Tally: ${note}`, { connectionId: id });
      return db.tallyConnection.findUnique({ where: { id } });
    }, { wait: true, refuseWhenBusy: true });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The queue is busy: try again in a moment.' });
    return this.view(res.value!);
  }

  /**
   * A parked read goes on from where it stood, with its tries counted afresh (the house resume: 404, 409 NOT_PARKED). It says why
   * (0.2.0 step 3-5, D2-56): the reason is required (NOTE_REQUIRED) and kept in the audit.
   */
  async resumePull(companyId: string, user: RequestUser, id: string, rawNote?: string) {
    const note = requireNote(rawNote);
    const cur = await this.prisma.tallyPullCursor.findFirst({ where: { id, companyId } });
    if (!cur) throw new NotFoundException({ error: ERROR_CODES.PULL_CURSOR_NOT_FOUND, message: `Read ${id} not found.` });
    const res = await withCompanyLock(this.prisma, companyId, async (db) => {
      const done = await db.tallyPullCursor.updateMany({ where: { id, parkedAt: { not: null } }, data: { parkedAt: null, alertedAt: null, attempts: 0, lastErrorCode: null } });
      if (!done.count) throw new ConflictException({ error: ERROR_CODES.NOT_PARKED, message: 'This read is not stopped.' });
      await this.audit.log(db, companyId, user, TALLY_AUDIT.CONNECTION_CHANGED, `Reading ${cur.stream}${cur.tile ? ` ${cur.tile}` : ''} from Tally resumed: ${note}`, { pullId: id });
      const conn = await db.tallyConnection.findFirst({ where: { companyId, status: 'ACTIVE' } });
      if (conn && cur.stream === 'CHANGES' && conn.mode === cur.mode && conn.epoch === cur.epoch) await this.requests.recheckNotChecked(db, conn);
      return db.tallyPullCursor.findUnique({ where: { id } });
    }, { wait: true, refuseWhenBusy: true });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The queue is busy: try again in a moment.' });
    return pullView(res.value!);
  }

  /**
   * A person turns a suspect kind of read back on (0.2.0 step 5-4), with a note, audited in the same transaction as the pause is. For
   * the mode this company's connection is in; the kind is the same for both companies (one Tally engine). A read whose lease ran out
   * is given back to wait its turn.
   */
  async releaseReadTemplate(companyId: string, user: RequestUser, kind: string, rawNote?: string, now = new Date()) {
    if (!Object.prototype.hasOwnProperty.call(TallyReadKind, kind)) throw new NotFoundException({ error: ERROR_CODES.READ_TEMPLATE_NOT_FOUND, message: `No read template ${kind.slice(0, 60)}.` });
    const note = requireNote(rawNote);
    const k = kind as TallyReadKind;
    const conn = await this.connections.active(companyId);
    const mode = this.connections.modeOf(conn);
    const row = await this.prisma.$transaction(async (db) => {
      if (!(await releaseSuspect(db, mode, k, user.id, now))) throw new ConflictException({ error: ERROR_CODES.NOT_SUSPECT, message: 'This read is not stopped: nothing to turn back on.' });
      await this.audit.log(db, companyId, user, TALLY_AUDIT.CONNECTION_CHANGED, `Read "${READ_KIND_LABEL[k]}" (${mode}) turned back on after it was marked suspect: ${note}`, { readKind: k, mode });
      return db.tallyReadTemplate.findUnique({ where: { mode_kind: { mode, kind: k } } });
    });
    return readTemplateView(row!);
  }
}
