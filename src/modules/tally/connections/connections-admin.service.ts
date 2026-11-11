import { BadRequestException, ConflictException, Injectable, Logger, NotFoundException } from '@nestjs/common';
import { Prisma } from '@prisma/client';
import { ERROR_CODES } from '../../../common/constants/business.constants';
import { RequestUser } from '../../../common/decorators/current-user.decorator';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { TALLY_AUDIT, TallyAuditService } from '../audit/tally-audit.service';
import { connectionView } from '../console/presenters';
import { istDayStart, requireNote } from '../console/console-actions.service';
import { CreateConnectionDto } from '../console/dto/console.dto';
import { istDate, refOf } from '../domain/rules';
import { MappingService } from '../mapping/mapping.service';
import { withCompanyLock } from '../queue/company-lock';
import { OwnerReaderService, PAGE } from '../sources/owner-reader.service';
import { ConnectionsService } from './connections.service';

/** The auth service's client ids are ext_ and hex; the docs promise letters and digits, so that is what is checked. */
const CLIENT_ID = /^ext_[A-Za-z0-9]{1,60}$/;

/**
 * Pairing an external app (the Tally agent's clientId from POST /auth/external-clients) with a company and Tally's company
 * identity (API section 9). Pairing does not ask auth about the client (README decision 21): the agent guard checks the
 * client on every call.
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
  ) {}

  async list(companyId: string) {
    const rows = await this.prisma.tallyConnection.findMany({ where: { companyId }, orderBy: { createdAt: 'desc' }, take: 50 });
    return rows.map(connectionView);
  }

  async create(companyId: string, user: RequestUser, body: CreateConnectionDto, now = new Date()) {
    const mode = body.mode ?? 'SIMULATED';
    const clientId = body.clientId?.trim() || null;
    if (clientId && !CLIENT_ID.test(clientId)) throw new BadRequestException({ error: ERROR_CODES.INVALID_CLIENT_ID, message: 'clientId must be ext_ followed by letters and digits.' });
    if (mode === 'REAL' && !clientId) throw new BadRequestException({ error: ERROR_CODES.CLIENT_REQUIRED, message: 'A REAL connection needs the agent’s clientId.' });
    const syncStart = body.syncStart === undefined ? now : istDayStart(body.syncStart);
    if (!syncStart) throw new BadRequestException({ error: ERROR_CODES.DATE, message: 'Choose a date.' });
    if (await this.connections.active(companyId)) throw new ConflictException({ error: ERROR_CODES.CONNECTION_EXISTS, message: 'This company already has an active connection.' });
    let tallyCompanyName = body.tallyCompanyName?.trim() || null;
    if (!tallyCompanyName) {
      tallyCompanyName = await this.owners.companyTallyName(companyId).catch(() => null);
      tallyCompanyName ??= (await this.mapping.ensure(this.prisma, companyId)).tallyCompany;
    }
    const baseline = await this.readBaseline(companyId, now);
    const res = await withCompanyLock(this.prisma, companyId, async (db) => {
      try {
        const conn = await db.tallyConnection.create({
          data: { companyId, clientId, tallyCompanyName: tallyCompanyName!, tallyCompanyGuid: body.tallyCompanyGuid ?? null, mode, syncStart, baselineAt: now, createdBy: user.id },
        });
        await this.mapping.ensure(db, companyId);
        // Every ledger's key now: an older ledger is altered in Tally only when its key moves from this (README decision 7)
        await db.tallyMasterBaseline.deleteMany({ where: { companyId } });
        for (let i = 0; i < baseline.length; i += 1000) await db.tallyMasterBaseline.createMany({ data: baseline.slice(i, i + 1000).map((b) => ({ companyId, ref: b.ref, key: b.key, recordedAt: now })), skipDuplicates: true });
        // Tally's names, for pre-flight and Fix mapping: the upload is parsed into TallyMasterName (reads.service.ts)
        await db.tallyReadRequest.create({ data: { companyId, kind: 'EXPORT_MASTERS', params: {}, reason: 'MASTERS' } });
        await this.audit.log(db, companyId, user, TALLY_AUDIT.CONNECTION_CHANGED, `Paired ${clientId ?? 'no agent yet'} with ${tallyCompanyName} (${mode}), sync start ${istDate(syncStart)}.`, { connectionId: conn.id });
        return conn;
      } catch (err) {
        // The partial unique index: another request paired this company first
        if (err instanceof Prisma.PrismaClientKnownRequestError && err.code === 'P2002') {
          throw new ConflictException({ error: ERROR_CODES.CONNECTION_EXISTS, message: 'This company already has an active connection.' });
        }
        throw err;
      }
    }, { wait: true, timeoutMs: 120_000 });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The queue is busy: try again in a moment.' });
    return connectionView(res.value);
  }

  /** Every customer's and supplier's key, read in pages. An owner that cannot be read now is filled in lazily by the scan. */
  private async readBaseline(companyId: string, now: Date): Promise<{ ref: string; key: string }[]> {
    const out: { ref: string; key: string }[] = [];
    for (const kind of ['LEDGER_CUSTOMER', 'LEDGER_SUPPLIER'] as const) {
      const idCol = kind === 'LEDGER_CUSTOMER' ? 'customer_id' : 'supplier_id';
      try {
        let after = '';
        for (;;) {
          const rows = await this.owners.mastersPage(kind, companyId, after);
          for (const r of rows) if (r.at <= now) out.push({ ref: refOf(kind, r[idCol]), key: r.key ?? '' });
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
      // A step in flight is taken back: the agent's next call gets LEASE_LOST, and the next send looks up first
      const sending = await db.tallyJob.findMany({ where: { companyId, state: 'SENDING', leasedBy: conn.clientId ?? '__none__' } });
      for (const j of sending) {
        await db.tallyJob.update({
          where: { id: j.id },
          data: { state: 'QUEUED', outcomeUnknown: j.step === 'IMPORT' || j.outcomeUnknown || j.step === 'READ_BACK', leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, sendNow: false },
        });
        await db.tallyAttempt.create({ data: { jobId: j.id, outcome: 'RETRY', text: 'The connection was disabled while this was with the agent: it is looked up before any re-send.', at: now, clientId: conn.clientId } });
      }
      await this.audit.log(db, companyId, user, TALLY_AUDIT.CONNECTION_CHANGED, `Connection with ${conn.clientId ?? 'no agent'} disabled: ${note}`, { connectionId: id });
      return db.tallyConnection.findUnique({ where: { id } });
    }, { wait: true });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The queue is busy: try again in a moment.' });
    return connectionView(res.value!);
  }

  /**
   * The switch between SIMULATED and REAL needs a new sync start, never earlier than today, and nothing in flight. Simulated
   * jobs stay as history and never count as posted: every read filters on the current mode (plan section 8).
   */
  async setMode(companyId: string, user: RequestUser, id: string, mode: 'SIMULATED' | 'REAL', date: string | undefined, now = new Date()) {
    const start = istDayStart(date);
    if (!start || date! < istDate(now)) throw new BadRequestException({ error: ERROR_CODES.DATE, message: 'Choose a new sync start, today or later.' });
    const res = await withCompanyLock(this.prisma, companyId, async (db) => {
      const conn = await this.find(companyId, id);
      if (conn.status !== 'ACTIVE' || conn.mode === mode) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: `This connection is already ${conn.mode}, or not active.` });
      if (mode === 'REAL' && !conn.clientId) throw new BadRequestException({ error: ERROR_CODES.CLIENT_REQUIRED, message: 'A REAL connection needs the agent’s clientId.' });
      const sending = await db.tallyJob.count({ where: { companyId, state: 'SENDING' } });
      if (sending) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'A job is with the agent: switch when it has finished.' });
      await db.tallyConnection.update({ where: { id }, data: { mode, syncStart: start } });
      await this.audit.log(db, companyId, user, TALLY_AUDIT.CONNECTION_CHANGED, `Connection switched from ${conn.mode} to ${mode}, sync start ${date}.`, { connectionId: id });
      return db.tallyConnection.findUnique({ where: { id } });
    }, { wait: true });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The queue is busy: try again in a moment.' });
    return connectionView(res.value!);
  }
}
