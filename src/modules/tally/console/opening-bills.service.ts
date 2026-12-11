import { ConflictException, Injectable, NotFoundException, UnprocessableEntityException } from '@nestjs/common';
import { TallyConnection, TallyOpeningBillRun } from '@prisma/client';
import { ERROR_CODES } from '../../../common/constants/business.constants';
import { RequestUser } from '../../../common/decorators/current-user.decorator';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { TALLY_AUDIT, TallyAuditService } from '../audit/tally-audit.service';
import { ConnectionsService } from '../connections/connections.service';
import { PullRequestsService } from '../pull/requests.service';
import { withCompanyLock } from '../queue/company-lock';
import { OPEN_BILLS_KIND, OPENING_BILLS } from '../reads/opening-bills';
import { fmtAt } from './presenters';

/**
 * The opening-bills read at cut-over (0.2.0 step 4-4, review 11.2; TALLY-NUMBERS-AND-IDS section 5): a person asks for it on the console
 * (tally:manage, audited), once per company, mode and Tally history. The read goes through the connector's fixed read template
 * EXPORT_OPEN_BILLS (read only) and is heavy (about 10 s on the local TallyPrime), so it is not put in the office-hours budget: asked in
 * office hours, it is made when they end (the connector's and the service's office-hours rule), never while people work in Tally.
 *
 * Repeat rule: one run row per (company, mode, epoch) (tally_opening_bill_runs' unique key, under the company's lock): asking again while it
 * waits or after it is done answers the same run and changes nothing; a FAILED run may be asked again, on the same row, with a new read.
 * reads/opening-bills.ts stores the answer, finishes the run and releases the jobs held BILL_NOT_IN_TALLY whose bill Tally shows open.
 */
@Injectable()
export class OpeningBillsService {
  constructor(
    private readonly prisma: PrismaService,
    private readonly connections: ConnectionsService,
    private readonly requests: PullRequestsService,
    private readonly audit: TallyAuditService,
  ) {}

  /** POST /tally/opening-bills/read. */
  async ask(companyId: string, user: RequestUser, now = new Date()) {
    const conn = await this.connections.active(companyId);
    if (!conn) throw new NotFoundException({ error: ERROR_CODES.CONNECTION_NOT_FOUND, message: 'Pair this company with a Tally PC first.' });
    if (!conn.connectorKinds.includes(OPEN_BILLS_KIND)) {
      throw new UnprocessableEntityException({
        error: ERROR_CODES.CONNECTOR_TOO_OLD,
        message: conn.lastHelloAt
          ? 'The Tally connector on the PC does not have the opening-bills read: update it to the version this release needs, then ask again.'
          : 'The Tally connector has not said hello yet: start it on the Tally PC, then ask again.',
      });
    }
    const res = await withCompanyLock(this.prisma, companyId, async (db) => {
      const fresh = await db.tallyConnection.findUnique({ where: { id: conn.id } });
      if (!fresh || fresh.status !== 'ACTIVE') return null;
      const key = { companyId, mode: fresh.mode, epoch: fresh.epoch };
      const made = await db.tallyOpeningBillRun.createMany({ data: [{ ...key, state: 'WAITING', askedBy: user.id, askedAt: now }], skipDuplicates: true });
      const run = (await db.tallyOpeningBillRun.findUnique({ where: { companyId_mode_epoch: key } }))!;
      if (!made.count && run.state !== 'FAILED') return { run, asked: false };
      const r = await this.requests.ask(db, fresh, { kind: OPEN_BILLS_KIND, params: {}, reason: OPENING_BILLS, priority: 'HEAVY', inBudget: false });
      const again = !made.count;
      const res = await db.tallyOpeningBillRun.updateMany({
        where: { id: run.id, state: again ? 'FAILED' : 'WAITING' },
        data: again ? { state: 'WAITING', requestId: r.id, askedBy: user.id, askedAt: now, asks: { increment: 1 }, error: null, doneAt: null, rows: 0, skipped: 0, released: 0 } : { requestId: r.id },
      });
      if (!res.count) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The opening-bills read changed meanwhile: look again.' });
      await this.audit.log(db, companyId, user, TALLY_AUDIT.CONNECTION_CHANGED, `Asked for Tally's open bills (the opening-bills read at cut-over)${again ? ' again, after the last read failed' : ''}: read once, after office hours.`, { connectionId: fresh.id, runId: run.id, requestId: r.id });
      return { run: (await db.tallyOpeningBillRun.findUnique({ where: { id: run.id } }))!, asked: true };
    }, { wait: true, timeoutMs: 30_000, refuseWhenBusy: true });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The queue is busy: try again in a moment.' });
    if (!res.value) throw new NotFoundException({ error: ERROR_CODES.CONNECTION_NOT_FOUND, message: 'Pair this company with a Tally PC first.' });
    return { asked: res.value.asked, ...(await this.runView(res.value.run, conn, now)) };
  }

  /** GET /tally/opening-bills: the run of the active connection's mode and history, or none yet. */
  async view(companyId: string, now = new Date()) {
    const conn = await this.connections.active(companyId);
    if (!conn) return { run: null, connectorHasIt: false, inOfficeHours: this.requests.inOfficeHours(now) };
    const run = await this.prisma.tallyOpeningBillRun.findUnique({ where: { companyId_mode_epoch: { companyId, mode: conn.mode, epoch: conn.epoch } } });
    return run ? this.runView(run, conn, now) : { run: null, connectorHasIt: conn.connectorKinds.includes(OPEN_BILLS_KIND), inOfficeHours: this.requests.inOfficeHours(now) };
  }

  private async runView(run: TallyOpeningBillRun, conn: TallyConnection, now: Date) {
    // Its read (one row by its key): waiting, with the connector, or answered and being read
    const r = run.requestId ? await this.prisma.tallyReadRequest.findUnique({ where: { id: run.requestId }, select: { state: true, attempts: true, error: true } }) : null;
    return {
      run: {
        id: run.id, state: run.state, epoch: run.epoch, askedBy: run.askedBy, askedAt: fmtAt(run.askedAt), asks: run.asks, rows: run.rows, skipped: run.skipped, released: run.released,
        doneAt: fmtAt(run.doneAt), error: run.error, read: r ? { state: r.state, attempts: r.attempts, error: r.error } : null,
      },
      connectorHasIt: conn.connectorKinds.includes(OPEN_BILLS_KIND),
      // A waiting read is made only outside office hours
      inOfficeHours: this.requests.inOfficeHours(now),
    };
  }
}
