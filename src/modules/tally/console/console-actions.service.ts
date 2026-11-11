import { BadRequestException, ConflictException, Injectable, NotFoundException } from '@nestjs/common';
import { Prisma, TallyConnection, TallyJob } from '@prisma/client';
import { ERROR_CODES, MAX_NOTE_LENGTH } from '../../../common/constants/business.constants';
import { RequestUser } from '../../../common/decorators/current-user.decorator';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { TALLY_AUDIT, TallyAuditService } from '../audit/tally-audit.service';
import { ConnectionsService } from '../connections/connections.service';
import { maskBank, UNCHECKED_RENAME } from '../domain/mapping';
import { isDone, PERSON_STATES } from '../domain/rules';
import type { BankMode, ProblemSubject, TallyJobState } from '../domain/types';
import { esc } from '../domain/xml';
import { MappingService } from '../mapping/mapping.service';
import { withCompanyLock } from '../queue/company-lock';
import { QueueService } from '../queue/queue.service';
import { OwnerReaderService, SOURCES } from '../sources/owner-reader.service';
import { MappingEditDto, SeriesExpectedDto } from './dto/console.dto';
import { jobRow } from './presenters';
import { ConsoleReadService } from './console-read.service';
import { ReadsService } from '../reads/reads.service';
import { ScanService } from '../queue/scan.service';

type Db = Prisma.TransactionClient;

const ISO_DATE = /^\d{4}-\d{2}-\d{2}$/;
const BANK_MODES: BankMode[] = ['UPI', 'BANK', 'CARD', 'CHEQUE'];

/** A real calendar date as YYYY-MM-DD; the start of that Indian business day as an instant. */
export function istDayStart(date: string | undefined): Date | null {
  if (!date || !ISO_DATE.test(date)) return null;
  const check = new Date(`${date}T00:00:00.000Z`);
  if (Number.isNaN(check.getTime()) || !check.toISOString().startsWith(date)) return null;
  return new Date(`${date}T00:00:00+05:30`);
}

export function requireNote(note: string | undefined): string {
  const n = (note ?? '').trim();
  if (!n) throw new BadRequestException({ error: ERROR_CODES.NOTE_REQUIRED, message: 'Write a note.' });
  if (n.length > MAX_NOTE_LENGTH) throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: `A note has at most ${MAX_NOTE_LENGTH} characters.` });
  return n;
}

/**
 * The console's commands (demo console.ts): running the queue, the needs-a-person list and the settings. tally:manage only.
 * Every step takes the company's lock, so it never races the scan or the agent, and is audited in the same transaction.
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
    private readonly reads: ReadsService,
    private readonly scan: ScanService,
  ) {}

  private async locked<T>(companyId: string, fn: (db: Db) => Promise<T>): Promise<T> {
    const res = await withCompanyLock(this.prisma, companyId, fn, { wait: true, timeoutMs: 60_000 });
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

  private async refresh(db: Db, conn: TallyConnection, now: Date) {
    const row = await this.mapping.ensure(db, conn.companyId);
    await this.queue.refreshHolds(db, conn, this.mapping.toData(row), now);
  }

  // ---------------------------------------------------------------------------
  // Running the queue
  // ---------------------------------------------------------------------------

  /** Pause stops sending; Send next and reading go on. */
  async pause(companyId: string, user: RequestUser, paused: boolean) {
    return this.locked(companyId, async (db) => {
      const conn = await this.requireConnection(companyId, db);
      await db.tallyConnection.update({ where: { id: conn.id }, data: { paused } });
      await this.audit.log(db, companyId, user, TALLY_AUDIT.PAUSED, paused ? 'Tally sync paused: nothing goes until Resume or Send next.' : 'Tally sync resumed.');
      return { paused };
    });
  }

  /**
   * Marks the next job to go now, ignoring backoff and pause for that one job (README decision 18): with a real agent the
   * service hands the job over and the result shows on the console.
   */
  async sendNext(companyId: string, now = new Date()) {
    return this.locked(companyId, async (db) => {
      const conn = await this.requireConnection(companyId, db);
      if (!this.connections.agentAlive(conn, now)) return { did: 'WAITING' as const, text: 'No agent connected.' };
      const inFlight = await db.tallyJob.findFirst({ where: { state: 'SENDING', leasedBy: conn.clientId } });
      if (inFlight) return { did: 'WAITING' as const, text: `A job is already in flight: ${inFlight.docNo}.`, jobId: inFlight.id };
      await this.refresh(db, conn, now);
      const marked = await db.tallyJob.findFirst({ where: { companyId, mode: conn.mode, state: 'QUEUED', sendNow: true }, orderBy: [{ lane: 'asc' }, { seq: 'asc' }] });
      const next = marked ?? (await db.tallyJob.findFirst({ where: { companyId, mode: conn.mode, state: 'QUEUED' }, orderBy: [{ lane: 'asc' }, { seq: 'asc' }] }));
      if (!next) {
        const stuck = await db.tallyJob.count({ where: { companyId, mode: conn.mode, state: { in: ['HELD', 'FAILED', 'DLQ', 'SENDING'] } } });
        return { did: 'NOTHING' as const, text: stuck ? 'Nothing can go yet: see what is held or on the needs-a-person list.' : 'Nothing to send: the queue is empty.' };
      }
      await db.tallyJob.update({ where: { id: next.id }, data: { sendNow: true } });
      // A regular read follows each Send next (business logic section 10), so a change made in Tally shows soon after
      await this.reads.requestRegularRead(db, conn);
      return { did: 'LEASED' as const, text: `${next.docNo}: given to the agent.`, jobId: next.id };
    });
  }

  // ---------------------------------------------------------------------------
  // Needs a person: Retry, Fix mapping and retry, Resolve with a note
  // ---------------------------------------------------------------------------

  /**
   * Back in line, attempts and read-back tries reset. Never twice (business logic section 8): a job Tally may hold (its
   * outcome unknown, or Tally's id known) keeps outcomeUnknown, so the Retry starts with a lookup and never posts again.
   */
  private async requeue(db: Db, j: Pick<TallyJob, 'id' | 'outcomeUnknown' | 'tallyMasterId'>, user: RequestUser, text: string, now: Date) {
    await db.tallyJob.update({
      where: { id: j.id },
      data: {
        state: 'QUEUED', attempts: 0, readBackTries: 0, outcomeUnknown: j.outcomeUnknown || j.tallyMasterId != null, nextAttemptAt: null, errorCode: null, errorText: null, problem: Prisma.DbNull,
        leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null,
      },
    });
    await db.tallyAttempt.create({ data: { jobId: j.id, outcome: 'PERSON', text, by: user.id, at: now } });
  }

  async retry(companyId: string, user: RequestUser, id: string, now = new Date()) {
    return this.locked(companyId, async (db) => {
      const j = await this.personJob(db, companyId, id);
      const conn = await this.requireConnection(companyId, db);
      await this.requeue(db, j, user, 'Retried by a person.', now);
      if (!j.payloadXml) {
        const ctx = await this.queue.context(db, conn, now);
        await this.queue.rebuild(db, ctx, { ...j, state: 'QUEUED' });
      }
      await this.refresh(db, conn, now);
      await this.audit.log(db, companyId, user, TALLY_AUDIT.RETRY, `${j.docNo}: retried.`, { jobId: j.id, ref: j.ref, docNo: j.docNo });
      return jobRow((await db.tallyJob.findUnique({ where: { id: j.id } }))!);
    });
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
    return this.locked(companyId, async (db) => {
      const j = await this.personJob(db, companyId, id);
      const conn = await this.requireConnection(companyId, db);
      const p = j.problem as unknown as ProblemSubject | null;
      if (!p) throw new ConflictException({ error: ERROR_CODES.NOTHING_TO_MAP, message: 'This problem is not a missing name: use Retry, or resolve it with a note.' });
      let label = p.name;
      let from: string | null = null;
      if (p.kind === 'TENDER') {
        const base = await this.owners.loadBase(companyId);
        const bank = [...base.banks.values()].find((b) => b.bank_id === name || b.name === name || b.tally_name === name);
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
          await this.saveOverride(db, companyId, type === 'STOCKITEM' ? 'ITEM_NAME' : 'LEDGER_NAME', p.id, name, checked ? 'RENAMED' : UNCHECKED_RENAME, j.id, user);
          if (!checked) label = `${p.name} (checked against Tally when its master list is next read)`;
        } else if (p.kind === 'LEDGER_SETTING' && p.id.startsWith('MAPPING:')) {
          const key = p.id.slice('MAPPING:'.length);
          const row = await this.mapping.ensure(db, companyId);
          await db.tallyMapping.update({ where: { companyId }, data: { ledgers: { ...this.mapping.toData(row).ledgers, [key]: name }, updatedBy: user.id } });
        } else {
          await this.saveOverride(db, companyId, p.kind, p.id, name, 'FIXED', j.id, user);
        }
        if (p.kind === 'BANK') label = maskBank(p.name);
      }
      // The fix may free other jobs: anything that failed on the same name, and anything frozen with the old one
      const same = await db.tallyJob.findMany({ where: { companyId, mode: conn.mode, state: { in: PERSON_STATES }, errorCode: j.errorCode }, orderBy: { seq: 'asc' }, take: 1000 });
      const needle = from ? `>${esc(from)}<` : null;
      const frozen = needle
        ? await db.tallyJob.findMany({ where: { companyId, mode: conn.mode, state: { in: ['QUEUED', 'HELD', 'FAILED', 'DLQ'] }, payloadXml: { contains: needle } }, orderBy: { seq: 'asc' }, take: 1000 })
        : [];
      const targets = new Map<string, TallyJob>();
      for (const o of same) if (JSON.stringify(o.problem) === JSON.stringify(j.problem)) targets.set(o.id, o);
      for (const o of frozen) targets.set(o.id, o);
      const ctx = await this.queue.context(db, conn, now);
      const freed: string[] = [];
      for (const o of [...targets.values()].sort((a, b) => Number(a.seq - b.seq))) {
        if (PERSON_STATES.includes(o.state as TallyJobState)) await this.requeue(db, o, user, `Mapping fixed by a person: ${label}.`, now);
        await this.queue.rebuild(db, ctx, { ...o, state: 'QUEUED' });
        freed.push(o.docNo);
      }
      await this.refresh(db, conn, now);
      const shown = p.kind === 'BANK' || p.kind === 'TENDER' ? label : `${p.name} → ${name}`;
      await this.audit.log(db, companyId, user, TALLY_AUDIT.MAPPING_FIXED, `${shown}; ${freed.join(', ') || 'nothing'} back in the queue.`, { jobId: j.id, ref: j.ref, docNo: j.docNo });
      return { freed };
    });
  }

  /**
   * A rename must be a name Tally holds once its master list is known (NOT_IN_TALLY otherwise). True when checked; false when
   * no list has been read yet, so the name is taken and checked at the next read.
   */
  private async renameInTally(db: Db, companyId: string, type: 'LEDGER' | 'STOCKITEM', name: string): Promise<boolean> {
    const known = await db.tallyMasterName.count({ where: { companyId, type } });
    if (!known) return false;
    const hit = await db.tallyMasterName.findUnique({ where: { companyId_type_name: { companyId, type, name } } });
    if (!hit) throw new ConflictException({ error: ERROR_CODES.NOT_IN_TALLY, message: `Tally has no "${name}".` });
    return true;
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
      const j = await this.personJob(db, companyId, id);
      const conn = await this.requireConnection(companyId, db);
      await db.tallyJob.update({ where: { id: j.id }, data: { state: 'RESOLVED', leasedBy: null, leasedAt: null, leaseExpiresAt: null, step: null, attemptId: null } });
      await db.tallyAttempt.create({ data: { jobId: j.id, outcome: 'PERSON', code: j.errorCode, text: `Resolved with a note: ${note}`, by: user.id, at: now } });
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
  async setSyncStart(companyId: string, user: RequestUser, date: string | undefined, now = new Date()) {
    const start = istDayStart(date);
    if (!start) throw new BadRequestException({ error: ERROR_CODES.DATE, message: 'Choose a date.' });
    const conn = await this.requireConnection(companyId);
    let queuedOlder = 0;
    if (start < conn.syncStart) {
      for (const s of SOURCES) {
        if (s.kind === 'LEDGER_CUSTOMER' || s.kind === 'LEDGER_SUPPLIER' || s.kind === 'STOCK_ITEM') continue;
        try {
          queuedOlder += await this.owners.countBetween(s.kind, companyId, start, conn.syncStart);
        } catch {
          // An owner that cannot be read is left out of the count; its documents are still queued by the sweep
        }
      }
    }
    const back = start < conn.syncStart;
    const saved = await this.locked(companyId, async (db) => {
      const updated = await db.tallyConnection.update({ where: { id: conn.id }, data: { syncStart: start } });
      // Each series' expected number starts again from the lowest issued since the new start
      await db.seriesExpected.deleteMany({ where: { companyId, mode: conn.mode } });
      await this.audit.log(db, companyId, user, TALLY_AUDIT.SYNC_START, `Tally sync start set to ${date}.`);
      return updated;
    });
    // The sweep waits up to a minute for a round in progress (its lease), reads everything from the new start with no lock, and
    // takes the company's lock per page to create; not finished here, the next round carries it on from where it stopped
    const swept = back ? await this.scan.run(saved, 'SWEEP', now, { wait: true }) : false;
    return { syncStart: start.toISOString(), queuedOlder, swept };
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
    const ledgers = strings(body.ledgers, 'ledgers', ['sales', 'purchaseLocal', 'purchaseInterstate', 'cgst', 'sgst', 'igst', 'roundOff']);
    const badErp = (e: unknown) => e !== undefined && e !== null && (typeof e !== 'string' || !e.trim() || e.length > 40);
    if (body.units !== undefined && (!Array.isArray(body.units) || body.units.length > 200 || body.units.some((u) => typeof u?.name !== 'string' || !u.name.trim() || u.name.length > 40 || !Number.isInteger(u.decimals) || u.decimals < 0 || u.decimals > 4 || badErp(u.erp)))) {
      throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'units must be a list of { name, decimals, erp? } with 0 to 4 decimals.' });
    }
    const time = /^([01]\d|2[0-3]):[0-5]\d$/;
    if (body.backupWindows !== undefined && (!Array.isArray(body.backupWindows) || body.backupWindows.length > 10 || body.backupWindows.some((w) => !time.test(w?.from ?? '') || !time.test(w?.to ?? '')))) {
      throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'backupWindows must be a list of { from: "HH:MM", to: "HH:MM" } in Indian time.' });
    }
    if (body.priceUdf !== undefined && (typeof body.priceUdf !== 'object' || (body.priceUdf.index !== undefined && !Number.isInteger(body.priceUdf.index)))) {
      throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'priceUdf must be { tag, index, lulu }.' });
    }
    return this.locked(companyId, async (db) => {
      for (const [k, v] of Object.entries(ledgers ?? {})) await this.checkIfKnown(db, companyId, 'LEDGER', v, `ledgers.${k}`);
      for (const [k, v] of Object.entries(voucherTypes ?? {})) await this.checkIfKnown(db, companyId, 'VOUCHERTYPE', v, `voucherTypes.${k}`);
      for (const u of body.units ?? []) await this.checkIfKnown(db, companyId, 'UNIT', u.name, 'units');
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
      await db.tallyMapping.update({ where: { companyId }, data });
      const fields = Object.keys(data).filter((k) => k !== 'updatedBy');
      await this.audit.log(db, companyId, user, TALLY_AUDIT.MAPPING_FIXED, `Tally mapping changed: ${fields.join(', ') || 'nothing'}.`);
      const conn = await this.connections.active(companyId, db);
      if (conn && body.units) {
        // Jobs that waited only for a unit go again with the units as now set
        try {
          const ctx = await this.queue.context(db, conn, new Date());
          await this.queue.requeueCode(db, ctx, 'UNKNOWN_UNIT', 'The units were changed by a person: in line again.');
        } catch {
          // An owner that cannot be read: those jobs wait for Retry or the next master list, the edit itself stands
        }
      }
      if (conn) await this.queue.refreshHolds(db, conn, this.mapping.toData((await db.tallyMapping.findUnique({ where: { companyId } }))!), new Date());
      return this.read.mappingView(companyId);
    });
  }

  /** Only when Tally's master list is known: a mapping name Tally does not hold is refused. */
  private async checkIfKnown(db: Db, companyId: string, type: 'LEDGER' | 'VOUCHERTYPE' | 'UNIT', name: string, field: string) {
    const known = await db.tallyMasterName.count({ where: { companyId, type } });
    if (!known) return;
    const hit = await db.tallyMasterName.findUnique({ where: { companyId_type_name: { companyId, type, name } } });
    if (!hit) throw new ConflictException({ error: ERROR_CODES.NOT_IN_TALLY, message: `Tally has no "${name}".`, details: { field } });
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
