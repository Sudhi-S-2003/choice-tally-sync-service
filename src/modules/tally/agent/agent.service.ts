import { BadRequestException, ConflictException, ForbiddenException, HttpException, HttpStatus, Injectable, Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Prisma, TallyConnection, TallyJob } from '@prisma/client';
import { createHash, randomUUID } from 'crypto';
import { ERROR_CODES } from '../../../common/constants/business.constants';
import { RequestAgent } from '../../../common/guards/external-auth.guard';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { parsedOf } from '../console/presenters';
import { backoffSeconds, inBackupWindow, isDownCode, LEASE_SECONDS, MAX_ATTEMPTS, MAX_WAIT_SECONDS, READ_LEASE_SECONDS } from '../domain/rules';
import { ExportedVoucher, readExport, readImportReply } from '../domain/tally-reply';
import type { MappingData, TallyErrorCode, TallyJobState } from '../domain/types';
import { importEnvelope, parseVoucher, parseXml } from '../domain/xml';
import { sameVoucher } from '../domain/reconcile';
import { MappingService } from '../mapping/mapping.service';
import { withCompanyLock } from '../queue/company-lock';
import { QueueService } from '../queue/queue.service';
import { ReadsService } from '../reads/reads.service';
import { GroupWriteBackService } from '../writeback/group-write-back.service';
import { EXPORT_TOO_LARGE, HelloDto, LeaseDto, ResultDto, UploadDto } from './dto/agent.dto';

type Db = Prisma.TransactionClient;

/** The agent's allow list, repeated for information: the agent's compiled list is what counts (agent protocol section 6). */
const ALLOW = ['IMPORT_VOUCHERS', 'IMPORT_MASTERS', 'EXPORT_VOUCHER_BY_REMOTEID', 'EXPORT_VOUCHER_BY_NUMBER', 'EXPORT_VOUCHER_BY_MASTERID', 'EXPORT_MASTER_BY_NAME', 'EXPORT_ALTERED_SINCE', 'EXPORT_DAY', 'EXPORT_MASTERS', 'LIST_COMPANIES'];
const POLL_STEP_MS = 2000;
const MAX_TEXT = 500;
/** Waiting to go to Tally again, not with the agent and not done. */
const WAITING_STATES: TallyJobState[] = ['QUEUED', 'HELD', 'FAILED', 'DLQ'];

/** Tally matches master and voucher type names without regard to case: so does every comparison with what it exported. */
export const sameTallyName = (a: string | null | undefined, b: string | null | undefined) => a != null && b != null && a.toLowerCase() === b.toLowerCase();

const versionNumber = (v: string | undefined) => (v ?? '0.0.0').split('.').map((n) => Number(n) || 0).reduce((s, n) => s * 1000 + n, 0);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** FAKE belongs to SIMULATED, TALLYPRIME to REAL (README decision 23). An agent that has not said hello yet is not trusted either way. */
const productFits = (conn: TallyConnection) => (conn.mode === 'REAL' ? conn.agentProduct === 'TALLYPRIME' : conn.agentProduct === 'FAKE');

/**
 * The agent's side of the queue (agent protocol). The agent only ever calls out; this decides every step: hands out at
 * most one job across the agent's companies, reads what Tally said as the agent passed it on, and answers with the next
 * step. Results run under the company's advisory lock, like every other change to the queue.
 */
@Injectable()
export class AgentService {
  private readonly logger = new Logger(AgentService.name);
  private readonly minAgentVersion: string;

  constructor(
    private readonly prisma: PrismaService,
    private readonly queue: QueueService,
    private readonly mapping: MappingService,
    config: ConfigService,
    private readonly reads: ReadsService,
    private readonly writeBack: GroupWriteBackService,
  ) {
    this.minAgentVersion = config.get<string>('MIN_AGENT_VERSION', '1.0.0');
  }

  private async pairedConnections(agent: RequestAgent, companies?: string[]): Promise<TallyConnection[]> {
    const wanted = (companies ?? agent.companies).filter((c) => agent.companies.includes(c));
    if (!wanted.length) return [];
    return this.prisma.tallyConnection.findMany({ where: { companyId: { in: wanted }, clientId: agent.clientId, status: 'ACTIVE' }, orderBy: { companyId: 'asc' } });
  }

  private async readsWaiting(companies: string[]) {
    if (!companies.length) return false;
    return (await this.prisma.tallyReadRequest.count({ where: { companyId: { in: companies }, state: 'PENDING' } })) > 0;
  }

  private async refresh(db: Db, conn: TallyConnection, now: Date) {
    const fresh = (await db.tallyConnection.findUnique({ where: { id: conn.id } })) ?? conn;
    await this.queue.refreshHolds(db, fresh, this.mapping.toData(await this.mapping.ensure(db, conn.companyId)), now);
  }

  // ---------------------------------------------------------------------------
  // POST /tally-agent/hello
  // ---------------------------------------------------------------------------

  async hello(agent: RequestAgent, body: HelloDto, now = new Date()) {
    const conns = await this.pairedConnections(agent);
    for (const conn of conns) {
      const loaded = body.tally.companies.find((c) => c.name === conn.tallyCompanyName && (!conn.tallyCompanyGuid || !c.guid || c.guid === conn.tallyCompanyGuid));
      const reachable = body.tally.reachable;
      const open = reachable && !!loaded?.open;
      // The health fields are one row's update and need no lock: a sweep can hold the company's lock for minutes, far longer
      // than this call may wait
      await this.prisma.tallyConnection.update({
        where: { id: conn.id },
        data: {
          lastHelloAt: now, agentVersion: body.agentVersion, agentProduct: body.tally.product ?? null, tallyReachable: reachable, companyOpen: open, backup: !!body.tally.backup,
          // The paired company found open again: a WRONG_COMPANY hold ends
          ...(open ? { wrongCompany: false } : {}),
        },
      });
      // The queue's part only when the lock is free now. Skipped, the next hello, result or scan round does it: the lease
      // reads the backup and wrong-company flags from the connection itself
      await withCompanyLock(this.prisma, conn.companyId, async (db) => {
        // Tally is back: what failed only because it was away goes back in line (business logic section 7)
        if (reachable && open) await this.queue.requeueAfterOutage(db, conn.companyId, conn.mode, now);
        await this.refresh(db, conn, now);
      }, { wait: false });
    }
    return {
      serverTime: now.toISOString(),
      minAgentVersion: this.minAgentVersion,
      pollSeconds: MAX_WAIT_SECONDS,
      connections: conns.map((c) => ({ companyId: c.companyId, tallyCompanyName: c.tallyCompanyName, tallyCompanyGuid: c.tallyCompanyGuid, mode: c.mode, paused: c.paused, status: c.status })),
      allow: ALLOW,
      inFlight: await this.inFlight(agent, body.journal?.inFlight ?? null),
      readsWaiting: await this.readsWaiting(conns.map((c) => c.companyId)),
    };
  }

  /**
   * What the agent does with its journal entry (agent protocol section 7). LOOKUP_THEN_REPORT: this service still has that
   * very attempt leased to it. CLEAR: it does not, and the job is held so that anything Tally may have of it is looked up
   * before any re-send; only then may the agent drop the entry.
   */
  private async inFlight(agent: RequestAgent, f: { jobId?: string; attemptId?: string; step?: string; state?: string } | null) {
    if (!f?.jobId) return null;
    const job = await this.prisma.tallyJob.findFirst({ where: { id: f.jobId, companyId: { in: agent.companies } } });
    if (job && job.state === 'SENDING' && job.leasedBy === agent.clientId && !!job.attemptId && job.attemptId === f.attemptId) {
      return { action: 'LOOKUP_THEN_REPORT', jobId: job.id, attemptId: job.attemptId };
    }
    // Sent, or answered: Tally may hold it. A job waiting to go again starts with a lookup. A job leased again is already on
    // its lookup (an expired or taken-back lease sets outcomeUnknown), and a done one goes nowhere
    if (job && (f.state === 'SENDING' || f.state === 'REPLIED')) {
      await this.prisma.tallyJob.updateMany({ where: { id: job.id, state: { in: WAITING_STATES }, outcomeUnknown: false }, data: { outcomeUnknown: true } });
    }
    return { action: 'CLEAR', jobId: f.jobId, attemptId: f.attemptId ?? null };
  }

  // ---------------------------------------------------------------------------
  // POST /tally-agent/lease
  // ---------------------------------------------------------------------------

  /** A long poll for at most one job across the companies asked for. Null: nothing within waitSeconds (204). */
  async lease(agent: RequestAgent, headerCompany: string, body: LeaseDto, agentVersion: string | undefined) {
    const companies = [...new Set(body.companies)];
    if (!companies.includes(headerCompany)) throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'X-Company-Id must be one of the companies asked for.' });
    for (const c of companies) if (!agent.companies.includes(c)) throw new ForbiddenException({ error: 'COMPANY_NOT_ALLOWED', message: `This app may not act for ${c}.` });
    const conns = await this.pairedConnections(agent, companies);
    const unpaired = companies.filter((c) => !conns.some((x) => x.companyId === c));
    if (unpaired.length) throw new ForbiddenException({ error: ERROR_CODES.NOT_PAIRED, message: `This app is not paired with ${unpaired.join(', ')}.` });
    if (versionNumber(agentVersion) < versionNumber(this.minAgentVersion)) {
      throw new HttpException({ error: ERROR_CODES.AGENT_TOO_OLD, message: `This agent is older than ${this.minAgentVersion}: no jobs until it is updated.` }, 426);
    }
    if (conns.every((c) => c.agentProduct && !productFits(c))) {
      throw new ConflictException({ error: ERROR_CODES.MODE_MISMATCH, message: 'The Tally this agent talks to does not match the connection’s mode (FAKE for SIMULATED, TALLYPRIME for REAL).' });
    }
    const deadline = Date.now() + Math.min(body.waitSeconds ?? MAX_WAIT_SECONDS, MAX_WAIT_SECONDS) * 1000;
    for (;;) {
      const job = await this.tryLease(agent, companies, new Date());
      if (job) return job;
      if (Date.now() + POLL_STEP_MS > deadline) return null;
      await sleep(POLL_STEP_MS);
    }
  }

  private async tryLease(agent: RequestAgent, companies: string[], now: Date) {
    // Lost replies first, this agent's own job included: a step not reported within its lease goes back in line to be looked
    // up (agent protocol section 7), never handed out again as it was
    await this.queue.expireLeases(this.prisma, now);
    // Never a second job: the one this agent holds comes back when it is for a company asked for. One held for another
    // company still counts, so nothing else is handed out
    const held = await this.prisma.tallyJob.findFirst({ where: { state: 'SENDING', leasedBy: agent.clientId, companyId: { in: companies } } });
    if (held) return this.handBack(held, now);
    if (await this.prisma.tallyJob.count({ where: { state: 'SENDING', leasedBy: agent.clientId } })) return null;
    const conns = await this.pairedConnections(agent, companies);
    const candidates: TallyJob[] = [];
    for (const conn of conns) {
      const mapping = this.mapping.toData(await this.mapping.ensure(this.prisma, conn.companyId));
      // The hello said Tally is not running: nothing is leased (its product is unknown), but the head job's attempts still
      // count, as the demo's do, until it is FAILED and the rest waits (queue.service.ts countDownAttempt)
      if (!conn.agentProduct && !conn.tallyReachable && conn.lastHelloAt) {
        await withCompanyLock(this.prisma, conn.companyId, (db) => this.queue.countDownAttempt(db, conn, mapping, now), { wait: false });
        continue;
      }
      if (!productFits(conn)) continue;
      // Tally's backup: nothing is sent and no retry is used. Another company loaded: nothing is sent until a hello finds ours
      if (conn.backup || conn.wrongCompany || inBackupWindow(mapping.backupWindows, now)) continue;
      let downFailed = await this.prisma.tallyJob.count({ where: { companyId: conn.companyId, mode: conn.mode, state: 'FAILED', errorCode: { in: ['TALLY_DOWN', 'COMPANY_NOT_OPEN', 'NO_REPLY'] } } });
      // The hello found Tally back but could not take the lock to requeue: done here, in the old place
      if (downFailed && conn.tallyReachable && conn.companyOpen) {
        const res = await withCompanyLock(this.prisma, conn.companyId, (db) => this.queue.requeueAfterOutage(db, conn.companyId, conn.mode, now), { wait: false });
        if (res.ran && res.value) downFailed = 0;
      }
      const marked = await this.prisma.tallyJob.findFirst({ where: { companyId: conn.companyId, mode: conn.mode, state: 'QUEUED', sendNow: true }, orderBy: [{ lane: 'asc' }, { seq: 'asc' }] });
      if (marked) {
        candidates.push(marked);
        continue;
      }
      // Pause stops sending; a long outage uses no retries: once one job has failed for it, the rest of the queue waits
      if (conn.paused || downFailed) continue;
      const next = await this.prisma.tallyJob.findFirst({
        where: { companyId: conn.companyId, mode: conn.mode, state: 'QUEUED', OR: [{ nextAttemptAt: null }, { nextAttemptAt: { lte: now } }] },
        orderBy: [{ lane: 'asc' }, { seq: 'asc' }],
      });
      if (next) candidates.push(next);
    }
    // Send next first, then masters first, then the oldest, across both books
    candidates.sort((a, b) => Number(b.sendNow) - Number(a.sendNow) || (a.lane === b.lane ? Number(a.seq - b.seq) : a.lane === 'MASTER' ? -1 : 1));
    for (const c of candidates) {
      const attemptId = randomUUID();
      const step = c.outcomeUnknown ? 'LOOKUP' : 'IMPORT';
      try {
        // Only as read: a job marked for a lookup meanwhile (a hello naming a journal entry) is taken on the next round
        const res = await this.prisma.tallyJob.updateMany({
          where: { id: c.id, state: 'QUEUED', outcomeUnknown: c.outcomeUnknown },
          data: { state: 'SENDING', step, attemptId, leasedBy: agent.clientId, leasedAt: now, leaseExpiresAt: new Date(now.getTime() + LEASE_SECONDS * 1000), sendNow: false, heldReason: null },
        });
        if (!res.count) continue;
      } catch (err) {
        // The partial unique index on leasedBy: this agent took a job at the same moment elsewhere
        if (err instanceof Prisma.PrismaClientKnownRequestError && err.code === 'P2002') return null;
        throw err;
      }
      const job = (await this.prisma.tallyJob.findUnique({ where: { id: c.id } }))!;
      return this.payload(job);
    }
    return null;
  }

  /**
   * The job this agent already holds, again: the same step while its lease runs. A read-back waiting out a backoff (no
   * attempt in hand) gets a fresh attempt of that export once it is due. Nothing else is re-issued here: an expired lease is
   * expireLeases' to settle, so an import never goes out a second time without a lookup.
   */
  private async handBack(job: TallyJob, now: Date) {
    if (job.nextAttemptAt && job.nextAttemptAt > now) return null;
    if (job.attemptId) return job.leaseExpiresAt && job.leaseExpiresAt > now ? this.payload(job) : null;
    if (job.step !== 'READ_BACK') return null;
    const res = await this.prisma.tallyJob.updateMany({
      where: { id: job.id, state: 'SENDING', leasedBy: job.leasedBy, step: 'READ_BACK', attemptId: null },
      data: { attemptId: randomUUID(), leasedAt: now, leaseExpiresAt: new Date(now.getTime() + LEASE_SECONDS * 1000), nextAttemptAt: null },
    });
    if (!res.count) return null;
    return this.payload((await this.prisma.tallyJob.findUnique({ where: { id: job.id } }))!);
  }

  private async connFor(companyId: string) {
    return this.prisma.tallyConnection.findFirst({ where: { companyId, status: 'ACTIVE' } });
  }

  /** What the agent receives for one step (agent protocol section 4). */
  async payload(job: TallyJob) {
    const conn = await this.connFor(job.companyId);
    const company = { name: conn?.tallyCompanyName ?? '', guid: conn?.tallyCompanyGuid ?? null };
    const isMaster = job.lane === 'MASTER';
    const parsed = !isMaster ? parsedOf({ compareTo: null, payloadXml: job.payloadXml }) : null;
    const masterType = job.payloadXml.startsWith('<STOCKITEM') ? 'STOCKITEM' : 'LEDGER';
    const masterName = isMaster ? safeAttr(job.payloadXml, 'NAME') ?? job.docNo : null;
    const docDate = job.docDate.toISOString().slice(0, 10);
    const lookup = isMaster
      ? { kind: 'EXPORT_MASTER_BY_NAME', params: { type: masterType, name: masterName } }
      : { kind: 'EXPORT_VOUCHER_BY_REMOTEID', params: { remoteId: job.remoteId, voucherType: job.voucherType, number: parsed?.number ?? null, date: docDate } };
    const masterId = job.tallyMasterId != null ? Number(job.tallyMasterId) : null;
    const request =
      job.step === 'IMPORT'
        ? { kind: isMaster ? 'IMPORT_MASTERS' : 'IMPORT_VOUCHERS', xml: importEnvelope(company.name, isMaster ? 'All Masters' : 'Vouchers', job.payloadXml) }
        : job.step === 'READ_BACK' && !isMaster && masterId
          ? { kind: 'EXPORT_VOUCHER_BY_MASTERID', params: { masterId } }
          : lookup;
    return {
      jobId: job.id,
      attemptId: job.attemptId,
      companyId: job.companyId,
      mode: job.mode,
      tallyCompany: company,
      kind: job.kind,
      action: job.action,
      lane: job.lane,
      ref: job.ref,
      docNo: job.docNo,
      leaseExpiresAt: job.leaseExpiresAt?.toISOString() ?? null,
      step: job.step,
      request,
      lookup,
      expect: isMaster ? { type: masterType, name: masterName } : { voucherType: job.voucherType, number: parsed?.number ?? null, date: docDate, remoteId: job.remoteId, masterId },
    };
  }

  // ---------------------------------------------------------------------------
  // POST /tally-agent/jobs/:id/result
  // ---------------------------------------------------------------------------

  async result(agent: RequestAgent, headerCompany: string, jobId: string, body: ResultDto, now = new Date()) {
    const res = await withCompanyLock(this.prisma, headerCompany, async (db) => {
      const job = await db.tallyJob.findFirst({ where: { id: jobId, companyId: headerCompany } });
      if (!job) throw new ConflictException({ error: ERROR_CODES.LEASE_LOST, message: 'This job is not leased to this agent.' });
      if (job.attemptId !== body.attemptId) {
        // The same attempt reported twice gets the same answer and changes nothing
        const seen = await db.tallyAttempt.count({ where: { jobId: job.id, attemptId: body.attemptId } });
        if (seen) return this.answer(db, job);
        if (job.state !== 'SENDING' || job.leasedBy !== agent.clientId) throw new ConflictException({ error: ERROR_CODES.LEASE_LOST, message: 'This job is not leased to this agent any more.' });
        throw new ConflictException({ error: ERROR_CODES.STALE_ATTEMPT, message: 'This result is for an older attempt.' });
      }
      if (job.state !== 'SENDING' || job.leasedBy !== agent.clientId) throw new ConflictException({ error: ERROR_CODES.LEASE_LOST, message: 'This job is not leased to this agent any more.' });
      // After a crash the agent reports the journal's lookup on the import's attempt (agent protocol section 7)
      const step = body.step === 'LOOKUP' && job.step === 'IMPORT' ? 'LOOKUP' : job.step;
      if (body.step !== step) throw new ConflictException({ error: ERROR_CODES.STALE_ATTEMPT, message: `This attempt is for the ${job.step} step.` });
      // Disabled or paired with another app since the guard ran: the job is no longer this agent's (disable took it back)
      const conn = await db.tallyConnection.findFirst({ where: { companyId: job.companyId, status: 'ACTIVE', clientId: agent.clientId } });
      if (!conn) throw new ConflictException({ error: ERROR_CODES.LEASE_LOST, message: 'This company is no longer paired with this agent.' });
      const mapping = this.mapping.toData(await this.mapping.ensure(db, job.companyId));
      await this.apply(db, job, conn, mapping, agent, step as 'LOOKUP' | 'IMPORT' | 'READ_BACK', body, now);
      await this.refresh(db, conn, now);
      return this.answer(db, (await db.tallyJob.findUnique({ where: { id: job.id } }))!);
    }, { wait: true, timeoutMs: 60_000 });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.LEASE_LOST, message: 'The queue is busy: report again.' });
    // A customer's group move that just reached Tally is reported to its owner after the commit, never inside it
    if (res.value.jobState === 'SYNCED') void this.writeBack.flush().catch((err) => this.logger.warn(`Group write-back: ${(err as Error).message}`));
    return res.value;
  }

  private async answer(db: Db, job: TallyJob) {
    const next = job.state === 'SENDING' && job.attemptId && (!job.nextAttemptAt || job.nextAttemptAt <= new Date()) ? await this.payload(job) : null;
    return {
      jobState: job.state,
      next: next ? { attemptId: next.attemptId, step: next.step, request: next.request, lookup: next.lookup, expect: next.expect, leaseExpiresAt: next.leaseExpiresAt } : null,
      readsWaiting: (await db.tallyReadRequest.count({ where: { companyId: job.companyId, state: 'PENDING' } })) > 0,
    };
  }

  private attempt(db: Db, job: TallyJob, agent: RequestAgent, step: string, body: ResultDto, outcome: string, text: string, code: string | null = null) {
    return db.tallyAttempt.create({ data: { jobId: job.id, outcome, code, text: text.slice(0, MAX_TEXT), attemptId: body.attemptId, clientId: agent.clientId, step: step as any, ms: body.ms ?? null } });
  }

  /** The next step on the same lease: a new attempt id and a fresh lease. A read-back starts with its full number of tries. */
  private async nextStep(db: Db, job: TallyJob, step: 'LOOKUP' | 'IMPORT' | 'READ_BACK', now: Date, extra: Prisma.TallyJobUpdateInput = {}) {
    await db.tallyJob.update({
      where: { id: job.id },
      data: { ...extra, step, attemptId: randomUUID(), leasedAt: now, leaseExpiresAt: new Date(now.getTime() + LEASE_SECONDS * 1000), nextAttemptAt: null, ...(step === 'READ_BACK' ? { readBackTries: 0 } : {}) },
    });
  }

  /**
   * To the needs-a-person list. Never twice (business logic section 8): once Tally may hold the job, its Retry starts with a
   * lookup. That is so for every step but an import Tally refused (a lookup or read-back reached Tally after the import, and a
   * lookup reported on an import's attempt follows an import that may have landed), and for any job that has Tally's id.
   */
  private async toPerson(db: Db, job: TallyJob, step: 'LOOKUP' | 'IMPORT' | 'READ_BACK', code: TallyErrorCode, text: string, problem: Prisma.InputJsonValue | typeof Prisma.DbNull = Prisma.DbNull) {
    const mayHold = job.outcomeUnknown || step !== 'IMPORT' || job.tallyMasterId != null;
    await db.tallyJob.update({
      where: { id: job.id },
      data: {
        state: 'DLQ', errorCode: code, errorText: text.slice(0, MAX_TEXT), problem, attempts: job.attempts + 1, outcomeUnknown: mayHold,
        leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, nextAttemptAt: null,
      },
    });
  }

  private async apply(db: Db, job: TallyJob, conn: TallyConnection, mapping: MappingData, agent: RequestAgent, step: 'LOOKUP' | 'IMPORT' | 'READ_BACK', body: ResultDto, now: Date) {
    const outcome = body.outcome;
    // Tally's backup is running (demo backup hold): back in line in its old place, no attempt counted, no backoff. A read-back
    // already imported, so the next send looks it up first and never posts twice
    if (outcome === 'BACKUP_WINDOW') {
      await db.tallyConnection.update({ where: { id: conn.id }, data: { backup: true } });
      await db.tallyJob.update({
        where: { id: job.id },
        data: { state: 'QUEUED', outcomeUnknown: job.outcomeUnknown || step === 'READ_BACK', leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, nextAttemptAt: null, sendNow: false },
      });
      await this.attempt(db, job, agent, step, body, 'NOT_SENT', 'Tally’s backup is running: back in line, no retry used.', 'BACKUP_WINDOW');
      return;
    }
    // Tally has another company loaded: straight to a person, never retried by itself. The connection holds until a hello finds
    // the paired company open; a read-back or lookup already reached Tally, so a retry looks up first
    if (outcome === 'WRONG_COMPANY') {
      const text = `Tally has another company loaded, not ${conn.tallyCompanyName}${body.agentError?.trim() ? ` (${body.agentError.trim()})` : ''}. Open it in Tally, then Retry.`;
      await db.tallyConnection.update({ where: { id: conn.id }, data: { wrongCompany: true, companyOpen: false } });
      await this.toPerson(db, job, step, 'WRONG_COMPANY', text);
      await this.attempt(db, job, agent, step, body, 'REJECTED', text, 'WRONG_COMPANY');
      return;
    }
    // Tally's export of this voucher is over the upload limit: a person decides (it was imported when this is the read-back)
    if (outcome === 'EXPORT_TOO_LARGE') {
      if (step === 'IMPORT') throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'EXPORT_TOO_LARGE answers a lookup or read-back, not an import.' });
      const text = `Tally’s copy of this voucher is larger than an upload may be, so the ${step === 'READ_BACK' ? 'read-back' : 'lookup'} could not be made.`;
      await this.toPerson(db, job, step, 'EXPORT_TOO_LARGE', text);
      await this.attempt(db, job, agent, step, body, 'REJECTED', text, 'EXPORT_TOO_LARGE');
      return;
    }
    // Tally away: the head job retries with backoff (2, 4, 8, 16 s, up to 5, then FAILED); the rest of the queue waits
    if (isDownCode(outcome)) {
      const code = outcome as TallyErrorCode;
      const text = (body.agentError?.trim() || (code === 'TALLY_DOWN' ? 'Tally is not running on the server PC.' : code === 'COMPANY_NOT_OPEN' ? `${conn.tallyCompanyName} is not open in Tally.` : 'Tally did not answer in time. Whether it saved the voucher is unknown.')).slice(0, MAX_TEXT);
      if (code === 'TALLY_DOWN') await db.tallyConnection.update({ where: { id: conn.id }, data: { tallyReachable: false, companyOpen: false } });
      if (code === 'COMPANY_NOT_OPEN') await db.tallyConnection.update({ where: { id: conn.id }, data: { companyOpen: false } });
      if (step === 'READ_BACK') {
        // Its ids are known: it is never imported again, only the read-back is tried again. Tally away uses none of the
        // read-back's tries and none of the import's attempts; it waits the longest step of the backoff, as the rest of the
        // queue waits behind it anyway
        const wait = backoffSeconds(MAX_ATTEMPTS - 1);
        await this.readBackLater(db, job, now, wait, { errorCode: code, errorText: text });
        await this.attempt(db, job, agent, step, body, 'RETRY', `Read-back: ${text} Next try in ${wait} seconds.`, code);
        return;
      }
      await this.queue.retryLater(db, job, code, text, now, {
        outcomeUnknown: code === 'NO_REPLY' || step === 'LOOKUP' || job.outcomeUnknown, attemptId: body.attemptId, clientId: agent.clientId, step, ms: body.ms ?? null,
      });
      return;
    }
    if (outcome === 'REFUSED_BY_AGENT') {
      const text = `The agent refused the request: ${body.agentError?.trim() || 'no reason given'}.`;
      await this.toPerson(db, job, step, 'REFUSED_BY_AGENT', text);
      await this.attempt(db, job, agent, step, body, 'REJECTED', text, 'REFUSED_BY_AGENT');
      return;
    }
    // Tally answered: it is there, so anything that failed only because it was away goes back in line
    await db.tallyConnection.update({ where: { id: conn.id }, data: { tallyReachable: true, companyOpen: true } });
    await this.queue.requeueAfterOutage(db, job.companyId, job.mode, now);
    if (outcome === 'REPLIED') {
      if (step !== 'IMPORT') throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'REPLIED answers an import; a lookup or read-back is EXPORTED.' });
      return this.onImportReply(db, job, conn, agent, body, now);
    }
    // EXPORTED
    if (step === 'IMPORT') throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'An import is answered with REPLIED.' });
    let exp: ReturnType<typeof readExport>;
    try {
      exp = readExport(body.exportXml);
    } catch {
      const text = 'The export from Tally could not be read.';
      await this.toPerson(db, job, step, 'TALLY_ERROR', text);
      await this.attempt(db, job, agent, step, body, 'REJECTED', text, 'TALLY_ERROR');
      return;
    }
    if (exp.company && exp.company !== conn.tallyCompanyName) {
      const text = `The export came from ${exp.company}, not ${conn.tallyCompanyName}.`;
      await this.toPerson(db, job, step, 'TALLY_ERROR', text);
      await this.attempt(db, job, agent, step, body, 'REJECTED', text, 'TALLY_ERROR');
      return;
    }
    return step === 'LOOKUP' ? this.onLookup(db, job, agent, body, exp, now) : this.onReadBack(db, job, conn, mapping, agent, body, exp, now);
  }

  private async onImportReply(db: Db, job: TallyJob, conn: TallyConnection, agent: RequestAgent, body: ResultDto, now: Date) {
    const r = readImportReply(body.tallyReply);
    await db.tallyConnection.update({ where: { id: conn.id }, data: { lastSendAt: now } });
    if (!r.ok) {
      let code = r.code;
      let text = r.text;
      if (code === 'DUPLICATE_NUMBER') {
        // Already settled as a difference with a note: say what can actually be done (demo simReceive)
        const parsed = parsedOf({ compareTo: null, payloadXml: job.payloadXml });
        const settled = parsed?.number
          ? await db.tallyDifference.count({ where: { companyId: job.companyId, mode: job.mode, kind: 'DIRECT', state: 'RESOLVED', voucherType: parsed.voucherType, number: parsed.number } })
          : 0;
        if (settled) {
          code = 'DUPLICATE_LEFT_OUT';
          text = `Tally already has ${parsed!.voucherType} number ${parsed!.number}, entered there directly and left out of the app with a note.`;
        }
      }
      const problem = (code === 'UNKNOWN_LEDGER' || code === 'UNKNOWN_ITEM') && r.name ? { kind: 'RENAMED', id: r.name, name: r.name } : null;
      await this.toPerson(db, job, 'IMPORT', code, text, problem ?? Prisma.DbNull);
      await this.attempt(db, job, agent, 'IMPORT', body, 'REJECTED', text, code);
      return;
    }
    const verb = r.outcome === 'CREATED' ? 'created' : r.outcome === 'ALTERED' ? 'altered' : 'cancelled';
    await this.attempt(db, job, agent, 'IMPORT', body, r.outcome, `Tally ${verb} it${r.ids.masterId ? ` (id ${r.ids.masterId})` : ''}.`);
    await this.nextStep(db, job, 'READ_BACK', now, {
      attempts: job.attempts + 1, outcomeUnknown: false, errorCode: null, errorText: null,
      ...(r.ids.masterId ? { tallyMasterId: BigInt(r.ids.masterId) } : {}),
      ...(r.ids.alterId ? { tallyAlterId: BigInt(r.ids.alterId) } : {}),
      ...(r.ids.guid ? { tallyGuid: r.ids.guid } : {}),
    });
  }

  /** Our voucher in an export: by Tally's id, else by REMOTEID, else by type, number and date (demo findByReference). */
  private findOurs(job: TallyJob, exp: ReturnType<typeof readExport>): ExportedVoucher | null {
    const masterId = job.tallyMasterId != null ? Number(job.tallyMasterId) : null;
    const expected = parsedOf({ compareTo: null, payloadXml: job.payloadXml });
    return (
      (masterId ? exp.vouchers.find((v) => v.masterId === masterId) : undefined) ??
      exp.vouchers.find((v) => !!job.remoteId && v.remoteId === job.remoteId) ??
      (expected?.number ? exp.vouchers.find((v) => sameTallyName(v.parsed.voucherType, expected.voucherType) && v.parsed.number === expected.number && v.parsed.date === expected.date) : undefined) ??
      null
    );
  }

  /** Never twice (business logic section 8): a lost reply is looked up by the ERP reference before anything is sent again. */
  private async onLookup(db: Db, job: TallyJob, agent: RequestAgent, body: ResultDto, exp: ReturnType<typeof readExport>, now: Date) {
    if (job.lane === 'MASTER') {
      const name = safeAttr(job.payloadXml, 'NAME') ?? job.docNo;
      const found = exp.masters.find((m) => sameTallyName(m.name, name));
      if (found && job.action === 'CREATE') {
        await this.attempt(db, job, agent, 'LOOKUP', body, 'FOUND_ALREADY', 'Already in Tally (found by name): not created again.');
        await this.nextStep(db, job, 'READ_BACK', now, { outcomeUnknown: false, ...(found.masterId ? { tallyMasterId: BigInt(found.masterId) } : {}) });
      } else {
        await this.attempt(db, job, agent, 'LOOKUP', body, 'NOT_SENT', found ? 'Found in Tally: the alteration is sent again (an alteration never doubles).' : 'Not in Tally: it is sent now.');
        await this.nextStep(db, job, 'IMPORT', now, { outcomeUnknown: false });
      }
      return;
    }
    const found = this.findOurs(job, exp);
    if (!found) {
      if (job.action !== 'CREATE') {
        const text = `Tally no longer has this voucher, so it cannot be ${job.action === 'CANCEL' ? 'cancelled' : 'altered'}. It may have been deleted there.`;
        await this.toPerson(db, job, 'LOOKUP', 'VOUCHER_MISSING', text);
        await this.attempt(db, job, agent, 'LOOKUP', body, 'REJECTED', text, 'VOUCHER_MISSING');
        return;
      }
      await this.attempt(db, job, agent, 'LOOKUP', body, 'NOT_SENT', 'Not in Tally (looked up by ERP reference): it is sent now.');
      await this.nextStep(db, job, 'IMPORT', now, { outcomeUnknown: false });
      return;
    }
    const ids = { ...(found.masterId ? { tallyMasterId: BigInt(found.masterId) } : {}), ...(found.alterId ? { tallyAlterId: BigInt(found.alterId) } : {}), ...(found.guid ? { tallyGuid: found.guid } : {}) };
    if (job.action === 'CREATE' || (job.action === 'CANCEL' && found.cancelled)) {
      await this.attempt(db, job, agent, 'LOOKUP', body, 'FOUND_ALREADY', 'Already in Tally (found by ERP reference): not posted again.');
      await this.nextStep(db, job, 'READ_BACK', now, { outcomeUnknown: false, ...ids });
      return;
    }
    await this.attempt(db, job, agent, 'LOOKUP', body, 'NOT_SENT', 'Found in Tally: the alteration is sent again (an alteration never doubles).');
    await this.nextStep(db, job, 'IMPORT', now, { outcomeUnknown: false, ...ids });
  }

  /** Done means no errors in the reply and a read-back that matches what was sent (business logic section 9). */
  private async onReadBack(db: Db, job: TallyJob, conn: TallyConnection, mapping: MappingData, agent: RequestAgent, body: ResultDto, exp: ReturnType<typeof readExport>, now: Date) {
    if (job.lane === 'MASTER') {
      const name = safeAttr(job.payloadXml, 'NAME') ?? job.docNo;
      if (!exp.masters.some((m) => sameTallyName(m.name, name))) return this.readBackMissing(db, job, agent, body, now);
      await this.synced(db, job, agent, body, now, 'Read back from Tally: the master is there.');
      await this.afterMaster(db, job, mapping);
      return;
    }
    const found = this.findOurs(job, exp);
    if (!found) return this.readBackMissing(db, job, agent, body, now);
    const expected = parsedOf(job);
    const link = await this.saveLink(db, job, found, now);
    // The first alteration id this service sees starts the regular read (it never reads from 0: business logic 10)
    if (found.alterId) await db.tallyConnection.updateMany({ where: { id: conn.id, readWatermark: BigInt(0) }, data: { readWatermark: BigInt(found.alterId) } });
    const matches = job.action === 'CANCEL' ? found.cancelled : !!expected && sameVoucher(expected, found.parsed);
    if (matches) {
      await this.synced(db, job, agent, body, now, 'Read back from Tally: it matches what was sent.', { tallyMasterId: found.masterId ? BigInt(found.masterId) : undefined, tallyAlterId: found.alterId ? BigInt(found.alterId) : undefined, tallyGuid: found.guid ?? undefined });
      return;
    }
    // A read-back that differs is put in front of a person (README decision 12)
    await db.tallyJob.update({ where: { id: job.id }, data: { state: 'DRIFT', syncedAt: now, leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, errorCode: null, errorText: null } });
    await this.attempt(db, job, agent, 'READ_BACK', body, 'READ_BACK', 'Read back from Tally: it differs from what was sent. See Differences.');
    await db.tallyDifference.create({
      data: {
        companyId: job.companyId, mode: job.mode, kind: 'EDITED', voucherLinkId: link.id, jobRef: job.ref, docNo: job.docNo, voucherType: found.parsed.voucherType,
        number: found.parsed.number, date: new Date(`${found.parsed.date}T00:00:00.000Z`), party: found.parsed.party, foundBy: 'READ_BACK', tally: found.parsed as unknown as Prisma.InputJsonValue,
      },
    });
    if (job.action === 'CREATE') await this.queue.advanceSeriesFast(db, job.companyId, job.mode, job.seriesKey, job.seriesFy);
    void conn;
  }

  /**
   * A read-back answered without the voucher: tried again with backoff, 5 tries in all, counted in readBackTries so the
   * import's own attempts never use them up; then a person, and any Retry looks it up first (toPerson).
   */
  private async readBackMissing(db: Db, job: TallyJob, agent: RequestAgent, body: ResultDto, now: Date) {
    const tries = job.readBackTries + 1;
    if (tries >= MAX_ATTEMPTS) {
      const text = 'Tally accepted it, but it cannot be found when read back. It may have been deleted there.';
      await this.toPerson(db, job, 'READ_BACK', 'VOUCHER_MISSING', text);
      await this.attempt(db, job, agent, 'READ_BACK', body, 'REJECTED', text, 'VOUCHER_MISSING');
      return;
    }
    const wait = backoffSeconds(tries);
    await this.readBackLater(db, job, now, wait, { readBackTries: tries });
    await this.attempt(db, job, agent, 'READ_BACK', body, 'RETRY', `Read-back ${tries} of ${MAX_ATTEMPTS} found nothing yet. Next try in ${wait} seconds.`);
  }

  /**
   * The read-back is tried again after `wait` seconds on the same lease: no attempt in hand until then (handBack gives a new
   * one), and the lease runs to the try plus a step's lease, so the wait itself is never taken for a lost reply.
   */
  private async readBackLater(db: Db, job: TallyJob, now: Date, wait: number, extra: Prisma.TallyJobUpdateInput) {
    const due = new Date(now.getTime() + wait * 1000);
    await db.tallyJob.update({ where: { id: job.id }, data: { ...extra, attemptId: null, nextAttemptAt: due, leaseExpiresAt: new Date(due.getTime() + LEASE_SECONDS * 1000) } });
  }

  private async synced(db: Db, job: TallyJob, agent: RequestAgent, body: ResultDto, now: Date, text: string, ids: Prisma.TallyJobUpdateInput = {}) {
    await db.tallyJob.update({
      where: { id: job.id },
      data: { ...ids, state: 'SYNCED', syncedAt: now, errorCode: null, errorText: null, problem: Prisma.DbNull, nextAttemptAt: null, outcomeUnknown: false, leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null },
    });
    await this.attempt(db, job, agent, 'READ_BACK', body, 'READ_BACK', text);
    if (job.action === 'CREATE') await this.queue.advanceSeriesFast(db, job.companyId, job.mode, job.seriesKey, job.seriesFy);
  }

  private async saveLink(db: Db, job: TallyJob, v: ExportedVoucher, now: Date) {
    const masterId = BigInt(v.masterId ?? (job.tallyMasterId != null ? Number(job.tallyMasterId) : 0));
    const data = {
      alterId: BigInt(v.alterId ?? 0), guid: v.guid, remoteId: v.remoteId ?? job.remoteId, ref: job.ref, voucherType: v.parsed.voucherType, number: v.parsed.number,
      date: new Date(`${v.parsed.date}T00:00:00.000Z`), parsed: v.parsed as unknown as Prisma.InputJsonValue, cancelled: v.cancelled, deleted: false, lastReadAt: now,
    };
    return db.tallyVoucherLink.upsert({
      where: { companyId_mode_masterId: { companyId: job.companyId, mode: job.mode, masterId } },
      create: { companyId: job.companyId, mode: job.mode, masterId, ...data },
      update: data,
    });
  }

  /**
   * What a master's success means (business logic 7.1). The name used is kept as a CREATED override, so a later ERP rename
   * does not break the vouchers; a person's own fix is never overwritten.
   */
  private async afterMaster(db: Db, job: TallyJob, mapping: MappingData) {
    const name = safeAttr(job.payloadXml, 'NAME') ?? job.docNo;
    const create = (subjectKind: string) =>
      db.tallyNameOverride.createMany({ data: [{ companyId: job.companyId, subjectKind, subjectId: job.docId, tallyName: name, source: 'CREATED', jobId: job.id, createdBy: 'system' }], skipDuplicates: true });
    if (job.kind === 'LEDGER_SUPPLIER' && job.action === 'CREATE') await create('SUPPLIER');
    else if (job.kind === 'LEDGER_CUSTOMER' && job.action === 'CREATE') await create('CUSTOMER');
    else if (job.kind === 'WM_ITEM') await create('WM_ITEM');
    else if (job.kind === 'STOCK_ITEM') {
      // A WM_ONLY item's master sits in the World Market group under its WM- name
      const parent = /<PARENT>([^<]*)<\/PARENT>/.exec(job.payloadXml)?.[1];
      await create(parent === mapping.wmStockGroup ? 'WM_ITEM' : 'ITEM');
    } else if (job.kind === 'LEDGER_CUSTOMER' && job.action === 'ALTER') {
      // customer-receivables is told after the commit (POST /internal/customers/:id/tally-group-synced, contracts 3.1), and
      // again by the scan until it answers. The key (COALESCE(pending, group, '')) stays the same when the pending group is
      // cleared, so no second alteration follows either way, and the queue never waits for it.
      await db.tallyJob.update({ where: { id: job.id }, data: { writeBack: 'PENDING', writeBackNote: this.writeBack.waitingNote() } });
    }
  }

  // ---------------------------------------------------------------------------
  // Read requests and uploads
  // ---------------------------------------------------------------------------

  /** Leases the oldest waiting exports to this agent for 10 minutes. Reads go on while the queue is paused. */
  async readRequests(agent: RequestAgent, companiesParam: string | undefined, limit = 5, now = new Date()) {
    const asked = companiesParam ? companiesParam.split(',').map((c) => c.trim()).filter(Boolean) : agent.companies;
    const conns = await this.pairedConnections(agent, asked);
    const byCompany = new Map(conns.map((c) => [c.companyId, c]));
    if (!conns.length) return { requests: [] };
    const stale = new Date(now.getTime() - READ_LEASE_SECONDS * 1000);
    const open = await this.prisma.tallyReadRequest.findMany({
      where: { companyId: { in: [...byCompany.keys()] }, OR: [{ state: 'PENDING' }, { state: 'LEASED', leasedAt: { lt: stale } }] },
      orderBy: { createdAt: 'asc' },
      take: Math.min(Math.max(limit, 1), 20),
    });
    const out = [];
    for (const r of open) {
      // Every lease is one upload run with its own export id: parts sent under an earlier lease are refused (upload)
      const exportId = randomUUID();
      const res = await this.prisma.tallyReadRequest.updateMany({ where: { id: r.id, state: r.state, leasedAt: r.leasedAt }, data: { state: 'LEASED', leasedBy: agent.clientId, leasedAt: now, exportId } });
      if (!res.count) continue;
      // What an earlier run left unparsed is dropped, so its parts never mix with this run's
      await this.prisma.tallyUpload.deleteMany({ where: { requestId: r.id, parsedAt: null } });
      const conn = byCompany.get(r.companyId)!;
      out.push({ requestId: r.id, exportId, companyId: r.companyId, tallyCompany: { name: conn.tallyCompanyName, guid: conn.tallyCompanyGuid }, kind: r.kind, params: r.params, leaseExpiresAt: new Date(now.getTime() + READ_LEASE_SECONDS * 1000).toISOString() });
    }
    return { requests: out };
  }

  /**
   * One piece of a Tally export, as it is. Stored until every part is in; then the request is done and parsed after the
   * answer (reads.service.ts): the regular read, the master list, or the nightly check once every export of its run is in.
   * The scan parses anything a stopped pod left behind. A nightly export the agent could not make is asked for again.
   */
  async upload(agent: RequestAgent, headerCompany: string, body: UploadDto, now = new Date()) {
    if (body.part > body.parts) throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'part cannot be above parts.' });
    const request = await this.prisma.tallyReadRequest.findFirst({ where: { id: body.requestId, companyId: headerCompany } });
    if (!request) throw new ConflictException({ error: ERROR_CODES.LEASE_LOST, message: 'Unknown or expired read request.' });
    // A part from an earlier lease of the same request (a run still going after the request was handed out again)
    if (request.exportId && body.exportId !== request.exportId) throw new ConflictException({ error: ERROR_CODES.LEASE_LOST, message: 'This upload belongs to an earlier lease of the read request.' });
    const status = async () => {
      const received = await this.prisma.tallyUpload.count({ where: { requestId: request.id } });
      return { received, parts: body.parts, done: received >= body.parts };
    };
    // The same part again: nothing changes
    if (await this.prisma.tallyUpload.findUnique({ where: { requestId_part: { requestId: request.id, part: body.part } } })) return status();
    if (request.state !== 'LEASED' || request.leasedBy !== agent.clientId) throw new ConflictException({ error: ERROR_CODES.LEASE_LOST, message: 'Unknown or expired read request.' });
    if (body.xml === undefined) {
      const error = (body.error ?? 'No export was sent.').slice(0, 200);
      // Too large for an upload: a range is asked for again in halves, down to one day (reads.service.ts)
      if (error === EXPORT_TOO_LARGE || error.startsWith(`${EXPORT_TOO_LARGE}:`)) {
        await this.reads.tooLarge(request, now);
        return { received: 0, parts: body.parts, done: false };
      }
      // A nightly run needs every export: its request goes back to the agent until the run gives up after 2 hours
      await this.prisma.tallyReadRequest.update({
        where: { id: request.id },
        data: request.runId ? { state: 'PENDING', leasedBy: null, leasedAt: null, error } : { state: 'FAILED', error, doneAt: now },
      });
      return { received: 0, parts: body.parts, done: false };
    }
    if (!body.sha256 || createHash('sha256').update(body.xml, 'utf8').digest('hex') !== body.sha256.toLowerCase()) {
      throw new BadRequestException({ error: ERROR_CODES.CHECKSUM_MISMATCH, message: 'sha256 does not match the XML.' });
    }
    try {
      await this.prisma.tallyUpload.create({ data: { requestId: request.id, companyId: headerCompany, part: body.part, parts: body.parts, exportId: body.exportId ?? null, bytes: Buffer.byteLength(body.xml, 'utf8'), sha256: body.sha256.toLowerCase(), body: body.xml, receivedAt: now } });
    } catch (err) {
      if (!(err instanceof Prisma.PrismaClientKnownRequestError && err.code === 'P2002')) throw err;
    }
    const s = await status();
    if (s.done) {
      await this.prisma.tallyReadRequest.update({ where: { id: request.id }, data: { state: 'DONE', doneAt: now } });
      await this.prisma.tallyConnection.updateMany({ where: { companyId: headerCompany, status: 'ACTIVE' }, data: { lastReadAt: now } });
      // Parsed after the answer: the agent never waits for the comparison
      void this.reads.process(request.id).catch((err) => this.logger.warn(`Upload ${request.id} not parsed yet: ${(err as Error).message}`));
    }
    return s;
  }
}

/** An attribute of the payload's first element (a master's NAME), or null. */
function safeAttr(xml: string, name: string): string | null {
  try {
    const n = parseXml(xml);
    return n.attrs[name] ?? null;
  } catch {
    return null;
  }
}

export { parseVoucher, sameVoucher };
