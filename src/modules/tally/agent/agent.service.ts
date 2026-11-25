import { BadRequestException, ConflictException, ForbiddenException, HttpException, HttpStatus, Injectable, Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Prisma, TallyConnection, TallyJob, TallyReadRequest } from '@prisma/client';
import { createHash, randomUUID } from 'crypto';
import { ERROR_CODES } from '../../../common/constants/business.constants';
import { RequestAgent } from '../../../common/guards/external-auth.guard';
import { financialYearOf, formatBusinessDate, fromDbDate, parseInstant } from '../../../common/utils/date.util';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { AlertsService } from '../alerts/alerts.service';
import { parsedOf, statutoryOfJob } from '../console/presenters';
import { backoffSeconds, inBackupWindow, isDownCode, KEEP_STOPS, LEASE_SECONDS, MAX_ATTEMPTS, MAX_LOST_REPLIES, MAX_MOVED, MAX_WAIT_SECONDS, READ_LEASE_SECONDS, SILENCE_MS, STOP_WINDOW_MS, STOPS_TO_BREAK, WITNESS } from '../domain/rules';
import { ExportedVoucher, exportProblem, readExport, readImportReply } from '../domain/tally-reply';
import { changedSince, diffText, MasterCheck, readBackDiffs, sentValues } from '../domain/masters';
import type { MappingData, TallyErrorCode, TallyJobState } from '../domain/types';
import { importEnvelope, parseVoucher, ParsedVoucher, parseXml } from '../domain/xml';
import type { VoucherAgreed } from '../domain/types';
import { sameStatutory, sameVoucher, statutoryDiffs } from '../domain/reconcile';
import { MappingService } from '../mapping/mapping.service';
import { CountersService } from '../pull/counters.service';
import { markDirty } from '../pull/day-marks';
import { PullRequestsService } from '../pull/requests.service';
import { withCompanyLock } from '../queue/company-lock';
import { QueueService } from '../queue/queue.service';
import { WakeService } from '../queue/wake.service';
import { ReadsService } from '../reads/reads.service';
import { ReconcileService, sameThree } from '../reads/reconcile.service';
import { GroupWriteBackService } from '../writeback/group-write-back.service';
import { CountersDto, HelloDto, LeaseDto, ResultDto, UploadDto } from './dto/agent.dto';

type Db = Prisma.TransactionClient;

/** The agent's allow list, repeated for information: the agent's compiled list is what counts (agent protocol section 6). */
const ALLOW = [
  'IMPORT_VOUCHERS', 'IMPORT_MASTERS', 'EXPORT_VOUCHER_BY_REMOTEID', 'EXPORT_VOUCHER_BY_NUMBER', 'EXPORT_VOUCHER_BY_LEDGER', 'EXPORT_VOUCHER_BY_MASTERID', 'EXPORT_MASTER_BY_NAME', 'EXPORT_VOUCHERS_BY_MASTERIDS',
  'EXPORT_ALTERED_WINDOW', 'EXPORT_LIST_BY_TYPE', 'EXPORT_VOUCHER_TYPES', 'EXPORT_MASTERS', 'LIST_COMPANIES',
];
/** While a poll waits, it looks again by itself this often at the longest: a wake or the pod's look comes first (wake.service.ts). */
const POLL_AGAIN_MS = 25_000;
const MAX_TEXT = 500;
/** A step the agent's hellos keep naming goes on at most this long, then it is a lost reply like any other. */
const LONGEST_STEP_MS = 4 * 60 * 60 * 1000;
/** An upload's part is at most this many behind: the agent sends them in order. */
const MAX_PARTS = 10_000;
/** What a look-up or read-back asked for beside its voucher, kept with the attempt (rules.ts WITNESS). */
interface JobWitness { attemptId: string; date: string; ids: number[]; before: boolean; after: boolean }
/** An export's vouchers, the witnesses apart, and the dates of all it showed. */
type Answer = ReturnType<typeof readExport> & { shown: string[]; asked: JobWitness | null };

/** Waiting to go to Tally again, not with the agent and not done. */
const WAITING_STATES: TallyJobState[] = ['QUEUED', 'HELD', 'FAILED', 'DLQ'];

/** Tally matches master and voucher type names without regard to case: so does every comparison with what it exported. */
export const sameTallyName = (a: string | null | undefined, b: string | null | undefined) => a != null && b != null && a.toLowerCase() === b.toLowerCase();

const versionNumber = (v: string | undefined) => (v ?? '0.0.0').split('.').map((n) => Number(n) || 0).reduce((s, n) => s * 1000 + n, 0);

/** An instant the agent sent, or null when it is not one. */
const instantOf = (s: unknown): Date | null => {
  if (typeof s !== 'string' || s.length > 40) return null;
  try {
    return parseInstant(s);
  } catch {
    return null;
  }
};

/** What is kept of the agent's local watch: short plain values, never a line of Tally's log (it can hold a ledger's name). */
function watchOf(raw: Record<string, unknown> | null | undefined): Record<string, string | number | boolean | null> | null {
  if (!raw) return null;
  const out: Record<string, string | number | boolean | null> = {};
  for (const [k, v] of Object.entries(raw).slice(0, 20)) {
    if (!/^[A-Za-z0-9_]{1,40}$/.test(k)) continue;
    if (v === null || typeof v === 'number' || typeof v === 'boolean') out[k] = v;
    else if (typeof v === 'string' && v.length <= 40) out[k] = v;
  }
  return out;
}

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
  /** How a push is read back: by its master id (a filter, until E18), or by its party's ledger once E19 passes. */
  private readonly readBackBy: string;

  constructor(
    private readonly prisma: PrismaService,
    private readonly queue: QueueService,
    private readonly mapping: MappingService,
    config: ConfigService,
    private readonly reads: ReadsService,
    private readonly writeBack: GroupWriteBackService,
    private readonly reconcile: ReconcileService,
    private readonly counter: CountersService,
    private readonly pullRequests: PullRequestsService,
    private readonly alerts: AlertsService,
    private readonly wake: WakeService,
  ) {
    this.minAgentVersion = config.get<string>('MIN_AGENT_VERSION', '1.1.0');
    this.readBackBy = config.get<string>('TALLY_READ_BACK', 'MASTERID');
  }

  private async pairedConnections(agent: RequestAgent, companies?: string[]): Promise<TallyConnection[]> {
    const wanted = (companies ?? agent.companies).filter((c) => agent.companies.includes(c));
    if (!wanted.length) return [];
    return this.prisma.tallyConnection.findMany({ where: { companyId: { in: wanted }, clientId: agent.clientId, status: 'ACTIVE' }, orderBy: { companyId: 'asc' }, take: 10 });
  }

  /** An export waits for this agent: asked of the Tally each company is paired with now, not of an earlier one. */
  private async readsWaiting(conns: Pick<TallyConnection, 'companyId' | 'mode' | 'epoch' | 'breakerAt' | 'agentKinds'>[], now: Date, db: Db | PrismaService = this.prisma, priority?: 'LOOK_UP') {
    // Only what readRequests would hand out: a poll that ends for a read that cannot be made now would end again at once
    if (conns.some((c) => c.breakerAt)) return false;
    for (const c of conns) {
      const hit = await db.tallyReadRequest.findFirst({ where: { companyId: c.companyId, mode: c.mode, epoch: c.epoch, state: 'PENDING', ...this.pullRequests.mayBeMade(now, c.agentKinds), ...(priority ? { priority } : {}) }, select: { id: true } });
      if (hit) return true;
    }
    return false;
  }

  /** After a result: only what waits for this job, unless it moved something of the whole queue (`all`). The scan looks at everything. */
  private async refresh(db: Db, conn: TallyConnection, now: Date, after: TallyJob, all: boolean) {
    const fresh = (await db.tallyConnection.findUnique({ where: { id: conn.id } })) ?? conn;
    const mapping = this.mapping.toData(await this.mapping.ensure(db, conn.companyId));
    const moved = fresh.backup !== conn.backup || fresh.hiddenFrom?.getTime() !== conn.hiddenFrom?.getTime() || fresh.hiddenTo?.getTime() !== conn.hiddenTo?.getTime();
    if (all || moved) await this.queue.refreshHolds(db, fresh, mapping, now);
    else await this.queue.refreshAfter(db, fresh, mapping, after, now);
  }

  // ---------------------------------------------------------------------------
  // POST /tally-agent/hello
  // ---------------------------------------------------------------------------

  async hello(agent: RequestAgent, body: HelloDto, now = new Date()) {
    const conns = await this.pairedConnections(agent);
    // First: the lease of a step it names must not run out while the rest of the hello is worked
    const inFlight = await this.inFlight(agent, body.journal?.inFlight ?? null, now);
    for (const conn of conns) {
      const loaded = body.tally.companies.find((c) => c.name === conn.tallyCompanyName && (!conn.tallyCompanyGuid || !c.guid || c.guid === conn.tallyCompanyGuid));
      const reachable = body.tally.reachable;
      const open = reachable && !!loaded?.open;
      const watch = watchOf(body.tally.watch);
      const started = instantOf(watch?.processStartedAt);
      const restarted = !!started && !!conn.processStartedAt && started.getTime() > conn.processStartedAt.getTime();
      const silent = open ? this.counter.silentSince(conn, now) : null;
      // Not heard for long: a history answer it still holds, or that came meanwhile, may be older than a restore nobody saw
      if (conn.lastHelloAt && now.getTime() - conn.lastHelloAt.getTime() > SILENCE_MS) await this.counter.askAgain(this.prisma, conn);
      // The health fields are one row's update and need no lock: a sweep can hold the company's lock for minutes, far longer
      // than this call may wait. A new process of Tally's, or a silence, is kept in the same commit as the check it asks for: its
      // history is checked, and what it confirmed just before read back, before anything new is sent (P4 4.4). Left to the lock
      // below, one that did not get it would never be seen again
      await this.prisma.$transaction(async (db) => {
        if (restarted) await this.counter.mustCheck(db, conn, now);
        if (silent) await this.counter.mustCheck(db, conn, silent, false);
        await db.tallyConnection.update({
          where: { id: conn.id },
          data: {
            lastHelloAt: now, agentVersion: body.agentVersion, agentProduct: body.tally.product ?? null, tallyVersion: body.tally.version ?? null, agentKinds: body.tally.kinds ?? [], tallyReachable: reachable, companyOpen: open, backup: !!body.tally.backup,
            // The paired company found open again: a WRONG_COMPANY hold ends
            ...(open ? { wrongCompany: false, openAt: now } : {}),
            ...(watch ? { watch } : {}),
            ...(started ? { processStartedAt: started } : {}),
          },
        });
      });
      // The queue's part only when the lock is free now. Skipped, the next hello, result or scan round does it: the lease
      // reads the backup and wrong-company flags from the connection itself
      await withCompanyLock(this.prisma, conn.companyId, async (db) => {
        // Tally is back: what failed only because it was away goes back in line (business logic section 7), and so do its reads
        let requeued = 0;
        if (reachable && open) {
          requeued = await this.queue.requeueAfterOutage(db, conn.companyId, conn.mode, now);
          if (!conn.tallyReachable || !conn.companyOpen || (conn.backup && !body.tally.backup)) await this.pullRequests.tallyIsBack(db, conn);
        }
        if (open) await this.counter.checkDue(db, conn.id, now);
        // The whole queue only when this hello moved something of it: the scan looks at all of it every minute
        if (requeued || conn.backup !== !!body.tally.backup) {
          const fresh = (await db.tallyConnection.findUnique({ where: { id: conn.id } })) ?? conn;
          await this.queue.refreshHolds(db, fresh, this.mapping.toData(await this.mapping.ensure(db, conn.companyId)), now);
        }
      }, { wait: false });
      // Its counters are told only by POST /counters, with the time of the list they came from: a hello repeats an older list while
      // Tally works on a request, or does not answer
    }
    return {
      serverTime: now.toISOString(),
      minAgentVersion: this.minAgentVersion,
      pollSeconds: MAX_WAIT_SECONDS,
      counterSeconds: this.pullRequests.counterSeconds(now),
      connections: conns.map((c) => ({ companyId: c.companyId, tallyCompanyName: c.tallyCompanyName, tallyCompanyGuid: c.tallyCompanyGuid, mode: c.mode, paused: c.paused, status: c.status })),
      allow: ALLOW,
      inFlight,
      readsWaiting: await this.readsWaiting(conns, now),
    };
  }

  // ---------------------------------------------------------------------------
  // POST /tally-agent/counters
  // ---------------------------------------------------------------------------

  /** Tally's change counters (P4 3.1). Answer: whether an export waits to be made, and whether a job waits to be sent. */
  async counters(agent: RequestAgent, body: CountersDto, now = new Date()) {
    const conns = await this.pairedConnections(agent);
    const saidAt = instantOf(body.at);
    for (const c of body.companies) {
      const conn = conns.find((x) => x.companyId === c.companyId);
      if (conn) await this.counter.heard(conn, { altVchId: c.altVchId ?? null, altMstId: c.altMstId ?? null, open: c.open, saidAt }, now);
    }
    const companies = conns.map((c) => c.companyId);
    const wake = !!(await this.prisma.tallyJob.findFirst({ where: { companyId: { in: companies }, mode: { in: conns.map((c) => c.mode) }, state: 'QUEUED', OR: [{ nextAttemptAt: null }, { nextAttemptAt: { lte: now } }] }, select: { id: true } }));
    return { readsWaiting: await this.readsWaiting(conns, now), wake };
  }

  /**
   * What the agent does with its journal entry (agent protocol section 7). LOOKUP_THEN_REPORT: this service still has that
   * very attempt leased to it. CLEAR: it does not, and the job is held so that anything Tally may have of it is looked up
   * before any re-send; only then may the agent drop the entry.
   */
  private async inFlight(agent: RequestAgent, f: { jobId?: string; attemptId?: string; step?: string; state?: string } | null, now: Date) {
    if (!f?.jobId) return null;
    const job = await this.prisma.tallyJob.findFirst({ where: { id: f.jobId, companyId: { in: agent.companies } } });
    if (job && job.state === 'SENDING' && job.leasedBy === agent.clientId && !!job.attemptId && job.attemptId === f.attemptId) {
      // The agent still holds it, however slow Tally is: its lease goes on. Nothing else is sent for the company meanwhile, so this
      // is safe for as long as it lasts; only a step no hello names is lost. Not for ever: a journal that never clears is looked into
      if (job.leasedAt && now.getTime() - job.leasedAt.getTime() < LONGEST_STEP_MS) {
        await this.prisma.tallyJob.updateMany({ where: { id: job.id, state: 'SENDING', attemptId: job.attemptId }, data: { leaseExpiresAt: new Date(now.getTime() + LEASE_SECONDS * 1000) } });
      }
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
    let woken = false;
    for (;;) {
      const mark = this.wake.mark(companies);
      const job = await this.tryLease(agent, companies, new Date());
      if (job) return job;
      // A look-up read is waiting: the agent makes it first, so this poll ends at once (P4 3.6.4)
      const lookUp = await this.readsWaiting(await this.pairedConnections(agent, companies), new Date(), this.prisma, 'LOOK_UP');
      const left = deadline - Date.now();
      if (lookUp || left <= 0) return null;
      if (woken) this.wake.mute(companies);
      woken = await this.wake.wait(companies, Math.min(left, POLL_AGAIN_MS), mark);
    }
  }

  private async tryLease(agent: RequestAgent, companies: string[], now: Date) {
    // Lost replies first, this agent's own job included: a step not reported within its lease goes back in line to be looked
    // up (agent protocol section 7), never handed out again as it was
    await this.queue.expireLeases(this.prisma, now);
    const conns = await this.pairedConnections(agent, companies);
    // Two stops in half an hour on this agent's Tally: nothing for any of its companies, not even the step in hand, until a
    // person resumes (P4 4.3)
    if (conns.some((c) => c.breakerAt)) return null;
    // Never a second job: the one this agent holds comes back when it is for a company asked for. One held for another
    // company still counts, so nothing else is handed out
    const held = await this.prisma.tallyJob.findFirst({ where: { state: 'SENDING', leasedBy: agent.clientId, companyId: { in: companies } } });
    if (held) return this.handBack(held, conns.find((c) => c.companyId === held.companyId), now);
    if (await this.prisma.tallyJob.count({ where: { state: 'SENDING', leasedBy: agent.clientId } })) return null;
    const candidates: TallyJob[] = [];
    for (const conn of conns) {
      // Tally's data went back: nothing is sent until a person releases it (P4 5.5)
      if (conn.heldCode) continue;
      // Tally stopped, restarted or fell silent: its history is checked first
      if (conn.recheckSince) continue;
      const mapping = this.mapping.toData(await this.mapping.ensure(this.prisma, conn.companyId));
      // The hello said Tally does not answer: nothing is leased (its product is unknown), but the head job's attempts still
      // count, as the demo's do, until it is FAILED and the rest waits (queue.service.ts countDownAttempt)
      if (!conn.agentProduct && !conn.tallyReachable && conn.lastHelloAt) {
        await withCompanyLock(this.prisma, conn.companyId, (db) => this.queue.countDownAttempt(db, conn, mapping, now), { wait: false, quiet: true });
        continue;
      }
      if (!productFits(conn)) continue;
      // Tally's backup: nothing is sent and no retry is used. Another company loaded: nothing is sent until a hello finds ours
      if (conn.backup || conn.wrongCompany || inBackupWindow(mapping.backupWindows, now)) continue;
      // What was confirmed just before a restart is read back first
      if (await this.pullRequests.lookUpWaits(this.prisma, conn)) continue;
      // Tally stopped on it, and is back: looked up once, read only, before anything else goes (P4 4.2)
      if (conn.tallyReachable && conn.companyOpen) {
        const stopped = await this.prisma.tallyJob.findFirst({
          where: { companyId: conn.companyId, mode: conn.mode, state: 'HELD', errorCode: 'TALLY_STOPPED_ON_IT', OR: [{ nextAttemptAt: null }, { nextAttemptAt: { lte: now } }] },
          orderBy: { seq: 'asc' },
        });
        if (stopped) {
          candidates.push(stopped);
          continue;
        }
      }
      let downFailed = await this.queue.waitsForTally(this.prisma, conn.companyId, conn.mode);
      // The hello found Tally back but could not take the lock to requeue: done here, in the old place
      if (downFailed && conn.tallyReachable && conn.companyOpen) {
        const res = await withCompanyLock(this.prisma, conn.companyId, (db) => this.queue.requeueAfterOutage(db, conn.companyId, conn.mode, now), { wait: false, quiet: true });
        if (res.ran && res.value) downFailed = false;
      }
      const marked = await this.queue.markedNext(this.prisma, conn.companyId, conn.mode);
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
    const looked = (j: TallyJob) => j.state === 'HELD';
    candidates.sort((a, b) => Number(looked(b)) - Number(looked(a)) || Number(b.sendNow) - Number(a.sendNow) || (a.lane === b.lane ? Number(a.seq - b.seq) : a.lane === 'MASTER' ? -1 : 1));
    for (const c of candidates) {
      const attemptId = randomUUID();
      // A change or a cancellation is compared with what Tally holds before it is sent (P4 4.5); a job Tally stopped on is only
      // looked up, whatever else it is. A ledger or item always: a create over one Tally already holds would alter it
      const step = c.outcomeUnknown || looked(c) || c.stops > c.stopsSeen || c.lane === 'MASTER' || c.action !== 'CREATE' ? 'LOOKUP' : 'IMPORT';
      try {
        // Only as read: a job marked for a lookup meanwhile (a hello naming a journal entry) is taken on the next round. And only
        // while nothing stops its company: paused, held or to be checked since it was read, it stays in line
        const taken = await this.prisma.$executeRaw`/* lease */
          UPDATE tally_jobs j SET state = 'SENDING', step = ${step}::"TallyStep", "lookupBy" = NULL, "attemptId" = ${attemptId}, "leasedBy" = ${agent.clientId}, "leasedAt" = ${now}::timestamptz,
                 "leaseExpiresAt" = ${new Date(now.getTime() + LEASE_SECONDS * 1000)}::timestamptz, "sendNow" = false, "heldReason" = NULL
           WHERE j.id = ${c.id} AND j.state = ${c.state}::"TallyJobState" AND j."outcomeUnknown" = ${c.outcomeUnknown} AND j.stops = ${c.stops}::int AND (${!looked(c)} OR j."errorCode" = 'TALLY_STOPPED_ON_IT')
             AND EXISTS (SELECT 1 FROM tally_connections t WHERE t."companyId" = j."companyId" AND t.status = 'ACTIVE' AND t.mode = j.mode AND t."clientId" = ${agent.clientId}
                            AND t."heldCode" IS NULL AND t."breakerAt" IS NULL AND t."recheckSince" IS NULL AND (NOT t.paused OR j."sendNow" OR ${looked(c)}))`;
        if (!taken) continue;
      } catch (err) {
        // The partial unique index on leasedBy: this agent took a job at the same moment elsewhere
        if (err instanceof Prisma.PrismaClientKnownRequestError && (err.code === 'P2002' || (err.meta as { code?: string } | undefined)?.code === '23505')) return null;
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
   * expireLeases' to settle. An import is never handed out again: whoever asks holds nothing, so the first may have been sent
   * (a journal that was lost, two agents with one client id) and would be written over what was edited since. It is looked up.
   */
  private async handBack(job: TallyJob, conn: TallyConnection | undefined, now: Date) {
    if (job.nextAttemptAt && job.nextAttemptAt > now) return null;
    // It was about to be sent when Tally stopped, fell silent or went back: the agent that asks holds nothing, so it goes back in line,
    // looked up first. A step that only reads goes on
    if (job.step === 'IMPORT' && (conn?.recheckSince || conn?.heldCode)) {
      await this.prisma.tallyJob.updateMany({ where: { id: job.id, state: 'SENDING', attemptId: job.attemptId }, data: { state: 'QUEUED', outcomeUnknown: true, lookupBy: null, leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, nextAttemptAt: null, sendNow: false } });
      return null;
    }
    if (job.attemptId && job.step === 'IMPORT' && job.leaseExpiresAt && job.leaseExpiresAt > now) {
      const lost = job.lostReplies + 1;
      // Not once more by itself: when its lease runs out it is a person's
      if (lost > MAX_LOST_REPLIES) return null;
      const res = await this.prisma.tallyJob.updateMany({
        where: { id: job.id, state: 'SENDING', attemptId: job.attemptId },
        data: { step: 'LOOKUP', lookupBy: null, outcomeUnknown: true, lostReplies: lost, attemptId: randomUUID(), leasedAt: now, leaseExpiresAt: new Date(now.getTime() + LEASE_SECONDS * 1000) },
      });
      return res.count ? this.payload((await this.prisma.tallyJob.findUnique({ where: { id: job.id } }))!) : null;
    }
    if (job.attemptId) return job.leaseExpiresAt && job.leaseExpiresAt > now ? this.payload(job) : null;
    if (job.step !== 'READ_BACK') return null;
    const res = await this.prisma.tallyJob.updateMany({
      where: { id: job.id, state: 'SENDING', leasedBy: job.leasedBy, step: 'READ_BACK', attemptId: null },
      data: { attemptId: randomUUID(), leasedAt: now, leaseExpiresAt: new Date(now.getTime() + LEASE_SECONDS * 1000), nextAttemptAt: null },
    });
    if (!res.count) return null;
    return this.payload((await this.prisma.tallyJob.findUnique({ where: { id: job.id } }))!);
  }

  /**
   * The known vouchers a look-up or read-back of this attempt also asks for, one set an attempt: Tally lists only the period open on
   * its screen, so "not there" is said only of a date the answer shows to be inside it. Null: the agent cannot ask for them, or none
   * is known yet (a new company): an answer without the voucher then says it is not there.
   */
  private async witnessOf(db: Db | PrismaService, job: TallyJob, conn: TallyConnection | null): Promise<JobWitness | null> {
    const had = job.witness as unknown as JobWitness | null;
    if (had && had.attemptId === job.attemptId) return had;
    if (!conn || !job.attemptId || job.lane !== 'VOUCHER' || !conn.agentKinds.includes(WITNESS)) return null;
    // A voucher already read is looked for on the date it had in Tally; one never read on the date it was sent with
    const link = await db.tallyVoucherLink.findFirst({ where: { companyId: job.companyId, mode: job.mode, epoch: conn.epoch, ref: job.ref, deleted: false }, select: { date: true } });
    const date = link?.date ?? job.docDate;
    const w = await this.pullRequests.witnesses(db, conn, date, job.ref);
    if (!w.ids.length) return null;
    const witness: JobWitness = { attemptId: job.attemptId, date: fromDbDate(date), ...w };
    await db.tallyJob.updateMany({ where: { id: job.id, attemptId: job.attemptId }, data: { witness: witness as unknown as Prisma.InputJsonValue } });
    return witness;
  }

  /** What the agent receives for one step (agent protocol section 4). */
  async payload(job: TallyJob, db: Db | PrismaService = this.prisma) {
    const conn = await db.tallyConnection.findFirst({ where: { companyId: job.companyId, status: 'ACTIVE' } });
    const witness = await this.witnessOf(db, job, conn);
    const also = witness ? { witness: witness.ids } : {};
    const company = { name: conn?.tallyCompanyName ?? '', guid: conn?.tallyCompanyGuid ?? null };
    const isMaster = job.lane === 'MASTER';
    const parsed = !isMaster ? parsedOf({ compareTo: null, payloadXml: job.payloadXml }) : null;
    const masterType = job.payloadXml.startsWith('<STOCKITEM') ? 'STOCKITEM' : 'LEDGER';
    const masterName = isMaster ? safeAttr(job.payloadXml, 'NAME') ?? job.docNo : null;
    const docDate = fromDbDate(job.docDate);
    const lookup = isMaster
      ? { kind: 'EXPORT_MASTER_BY_NAME', params: { type: masterType, name: masterName } }
      : { kind: 'EXPORT_VOUCHER_BY_REMOTEID', params: { remoteId: job.remoteId, ...also } };
    // A master id of an older epoch is never used (P4 5.5): the reference is asked instead
    const masterId = job.tallyMasterId != null && job.tallyEpoch === (conn?.epoch ?? 0) ? Number(job.tallyMasterId) : null;
    const byLedger = this.readBackBy === 'LEDGER' && !!conn?.agentKinds.includes('EXPORT_VOUCHER_BY_LEDGER') && !isMaster && job.party ? { kind: 'EXPORT_VOUCHER_BY_LEDGER', params: { ledger: job.party, ...(masterId ? { masterId } : {}), remoteId: job.remoteId } } : null;
    const request =
      job.step === 'IMPORT'
        ? { kind: isMaster ? 'IMPORT_MASTERS' : 'IMPORT_VOUCHERS', xml: importEnvelope(company.name, isMaster ? 'All Masters' : 'Vouchers', job.payloadXml) }
        : job.step === 'READ_BACK' && !isMaster && masterId
          ? byLedger ?? { kind: 'EXPORT_VOUCHER_BY_MASTERID', params: { masterId, ...also } }
          : job.step === 'LOOKUP' && job.lookupBy === 'NUMBER' && !isMaster && job.voucherType && job.voucherNo
            ? { kind: 'EXPORT_VOUCHER_BY_NUMBER', params: { voucherType: job.voucherType, number: job.voucherNo } }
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
      // A change is sent only while Tally's change counter stands where it was just before our look-up (P4 4.5): an edit made
      // between the two would be written over without trace. An agent that does not know it sends all the same
      expectCounter: job.step === 'IMPORT' && job.counterSeen != null ? Number(job.counterSeen) : null,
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
        const seen = await db.tallyAttempt.findFirst({ where: { jobId: job.id, attemptId: body.attemptId }, select: { id: true } });
        if (body.outcome === 'TALLY_STOPPED') {
          const counted = await db.tallyAttempt.findFirst({ where: { jobId: job.id, attemptId: body.attemptId, code: 'TALLY_STOPPED_ON_IT' }, select: { id: true } });
          const conn = counted ? null : await db.tallyConnection.findFirst({ where: { companyId: job.companyId, status: 'ACTIVE', clientId: agent.clientId } });
          if (conn) {
            await this.lateStop(db, job, conn, agent, body, now);
            return this.answer(db, (await db.tallyJob.findUnique({ where: { id: job.id } }))!);
          }
        }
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
      const all = (await this.apply(db, job, conn, mapping, agent, step as 'LOOKUP' | 'IMPORT' | 'READ_BACK', body, now)) === 'ALL';
      await this.refresh(db, conn, now, (await db.tallyJob.findUnique({ where: { id: job.id } }))!, all);
      return this.answer(db, (await db.tallyJob.findUnique({ where: { id: job.id } }))!);
    }, { wait: true, timeoutMs: 60_000 });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.LEASE_LOST, message: 'The queue is busy: report again.' });
    // A customer's group move that just reached Tally is reported to its owner after the commit, never inside it
    if (res.value.jobState === 'SYNCED') void this.writeBack.flush().catch((err) => this.logger.warn(`Group write-back: ${(err as Error).message}`));
    return res.value;
  }

  private async answer(db: Db, job: TallyJob) {
    const next = job.state === 'SENDING' && job.attemptId && (!job.nextAttemptAt || job.nextAttemptAt <= new Date()) ? await this.payload(job, db) : null;
    return {
      jobState: job.state,
      next: next ? { attemptId: next.attemptId, step: next.step, request: next.request, lookup: next.lookup, expect: next.expect, expectCounter: next.expectCounter, leaseExpiresAt: next.leaseExpiresAt } : null,
      readsWaiting: await this.readsWaiting(await db.tallyConnection.findMany({ where: { companyId: job.companyId, status: 'ACTIVE' }, take: 1 }), new Date(), db),
    };
  }

  private attempt(db: Db, job: TallyJob, agent: RequestAgent, step: string, body: ResultDto, outcome: string, text: string, code: string | null = null) {
    return db.tallyAttempt.create({ data: { jobId: job.id, outcome, code, text: text.slice(0, MAX_TEXT), attemptId: body.attemptId, clientId: agent.clientId, step: step as any, ms: body.ms ?? null } });
  }

  /** The next step on the same lease: a new attempt id and a fresh lease. A read-back starts with its full number of tries. */
  private async nextStep(db: Db, job: TallyJob, step: 'LOOKUP' | 'IMPORT' | 'READ_BACK', now: Date, extra: Prisma.TallyJobUpdateInput = {}) {
    await db.tallyJob.update({
      where: { id: job.id },
      data: { lookupBy: null, ...extra, step, attemptId: randomUUID(), leasedAt: now, leaseExpiresAt: new Date(now.getTime() + LEASE_SECONDS * 1000), nextAttemptAt: null, ...(step === 'READ_BACK' ? { readBackTries: 0 } : {}) },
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
        state: 'DLQ', errorCode: code, errorText: text.slice(0, MAX_TEXT), problem, attempts: job.attempts + 1, outcomeUnknown: mayHold, lookupBy: null,
        leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, nextAttemptAt: null,
      },
    });
  }

  /** What a report does. 'ALL': it moved something of the whole queue, not only what waits for this job. */
  private async apply(db: Db, job: TallyJob, conn: TallyConnection, mapping: MappingData, agent: RequestAgent, step: 'LOOKUP' | 'IMPORT' | 'READ_BACK', body: ResultDto, now: Date): Promise<'ALL' | void> {
    const outcome = body.outcome;
    // Tally itself stopped while it worked on this (P4 4.2): never sent again by itself
    if (outcome === 'TALLY_STOPPED') return this.onStopped(db, job, conn, agent, step, body, now);
    // The agent, or its PC, was gone while this was being sent, and looked the document up when it was back: a lost reply like a
    // lease that ran out, whatever it found, or a document that takes the PC down each time would be sent again for ever (P4 4.2)
    const afterCrash = step === 'LOOKUP' && job.step === 'IMPORT';
    if (afterCrash) {
      job = { ...job, lostReplies: job.lostReplies + 1 };
      await db.tallyJob.update({ where: { id: job.id }, data: { lostReplies: job.lostReplies } });
    }
    // Something changed in Tally since our look-up: nothing was sent, and it is looked up again (P4 4.5)
    if (outcome === 'MOVED') {
      if (step !== 'IMPORT') throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'MOVED answers an import.' });
      await this.attempt(db, job, agent, step, body, 'NOT_SENT', 'Something was changed in Tally since it was looked up: nothing was sent, it is looked up again.', 'MOVED');
      await this.nextStep(db, job, 'LOOKUP', now, { movedTries: job.movedTries + 1, counterSeen: null });
      return;
    }
    // Tally's backup is running (demo backup hold): back in line in its old place, no attempt counted, no backoff. A read-back
    // already imported, so the next send looks it up first and never posts twice
    if (outcome === 'BACKUP_WINDOW') {
      await db.tallyConnection.update({ where: { id: conn.id }, data: { backup: true } });
      await db.tallyJob.update({
        where: { id: job.id },
        data: {
          ...(job.stops > job.stopsSeen ? { state: 'HELD' as const, errorCode: 'TALLY_STOPPED_ON_IT' } : { state: 'QUEUED' as const }),
          outcomeUnknown: job.outcomeUnknown || step === 'READ_BACK', lookupBy: null, leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, nextAttemptAt: null, sendNow: false,
        },
      });
      await this.attempt(db, job, agent, step, body, 'NOT_SENT', 'Tally’s backup is running: back in line, no retry used.', 'BACKUP_WINDOW');
      return 'ALL';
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
      const text = `Tally’s answer held one object over 5 MB, or could not be cut into parts, so the ${step === 'READ_BACK' ? 'read-back' : 'lookup'} could not be made.`;
      await this.toPerson(db, job, step, 'EXPORT_TOO_LARGE', text);
      await this.attempt(db, job, agent, step, body, 'REJECTED', text, 'EXPORT_TOO_LARGE');
      return;
    }
    // Tally away: the head job retries with backoff (2, 4, 8, 16 s, up to 5, then FAILED); the rest of the queue waits
    if (isDownCode(outcome)) {
      const code = outcome as TallyErrorCode;
      const text = (body.agentError?.trim() || (code === 'TALLY_DOWN' ? 'Tally does not answer on the server PC.' : code === 'COMPANY_NOT_OPEN' ? `${conn.tallyCompanyName} is not open in Tally.` : 'Tally did not answer in time. Whether it saved the voucher is unknown.')).slice(0, MAX_TEXT);
      if (code === 'TALLY_DOWN') await db.tallyConnection.update({ where: { id: conn.id }, data: { tallyReachable: false, companyOpen: false } });
      if (code === 'COMPANY_NOT_OPEN') await db.tallyConnection.update({ where: { id: conn.id }, data: { companyOpen: false } });
      // No answer from a Tally that is there: counted, then a person. It is never put back in line as an outage is
      if (code === 'NO_REPLY') {
        if (step === 'READ_BACK') return this.readBackMissing(db, job, agent, body, now, text, 'NO_REPLY');
        const lost = afterCrash ? job.lostReplies : job.lostReplies + 1;
        if (lost > MAX_LOST_REPLIES) return this.lostTooOften(db, { ...job, lostReplies: lost }, agent, step, body);
        await this.queue.retryLater(db, job, code, text, now, { outcomeUnknown: true, attemptId: body.attemptId, clientId: agent.clientId, step, ms: body.ms ?? null, lostReplies: lost });
        return;
      }
      // The company was closed before the read-back: back in line, to be looked up, so the agent's one slot is free for the other company
      if (step === 'READ_BACK' && code === 'COMPANY_NOT_OPEN') {
        await this.queue.retryLater(db, job, code, text, now, { outcomeUnknown: true, attemptId: body.attemptId, clientId: agent.clientId, step, ms: body.ms ?? null });
        return;
      }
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
        outcomeUnknown: step === 'LOOKUP' || job.outcomeUnknown, attemptId: body.attemptId, clientId: agent.clientId, step, ms: body.ms ?? null,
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
    const requeued = (await this.queue.requeueAfterOutage(db, job.companyId, job.mode, now)) > 0;
    await this.answered(db, job, conn, mapping, agent, step, body, now);
    return requeued ? 'ALL' : undefined;
  }

  /** Tally answered: an import's reply, or an export. */
  private async answered(db: Db, job: TallyJob, conn: TallyConnection, mapping: MappingData, agent: RequestAgent, step: 'LOOKUP' | 'IMPORT' | 'READ_BACK', body: ResultDto, now: Date): Promise<void> {
    if (body.outcome === 'REPLIED') {
      if (step !== 'IMPORT') throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'REPLIED answers an import; a lookup or read-back is EXPORTED.' });
      return this.onImportReply(db, job, conn, agent, body, now);
    }
    // EXPORTED
    if (step === 'IMPORT') throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'An import is answered with REPLIED.' });
    let exp: Answer | null = null;
    let problem = exportProblem(body.exportXml);
    try {
      if (!problem) exp = this.withoutWitnesses(job, readExport(body.exportXml!));
    } catch {
      problem = 'The export from Tally could not be read.';
    }
    if (!exp) {
      // An error, or an answer cut off, is no answer: neither "found" nor "not there", so nothing is sent on it. A read-back is
      // tried again like one that found nothing yet; a look-up is a person's, and any Retry looks it up first
      if (step === 'READ_BACK') return this.readBackMissing(db, job, agent, body, now, problem ?? undefined);
      const text = `It could not be looked up in Tally, so it was not sent. ${problem}`;
      await this.toPerson(db, job, step, 'TALLY_ERROR', text);
      await this.attempt(db, job, agent, step, body, 'REJECTED', text.slice(0, MAX_TEXT), 'TALLY_ERROR');
      return;
    }
    if (exp.company && exp.company !== conn.tallyCompanyName) {
      const text = `The export came from ${exp.company}, not ${conn.tallyCompanyName}.`;
      await this.toPerson(db, job, step, 'TALLY_ERROR', text);
      await this.attempt(db, job, agent, step, body, 'REJECTED', text, 'TALLY_ERROR');
      return;
    }
    // A lookup by our reference that answers a voucher without it has the wrong shape: not "found", and not "not there" (fault F19)
    const byReference = job.lane === 'VOUCHER' && (step === 'LOOKUP' ? job.lookupBy !== 'NUMBER' : true);
    const bare = byReference && exp.vouchers.some((v) => !v.remoteId && (step === 'LOOKUP' || (v.masterId != null && BigInt(v.masterId) === job.tallyMasterId)));
    if (bare) {
      const text = 'Tally’s answer held a voucher of the app without its reference, so it was not used.';
      await this.toPerson(db, job, step, 'EXPORT_SHAPE', text);
      await this.attempt(db, job, agent, step, body, 'REJECTED', text, 'EXPORT_SHAPE');
      return;
    }
    if (job.lane === 'VOUCHER') await this.pullRequests.shown(db, conn, exp.shown);
    return step === 'LOOKUP' ? this.onLookup(db, job, conn, agent, body, exp, now) : this.onReadBack(db, job, conn, mapping, agent, body, exp, now);
  }

  /** The vouchers of an answer less the witnesses its attempt asked for, and the dates of all it showed. */
  private withoutWitnesses(job: TallyJob, exp: ReturnType<typeof readExport>): Answer {
    const w = job.witness as unknown as JobWitness | null;
    const asked = w && w.attemptId === job.attemptId ? w : null;
    const witnesses = new Set(asked?.ids ?? []);
    return { ...exp, asked, shown: exp.vouchers.map((v) => v.parsed.date), vouchers: exp.vouchers.filter((v) => v.masterId == null || !witnesses.has(v.masterId) || (!!job.remoteId && v.remoteId === job.remoteId)) };
  }

  /** Nothing was found, and the answer does not show that the open period holds its date: it says nothing. */
  private unproven(exp: Answer): boolean {
    return !!exp.asked && !this.pullRequests.covers(exp.shown, exp.asked.date, exp.asked);
  }

  /** Back in line, looked up again when the period may be another one. Nothing is sent, nothing is called missing. */
  private async notShown(db: Db, job: TallyJob, conn: TallyConnection, agent: RequestAgent, step: 'LOOKUP' | 'READ_BACK', body: ResultDto, exp: Answer, now: Date): Promise<void> {
    const until = await this.pullRequests.hidden(db, conn, exp.asked!.date, exp.asked!, exp.shown, now);
    const text = `The period open in Tally does not show ${formatBusinessDate(exp.asked!.date)}, so whether Tally holds it cannot be seen: nothing was sent, and it is looked up again.`;
    const poison = job.stops > job.stopsSeen;
    await db.tallyJob.update({
      where: { id: job.id },
      data: {
        ...(poison ? { state: 'HELD' as const, errorCode: 'TALLY_STOPPED_ON_IT' } : { state: 'QUEUED' as const, errorCode: 'PERIOD_NOT_SHOWN', errorText: text }),
        outcomeUnknown: job.outcomeUnknown || step === 'READ_BACK' || job.step === 'IMPORT', lookupBy: null, leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, nextAttemptAt: until, sendNow: false,
      },
    });
    await this.attempt(db, job, agent, step, body, 'RETRY', text, 'PERIOD_NOT_SHOWN');
  }

  /** No reply, or a crash, for the third time: a document that takes Tally's PC down each time is never sent again by itself. */
  private async lostTooOften(db: Db, job: TallyJob, agent: RequestAgent, step: 'LOOKUP' | 'IMPORT', body: ResultDto): Promise<void> {
    const text = 'No answer came for this for the third time. Whether Tally holds it is unknown: look in Tally first. A Retry looks it up before anything is sent.';
    await this.toPerson(db, { ...job, outcomeUnknown: true }, step, 'NO_REPLY', text);
    await db.tallyJob.update({ where: { id: job.id }, data: { lostReplies: job.lostReplies } });
    await this.attempt(db, job, agent, step, body, 'REJECTED', text, 'NO_REPLY');
  }

  /**
   * A stop reported after the step was taken back (the server could not be reached while Tally worked): it counts all the same. A
   * job waiting in line is held and looked up once, as onStopped; one in hand again is only looked up from now on; one that is
   * done stays as it is.
   */
  private async lateStop(db: Db, job: TallyJob, conn: TallyConnection, agent: RequestAgent, body: ResultDto, now: Date): Promise<void> {
    if (WAITING_STATES.includes(job.state as TallyJobState)) return this.onStopped(db, job, conn, agent, body.step, body, now);
    if (job.state === 'SENDING') await db.tallyJob.update({ where: { id: job.id }, data: { stops: job.stops + 1, outcomeUnknown: true } });
    await this.attempt(db, job, agent, body.step, body, 'RETRY', 'Tally stopped while this was with it, and this was reported late.', 'TALLY_STOPPED_ON_IT');
    await db.tallyConnection.update({ where: { id: conn.id }, data: { tallyReachable: false, companyOpen: false } });
    await this.stopped(db, conn, now);
  }

  /**
   * Tally stopped (a crash, or a window that froze it) while it worked on this step (fault F13). The first time, the job is held
   * and looked up once when Tally is back, read only; not found, or a second stop, is a person's. The rest of the queue goes on,
   * and its series waits at it. Two stops in half an hour on one agent trip the breaker for all its companies.
   */
  private async onStopped(db: Db, job: TallyJob, conn: TallyConnection, agent: RequestAgent, step: 'LOOKUP' | 'IMPORT' | 'READ_BACK', body: ResultDto, now: Date) {
    const stops = job.stops + 1;
    const unanswered = stops - job.stopsSeen;
    const what = body.evidence?.errorLine?.trim() ? ` (${body.evidence.errorLine.trim()})` : '';
    const verb = step === 'IMPORT' ? 'sent' : step === 'READ_BACK' ? 'read back' : 'looked up';
    const text = `Tally stopped while this was being ${verb}${what}.`;
    const clear = { leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, nextAttemptAt: null, sendNow: false, lookupBy: null };
    await db.tallyJob.update({
      where: { id: job.id },
      data: {
        ...clear, stops, outcomeUnknown: true, errorCode: 'TALLY_STOPPED_ON_IT', errorText: text.slice(0, MAX_TEXT), attempts: job.attempts + 1,
        ...(unanswered === 1 && job.state !== 'DLQ'
          ? { state: 'HELD' as const, heldReason: 'Tally stopped while it worked on this document. It is looked up when Tally is back, and never sent again by itself.' }
          : { state: 'DLQ' as const, heldReason: null }),
      },
    });
    await this.attempt(db, job, agent, step, body, unanswered === 1 ? 'RETRY' : 'REJECTED', unanswered === 1 ? `${text} Held: it is looked up when Tally is back.` : `${text} It stopped Tally before: it waits for a person.`, 'TALLY_STOPPED_ON_IT');
    await db.tallyConnection.update({ where: { id: conn.id }, data: { tallyReachable: false, companyOpen: false } });
    await this.stopped(db, conn, now);
  }

  /** One stop of this agent's Tally, and the breaker when it is the second in half an hour across its companies. */
  private async stopped(db: Db, conn: TallyConnection, now: Date) {
    await db.tallyConnection.update({ where: { id: conn.id }, data: { stopTimes: [...(conn.stopTimes ?? []), now].slice(-KEEP_STOPS) } });
    if (!conn.clientId) return this.counter.mustCheck(db, conn, now);
    const all = await db.tallyConnection.findMany({ where: { clientId: conn.clientId, status: 'ACTIVE' }, orderBy: { companyId: 'asc' }, take: 10 });
    // One Tally holds every company of this agent: whatever it confirmed just before, for any of them, may be lost
    for (const c of all) await this.counter.mustCheck(db, c, now);
    const since = now.getTime() - STOP_WINDOW_MS;
    // A resume starts the count again: the stops a person has looked at are not counted twice
    const recent = all.flatMap((c) => c.stopTimes ?? []).filter((t) => t.getTime() > since).sort((a, b) => a.getTime() - b.getTime());
    if (recent.length < STOPS_TO_BREAK) return;
    const reason = `Tally stopped ${recent.length} times in 30 minutes with a request of this agent in hand. Nothing is sent or read until someone has looked at Tally and resumed it.`;
    for (const c of all) {
      const res = await db.tallyConnection.updateMany({ where: { id: c.id, breakerAt: null }, data: { breakerAt: now, breakerReason: reason } });
      if (res.count) await this.alerts.paused(db, c, 'TALLY_STOPPED_TWICE', now, recent);
    }
  }

  private async onImportReply(db: Db, job: TallyJob, conn: TallyConnection, agent: RequestAgent, body: ResultDto, now: Date) {
    const r = readImportReply(body.tallyReply);
    await db.tallyConnection.update({ where: { id: conn.id }, data: { lastSendAt: now } });
    if (!r.ok && r.noReason && job.lane === 'VOUCHER') {
      // A refused duplicate number says nothing more (fault F3): who holds the number is asked, then told. With no number of
      // ours, our reference is asked
      await this.attempt(db, job, agent, 'IMPORT', body, 'RETRY', 'Tally refused it without a reason: looking up who holds its number.', 'TALLY_ERROR');
      await this.nextStep(db, job, 'LOOKUP', now, { outcomeUnknown: true, lookupBy: job.voucherNo ? 'NUMBER' : 'REFUSED', errorCode: null, errorText: null });
      return;
    }
    if (!r.ok) {
      let code = r.code;
      let text = r.text;
      if (code === 'DUPLICATE_NUMBER') {
        // Already settled as a difference with a note: say what can actually be done (demo simReceive)
        const left = await this.leftOut(db, job);
        if (left) {
          code = 'DUPLICATE_LEFT_OUT';
          text = left;
        }
      }
      const problem = (code === 'UNKNOWN_LEDGER' || code === 'UNKNOWN_ITEM') && r.name ? { kind: 'RENAMED', id: r.name, name: r.name } : null;
      await this.toPerson(db, job, 'IMPORT', code, text, problem ?? Prisma.DbNull);
      await this.attempt(db, job, agent, 'IMPORT', body, 'REJECTED', text, code);
      return;
    }
    const verb = r.outcome === 'CREATED' ? 'created' : r.outcome === 'ALTERED' ? 'altered' : 'cancelled';
    const did = `Tally ${verb} it${r.ids.masterId ? ` (id ${r.ids.masterId})` : ''}.`;
    // Not what was asked: a voucher it already held was written over, or a second one was made. Never plain success: a person
    // looks, and Retry looks it up first, so nothing is sent again when it is there
    const wrong = (job.action === 'CREATE' && r.outcome !== 'CREATED') || (job.action !== 'CREATE' && r.outcome === 'CREATED');
    if (wrong) {
      const text = job.action === 'CREATE' ? `${did} It was to make a new one: one that was there already was written over.` : `${did} It was to change the one it holds: there may be two now.`;
      await this.toPerson(db, { ...job, outcomeUnknown: true }, 'IMPORT', 'WRONG_ACTION', text);
      await db.tallyJob.update({ where: { id: job.id }, data: { ...(r.ids.masterId && job.action === 'CREATE' ? { tallyMasterId: BigInt(r.ids.masterId), tallyEpoch: conn.epoch } : {}) } });
      await this.attempt(db, job, agent, 'IMPORT', body, r.outcome, text, 'WRONG_ACTION');
      return;
    }
    await this.attempt(db, job, agent, 'IMPORT', body, r.outcome, did);
    await this.nextStep(db, job, 'READ_BACK', now, {
      attempts: job.attempts + 1, outcomeUnknown: false, errorCode: null, errorText: null, movedTries: 0, counterSeen: null,
      ...(r.ids.masterId ? { tallyMasterId: BigInt(r.ids.masterId), tallyEpoch: conn.epoch } : {}),
      ...(r.ids.alterId ? { tallyAlterId: BigInt(r.ids.alterId) } : {}),
      ...(r.ids.guid ? { tallyGuid: r.ids.guid } : {}),
    });
    // A master's change number is of Tally's other counter
    if (job.lane === 'VOUCHER') await this.reconcile.ownChanges(db, conn, [r.ids.alterId]);
  }

  /** The number was entered in Tally directly and left out of the app with a note: what can actually be done (demo simReceive). */
  private async leftOut(db: Db, job: TallyJob): Promise<string | null> {
    if (!job.voucherType || !job.voucherNo) return null;
    const settled = await db.tallyDifference.findFirst({ where: { companyId: job.companyId, mode: job.mode, kind: 'DIRECT', state: 'RESOLVED', voucherType: job.voucherType, number: job.voucherNo }, select: { id: true } });
    return settled ? `Tally already has ${job.voucherType} number ${job.voucherNo}, entered there directly and left out of the app with a note.` : null;
  }

  /**
   * Our voucher in an export (P4 5.6): by our reference. By Tally's id only in this epoch, and only when its reference, or its
   * type, number and date, agree: 'OTHER' when another voucher holds the id. Type, number and date alone never make it ours.
   */
  private findOurs(job: TallyJob, conn: TallyConnection, exp: Answer): ExportedVoucher | 'OTHER' | null {
    const byReference = job.remoteId ? exp.vouchers.find((v) => v.remoteId === job.remoteId) : undefined;
    if (byReference) return byReference;
    const masterId = job.tallyMasterId != null && job.tallyEpoch === conn.epoch ? Number(job.tallyMasterId) : null;
    const byId = masterId ? exp.vouchers.find((v) => v.masterId === masterId) : undefined;
    if (!byId) return null;
    const expected = parsedOf({ compareTo: null, payloadXml: job.payloadXml });
    const agrees = !byId.remoteId && !job.remoteId && !!expected && sameTallyName(expected.voucherType, byId.parsed.voucherType) && (expected.number == null || expected.number === byId.parsed.number) && expected.date === byId.parsed.date;
    return agrees ? byId : 'OTHER';
  }

  /** A voucher under the id Tally gave for ours is not ours: a person is told, and nothing is sent. */
  private async notOurs(db: Db, job: TallyJob, agent: RequestAgent, step: 'LOOKUP' | 'READ_BACK', body: ResultDto) {
    const text = 'Tally holds another voucher under the id it gave for this one. It may have been restored from a backup.';
    await this.toPerson(db, job, step, 'IDENTITY_MISMATCH', text);
    await this.attempt(db, job, agent, step, body, 'REJECTED', text, 'IDENTITY_MISMATCH');
  }

  /**
   * What the app and Tally last agreed on for this document: the version of the last confirmed job by our sequence, which is
   * Tally's own once a person accepted one after it. Not the link's: that is what was last read, and an edit made in Tally and
   * read since would pass as agreed. A change that was waiting when a person decided carries the version it was made on
   * (overTally). With no confirmed job, the link's when nothing about it is open.
   */
  private async lastAgreed(db: Db, job: TallyJob, conn: TallyConnection): Promise<VoucherAgreed> {
    if (job.overTally) return { parsed: job.overTally as unknown as ParsedVoucher, cancelled: false, sent: null, whole: false };
    const done = await this.reconcile.lastConfirmed(db, conn, job.ref, job.id);
    if (done) return { parsed: parsedOf(done), cancelled: done.action === 'CANCEL' && !done.compareTo, ...statutoryOfJob(done) };
    const link = await db.tallyVoucherLink.findFirst({ where: { companyId: job.companyId, mode: job.mode, epoch: conn.epoch, ref: job.ref, deleted: false } });
    const open = link ? await db.tallyDifference.findFirst({ where: { voucherLinkId: link.id, kind: 'EDITED', state: 'OPEN' }, select: { id: true } }) : null;
    return { parsed: link && !open ? (link.parsed as unknown as ParsedVoucher) : null, cancelled: !!link?.cancelled, sent: null, whole: false };
  }

  /** Nothing new goes now: Tally went back, or the breaker tripped, since this step began. It waits in line, to be looked up. */
  private async stopsHere(db: Db, job: TallyJob, conn: TallyConnection, agent: RequestAgent, body: ResultDto): Promise<boolean> {
    const fresh = await db.tallyConnection.findUnique({ where: { id: conn.id } });
    if (!fresh?.heldCode && !fresh?.breakerAt && !fresh?.recheckSince) return false;
    await db.tallyJob.update({ where: { id: job.id }, data: { state: 'QUEUED', outcomeUnknown: true, lookupBy: null, leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, nextAttemptAt: null, sendNow: false } });
    await this.attempt(db, job, agent, 'LOOKUP', body, 'NOT_SENT', 'Sending stopped for this company: back in line, not sent.');
    return true;
  }

  /**
   * Never twice (business logic section 8): a lost reply is looked up by the ERP reference before anything is sent again, and a
   * change or a cancellation is compared with what was last agreed before it is sent at all (P4 4.5).
   */
  private async onLookup(db: Db, job: TallyJob, conn: TallyConnection, agent: RequestAgent, body: ResultDto, exp: Answer, now: Date) {
    const poison = job.stops > job.stopsSeen;
    if (job.lane === 'MASTER') return this.onMasterLookup(db, job, conn, agent, body, exp, poison, now);
    if (job.lookupBy === 'NUMBER' || job.lookupBy === 'REFUSED') return this.onRefused(db, job, conn, agent, body, exp, now);
    const found = this.findOurs(job, conn, exp);
    if (found === 'OTHER') return this.notOurs(db, job, agent, 'LOOKUP', body);
    if (!found) {
      if (this.unproven(exp)) return this.notShown(db, job, conn, agent, 'LOOKUP', body, exp, now);
      if (job.action !== 'CREATE') {
        const text = `Tally no longer has this voucher, so it cannot be ${job.action === 'CANCEL' ? 'cancelled' : 'altered'}. It may have been deleted there.`;
        await this.toPerson(db, job, 'LOOKUP', 'VOUCHER_MISSING', text);
        await this.attempt(db, job, agent, 'LOOKUP', body, 'REJECTED', text, 'VOUCHER_MISSING');
        return;
      }
      // Cancelled in the app while its reply was lost, and Tally does not hold it: withdrawn with its cancel, nothing sent (D-N10)
      if (await this.withdrawUnsent(db, job, agent, body, now)) return;
      if (poison) return this.poisoned(db, job, agent, body);
      if (job.lostReplies > MAX_LOST_REPLIES) return this.lostTooOften(db, job, agent, 'LOOKUP', body);
      if (await this.stopsHere(db, job, conn, agent, body)) return;
      await this.attempt(db, job, agent, 'LOOKUP', body, 'NOT_SENT', 'Not in Tally (looked up by ERP reference): it is sent now.');
      await this.nextStep(db, job, 'IMPORT', now, { outcomeUnknown: false });
      return;
    }
    const ids = { ...(found.masterId ? { tallyMasterId: BigInt(found.masterId), tallyEpoch: conn.epoch } : {}), ...(found.alterId ? { tallyAlterId: BigInt(found.alterId) } : {}), ...(found.guid ? { tallyGuid: found.guid } : {}) };
    const target = parsedOf({ compareTo: null, payloadXml: job.payloadXml });
    const mine = statutoryOfJob({ compareTo: null, payloadXml: job.payloadXml, broughtIn: job.broughtIn });
    const isTarget = job.action !== 'CANCEL' && !found.cancelled && !!target && sameVoucher(target, found.parsed) && !statutoryDiffs(mine.sent, found.parsed.statutory, mine).length;
    // An alteration landed when it was sent before, its reply lost, and Tally has changed the voucher since. Equal content alone
    // says nothing: what is compared leaves out what an alteration often only adds (the IRN, the e-way bill)
    const moved = job.outcomeUnknown && job.tallyEpoch === conn.epoch && job.alterIdBefore != null && found.alterId != null && BigInt(found.alterId) > job.alterIdBefore;
    const landed = job.action === 'CANCEL' ? found.cancelled : isTarget && moved;
    if (job.action === 'CREATE' || landed) {
      await this.attempt(db, job, agent, 'LOOKUP', body, 'FOUND_ALREADY', 'Already in Tally (found by ERP reference): not posted again.');
      await this.nextStep(db, job, 'READ_BACK', now, { outcomeUnknown: false, errorCode: null, errorText: null, ...ids });
      return;
    }
    if (poison) return this.poisoned(db, job, agent, body);
    // Compared with what was last agreed: an edit made in Tally is never overwritten by a change that did not know of it. One that
    // made it what is about to be sent loses nothing
    const agreed = await this.lastAgreed(db, job, conn);
    // Compared where the answer carries it: a limited fetch never reads as "changed"
    const lawSame = agreed.sent ? !statutoryDiffs(agreed.sent, found.parsed.statutory, agreed).length : sameStatutory(agreed.parsed?.statutory, found.parsed.statutory);
    const same = isTarget || (!!agreed.parsed && agreed.cancelled === found.cancelled && (found.cancelled || (sameVoucher(agreed.parsed, found.parsed) && lawSame)));
    if (!same) return this.changedInTally(db, job, conn, agent, body, found, agreed.parsed, now);
    if (job.lostReplies > MAX_LOST_REPLIES) return this.lostTooOften(db, job, agent, 'LOOKUP', body);
    if (await this.stopsHere(db, job, conn, agent, body)) return;
    await this.attempt(db, job, agent, 'LOOKUP', body, 'NOT_SENT', 'In Tally as last agreed: the change is sent now.');
    // Its change number now: the alteration is confirmed only when Tally's is higher afterwards
    await this.nextStep(db, job, 'IMPORT', now, { outcomeUnknown: false, ...ids, alterIdBefore: found.alterId != null ? BigInt(found.alterId) : null, counterSeen: this.counterToSendBy(job, body) });
  }

  /**
   * A CREATE looked up after a lost reply, not in Tally (proved: the answer shows its date), whose document was cancelled meanwhile:
   * its CANCEL waits behind it. Both are withdrawn (D-N10), so nothing is sent and then cancelled; the number is never used.
   */
  private async withdrawUnsent(db: Db, job: TallyJob, agent: RequestAgent, body: ResultDto, now: Date): Promise<boolean> {
    if (job.action !== 'CREATE') return false;
    const cancel = await db.tallyJob.findFirst({ where: { companyId: job.companyId, mode: job.mode, ref: job.ref, action: 'CANCEL', state: { in: ['QUEUED', 'HELD'] } }, orderBy: { seq: 'desc' }, select: { id: true, docDate: true } });
    if (!cancel) return false;
    const text = 'Not in Tally (looked up by ERP reference), and cancelled in the app meanwhile: withdrawn, nothing goes to Tally.';
    await db.tallyJob.update({
      where: { id: job.id },
      data: { state: 'WITHDRAWN', outcomeUnknown: false, lookupBy: null, leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, nextAttemptAt: null, sendNow: false, heldReason: null, errorCode: null, errorText: null },
    });
    await this.attempt(db, job, agent, 'LOOKUP', body, 'WITHDRAWN', text);
    const res = await db.tallyJob.updateMany({ where: { id: cancel.id, state: { in: ['QUEUED', 'HELD'] } }, data: { state: 'WITHDRAWN', heldReason: null, nextAttemptAt: null, sendNow: false } });
    if (res.count) await db.tallyAttempt.create({ data: { jobId: cancel.id, outcome: 'WITHDRAWN', text: 'Its voucher never reached Tally: nothing to cancel there.', at: now } });
    if (job.lane === 'VOUCHER') await markDirty(db, job.companyId, job.mode, [job.docDate, cancel.docDate]);
    await this.queue.advanceSeriesFast(db, job.companyId, job.mode, job.seriesKey, job.seriesFy);
    return true;
  }

  /** The counter the change may be sent at. Moved three times already (a busy Tally): it goes on this last comparison alone. */
  private counterToSendBy(job: TallyJob, body: ResultDto): bigint | null {
    return body.counter != null && job.movedTries < MAX_MOVED ? BigInt(body.counter) : null;
  }

  /** The ledger or item of a master job in an export: by its name, of its own type. */
  private masterIn(job: TallyJob, exp: ReturnType<typeof readExport>) {
    const name = safeAttr(job.payloadXml, 'NAME') ?? job.docNo;
    const type = job.payloadXml.startsWith('<STOCKITEM') ? 'STOCKITEM' : 'LEDGER';
    return exp.masters.find((m) => m.type === type && sameTallyName(m.name, name));
  }

  /**
   * A ledger or item before it is sent. A create Tally already holds is not sent, and read back. An alteration is compared with what
   * was last agreed on (domain/masters.ts): a value someone set in Tally since is never written over without a person.
   */
  private async onMasterLookup(db: Db, job: TallyJob, conn: TallyConnection, agent: RequestAgent, body: ResultDto, exp: Answer, poison: boolean, now: Date) {
    const found = this.masterIn(job, exp);
    const ids = found ? { ...(found.masterId ? { tallyMasterId: BigInt(found.masterId), tallyEpoch: conn.epoch } : {}) } : {};
    if (found && job.action === 'CREATE') {
      await this.attempt(db, job, agent, 'LOOKUP', body, 'FOUND_ALREADY', 'Already in Tally (found by name): not created again.');
      await this.nextStep(db, job, 'READ_BACK', now, { outcomeUnknown: false, ...ids });
      return;
    }
    if (!found && job.action !== 'CREATE') {
      // Renamed or deleted in Tally: an alteration of a name it does not hold would make a second one
      const name = safeAttr(job.payloadXml, 'NAME') ?? job.docNo;
      const code: TallyErrorCode = job.payloadXml.startsWith('<STOCKITEM') ? 'UNKNOWN_ITEM' : 'UNKNOWN_LEDGER';
      const text = `Tally has no ${code === 'UNKNOWN_ITEM' ? 'stock item' : 'ledger'} named "${name}", so it cannot be altered. It may have been renamed there.`;
      await this.toPerson(db, job, 'LOOKUP', code, text, { kind: 'RENAMED', id: name, name });
      await this.attempt(db, job, agent, 'LOOKUP', body, 'REJECTED', text, code);
      return;
    }
    const sent = sentValues(job.payloadXml);
    if (found && sent) {
      const before = job.outcomeUnknown && job.tallyEpoch === conn.epoch ? job.alterIdBefore : null;
      const landed = before != null && found.alterId != null && BigInt(found.alterId) > before && !readBackDiffs(sent.type, sent.values, found.values).length;
      if (landed) {
        await this.attempt(db, job, agent, 'LOOKUP', body, 'FOUND_ALREADY', 'Already changed in Tally: not sent again.');
        await this.nextStep(db, job, 'READ_BACK', now, { outcomeUnknown: false, ...ids });
        return;
      }
    }
    if (poison) return this.poisoned(db, job, agent, body);
    if (found && sent) {
      const check = (job.masterCheck ?? null) as MasterCheck | null;
      const agreed = check?.over ?? (await this.reconcile.lastAgreedMaster(db, job)) ?? check?.fallback ?? null;
      const diffs = changedSince(sent.type, sent.values, agreed, found.values);
      if (diffs.length) {
        const text = `Changed in Tally since it was last agreed on. ${diffText(diffs)}.`;
        await this.toPerson(db, job, 'LOOKUP', 'MASTER_CHANGED', text);
        await db.tallyJob.update({ where: { id: job.id }, data: { masterCheck: { ...(check ?? {}), over: undefined, seen: found.values, diffs } as unknown as Prisma.InputJsonValue } });
        await this.attempt(db, job, agent, 'LOOKUP', body, 'REJECTED', text.slice(0, MAX_TEXT), 'MASTER_CHANGED');
        return;
      }
    }
    if (job.lostReplies > MAX_LOST_REPLIES) return this.lostTooOften(db, job, agent, 'LOOKUP', body);
    if (await this.stopsHere(db, job, conn, agent, body)) return;
    await this.attempt(db, job, agent, 'LOOKUP', body, 'NOT_SENT', found ? 'In Tally as last agreed: the change is sent now.' : 'Not in Tally: it is sent now.');
    await this.nextStep(db, job, 'IMPORT', now, { outcomeUnknown: false, ...ids, alterIdBefore: found?.alterId != null ? BigInt(found.alterId) : null, counterSeen: this.counterToSendBy(job, body) });
  }

  /** Looked up after Tally stopped on it, and not there: a person decides, whatever its tries. It is never sent again by itself. */
  private async poisoned(db: Db, job: TallyJob, agent: RequestAgent, body: ResultDto) {
    const text = `Tally stopped while this was sent, and ${job.action === 'CREATE' ? 'does not hold it' : 'does not hold the change'}. It is not sent again by itself.`;
    await this.toPerson(db, job, 'LOOKUP', 'TALLY_STOPPED_ON_IT', text);
    await this.attempt(db, job, agent, 'LOOKUP', body, 'REJECTED', text, 'TALLY_STOPPED_ON_IT');
  }

  /**
   * Tally's version is not what was last agreed (fault F2): the app's change waits, held, and both versions go to a person with
   * it. Nothing is sent. Settling the difference releases or replaces the change (differences.service.ts).
   */
  private async changedInTally(db: Db, job: TallyJob, conn: TallyConnection, agent: RequestAgent, body: ResultDto, found: ExportedVoucher, agreed: ParsedVoucher | null, now: Date) {
    const text = 'Changed in Tally since the app and Tally last agreed: the app’s change waits. See Differences.';
    const memo = await this.reconcile.memoTypes(db, job.companyId);
    const { link } = await this.reconcile.confirmed(db, conn, job, found, now, memo);
    await db.tallyJob.update({
      where: { id: job.id },
      data: {
        state: 'HELD', errorCode: 'CHANGED_IN_TALLY', errorText: text, heldReason: text, outcomeUnknown: false, lookupBy: null, leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, nextAttemptAt: null, sendNow: false,
      },
    });
    await this.attempt(db, job, agent, 'LOOKUP', body, 'REJECTED', text, 'CHANGED_IN_TALLY');
    // Judged by the job last agreed on, so the difference shows that version beside Tally's and the change that waits
    const judged = await this.reconcile.lastConfirmed(db, conn, job.ref, job.id);
    if (judged && judged.state !== 'DRIFT') await db.tallyJob.updateMany({ where: { id: judged.id, state: judged.state }, data: { state: 'DRIFT' } });
    const s = judged ? statutoryOfJob(judged) : null;
    const law = s && !(judged!.action === 'CANCEL' && !judged!.compareTo) ? statutoryDiffs(s.sent, found.parsed.statutory, s) : [];
    if (link) await this.reconcile.raise(db, conn, link, 'EDITED', judged ?? job, 'LOOKUP', found.parsed, now, { agreed, waitingJobId: job.id, statutory: law });
  }

  /**
   * Tally refused an import without saying why (fault F3). Ours under the number: it is there, so it is read back (a change it
   * refused is a person's). Another's: named. Nothing: a person.
   */
  private async onRefused(db: Db, job: TallyJob, conn: TallyConnection, agent: RequestAgent, body: ResultDto, exp: Answer, now: Date) {
    const ours = job.remoteId ? exp.vouchers.find((v) => v.remoteId === job.remoteId) : undefined;
    // A change it refused is a person's, whatever Tally holds: equal content does not say that the change is in it
    if (ours && (job.action === 'CREATE' || (job.action === 'CANCEL' && ours.cancelled))) {
      await this.attempt(db, job, agent, 'LOOKUP', body, 'FOUND_ALREADY', 'Already in Tally under its number and reference: not posted again.');
      await this.nextStep(db, job, 'READ_BACK', now, { outcomeUnknown: false, ...(ours.masterId ? { tallyMasterId: BigInt(ours.masterId), tallyEpoch: conn.epoch } : {}), ...(ours.alterId ? { tallyAlterId: BigInt(ours.alterId) } : {}) });
      return;
    }
    const docDate = fromDbDate(job.docDate);
    const holders = ours ? [] : exp.vouchers.filter((v) => sameTallyName(v.parsed.voucherType, job.voucherType) && !!job.voucherNo && v.parsed.number === job.voucherNo);
    // A number is used once a year: the holder of the same financial year, else any
    const fy = financialYearOf(docDate).label;
    const holder = holders.find((v) => financialYearOf(v.parsed.date).label === fy) ?? holders[0];
    if (!ours && !holder && job.lookupBy === 'NUMBER' && job.remoteId) {
      // A reference Tally already holds is refused the same way (no line error): ours under another number is asked for next
      await this.attempt(db, job, agent, 'LOOKUP', body, 'RETRY', 'Nobody holds its number: looking it up by its reference.', 'TALLY_ERROR');
      await this.nextStep(db, job, 'LOOKUP', now, { outcomeUnknown: true, lookupBy: 'REFUSED', errorCode: null, errorText: null });
      return;
    }
    let code: TallyErrorCode = 'TALLY_ERROR';
    let text = 'Tally refused it without a reason.';
    if (holder) {
      const left = await this.leftOut(db, job);
      code = left ? 'DUPLICATE_LEFT_OUT' : 'DUPLICATE_NUMBER';
      const whose = !holder.remoteId ? 'typed in Tally, with no reference' : (await this.reconcile.ourReferences(db, conn, [holder.remoteId])).size ? 'sent by the app for another document' : 'with a reference that is not the app’s';
      text = left ?? `Tally already has ${holder.parsed.voucherType} number ${holder.parsed.number} of ${holder.parsed.date}, ${whose}.`;
    }
    await db.tallyJob.update({ where: { id: job.id }, data: { outcomeUnknown: false } });
    await this.toPerson(db, { ...job, outcomeUnknown: false, tallyMasterId: job.action === 'CREATE' ? null : job.tallyMasterId }, 'IMPORT', code, text);
    await this.attempt(db, job, agent, 'LOOKUP', body, 'REJECTED', text, code);
  }

  /** Done means no errors in the reply and a read-back that matches what was sent (business logic section 9). */
  private async onReadBack(db: Db, job: TallyJob, conn: TallyConnection, mapping: MappingData, agent: RequestAgent, body: ResultDto, exp: Answer, now: Date) {
    if (job.lane === 'MASTER') {
      const held = this.masterIn(job, exp);
      if (!held) return this.readBackMissing(db, job, agent, body, now);
      const sent = sentValues(job.payloadXml);
      if (job.action === 'ALTER' && held.alterId != null && job.alterIdBefore != null && BigInt(held.alterId) <= job.alterIdBefore) {
        const text = 'Tally answered that it took the change, but this ledger or item has not changed there since it was looked up: the change was not applied.';
        await this.toPerson(db, job, 'READ_BACK', 'NOT_APPLIED', text);
        await this.attempt(db, job, agent, 'READ_BACK', body, 'REJECTED', text, 'NOT_APPLIED');
        return;
      }
      const diffs = sent ? readBackDiffs(sent.type, sent.values, held.values) : [];
      if (diffs.length) {
        const text = `Read back from Tally with other values than were sent. ${diffText(diffs)}.`;
        await this.toPerson(db, job, 'READ_BACK', 'MASTER_DIFFERS', text);
        await db.tallyJob.update({ where: { id: job.id }, data: { masterCheck: { ...((job.masterCheck ?? {}) as MasterCheck), over: undefined, seen: held.values, diffs } as unknown as Prisma.InputJsonValue } });
        await this.attempt(db, job, agent, 'READ_BACK', body, 'REJECTED', text.slice(0, MAX_TEXT), 'MASTER_DIFFERS');
        return;
      }
      await this.synced(db, job, agent, body, now, 'Read back from Tally: it is there, with what was sent.');
      await this.afterMaster(db, job, mapping);
      return;
    }
    const found = this.findOurs(job, conn, exp);
    if (found === 'OTHER') return this.notOurs(db, job, agent, 'READ_BACK', body);
    if (!found) return this.unproven(exp) ? this.notShown(db, job, conn, agent, 'READ_BACK', body, exp, now) : this.readBackMissing(db, job, agent, body, now);
    const expected = parsedOf(job);
    // An alteration is confirmed only when Tally changed the voucher since our own look-up: the same number means it was not applied,
    // whatever the content says (what is compared can be all there before it)
    if (job.action === 'ALTER' && (found.alterId == null || job.alterIdBefore == null || BigInt(found.alterId) <= job.alterIdBefore)) {
      const text = 'Tally answered that it took the change, but the voucher has not changed there since it was looked up: the change was not applied.';
      await this.toPerson(db, job, 'READ_BACK', 'NOT_APPLIED', text);
      await this.attempt(db, job, agent, 'READ_BACK', body, 'REJECTED', text, 'NOT_APPLIED');
      return;
    }
    const memo = await this.reconcile.memoTypes(db, job.companyId);
    const { link, twice, mark } = await this.reconcile.confirmed(db, conn, job, found, now, memo);
    const ids = { ...(found.masterId ? { tallyMasterId: BigInt(found.masterId), tallyEpoch: conn.epoch } : {}), ...(found.alterId ? { tallyAlterId: BigInt(found.alterId) } : {}), ...(found.guid ? { tallyGuid: found.guid } : {}) };
    const said = statutoryOfJob(job);
    // The IRN and e-way bill that were sent are part of "read back identical": one the answer does not show is not confirmed
    const law = job.action === 'CANCEL' ? [] : statutoryDiffs(said.sent, found.parsed.statutory, { readBack: true, whole: said.whole });
    const matches = !twice && !mark && (job.action === 'CANCEL' ? found.cancelled : !found.cancelled && !!expected && sameVoucher(expected, found.parsed) && !law.length);
    if (matches) return this.synced(db, job, agent, body, now, 'Read back from Tally: it matches what was sent.', ids);
    // A read-back that differs is put in front of a person (README decision 12)
    await db.tallyJob.update({ where: { id: job.id }, data: { ...ids, state: 'DRIFT', syncedAt: now, leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, lookupBy: null, errorCode: null, errorText: null, overTally: Prisma.DbNull } });
    await this.attempt(db, job, agent, 'READ_BACK', body, 'READ_BACK', twice ? 'Read back from Tally: another voucher carries the same reference. See Differences.' : law.length ? `Read back from Tally: ${law.map((x) => x.label).join(', ')} not as sent. See Differences.` : 'Read back from Tally: it differs from what was sent. See Differences.');
    if (link) await this.reconcile.raise(db, conn, link, twice ? 'SAME_REFERENCE' : 'EDITED', job, 'READ_BACK', found.parsed, now, twice ? {} : { statutory: law });
    if (job.action === 'CREATE') await this.queue.advanceSeriesFast(db, job.companyId, job.mode, job.seriesKey, job.seriesFy);
  }

  /**
   * A read-back answered without the voucher: tried again with backoff, 5 tries in all, counted in readBackTries so the
   * import's own attempts never use them up; then a person, and any Retry looks it up first (toPerson).
   */
  private async readBackMissing(db: Db, job: TallyJob, agent: RequestAgent, body: ResultDto, now: Date, problem?: string, why: TallyErrorCode = 'TALLY_ERROR') {
    const tries = job.readBackTries + 1;
    if (tries >= MAX_ATTEMPTS) {
      const text = problem ? `Tally accepted it, but it could not be read back. ${problem}` : 'Tally accepted it, but it cannot be found when read back. It may have been deleted there.';
      const code = problem ? why : 'VOUCHER_MISSING';
      await this.toPerson(db, job, 'READ_BACK', code, text);
      await this.attempt(db, job, agent, 'READ_BACK', body, 'REJECTED', text.slice(0, MAX_TEXT), code);
      return;
    }
    const wait = backoffSeconds(tries);
    await this.readBackLater(db, job, now, wait, { readBackTries: tries });
    await this.attempt(db, job, agent, 'READ_BACK', body, 'RETRY', `Read-back ${tries} of ${MAX_ATTEMPTS} ${problem ? `was not answered (${problem})` : 'found nothing yet'}. Next try in ${wait} seconds.`.slice(0, MAX_TEXT));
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
      data: {
        ...ids, state: 'SYNCED', syncedAt: now, errorCode: null, errorText: null, problem: Prisma.DbNull, overTally: Prisma.DbNull, nextAttemptAt: null, outcomeUnknown: false, lookupBy: null, leasedBy: null, leasedAt: null, leaseExpiresAt: null,
        attemptId: null, step: null,
      },
    });
    await db.tallyJob.updateMany({ where: { companyId: job.companyId, mode: job.mode, ref: job.ref, notCheckedSince: { not: null } }, data: { notCheckedSince: null } });
    // What a person sent again is in Tally now: only so does the job it takes the place of stop being different
    if (job.lane === 'VOUCHER') await db.tallyJob.updateMany({ where: { companyId: job.companyId, mode: job.mode, ref: job.ref, seq: { lt: job.seq }, state: 'DRIFT' }, data: { state: 'SYNCED' } });
    await this.attempt(db, job, agent, 'READ_BACK', body, 'READ_BACK', text);
    if (job.action === 'CREATE') await this.queue.advanceSeriesFast(db, job.companyId, job.mode, job.seriesKey, job.seriesFy);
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

  /**
   * Leases waiting exports to this agent for 10 minutes, the most urgent first (look-ups, then single reads, then lists), the
   * oldest of each first. Reads go on while the queue is paused, and stop with the breaker.
   */
  async readRequests(agent: RequestAgent, companiesParam: string | undefined, limit = 5, now = new Date()) {
    const asked = companiesParam ? companiesParam.split(',').map((c) => c.trim()).filter(Boolean) : agent.companies;
    const conns = await this.pairedConnections(agent, asked);
    const byCompany = new Map(conns.map((c) => [c.companyId, c]));
    if (!conns.length || conns.some((c) => c.breakerAt)) return { requests: [] };
    const take = Math.min(Math.max(limit, 1), 20);
    const stale = new Date(now.getTime() - READ_LEASE_SECONDS * 1000);
    const open = [];
    for (const conn of conns) {
      // Two indexed reads a company: what waits, and what an agent that went quiet took
      const order = [{ priority: 'asc' as const }, { createdAt: 'asc' as const }, { id: 'asc' as const }];
      const here = { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, ...this.pullRequests.mayBeMade(now, conn.agentKinds) };
      open.push(...(await this.prisma.tallyReadRequest.findMany({ where: { ...here, state: 'PENDING' }, orderBy: order, take })));
      open.push(...(await this.prisma.tallyReadRequest.findMany({ where: { ...here, state: 'LEASED', leasedAt: { lt: stale } }, orderBy: order, take })));
    }
    const rank = { LOOK_UP: 0, PULL_ONE: 1, HEAVY: 2 } as const;
    open.sort((a, b) => rank[a.priority] - rank[b.priority] || a.createdAt.getTime() - b.createdAt.getTime() || a.id.localeCompare(b.id));
    const out = [];
    for (const r of open.slice(0, take)) {
      // Every lease is one upload run with its own export id: parts sent under an earlier lease are refused (upload)
      const exportId = randomUUID();
      const res = await this.prisma.tallyReadRequest.updateMany({ where: { id: r.id, state: r.state, leasedAt: r.leasedAt }, data: { state: 'LEASED', leasedBy: agent.clientId, leasedAt: now, exportId, parts: null } });
      if (!res.count) continue;
      // What an earlier run left unparsed is dropped, so its parts never mix with this run's
      await this.prisma.tallyUpload.deleteMany({ where: { requestId: r.id, parsedAt: null } });
      const conn = byCompany.get(r.companyId)!;
      out.push({
        requestId: r.id, exportId, companyId: r.companyId, mode: r.mode, tallyCompany: { name: conn.tallyCompanyName, guid: conn.tallyCompanyGuid }, kind: r.kind, params: r.reason === 'HISTORY' || r.reason === 'RECHECK' ? { ids: (r.params as { ids: number[] }).ids } : r.params, priority: r.priority,
        inBudget: r.inBudget || !this.pullRequests.inOfficeHours(now), leaseExpiresAt: new Date(now.getTime() + READ_LEASE_SECONDS * 1000).toISOString(),
      });
    }
    return { requests: out };
  }

  /**
   * One piece of a Tally export, as it is. The total is known only with the last part (P4 3.6.2); `received` is the highest n
   * with parts 1 to n all stored, so after a break the agent goes on from the next one. When every part is in, the request is
   * done and read after the answer (reads.service.ts); the scan reads anything a stopped pod left behind.
   */
  async upload(agent: RequestAgent, headerCompany: string, body: UploadDto, now = new Date()) {
    const total = body.last ? body.part : body.parts ?? null;
    if (total != null && (body.part > total || (body.last && body.parts != null && body.parts !== body.part))) throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'part cannot be above parts; the last part’s number is parts.' });
    const request = await this.prisma.tallyReadRequest.findFirst({ where: { id: body.requestId, companyId: headerCompany } });
    if (!request) throw new ConflictException({ error: ERROR_CODES.LEASE_LOST, message: 'Unknown or expired read request.' });
    // A part from an earlier lease of the same request (a run still going after the request was handed out again)
    if (request.exportId && body.exportId !== request.exportId) throw new ConflictException({ error: ERROR_CODES.LEASE_LOST, message: 'This upload belongs to an earlier lease of the read request.' });
    const known = request.parts ?? total;
    const status = async () => {
      const received = await this.receivedParts(request.id);
      return { received, parts: known, done: known != null && received >= known };
    };
    // The same part again: nothing changes. Not for a read that was not made: the part it names may be an earlier run's
    if (body.xml !== undefined && (await this.prisma.tallyUpload.findUnique({ where: { requestId_part: { requestId: request.id, part: body.part } }, select: { id: true } }))) {
      const s = await status();
      // Every part is here, and the pod that took the last one stopped before it said so
      if (s.done && request.state === 'LEASED' && request.leasedBy === agent.clientId) await this.uploaded(request, headerCompany, body, now);
      return s;
    }
    if (request.state !== 'LEASED' || request.leasedBy !== agent.clientId) throw new ConflictException({ error: ERROR_CODES.LEASE_LOST, message: 'Unknown or expired read request.' });
    if (body.xml === undefined) {
      const error = (body.error ?? 'No export was sent.').slice(0, 200);
      // A read that stopped Tally counts for the breaker in the commit that gives the read up: the agent reports it once
      await this.reads.notMade(request, /^[A-Z_]+(?=$|:)/.exec(error)?.[0] ?? 'NO_EXPORT', error, now, (db) => this.readStopped(db, request.companyId, now));
      return { received: 0, parts: known, done: false };
    }
    if (!body.sha256 || createHash('sha256').update(body.xml, 'utf8').digest('hex') !== body.sha256.toLowerCase()) {
      throw new BadRequestException({ error: ERROR_CODES.CHECKSUM_MISMATCH, message: 'sha256 does not match the XML.' });
    }
    try {
      await this.prisma.tallyUpload.create({ data: { requestId: request.id, companyId: headerCompany, part: body.part, parts: total ?? 0, exportId: body.exportId ?? null, bytes: Buffer.byteLength(body.xml, 'utf8'), sha256: body.sha256.toLowerCase(), body: body.xml, receivedAt: now } });
    } catch (err) {
      if (!(err instanceof Prisma.PrismaClientKnownRequestError && err.code === 'P2002')) throw err;
    }
    if (total != null) await this.prisma.tallyReadRequest.updateMany({ where: { id: request.id, state: 'LEASED', exportId: request.exportId }, data: { parts: total, ...(body.ms != null ? { ms: body.ms } : {}) } });
    const s = await status();
    if (s.done) await this.uploaded(request, headerCompany, body, now);
    return s;
  }

  /** Every part of a read is here. */
  private async uploaded(request: TallyReadRequest, companyId: string, body: UploadDto, now: Date): Promise<void> {
    const ms = body.ms ?? request.ms ?? (request.leasedAt ? now.getTime() - request.leasedAt.getTime() : null);
    const res = await this.prisma.tallyReadRequest.updateMany({ where: { id: request.id, state: 'LEASED', exportId: request.exportId }, data: { state: 'DONE', doneAt: now, ms } });
    if (!res.count) return;
    await this.prisma.tallyConnection.updateMany({ where: { companyId, status: 'ACTIVE' }, data: { lastReadAt: now } });
    // Read after the answer: the agent never waits for the comparison
    void this.reads.process(request.id).catch((err) => this.logger.warn(`Upload ${request.id} not read yet: ${(err as Error).message}`));
  }

  /** The highest n with parts 1 to n all stored. Parts come in order, so the count is it unless one is missing. */
  private async receivedParts(requestId: string): Promise<number> {
    const n = await this.prisma.tallyUpload.count({ where: { requestId } });
    if (!n) return 0;
    const top = await this.prisma.tallyUpload.findFirst({ where: { requestId }, orderBy: { part: 'desc' }, select: { part: true } });
    if (top!.part === n) return n;
    const parts = await this.prisma.tallyUpload.findMany({ where: { requestId }, orderBy: { part: 'asc' }, take: MAX_PARTS, select: { part: true } });
    let k = 0;
    while (k < parts.length && parts[k].part === k + 1) k++;
    return k;
  }

  /** A read that stopped Tally counts for the breaker, as a push does. Under the company's lock. */
  private async readStopped(db: Db, companyId: string, now: Date) {
    const conn = await db.tallyConnection.findFirst({ where: { companyId, status: 'ACTIVE' } });
    if (!conn) return;
    await db.tallyConnection.update({ where: { id: conn.id }, data: { tallyReachable: false, companyOpen: false } });
    await this.stopped(db, conn, now);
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
