import { BadRequestException, ConflictException, ForbiddenException, HttpException, HttpStatus, Injectable, Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Prisma, TallyConnection, TallyJob, TallyReadRequest } from '@prisma/client';
import { createHash, randomUUID } from 'crypto';
import { ERROR_CODES } from '../../../common/constants/business.constants';
import { RequestConnector } from '../../../common/guards/external-auth.guard';
import { financialYearOf, formatBusinessDate, fromDbDate, parseInstant, toDbDate } from '../../../common/utils/date.util';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { AlertsService } from '../alerts/alerts.service';
import { parsedOf, statutoryOfJob } from '../console/presenters';
import { backoffSeconds, inBackupWindow, INVOICE_KINDS, isDownCode, KEEP_STOPS, LEASE_SECONDS, MAX_ATTEMPTS, MAX_LOST_REPLIES, MAX_MOVED, MAX_WAIT_SECONDS, READ_LEASE_SECONDS, SILENCE_MS, STOP_WINDOW_MS, STOPS_TO_BREAK, WITNESS } from '../domain/rules';
import { ExportedMaster, ExportedVoucher, exportProblem, readExport, readImportReply, refusedCleanly } from '../domain/tally-reply';
import { changedSince, diffText, MasterCheck, readBackDiffs, sentValues } from '../domain/masters';
import type { MappingData, ProblemSubject, TallyErrorCode, TallyJobKind, TallyJobState } from '../domain/types';
import { importEnvelope, parseVoucher, ParsedVoucher, parseXml } from '../domain/xml';
import type { VoucherAgreed } from '../domain/types';
import { sameStatutory, sameVoucher, statutoryDiffs } from '../domain/reconcile';
import { MappingService } from '../mapping/mapping.service';
import { CountersService } from '../pull/counters.service';
import { markDirty } from '../pull/day-marks';
import { PullRequestsService } from '../pull/requests.service';
import { withCompanyLock } from '../queue/company-lock';
import { QueueService, SET_AGAINST_KINDS, setAgainstText } from '../queue/queue.service';
import { OutcomesService } from '../outcomes/outcomes.service';
import { WakeService } from '../queue/wake.service';
import { ReadsService } from '../reads/reads.service';
import { ReconcileService, sameThree } from '../reads/reconcile.service';
import { GroupWriteBackService } from '../writeback/group-write-back.service';
import { CountersDto, HelloDto, LeaseDto, ResultDto, UploadDto, UUID } from './dto/connector.dto';
import { tallyAlertSettings } from '../alerts/alert-settings';
import { connectorTooOld, latestConnectorVersion, minConnectorVersionOf } from './connector-version';
import { reportFailingOf } from '../domain/report-failing';
import { connectorStateOf } from '../domain/connector-state';
import { maskDigits } from '../domain/mapping';
import { isDirectEntry } from '../domain/vouchers';

type Db = Prisma.TransactionClient;

/** The connector's allow list, repeated for information: the connector's compiled list is what counts (connector protocol section 6). */
const ALLOW = [
  'IMPORT_VOUCHERS', 'IMPORT_MASTERS', 'EXPORT_VOUCHER_BY_REMOTEID', 'EXPORT_VOUCHER_BY_NUMBER', 'EXPORT_VOUCHER_BY_LEDGER', 'EXPORT_VOUCHER_BY_MASTERID', 'EXPORT_MASTER_BY_NAME', 'EXPORT_VOUCHERS_BY_MASTERIDS',
  'EXPORT_ALTERED_WINDOW', 'EXPORT_LIST_BY_TYPE', 'EXPORT_VOUCHER_TYPES', 'EXPORT_MASTERS', 'LIST_COMPANIES', 'EXPORT_MASTER_BY_GUID', 'EXPORT_OPEN_BILLS',
  'EXPORT_MASTERS_ALTERED', 'EXPORT_VOUCHER_BY_TYPE', 'EXPORT_LEDGER_BALANCE',
];
/** While a poll waits, it looks again by itself this often at the longest: a wake or the pod's look comes first (wake.service.ts). */
const POLL_AGAIN_MS = 25_000;
const MAX_TEXT = 500;
/** The subject a person's Fix renames for a master job whose name Tally already holds (0.2.0 step 3, MASTER_NAME_TAKEN). */
const MASTER_SUBJECT: Partial<Record<TallyJobKind, ProblemSubject['kind']>> = { LEDGER_CUSTOMER: 'CUSTOMER', LEDGER_SUPPLIER: 'SUPPLIER', STOCK_ITEM: 'ITEM', WM_ITEM: 'WM_ITEM' };
/** A step the connector's hellos keep naming goes on at most this long, then it is a lost reply like any other. */
const LONGEST_STEP_MS = 4 * 60 * 60 * 1000;
/** An upload's part is at most this many behind: the connector sends them in order. */
const MAX_PARTS = 10_000;
/** What a look-up or read-back asked for beside its voucher, kept with the attempt (rules.ts WITNESS). */
interface JobWitness { attemptId: string; date: string; ids: number[]; before: boolean; after: boolean }
/** An export's vouchers, the witnesses apart, and the dates of all it showed. */
type Answer = ReturnType<typeof readExport> & { shown: string[]; asked: JobWitness | null };

/** Waiting to go to Tally again, not with the connector and not done. */
const WAITING_STATES: TallyJobState[] = ['QUEUED', 'HELD', 'FAILED', 'DLQ'];

/** A look-up of a CREATE queued by moving the sync start back: who holds its number, before our reference (0.2.0 piece 12). */
const NUMBER_FIRST = 'NUMBER_FIRST';
/** A look-up after an import Tally answered with a data exception (0.2.0 3-2): by the number sent first, else by our reference. */
const EXCEPTION_NUMBER = 'EXCEPTION_NUMBER';
const EXCEPTION_REF = 'EXCEPTION';
/** The look-ups asked by the voucher's type and number, not by our reference. */
const BY_NUMBER: (string | null)[] = ['NUMBER', NUMBER_FIRST, EXCEPTION_NUMBER];
/** The look-ups after a refusal or a data exception: who holds the number, then ours (onRefused). */
const AFTER_REFUSAL: (string | null)[] = ['NUMBER', 'REFUSED', EXCEPTION_NUMBER, EXCEPTION_REF];
/** A linked master's look-up by its GUID first (0.2.0 3-2): renamed or gone in Tally is seen before the by-name look-up. */
const BY_GUID = 'GUID';
/** A voucher's read-back by its Tally id after one by its party's ledger found nothing (0.2.0 3-2): that one cannot carry witnesses. */
const BY_MASTERID = 'MASTERID';
/**
 * 0.2.0 step 7-1c (D2-61 change 1, owner 11 Dec 2026): an ALTER's or CANCEL's pre-change look-up read through its voucher's party
 * ledger (Tally's index of that ledger, 0.15 s on the client's books) instead of the whole book by our reference (F-e, 14.6 s): only
 * when the job is not after a lost reply, its create read back as exactly one voucher, and the voucher has a MasterID in this epoch
 * (ledgerFirst). Anything but exactly one voucher, ours by reference and MasterID, falls back to the whole-book look-up as before.
 */
const LEDGER_FIRST = 'LEDGER';

/** Tally matches master and voucher type names without regard to case: so does every comparison with what it exported. */
export const sameTallyName = (a: string | null | undefined, b: string | null | undefined) => a != null && b != null && a.toLowerCase() === b.toLowerCase();

/**
 * A voucher's read-back asked by its party's ledger (0.2.0 3-2): whenever it has a party, until that read found nothing (BY_MASTERID).
 * Never a cancellation's: a cancelled voucher has no ledger lines, so that read never shows it (T0 7 Dec 2026, TALLY-DATA-CHECK 6i); it
 * is read back by its Tally id with witnesses from the start. Step 7-1c (D2-61) kept that for a cancellation's read-back after measuring
 * it again: the ledger's read of the voucher just cancelled showed nothing (TALLY-DATA-CHECK 6n), so a ledger-first read-back would only
 * add a read before the same whole-book one.
 */
const readBackByLedger = (job: Pick<TallyJob, 'step' | 'lane' | 'party' | 'lookupBy' | 'action'>) =>
  job.step === 'READ_BACK' && job.lane === 'VOUCHER' && !!job.party && job.lookupBy !== BY_MASTERID && job.action !== 'CANCEL';

/**
 * A voucher with no party (a contra, a stock journal) read back from its voucher type's index (0.2.0 step 5-5, TALLY-DATA-CHECK 6k): 0.08 to
 * 0.33 s on the client's books against 8 to 14 s by the MasterID filter. By its Tally id or our reference, from a connector that has the
 * read; until that read found nothing (BY_MASTERID), then by its Tally id with witnesses. Never a cancellation's, as by the ledger.
 */
const readBackByType = (job: Pick<TallyJob, 'step' | 'lane' | 'party' | 'lookupBy' | 'action' | 'voucherType' | 'remoteId'>, conn: Pick<TallyConnection, 'connectorKinds'> | null, directId: number | null, direct: boolean) =>
  job.step === 'READ_BACK' && job.lane === 'VOUCHER' && !job.party && !!job.voucherType && job.lookupBy !== BY_MASTERID && job.action !== 'CANCEL' &&
  !!conn?.connectorKinds.includes(BY_TYPE) && (direct ? !!directId : !!job.remoteId);
const BY_TYPE = 'EXPORT_VOUCHER_BY_TYPE';

/**
 * The look-up of a voucher typed in Tally that a direct-entry job acts on (0.2.0 step 4-4), asked by its party's ledger and its Tally id:
 * the plain look-up only, when it has both, until that read found nothing (BY_MASTERID). A cancelled voucher has no ledger lines, so
 * that read never shows one (T0 7 Dec 2026, TALLY-DATA-CHECK 6i): not found there is never concluded, it is asked by its Tally id with
 * witnesses next. The look-ups after a refusal or a data exception, where a half-made cancellation may stand, are by the id from the start.
 */
const directLookupByLedger = (job: Pick<TallyJob, 'step' | 'party' | 'lookupBy'>, directId: number | null) => !!directId && !!job.party && job.step !== 'READ_BACK' && job.lookupBy == null;

/**
 * The job as the voucher it confirms is kept (reconcile.service.ts confirmed): a voucher typed in Tally that a direct-entry job changed
 * (0.2.0 step 4-4) carries no reference of ours, so its link keeps none either, only our ref; the job itself keeps its reference for
 * the F-c index.
 */
const ownedBy = (job: TallyJob): TallyJob => (isDirectEntry(job.payloadXml) ? { ...job, remoteId: null } : job);

/** An instant the connector sent, or null when it is not one. */
const instantOf = (s: unknown): Date | null => {
  if (typeof s !== 'string' || s.length > 40) return null;
  try {
    return parseInstant(s);
  } catch {
    return null;
  }
};

/** What is kept of the connector's local watch: short plain values, never a line of Tally's log (it can hold a ledger's name). */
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

/** FAKE belongs to SIMULATED, TALLYPRIME to REAL (README decision 23). A connector that has not said hello yet is not trusted either way. */
const productFits = (conn: TallyConnection) => (conn.mode === 'REAL' ? conn.connectorProduct === 'TALLYPRIME' : conn.connectorProduct === 'FAKE');

/**
 * The connector's side of the queue (connector protocol). The connector only ever calls out; this decides every step: hands out at
 * most one job across the connector's companies, reads what Tally said as the connector passed it on, and answers with the next
 * step. Results run under the company's advisory lock, like every other change to the queue.
 */
@Injectable()
export class ConnectorService {
  private readonly logger = new Logger(ConnectorService.name);
  /** The lowest connector version that gets jobs (MIN_CONNECTOR_VERSION, D2-53): checked at start, told in every hello. */
  private readonly minConnectorVersion: string;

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
    private readonly outcomes: OutcomesService,
  ) {
    this.minConnectorVersion = minConnectorVersionOf(config);
    this.lostMs = tallyAlertSettings(config).lostMinutes * 60_000;
  }

  /** A connector not heard for this long is lost (TALLY_CONNECTION_LOST_AFTER_MINUTES): another copy may then take its place. */
  private readonly lostMs: number;

  /**
   * A second live copy of the connector (0.2.0 piece 12): a hello or lease from another process than the one whose hellos are
   * taken, while that one was heard within the connection-lost window, and which did not take over from it on the same PC (its
   * previousInstanceId). Null when it may go on.
   */
  private duplicateOf(conns: TallyConnection[], instance: string, previous: string | null, now: Date): TallyConnection | null {
    return conns.find((c) => !!c.connectorInstance && c.connectorInstance !== instance && c.connectorInstance !== previous && !!c.lastHelloAt && now.getTime() - c.lastHelloAt.getTime() < this.lostMs) ?? null;
  }

  private duplicateRefusal(c: TallyConnection, now: Date) {
    const seconds = Math.max(0, Math.round((now.getTime() - (c.lastHelloAt?.getTime() ?? now.getTime())) / 1000));
    return new ConflictException({
      error: ERROR_CODES.CONNECTOR_DUPLICATE,
      message: `Another copy of this connector${c.connectorMachine ? ` (on ${c.connectorMachine.slice(0, 100)})` : ''} works for ${c.companyId}, heard ${seconds} seconds ago: this copy gets no work. Run one connector per Tally PC: stop the second copy.`,
    });
  }

  private async pairedConnections(connector: RequestConnector, companies?: string[]): Promise<TallyConnection[]> {
    const wanted = (companies ?? connector.companies).filter((c) => connector.companies.includes(c));
    if (!wanted.length) return [];
    return this.prisma.tallyConnection.findMany({ where: { companyId: { in: wanted }, clientId: connector.clientId, status: 'ACTIVE' }, orderBy: { companyId: 'asc' }, take: 10 });
  }

  /** An export waits for this connector: asked of the Tally each company is paired with now, not of an earlier one. */
  private async readsWaiting(conns: Pick<TallyConnection, 'companyId' | 'mode' | 'epoch' | 'breakerAt' | 'connectorKinds'>[], now: Date, db: Db | PrismaService = this.prisma, priority?: 'LOOK_UP') {
    // Only what readRequests would hand out: a poll that ends for a read that cannot be made now would end again at once
    if (conns.some((c) => c.breakerAt)) return false;
    const gate = await this.pullRequests.gates(db);
    for (const c of conns) {
      const hit = await db.tallyReadRequest.findFirst({ where: { companyId: c.companyId, mode: c.mode, epoch: c.epoch, state: 'PENDING', ...this.pullRequests.mayBeMade(now, c.connectorKinds, gate(c.mode)), ...(priority ? { priority } : {}) }, select: { id: true } });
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
  // POST /tally-connector/hello
  // ---------------------------------------------------------------------------

  async hello(connector: RequestConnector, body: HelloDto, now = new Date()) {
    const conns = await this.pairedConnections(connector);
    // A second live copy of the connector (0.2.0 piece 12): refused before anything of it is kept, and said on the console
    const twin = this.duplicateOf(conns, body.instanceId, body.previousInstanceId, now);
    if (twin) {
      await this.prisma.tallyConnection.updateMany({ where: { id: { in: conns.map((c) => c.id) } }, data: { duplicateAt: now, duplicateMachine: body.machine?.slice(0, 100) ?? null } });
      this.logger.warn(`A second copy of connector ${connector.clientId} said hello (instance ${body.instanceId}); refused while instance ${twin.connectorInstance} is live`);
      throw this.duplicateRefusal(twin, now);
    }
    // First: the lease of a step it names must not run out while the rest of the hello is worked
    const inFlight = await this.inFlight(connector, body.journal.inFlight ?? null, now);
    const trouble = body.tally.trouble;
    const failing = reportFailingOf(body.journal.reportFailing);
    for (const conn of conns) {
      const named = body.tally.companies.filter((c) => c.name === conn.tallyCompanyName);
      const loaded = named.find((c) => !conn.tallyCompanyGuid || !c.guid || c.guid === conn.tallyCompanyGuid);
      // The company pairing guard (0.2.0 piece 12): the GUID is learned from the first hello that shows the company, then checked on
      // every hello. The same name with another GUID (a copy of the company, restored or made again) is refused until the learned
      // one is back, or a person pairs again naming the new GUID
      const learned = await this.learnGuid(conn, body.tally.reachable ? loaded?.guid ?? null : null);
      const otherGuid = !loaded && learned ? named.find((c) => !!c.guid && c.guid !== learned) : undefined;
      const guidRefused = otherGuid
        ? `Tally has "${conn.tallyCompanyName}" loaded with GUID ${otherGuid.guid!.slice(0, 100)}, not ${learned}, the company this connection learned: it may be a copy. Nothing is sent or read for ${conn.companyId} until the learned company is open again; if this is the right company now, pair again naming its GUID.`
        : null;
      if (guidRefused && !conn.guidRefused) this.logger.warn(`${conn.companyId}: the paired Tally company is loaded with another GUID; sending and reading held`);
      const guidSettled = guidRefused ? { guidRefused, guidRefusedAt: conn.guidRefusedAt ?? now } : loaded?.guid && loaded.guid === learned ? { guidRefused: null, guidRefusedAt: null } : {};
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
            lastHelloAt: now, connectorVersion: body.connectorVersion, connectorProduct: body.tally.product ?? null, tallyVersion: body.tally.version ?? null, connectorKinds: body.tally.kinds ?? [], tallyReachable: reachable, companyOpen: open, backup: !!body.tally.backup,
            // Why Tally does not answer as it should (0.2.0 3-2), apart from its version: a hello naming none clears it
            tallyTrouble: trouble?.code ?? null, tallyTroubleText: trouble ? trouble.text.slice(0, 100) : null,
            // A result the connector could not report (0.2.0 3-2): kept while it fails, cleared by the hello that carries null
            reportFailing: failing ? (failing as unknown as Prisma.InputJsonValue) : Prisma.DbNull,
            // The connector's journal and circuit (0.2.0 3-3): the console and the alerts see a stuck connector without guessing
            ...connectorStateOf(body.journal, body.tally.circuit),
            ...guidSettled,
            // The process whose hellos are taken now (0.2.0 piece 12)
            connectorInstance: body.instanceId,
            connectorMachine: body.machine?.slice(0, 100) ?? null,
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
      minConnectorVersion: this.minConnectorVersion,
      // 0.2.0 step 3-4, additive: the newest connector this release knows of (no call to GitHub), for the connector's "update available"
      latestConnectorVersion: latestConnectorVersion(this.minConnectorVersion),
      pollSeconds: MAX_WAIT_SECONDS,
      counterSeconds: this.pullRequests.counterSeconds(now),
      connections: (await this.pairedConnections(connector)).map((c) => ({
        companyId: c.companyId, tallyCompanyName: c.tallyCompanyName, tallyCompanyGuid: c.tallyCompanyGuid, mode: c.mode, paused: c.paused, status: c.status,
        // 0.2.0 piece 12, additive: the company is loaded with another GUID than the one learned, so nothing is leased or read for it
        ...(c.guidRefused ? { refused: ERROR_CODES.COMPANY_GUID_CHANGED } : {}),
      })),
      allow: ALLOW,
      inFlight,
      readsWaiting: await this.readsWaiting(conns, now),
    };
  }

  /**
   * The paired company's GUID, learned from the first hello that shows the company with one (0.2.0 piece 12) and kept from then on:
   * through a company change and a pairing again with the same name. Another active connection holding that GUID already (a copy of
   * one company under two names) holds this one, said on the console. Null while none is known.
   */
  private async learnGuid(conn: TallyConnection, guid: string | null): Promise<string | null> {
    if (conn.tallyCompanyGuid || !guid) return conn.tallyCompanyGuid;
    const value = guid.slice(0, 100);
    try {
      const res = await this.prisma.tallyConnection.updateMany({ where: { id: conn.id, tallyCompanyGuid: null }, data: { tallyCompanyGuid: value } });
      if (res.count) {
        this.logger.log(`${conn.companyId}: the Tally company's GUID is learned`);
        return value;
      }
      return (await this.prisma.tallyConnection.findUnique({ where: { id: conn.id }, select: { tallyCompanyGuid: true } }))?.tallyCompanyGuid ?? null;
    } catch (err) {
      if (!(err instanceof Prisma.PrismaClientKnownRequestError && err.code === 'P2002')) throw err;
      const reason = `Tally's company "${conn.tallyCompanyName}" has GUID ${value}, which another active connection already holds: one Tally company cannot post for two books. Nothing is sent or read for ${conn.companyId} until it is paired again with its own company.`;
      await this.prisma.tallyConnection.updateMany({ where: { id: conn.id, guidRefused: null }, data: { guidRefused: reason, guidRefusedAt: new Date() } });
      return null;
    }
  }

  // ---------------------------------------------------------------------------
  // POST /tally-connector/counters
  // ---------------------------------------------------------------------------

  /** Tally's change counters (P4 3.1). Answer: whether an export waits to be made, and whether a job waits to be sent. */
  async counters(connector: RequestConnector, body: CountersDto, now = new Date()) {
    const conns = await this.pairedConnections(connector);
    const saidAt = instantOf(body.at);
    // The connector's journal and circuit, as fresh as its counters (0.2.0 3-3): one row's update a company, no lock needed
    if (conns.length && (body.journal || body.circuit)) await this.prisma.tallyConnection.updateMany({ where: { id: { in: conns.map((c) => c.id) } }, data: connectorStateOf(body.journal, body.circuit) });
    for (const c of body.companies) {
      const conn = conns.find((x) => x.companyId === c.companyId);
      if (conn) await this.counter.heard(conn, { altVchId: c.altVchId ?? null, altMstId: c.altMstId ?? null, open: c.open, saidAt }, now);
    }
    const companies = conns.map((c) => c.companyId);
    const wake = !!(await this.prisma.tallyJob.findFirst({ where: { companyId: { in: companies }, mode: { in: conns.map((c) => c.mode) }, state: 'QUEUED', OR: [{ nextAttemptAt: null }, { nextAttemptAt: { lte: now } }] }, select: { id: true } }));
    return { readsWaiting: await this.readsWaiting(conns, now), wake };
  }

  /**
   * What the connector does with its journal entry (connector protocol section 7). LOOKUP_THEN_REPORT: this service still has that
   * very attempt leased to it. CLEAR: it does not, and the job is held so that anything Tally may have of it is looked up
   * before any re-send; only then may the connector drop the entry.
   */
  private async inFlight(connector: RequestConnector, f: { jobId?: string; attemptId?: string; step?: string; state?: string } | null, now: Date) {
    if (!f?.jobId) return null;
    const job = await this.prisma.tallyJob.findFirst({ where: { id: f.jobId, companyId: { in: connector.companies } } });
    if (job && job.state === 'SENDING' && job.leasedBy === connector.clientId && !!job.attemptId && job.attemptId === f.attemptId) {
      // The connector still holds it, however slow Tally is: its lease goes on. Nothing else is sent for the company meanwhile, so this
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
  // POST /tally-connector/lease
  // ---------------------------------------------------------------------------

  /** A long poll for at most one job across the companies asked for. Null: nothing within waitSeconds (204). */
  async lease(connector: RequestConnector, headerCompany: string, body: LeaseDto, connectorVersion: string | undefined, instance: string | undefined) {
    // X-Connector-Instance, the connector's process: required from 0.2.0 3-2. A retired connector that sends none still hears that it
    // is too old (426), not only that a header is missing
    if (typeof instance !== 'string' || !UUID.test(instance)) {
      const old = connectorTooOld(connectorVersion, this.minConnectorVersion);
      if (old) throw new HttpException({ error: ERROR_CODES.CONNECTOR_TOO_OLD, message: old }, 426);
      throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'X-Connector-Instance must be the connector’s instance id (a UUID).', details: ['X-Connector-Instance must be a UUID'] });
    }
    const companies = [...new Set(body.companies)];
    if (!companies.includes(headerCompany)) throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'X-Company-Id must be one of the companies asked for.' });
    // Each 403 names its companies in details.companies (0.2.0 3-2): the connector stops asking for those without parsing the message
    const notAllowed = companies.filter((c) => !connector.companies.includes(c));
    if (notAllowed.length) throw new ForbiddenException({ error: 'COMPANY_NOT_ALLOWED', message: `This app may not act for ${notAllowed.join(', ')}.`, details: { companies: notAllowed } });
    const conns = await this.pairedConnections(connector, companies);
    const unpaired = companies.filter((c) => !conns.some((x) => x.companyId === c));
    if (unpaired.length) throw new ForbiddenException({ error: ERROR_CODES.NOT_PAIRED, message: `This app is not paired with ${unpaired.join(', ')}.`, details: { companies: unpaired } });
    // 0.2.0 piece 12: a second live copy gets no job (its X-Connector-Instance is not the process whose hellos are taken), and a company
    // loaded with another GUID than the one learned is refused by name, so the connector stops asking for it until the next hello
    const twin = this.duplicateOf(conns, instance, null, new Date());
    if (twin) throw this.duplicateRefusal(twin, new Date());
    const refused = conns.filter((c) => c.guidRefused);
    if (refused.length) throw new ForbiddenException({ error: ERROR_CODES.COMPANY_GUID_CHANGED, message: `The Tally company of ${refused.map((c) => c.companyId).join(', ')} is loaded with another GUID than the one learned: no jobs for it until the learned company is open again, or it is paired again.`, details: { companies: refused.map((c) => c.companyId) } });
    // The retired 1.0.x and 1.1.x by name, then the minimum (D2-53); the same answer as ever: 426 CONNECTOR_TOO_OLD
    const tooOld = connectorTooOld(connectorVersion, this.minConnectorVersion);
    if (tooOld) {
      throw new HttpException({ error: ERROR_CODES.CONNECTOR_TOO_OLD, message: tooOld }, 426);
    }
    if (conns.every((c) => c.connectorProduct && !productFits(c))) {
      throw new ConflictException({ error: ERROR_CODES.MODE_MISMATCH, message: 'The Tally this connector talks to does not match the connection’s mode (FAKE for SIMULATED, TALLYPRIME for REAL).' });
    }
    const deadline = Date.now() + Math.min(body.waitSeconds ?? MAX_WAIT_SECONDS, MAX_WAIT_SECONDS) * 1000;
    let woken = false;
    for (;;) {
      const mark = this.wake.mark(companies);
      const job = await this.tryLease(connector, companies, new Date());
      if (job) return job;
      // A look-up read is waiting: the connector makes it first, so this poll ends at once (P4 3.6.4)
      const lookUp = await this.readsWaiting(await this.pairedConnections(connector, companies), new Date(), this.prisma, 'LOOK_UP');
      const left = deadline - Date.now();
      if (lookUp || left <= 0) return null;
      if (woken) this.wake.mute(companies);
      woken = await this.wake.wait(companies, Math.min(left, POLL_AGAIN_MS), mark);
    }
  }

  private async tryLease(connector: RequestConnector, companies: string[], now: Date) {
    // Lost replies first, this connector's own job included: a step not reported within its lease goes back in line to be looked
    // up (connector protocol section 7), never handed out again as it was
    await this.queue.expireLeases(this.prisma, now);
    const conns = await this.pairedConnections(connector, companies);
    // Two stops in half an hour on this connector's Tally: nothing for any of its companies, not even the step in hand, until a
    // person resumes (P4 4.3)
    if (conns.some((c) => c.breakerAt)) return null;
    // Never a second job: the one this connector holds comes back when it is for a company asked for. One held for another
    // company still counts, so nothing else is handed out
    const held = await this.prisma.tallyJob.findFirst({ where: { state: 'SENDING', leasedBy: connector.clientId, companyId: { in: companies } } });
    if (held) return this.handBack(held, conns.find((c) => c.companyId === held.companyId), now);
    if (await this.prisma.tallyJob.findFirst({ where: { state: 'SENDING', leasedBy: connector.clientId }, select: { id: true } })) return null;
    const candidates: TallyJob[] = [];
    for (const conn of conns) {
      // Tally's data went back: nothing is sent until a person releases it (P4 5.5). Nor to a company loaded with another GUID
      if (conn.heldCode || conn.guidRefused) continue;
      // Tally stopped, restarted or fell silent: its history is checked first
      if (conn.recheckSince) continue;
      const mapping = this.mapping.toData(await this.mapping.ensure(this.prisma, conn.companyId));
      // The hello said Tally does not answer: nothing is leased (its product is unknown), but the head job's attempts still
      // count, as the demo's do, until it is FAILED and the rest waits (queue.service.ts countDownAttempt)
      if (!conn.connectorProduct && !conn.tallyReachable && conn.lastHelloAt) {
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
      // The circuit breaker (0.2.0 3-3): while a job of this company that met Tally away waits to be tried again, it alone is leased, when
      // its backoff is over; the rest wait untouched, using no tries. The other company goes on. A hello or an answer that shows Tally
      // back closes it (queue.service.ts requeueAfterOutage)
      const away = await this.queue.outageHead(this.prisma, conn.companyId, conn.mode);
      if (away) {
        if (!away.nextAttemptAt || away.nextAttemptAt <= now) candidates.push(away);
        continue;
      }
      // The invoice lane first (0.2.0 step 3, TALLY-NUMBERS-AND-IDS section 4): a sale or credit note ready to go is waiting for its
      // number from Tally, so it goes ahead of other work. Only one that is QUEUED: its masters and parents are done (a voucher waiting
      // for them is HELD), by tally_jobs_invoice_next (only QUEUED sales and credit notes, by seq: written in SQL with the index's own
      // predicate as literals, which Prisma's enum parameters cannot prove). Then masters first, then the oldest, as before, by the
      // (companyId, mode, state, lane, seq) index. One row each (index-plans-db)
      const due = { companyId: conn.companyId, mode: conn.mode, state: 'QUEUED' as const, OR: [{ nextAttemptAt: null }, { nextAttemptAt: { lte: now } }] };
      const [invoiceRow] = await this.prisma.$queryRaw<{ id: string }[]>`/* invoice lane */
        SELECT j.id FROM tally_jobs j
         WHERE j."companyId" = ${conn.companyId} AND j.mode = ${conn.mode}::"TallyMode" AND j.state = 'QUEUED' AND j.kind IN ('SALES', 'CREDIT_NOTE')
           AND (j."nextAttemptAt" IS NULL OR j."nextAttemptAt" <= ${now}::timestamptz)
         ORDER BY j.seq LIMIT 1`;
      const next =
        (invoiceRow ? await this.prisma.tallyJob.findFirst({ where: { id: invoiceRow.id, state: 'QUEUED' } }) : null) ??
        (await this.prisma.tallyJob.findFirst({ where: due, orderBy: [{ lane: 'asc' }, { seq: 'asc' }] }));
      if (next) candidates.push(next);
    }
    // At most one candidate a company. A look-up after Tally stopped first (one Tally, read only), then a person's Send next, then the
    // company whose turn it is (0.2.0 3-3, TALLY-NUMBERS-AND-IDS section 6a: the one served longer ago, never served first, so a backlog
    // or a stream of invoices in one book never starves the other), then the invoice lane, masters first and the oldest
    const looked = (j: TallyJob) => j.state === 'HELD';
    const invoice = (j: TallyJob) => INVOICE_KINDS.includes(j.kind as TallyJobKind);
    const turn = new Map(conns.map((c) => [c.companyId, c.turnAt?.getTime() ?? 0]));
    const turnOf = (j: TallyJob) => turn.get(j.companyId) ?? 0;
    candidates.sort((a, b) => Number(looked(b)) - Number(looked(a)) || Number(b.sendNow) - Number(a.sendNow) || turnOf(a) - turnOf(b) || Number(invoice(b)) - Number(invoice(a)) || (a.lane === b.lane ? Number(a.seq - b.seq) : a.lane === 'MASTER' ? -1 : 1));
    for (const c of candidates) {
      // A cancellation is final per REMOTEID (0.2.0 piece 12a, F-c): nothing else for that voucher is sent after one was confirmed or
      // sent, whenever the job was made. The first guard is where it is built (queue.service.ts applyBuild)
      if (c.lane === 'VOUCHER' && c.action !== 'CANCEL' && c.remoteId) {
        const final = await this.queue.finalCancel(this.prisma, c.companyId, c.mode, c.remoteId);
        if (final) {
          await this.queue.refuseAfterCancel(this.prisma, c, final, now);
          continue;
        }
      }
      const attemptId = randomUUID();
      // A change or a cancellation is compared with what Tally holds before it is sent (P4 4.5); a job Tally stopped on is only
      // looked up, whatever else it is. A ledger or item always: a create over one Tally already holds would alter it
      // Queued by moving the sync start back (0.2.0 piece 12): who holds its number is asked first, through the same filtered read as
      // after a refusal; then the usual look-up by our reference. A voucher Tally numbers itself has no number to ask
      const numberFirst = c.numberFirst && c.action === 'CREATE' && c.lane === 'VOUCHER' && !!c.voucherType && !!c.voucherNo;
      const step = c.outcomeUnknown || looked(c) || c.stops > c.stopsSeen || c.lane === 'MASTER' || c.action !== 'CREATE' || numberFirst ? 'LOOKUP' : 'IMPORT';
      // A linked ledger or item is looked up by its GUID first (0.2.0 3-2), then by its name as before
      const guidFirst = step === 'LOOKUP' && c.lane === 'MASTER' && !looked(c) && !!(await this.guidToCheck(this.prisma, c));
      // An ALTER's or CANCEL's plain look-up through its party's ledger when it may (0.2.0 step 7-1c, ledgerFirst), else the whole book.
      // The lease below holds only while the row is as read here (its outcomeUnknown and stops), so the choice fits the job leased
      const plainChange = step === 'LOOKUP' && !looked(c) && c.lane === 'VOUCHER' && (c.action === 'ALTER' || c.action === 'CANCEL');
      const byNumber = step === 'LOOKUP' && numberFirst && !looked(c) ? NUMBER_FIRST : guidFirst ? BY_GUID : plainChange ? await this.firstLookup(this.prisma, c, conns.find((x) => x.companyId === c.companyId) ?? null) : null;
      try {
        // Only as read: a job marked for a lookup meanwhile (a hello naming a journal entry) is taken on the next round. And only
        // while nothing stops its company: paused, held or to be checked since it was read, it stays in line
        const taken = await this.prisma.$executeRaw`/* lease */
          UPDATE tally_jobs j SET state = 'SENDING', step = ${step}::"TallyStep", "lookupBy" = ${byNumber}, "attemptId" = ${attemptId}::uuid, "leasedBy" = ${connector.clientId}, "leasedAt" = ${now}::timestamptz,
                 "leaseExpiresAt" = ${new Date(now.getTime() + LEASE_SECONDS * 1000)}::timestamptz, "sendNow" = false, "heldReason" = NULL
           WHERE j.id = ${c.id}::uuid AND j.state = ${c.state}::"TallyJobState" AND j."outcomeUnknown" = ${c.outcomeUnknown} AND j.stops = ${c.stops}::int AND (${!looked(c)} OR j."errorCode" = 'TALLY_STOPPED_ON_IT')
             AND EXISTS (SELECT 1 FROM tally_connections t WHERE t."companyId" = j."companyId" AND t.status = 'ACTIVE' AND t.mode = j.mode AND t."clientId" = ${connector.clientId}::uuid
                            AND t."heldCode" IS NULL AND t."breakerAt" IS NULL AND t."recheckSince" IS NULL AND t."guidRefused" IS NULL AND (NOT t.paused OR j."sendNow" OR ${looked(c)}))`;
        if (!taken) continue;
      } catch (err) {
        // The partial unique index on leasedBy: this connector took a job at the same moment elsewhere
        if (err instanceof Prisma.PrismaClientKnownRequestError && (err.code === 'P2002' || (err.meta as { code?: string } | undefined)?.code === '23505')) return null;
        throw err;
      }
      // Its company has had its turn: the other one, if it has work, goes next
      await this.prisma.tallyConnection.updateMany({ where: { companyId: c.companyId, mode: c.mode, status: 'ACTIVE', clientId: connector.clientId }, data: { turnAt: now } });
      const job = (await this.prisma.tallyJob.findUnique({ where: { id: c.id } }))!;
      return this.payload(job);
    }
    return null;
  }

  /**
   * The job this connector already holds, again: the same step while its lease runs. A read-back waiting out a backoff (no
   * attempt in hand) gets a fresh attempt of that export once it is due. Nothing else is re-issued here: an expired lease is
   * expireLeases' to settle. An import is never handed out again: whoever asks holds nothing, so the first may have been sent
   * (a journal that was lost, two connectors with one client id) and would be written over what was edited since. It is looked up.
   */
  private async handBack(job: TallyJob, conn: TallyConnection | undefined, now: Date) {
    if (job.nextAttemptAt && job.nextAttemptAt > now) return null;
    // It was about to be sent when Tally stopped, fell silent or went back: the connector that asks holds nothing, so it goes back in line,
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
   * its screen, so "not there" is said only of a date the answer shows to be inside it. Null: the connector cannot ask for them, or none
   * is known yet (a new company): an answer without the voucher then says it is not there.
   */
  private async witnessOf(db: Db | PrismaService, job: TallyJob, conn: TallyConnection | null): Promise<JobWitness | null> {
    const had = job.witness as unknown as JobWitness | null;
    if (had && had.attemptId === job.attemptId) return had;
    if (!conn || !job.attemptId || job.lane !== 'VOUCHER' || !conn.connectorKinds.includes(WITNESS)) return null;
    // A voucher already read is looked for on the date it had in Tally; one never read on the date it was sent with
    const link = await db.tallyVoucherLink.findFirst({ where: { companyId: job.companyId, mode: job.mode, epoch: conn.epoch, ref: job.ref, deleted: false }, select: { date: true } });
    const date = link?.date ?? job.docDate;
    const w = await this.pullRequests.witnesses(db, conn, date, job.ref);
    if (!w.ids.length) return null;
    const witness: JobWitness = { attemptId: job.attemptId, date: fromDbDate(date), ...w };
    await db.tallyJob.updateMany({ where: { id: job.id, attemptId: job.attemptId }, data: { witness: witness as unknown as Prisma.InputJsonValue } });
    return witness;
  }

  /**
   * The Tally id in this epoch of a voucher typed in Tally and brought in, which a direct-entry job acts on (0.2.0 step 4-4): the job's
   * once a look-up found it, else its link's, by the (companyId, mode, ref) index. Null: no link in this epoch (it is asked for by its
   * type and number then).
   */
  private async directMasterId(db: Db | PrismaService, job: TallyJob, conn: Pick<TallyConnection, 'epoch'> | null): Promise<number | null> {
    if (!conn) return null;
    if (job.tallyMasterId != null && job.tallyEpoch === conn.epoch) return Number(job.tallyMasterId);
    const link = await db.tallyVoucherLink.findFirst({ where: { companyId: job.companyId, mode: job.mode, epoch: conn.epoch, ref: job.ref, deleted: false }, select: { masterId: true } });
    return link ? Number(link.masterId) : null;
  }

  /**
   * 0.2.0 step 7-1c (D2-61 change 1): how an ALTER's or CANCEL's pre-change look-up reads Tally. Through its voucher's party ledger
   * (the ledger and MasterID of its link in this epoch, as Tally last showed them) only when ALL hold: (1) the job is not after a lost
   * reply (no reply lost, nothing unknown, Tally never stopped on it); (2) its create read back as exactly one voucher (the CREATE job
   * of its ref is SYNCED or VERIFIED: a second voucher with its reference makes it DRIFT); (3) the voucher has a MasterID in this epoch,
   * the one that create read back. A voucher last read cancelled, or with no party, is in no ledger's index, so it goes by the whole
   * book too. Otherwise the whole book by our reference, as before. Two reads by the (companyId, mode, ref) indexes (index-plans-db).
   */
  private async ledgerFirst(db: Db | PrismaService, job: TallyJob, conn: Pick<TallyConnection, 'epoch'> | null): Promise<{ ledger: string; masterId: number } | { why: string }> {
    if (job.lane !== 'VOUCHER' || (job.action !== 'ALTER' && job.action !== 'CANCEL') || !job.remoteId || isDirectEntry(job.payloadXml) || !conn) return { why: 'not an alteration or cancellation of ours' };
    if (job.outcomeUnknown || job.lostReplies > 0 || job.stops > job.stopsSeen) return { why: 'after a lost reply' };
    const link = await db.tallyVoucherLink.findFirst({ where: { companyId: job.companyId, mode: job.mode, epoch: conn.epoch, ref: job.ref, deleted: false }, select: { masterId: true, remoteId: true, party: true, cancelled: true } });
    if (!link || link.remoteId !== job.remoteId || (job.tallyMasterId != null && job.tallyEpoch === conn.epoch && job.tallyMasterId !== link.masterId)) return { why: 'no MasterID of it in this epoch' };
    const create = await db.tallyJob.findFirst({ where: { companyId: job.companyId, mode: job.mode, ref: job.ref, action: 'CREATE' }, orderBy: { seq: 'desc' }, select: { state: true, tallyMasterId: true, tallyEpoch: true } });
    if (!create || (create.state !== 'SYNCED' && create.state !== 'VERIFIED') || create.tallyEpoch !== conn.epoch || create.tallyMasterId !== link.masterId) return { why: 'its create was not read back as exactly one voucher' };
    if (!link.party) return { why: 'no party ledger as Tally last showed it' };
    if (link.cancelled) return { why: 'cancelled as Tally last showed it (in no ledger)' };
    return { ledger: link.party, masterId: Number(link.masterId) };
  }

  /** The lookupBy an ALTER's or CANCEL's plain pre-change look-up starts with (7-1c): LEDGER_FIRST, else null (the whole book); logged. */
  private async firstLookup(db: Db | PrismaService, job: TallyJob, conn: Pick<TallyConnection, 'epoch'> | null): Promise<string | null> {
    const how = await this.ledgerFirst(db, job, conn);
    // Never the ledger's name in a log line: it can be a client's
    this.logger.log(`Pre-change look-up of job ${job.id} (${job.action}): ${'why' in how ? `over the whole book (${how.why})` : 'through its party’s ledger'}`);
    return 'why' in how ? null : LEDGER_FIRST;
  }

  /** What the connector receives for one step (connector protocol section 4). */
  async payload(job: TallyJob, db: Db | PrismaService = this.prisma) {
    const conn = await db.tallyConnection.findFirst({ where: { companyId: job.companyId, status: 'ACTIVE' } });
    const isMaster = job.lane === 'MASTER';
    // A voucher typed in Tally and brought in, changed in the direct-entry form (0.2.0 step 4-4): it carries no reference of ours, so it
    // is never asked for by one. Looked up by its party's ledger and its Tally id (the job's, else its link's), else by the id alone,
    // else by its type and number; read back as ours are, by the ledger, then by the id
    const direct = !isMaster && isDirectEntry(job.payloadXml);
    const directId = direct ? await this.directMasterId(db, job, conn) : null;
    // A read-back by the party's ledger asks for no witnesses: they are other ledgers' vouchers, so none is kept for its attempt
    const byLedger = readBackByLedger(job);
    const byType = readBackByType(job, conn, directId, direct);
    const directByLedger = direct && directLookupByLedger(job, directId);
    // An ALTER's or CANCEL's look-up through its party's ledger (0.2.0 step 7-1c): by the ledger and MasterID of its link in this epoch,
    // and our reference; no witnesses, as the read-back by the ledger. With no link to read it by now, the whole book (onLookup takes
    // the answer the same way: exactly one voucher, ours, or the whole book with witnesses next)
    const ledgerLink = job.step === 'LOOKUP' && job.lookupBy === LEDGER_FIRST && !isMaster ? await this.ledgerFirst(db, { ...job, outcomeUnknown: false, lostReplies: 0, stops: job.stopsSeen }, conn) : null;
    const ledgerLookup = ledgerLink && !('why' in ledgerLink) ? { kind: 'EXPORT_VOUCHER_BY_LEDGER', params: { ledger: ledgerLink.ledger, masterId: ledgerLink.masterId, remoteId: job.remoteId } } : null;
    const witness = byLedger || byType || directByLedger || job.lookupBy === LEDGER_FIRST ? null : await this.witnessOf(db, job, conn);
    const also = witness ? { witness: witness.ids } : {};
    const company = { name: conn?.tallyCompanyName ?? '', guid: conn?.tallyCompanyGuid ?? null };
    const parsed = !isMaster ? parsedOf({ compareTo: null, payloadXml: job.payloadXml }) : null;
    const masterType = job.payloadXml.startsWith('<STOCKITEM') ? 'STOCKITEM' : 'LEDGER';
    const masterName = isMaster ? safeAttr(job.payloadXml, 'NAME') ?? job.docNo : null;
    const docDate = fromDbDate(job.docDate);
    const directLookup = !direct
      ? null
      : directByLedger
        ? { kind: 'EXPORT_VOUCHER_BY_LEDGER', params: { ledger: job.party, masterId: directId } }
        : directId
          ? { kind: 'EXPORT_VOUCHER_BY_MASTERID', params: { masterId: directId, ...also } }
          : { kind: 'EXPORT_VOUCHER_BY_NUMBER', params: { voucherType: job.voucherType, number: job.voucherNo } };
    const lookup = isMaster
      ? { kind: 'EXPORT_MASTER_BY_NAME', params: { type: masterType, name: masterName } }
      : directLookup ?? { kind: 'EXPORT_VOUCHER_BY_REMOTEID', params: { remoteId: job.remoteId, ...also } };
    // A master id of an older epoch is never used (P4 5.5): the reference is asked instead
    const masterId = direct ? directId : job.tallyMasterId != null && job.tallyEpoch === (conn?.epoch ?? 0) ? Number(job.tallyMasterId) : null;
    // A linked master's GUID, for its look-up by GUID (0.2.0 3-2); by its name when the link is gone meanwhile
    const guid = isMaster && job.step === 'LOOKUP' && job.lookupBy === BY_GUID ? await this.guidToCheck(db, job) : null;
    // A voucher is read back by its party's ledger whenever it has one: Tally's index, far faster than the MasterID filter (T0 6 Dec);
    // by its Tally id (with witnesses) when it has none, or after the ledger's answer did not show it; by our reference without either
    const request =
      job.step === 'IMPORT'
        ? { kind: isMaster ? 'IMPORT_MASTERS' : 'IMPORT_VOUCHERS', xml: importEnvelope(company.name, isMaster ? 'All Masters' : 'Vouchers', job.payloadXml) }
        : byLedger
          ? { kind: 'EXPORT_VOUCHER_BY_LEDGER', params: { ledger: job.party, ...(masterId ? { masterId } : {}), remoteId: job.remoteId } }
          : byType
            ? { kind: BY_TYPE, params: { voucherType: job.voucherType, ...(masterId ? { masterId } : {}), ...(!direct && job.remoteId ? { remoteId: job.remoteId } : {}) } }
          : job.step === 'READ_BACK' && !isMaster && masterId
            ? { kind: 'EXPORT_VOUCHER_BY_MASTERID', params: { masterId, ...also } }
            : job.step === 'LOOKUP' && BY_NUMBER.includes(job.lookupBy) && !isMaster && job.voucherType && job.voucherNo
              ? { kind: 'EXPORT_VOUCHER_BY_NUMBER', params: { voucherType: job.voucherType, number: job.voucherNo } }
              : ledgerLookup
                ? ledgerLookup
              : guid
                ? { kind: 'EXPORT_MASTER_BY_GUID', params: { type: masterType, guid } }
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
      // between the two would be written over without trace. A connector that does not know it sends all the same
      expectCounter: job.step === 'IMPORT' && job.counterSeen != null ? Number(job.counterSeen) : null,
      expect: isMaster ? { type: masterType, name: masterName } : { voucherType: job.voucherType, number: parsed?.number ?? null, date: docDate, remoteId: direct ? null : job.remoteId, masterId },
    };
  }

  // ---------------------------------------------------------------------------
  // POST /tally-connector/jobs/:id/result
  // ---------------------------------------------------------------------------

  async result(connector: RequestConnector, headerCompany: string, jobId: string, body: ResultDto, now = new Date()) {
    const res = await withCompanyLock(this.prisma, headerCompany, async (db) => {
      const job = await db.tallyJob.findFirst({ where: { id: jobId, companyId: headerCompany } });
      if (!job) throw new ConflictException({ error: ERROR_CODES.LEASE_LOST, message: 'This job is not leased to this connector.' });
      if (job.attemptId !== body.attemptId) {
        // The same attempt reported twice gets the same answer and changes nothing
        const seen = await db.tallyAttempt.findFirst({ where: { jobId: job.id, attemptId: body.attemptId }, select: { id: true } });
        if (body.outcome === 'TALLY_STOPPED') {
          const counted = await db.tallyAttempt.findFirst({ where: { jobId: job.id, attemptId: body.attemptId, code: 'TALLY_STOPPED_ON_IT' }, select: { id: true } });
          const conn = counted ? null : await db.tallyConnection.findFirst({ where: { companyId: job.companyId, status: 'ACTIVE', clientId: connector.clientId } });
          if (conn) {
            await this.lateStop(db, job, conn, connector, body, now);
            return this.answer(db, (await db.tallyJob.findUnique({ where: { id: job.id } }))!);
          }
        }
        if (seen) return this.answer(db, job);
        if (job.state !== 'SENDING' || job.leasedBy !== connector.clientId) throw new ConflictException({ error: ERROR_CODES.LEASE_LOST, message: 'This job is not leased to this connector any more.' });
        throw new ConflictException({ error: ERROR_CODES.STALE_ATTEMPT, message: 'This result is for an older attempt.' });
      }
      if (job.state !== 'SENDING' || job.leasedBy !== connector.clientId) throw new ConflictException({ error: ERROR_CODES.LEASE_LOST, message: 'This job is not leased to this connector any more.' });
      // After a crash the connector reports the journal's lookup on the import's attempt (connector protocol section 7)
      const step = body.step === 'LOOKUP' && job.step === 'IMPORT' ? 'LOOKUP' : job.step;
      if (body.step !== step) throw new ConflictException({ error: ERROR_CODES.STALE_ATTEMPT, message: `This attempt is for the ${job.step} step.` });
      // Disabled or paired with another app since the guard ran: the job is no longer this connector's (disable took it back)
      const conn = await db.tallyConnection.findFirst({ where: { companyId: job.companyId, status: 'ACTIVE', clientId: connector.clientId } });
      if (!conn) throw new ConflictException({ error: ERROR_CODES.LEASE_LOST, message: 'This company is no longer paired with this connector.' });
      const mapping = this.mapping.toData(await this.mapping.ensure(db, job.companyId));
      const all = (await this.apply(db, job, conn, mapping, connector, step as 'LOOKUP' | 'IMPORT' | 'READ_BACK', body, now)) === 'ALL';
      // The outcome of a Cancel or Alter, told to its owner in the transaction that settles it (0.2.0 piece 13a, contract 1b)
      await this.outcomes.publishIfDue(db, job.id, now);
      await this.refresh(db, conn, now, (await db.tallyJob.findUnique({ where: { id: job.id } }))!, all);
      return this.answer(db, (await db.tallyJob.findUnique({ where: { id: job.id } }))!);
    }, { wait: true, timeoutMs: 60_000, refuseWhenBusy: true });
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

  private attempt(db: Db, job: TallyJob, connector: RequestConnector, step: string, body: ResultDto, outcome: string, text: string, code: string | null = null) {
    return db.tallyAttempt.create({ data: { jobId: job.id, outcome, code, text: text.slice(0, MAX_TEXT), attemptId: body.attemptId, clientId: connector.clientId, step: step as any, ms: body.ms ?? null } });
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
  private async apply(db: Db, job: TallyJob, conn: TallyConnection, mapping: MappingData, connector: RequestConnector, step: 'LOOKUP' | 'IMPORT' | 'READ_BACK', body: ResultDto, now: Date): Promise<'ALL' | void> {
    const outcome = body.outcome;
    // The company the connector named in the request (0.2.0 piece 12; required from 3-2): Tally's replies do not echo it, so the
    // connector says it. Another company than the connection's is never taken for an answer: a person looks
    if (!sameTallyName(body.company.trim(), conn.tallyCompanyName)) {
      const text = `The connector asked Tally's company "${body.company.trim().slice(0, 100)}" for this, not "${conn.tallyCompanyName}": its answer was not used. Check the companies set in the connector on the Tally PC, then Retry.`;
      await this.toPerson(db, job, step, 'WRONG_COMPANY', text);
      await this.attempt(db, job, connector, step, body, 'REJECTED', text, 'WRONG_COMPANY');
      return;
    }
    // Tally itself stopped while it worked on this (P4 4.2): never sent again by itself
    if (outcome === 'TALLY_STOPPED') return this.onStopped(db, job, conn, connector, step, body, now);
    // The connector, or its PC, was gone while this was being sent, and looked the document up when it was back: a lost reply like a
    // lease that ran out, whatever it found, or a document that takes the PC down each time would be sent again for ever (P4 4.2)
    const afterCrash = step === 'LOOKUP' && job.step === 'IMPORT';
    if (afterCrash) {
      job = { ...job, lostReplies: job.lostReplies + 1 };
      await db.tallyJob.update({ where: { id: job.id }, data: { lostReplies: job.lostReplies } });
    }
    // Something changed in Tally since our look-up: nothing was sent, and it is looked up again (P4 4.5)
    if (outcome === 'MOVED') {
      if (step !== 'IMPORT') throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'MOVED answers an import.' });
      await this.attempt(db, job, connector, step, body, 'NOT_SENT', 'Something was changed in Tally since it was looked up: nothing was sent, it is looked up again.', 'MOVED');
      // Not after a lost reply: through its party's ledger again when it may (0.2.0 step 7-1c)
      await this.nextStep(db, job, 'LOOKUP', now, { movedTries: job.movedTries + 1, counterSeen: null, lookupBy: job.lane === 'VOUCHER' && (job.action === 'ALTER' || job.action === 'CANCEL') ? await this.firstLookup(db, job, conn) : null });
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
      await this.attempt(db, job, connector, step, body, 'NOT_SENT', 'Tally’s backup is running: back in line, no retry used.', 'BACKUP_WINDOW');
      return 'ALL';
    }
    // Tally has another company loaded: straight to a person, never retried by itself. The connection holds until a hello finds
    // the paired company open; a read-back or lookup already reached Tally, so a retry looks up first
    if (outcome === 'WRONG_COMPANY') {
      const text = `Tally has another company loaded, not ${conn.tallyCompanyName}${body.connectorError?.trim() ? ` (${body.connectorError.trim()})` : ''}. Open it in Tally, then Retry.`;
      await db.tallyConnection.update({ where: { id: conn.id }, data: { wrongCompany: true, companyOpen: false } });
      await this.toPerson(db, job, step, 'WRONG_COMPANY', text);
      await this.attempt(db, job, connector, step, body, 'REJECTED', text, 'WRONG_COMPANY');
      return;
    }
    // Tally's export of this voucher is over the upload limit: a person decides (it was imported when this is the read-back)
    if (outcome === 'EXPORT_TOO_LARGE') {
      if (step === 'IMPORT') throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'EXPORT_TOO_LARGE answers a lookup or read-back, not an import.' });
      const text = `Tally’s answer held one object over 5 MB, or could not be cut into parts, so the ${step === 'READ_BACK' ? 'read-back' : 'lookup'} could not be made.`;
      await this.toPerson(db, job, step, 'EXPORT_TOO_LARGE', text);
      await this.attempt(db, job, connector, step, body, 'REJECTED', text, 'EXPORT_TOO_LARGE');
      return;
    }
    // Tally away: the head job retries with backoff (2, 4, 8, 16 s, up to 5, then FAILED); the rest of the queue waits
    if (isDownCode(outcome)) {
      const code = outcome as TallyErrorCode;
      const text = (body.connectorError?.trim() || (code === 'TALLY_DOWN' ? 'Tally does not answer on the server PC.' : code === 'COMPANY_NOT_OPEN' ? `${conn.tallyCompanyName} is not open in Tally.` : 'Tally did not answer in time. Whether it saved the voucher is unknown.')).slice(0, MAX_TEXT);
      if (code === 'TALLY_DOWN') await db.tallyConnection.update({ where: { id: conn.id }, data: { tallyReachable: false, companyOpen: false } });
      if (code === 'COMPANY_NOT_OPEN') await db.tallyConnection.update({ where: { id: conn.id }, data: { companyOpen: false } });
      // No answer from a Tally that is there: counted, then a person. It is never put back in line as an outage is
      if (code === 'NO_REPLY') {
        if (step === 'READ_BACK') return this.readBackMissing(db, job, connector, body, now, text, 'NO_REPLY');
        const lost = afterCrash ? job.lostReplies : job.lostReplies + 1;
        if (lost > MAX_LOST_REPLIES) return this.lostTooOften(db, { ...job, lostReplies: lost }, connector, step, body);
        await this.queue.retryLater(db, job, code, text, now, { outcomeUnknown: true, attemptId: body.attemptId, clientId: connector.clientId, step, ms: body.ms ?? null, lostReplies: lost });
        return;
      }
      // The company was closed before the read-back: back in line, to be looked up, so the connector's one slot is free for the other company
      if (step === 'READ_BACK' && code === 'COMPANY_NOT_OPEN') {
        await this.queue.retryLater(db, job, code, text, now, { outcomeUnknown: true, attemptId: body.attemptId, clientId: connector.clientId, step, ms: body.ms ?? null });
        return;
      }
      if (step === 'READ_BACK') {
        // Its ids are known: it is never imported again, only the read-back is tried again. Tally away uses none of the
        // read-back's tries and none of the import's attempts; it waits the longest step of the backoff, as the rest of the
        // queue waits behind it anyway
        const wait = backoffSeconds(MAX_ATTEMPTS - 1);
        await this.readBackLater(db, job, now, wait, { errorCode: code, errorText: text });
        await this.attempt(db, job, connector, step, body, 'RETRY', `Read-back: ${text} Next try in ${wait} seconds.`, code);
        return;
      }
      await this.queue.retryLater(db, job, code, text, now, {
        outcomeUnknown: step === 'LOOKUP' || job.outcomeUnknown, attemptId: body.attemptId, clientId: connector.clientId, step, ms: body.ms ?? null,
      });
      return;
    }
    if (outcome === 'REFUSED_BY_CONNECTOR') {
      // The ledger read of a look-up refused (a ledger name the connector will not send): the whole book, as before 7-1c
      if (step === 'LOOKUP' && job.lookupBy === LEDGER_FIRST) return this.ledgerFallback(db, job, connector, body, now, `the connector refused that read (${(body.connectorError?.trim() || 'no reason given').slice(0, 120)})`);
      const text = `The connector refused the request: ${body.connectorError?.trim() || 'no reason given'}.`;
      await this.toPerson(db, job, step, 'REFUSED_BY_CONNECTOR', text);
      await this.attempt(db, job, connector, step, body, 'REJECTED', text, 'REFUSED_BY_CONNECTOR');
      return;
    }
    // Tally answered: it is there, so anything that failed only because it was away goes back in line
    await db.tallyConnection.update({ where: { id: conn.id }, data: { tallyReachable: true, companyOpen: true } });
    const requeued = (await this.queue.requeueAfterOutage(db, job.companyId, job.mode, now)) > 0;
    await this.answered(db, job, conn, mapping, connector, step, body, now);
    return requeued ? 'ALL' : undefined;
  }

  /** Tally answered: an import's reply, or an export. */
  private async answered(db: Db, job: TallyJob, conn: TallyConnection, mapping: MappingData, connector: RequestConnector, step: 'LOOKUP' | 'IMPORT' | 'READ_BACK', body: ResultDto, now: Date): Promise<void> {
    if (body.outcome === 'REPLIED') {
      if (step !== 'IMPORT') throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'REPLIED answers an import; a lookup or read-back is EXPORTED.' });
      return this.onImportReply(db, job, conn, connector, body, now);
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
      // tried again like one that found nothing yet; a look-up is a person's, and any Retry looks it up first. A look-up through the
      // party's ledger goes on over the whole book first (0.2.0 step 7-1c: Tally refuses a ledger renamed there since)
      if (step === 'LOOKUP' && job.lookupBy === LEDGER_FIRST) return this.ledgerFallback(db, job, connector, body, now, `Tally gave no usable answer (${problem ?? 'unreadable'})`);
      if (step === 'READ_BACK') return this.readBackMissing(db, job, connector, body, now, problem ?? undefined);
      const text = `It could not be looked up in Tally, so it was not sent. ${problem}`;
      await this.toPerson(db, job, step, 'TALLY_ERROR', text);
      await this.attempt(db, job, connector, step, body, 'REJECTED', text.slice(0, MAX_TEXT), 'TALLY_ERROR');
      return;
    }
    if (exp.company && exp.company !== conn.tallyCompanyName) {
      const text = `The export came from ${exp.company}, not ${conn.tallyCompanyName}.`;
      await this.toPerson(db, job, step, 'TALLY_ERROR', text);
      await this.attempt(db, job, connector, step, body, 'REJECTED', text, 'TALLY_ERROR');
      return;
    }
    // A lookup by our reference that answers a voucher without it has the wrong shape: not "found", and not "not there" (fault F19)
    // A voucher typed in Tally that a direct-entry job acts on has no reference of ours: never asked for by one (0.2.0 step 4-4)
    // A look-up through the party's ledger (7-1c) is judged in onLookup: anything but exactly one voucher, ours, goes on over the whole book
    const byReference = job.lane === 'VOUCHER' && !isDirectEntry(job.payloadXml) && (step === 'LOOKUP' ? !BY_NUMBER.includes(job.lookupBy) && job.lookupBy !== LEDGER_FIRST : true);
    const bare = byReference && exp.vouchers.some((v) => !v.remoteId && (step === 'LOOKUP' || (v.masterId != null && BigInt(v.masterId) === job.tallyMasterId)));
    if (bare) {
      const text = 'Tally’s answer held a voucher of the app without its reference, so it was not used.';
      await this.toPerson(db, job, step, 'EXPORT_SHAPE', text);
      await this.attempt(db, job, connector, step, body, 'REJECTED', text, 'EXPORT_SHAPE');
      return;
    }
    if (job.lane === 'VOUCHER') await this.pullRequests.shown(db, conn, exp.shown);
    return step === 'LOOKUP' ? this.onLookup(db, job, conn, connector, body, exp, now) : this.onReadBack(db, job, conn, mapping, connector, body, exp, now);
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
  private async notShown(db: Db, job: TallyJob, conn: TallyConnection, connector: RequestConnector, step: 'LOOKUP' | 'READ_BACK', body: ResultDto, exp: Answer, now: Date): Promise<void> {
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
    await this.attempt(db, job, connector, step, body, 'RETRY', text, 'PERIOD_NOT_SHOWN');
  }

  /** No reply, or a crash, for the third time: a document that takes Tally's PC down each time is never sent again by itself. */
  private async lostTooOften(db: Db, job: TallyJob, connector: RequestConnector, step: 'LOOKUP' | 'IMPORT', body: ResultDto): Promise<void> {
    const text = 'No answer came for this for the third time. Whether Tally holds it is unknown: look in Tally first. A Retry looks it up before anything is sent.';
    await this.toPerson(db, { ...job, outcomeUnknown: true }, step, 'NO_REPLY', text);
    await db.tallyJob.update({ where: { id: job.id }, data: { lostReplies: job.lostReplies } });
    await this.attempt(db, job, connector, step, body, 'REJECTED', text, 'NO_REPLY');
  }

  /**
   * A stop reported after the step was taken back (the server could not be reached while Tally worked): it counts all the same. A
   * job waiting in line is held and looked up once, as onStopped; one in hand again is only looked up from now on; one that is
   * done stays as it is.
   */
  private async lateStop(db: Db, job: TallyJob, conn: TallyConnection, connector: RequestConnector, body: ResultDto, now: Date): Promise<void> {
    if (WAITING_STATES.includes(job.state as TallyJobState)) return this.onStopped(db, job, conn, connector, body.step, body, now);
    if (job.state === 'SENDING') await db.tallyJob.update({ where: { id: job.id }, data: { stops: job.stops + 1, outcomeUnknown: true } });
    await this.attempt(db, job, connector, body.step, body, 'RETRY', 'Tally stopped while this was with it, and this was reported late.', 'TALLY_STOPPED_ON_IT');
    await db.tallyConnection.update({ where: { id: conn.id }, data: { tallyReachable: false, companyOpen: false } });
    await this.stopped(db, conn, now);
  }

  /**
   * Tally stopped (a crash, or a window that froze it) while it worked on this step (fault F13). The first time, the job is held
   * and looked up once when Tally is back, read only; not found, or a second stop, is a person's. The rest of the queue goes on,
   * and its series waits at it. Two stops in half an hour on one connector trip the breaker for all its companies.
   */
  private async onStopped(db: Db, job: TallyJob, conn: TallyConnection, connector: RequestConnector, step: 'LOOKUP' | 'IMPORT' | 'READ_BACK', body: ResultDto, now: Date) {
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
    await this.attempt(db, job, connector, step, body, unanswered === 1 ? 'RETRY' : 'REJECTED', unanswered === 1 ? `${text} Held: it is looked up when Tally is back.` : `${text} It stopped Tally before: it waits for a person.`, 'TALLY_STOPPED_ON_IT');
    await db.tallyConnection.update({ where: { id: conn.id }, data: { tallyReachable: false, companyOpen: false } });
    await this.stopped(db, conn, now);
  }

  /** One stop of this connector's Tally, and the breaker when it is the second in half an hour across its companies. */
  private async stopped(db: Db, conn: TallyConnection, now: Date) {
    await db.tallyConnection.update({ where: { id: conn.id }, data: { stopTimes: [...(conn.stopTimes ?? []), now].slice(-KEEP_STOPS) } });
    if (!conn.clientId) return this.counter.mustCheck(db, conn, now);
    const all = await db.tallyConnection.findMany({ where: { clientId: conn.clientId, status: 'ACTIVE' }, orderBy: { companyId: 'asc' }, take: 10 });
    // One Tally holds every company of this connector: whatever it confirmed just before, for any of them, may be lost
    for (const c of all) await this.counter.mustCheck(db, c, now);
    const since = now.getTime() - STOP_WINDOW_MS;
    // A resume starts the count again: the stops a person has looked at are not counted twice
    const recent = all.flatMap((c) => c.stopTimes ?? []).filter((t) => t.getTime() > since).sort((a, b) => a.getTime() - b.getTime());
    if (recent.length < STOPS_TO_BREAK) return;
    const reason = `Tally stopped ${recent.length} times in 30 minutes with a request of this connector in hand. Nothing is sent or read until someone has looked at Tally and resumed it.`;
    for (const c of all) {
      const res = await db.tallyConnection.updateMany({ where: { id: c.id, breakerAt: null }, data: { breakerAt: now, breakerReason: reason } });
      if (res.count) await this.alerts.paused(db, c, 'TALLY_STOPPED_TWICE', now, recent);
    }
  }

  private async onImportReply(db: Db, job: TallyJob, conn: TallyConnection, connector: RequestConnector, body: ResultDto, now: Date) {
    const r = readImportReply(body.tallyReply);
    await db.tallyConnection.update({ where: { id: conn.id }, data: { lastSendAt: now } });
    if (!r.ok && r.exceptions > 0) {
      // A data exception (0.2.0 3-2): Tally may have kept the voucher hidden from normal collections (TALLY-DATA-CHECK test 8), and a
      // refused duplicate number answers one too (F3). Never a plain refusal: a voucher is looked up (by the number sent, else by our
      // reference) and only then told; a master goes to a person, never sent again blind
      if (job.lane === 'VOUCHER') {
        await this.attempt(db, job, connector, 'IMPORT', body, 'RETRY', `${r.text} Looking it up${job.voucherNo ? ' by its number' : ' by its reference'}.`, 'TALLY_EXCEPTION');
        await this.nextStep(db, job, 'LOOKUP', now, { outcomeUnknown: true, lookupBy: job.voucherNo ? EXCEPTION_NUMBER : EXCEPTION_REF, errorCode: null, errorText: null,
          // The ledger or item Tally said it lacks is kept for the person it goes to when the look-up does not find the voucher
          problem: r.missing && r.name ? ({ kind: 'RENAMED', id: r.name, name: r.name, lacks: r.missing } satisfies ProblemSubject) : Prisma.DbNull,
        });
        return;
      }
      const text = `${r.text} Tally may have kept this ledger or item hidden as a data exception: check Tally’s data exceptions (Display More Reports > Exception Reports) before trying again.`;
      await this.toPerson(db, { ...job, outcomeUnknown: true }, 'IMPORT', 'TALLY_EXCEPTION', text);
      await this.attempt(db, job, connector, 'IMPORT', body, 'REJECTED', text, 'TALLY_EXCEPTION');
      return;
    }
    if (!r.ok && r.noReason && job.lane === 'VOUCHER') {
      // A refused duplicate number says nothing more (fault F3): who holds the number is asked, then told. With no number of
      // ours, our reference is asked
      await this.attempt(db, job, connector, 'IMPORT', body, 'RETRY', 'Tally refused it without a reason: looking up who holds its number.', 'TALLY_ERROR');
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
      // A cancellation Tally refused and that changed nothing never reached the voucher: it is not final (F-c)
      if (job.action === 'CANCEL' && job.cancelSentAt && refusedCleanly(body.tallyReply)) await db.tallyJob.update({ where: { id: job.id }, data: { cancelSentAt: null } });
      await this.attempt(db, job, connector, 'IMPORT', body, 'REJECTED', text, code);
      return;
    }
    const verb = r.outcome === 'CREATED' ? 'created' : r.outcome === 'ALTERED' ? 'altered' : 'cancelled';
    // Tally answers a cancellation with ALTERED 1 (TALLY-DATA-CHECK 6a): its counters never confirm one, the read-back does (F-a)
    const did = job.action === 'CANCEL' && r.outcome !== 'CREATED'
      ? `Tally answered the cancellation (${verb}${r.ids.masterId ? `, id ${r.ids.masterId}` : ''}): done only when the read-back shows it cancelled.`
      : `Tally ${verb} it${r.ids.masterId ? ` (id ${r.ids.masterId})` : ''}.`;
    // Not what was asked: a voucher it already held was written over, or a second one was made. Never plain success: a person
    // looks, and Retry looks it up first, so nothing is sent again when it is there
    const wrong = (job.action === 'CREATE' && r.outcome !== 'CREATED') || (job.action !== 'CREATE' && r.outcome === 'CREATED');
    // Except our own data exception: Tally keeps a voucher it refused that way hidden under our reference, no look-up finds it, and the
    // corrected create completes it with ALTERED 1 (TALLY-DATA-CHECK "Data exceptions"; staging, 16 Dec 2026). The read-back proves it
    const completed = wrong && job.lane === 'VOUCHER' && job.action === 'CREATE' && r.outcome === 'ALTERED'
      && !!(await db.tallyAttempt.findFirst({ where: { jobId: job.id, step: 'IMPORT', code: 'TALLY_EXCEPTION' }, select: { id: true } }));
    if (wrong && !completed) {
      const text = job.action === 'CREATE' ? `${did} It was to make a new one: one that was there already was written over.` : `${did} It was to change the one it holds: there may be two now.`;
      await this.toPerson(db, { ...job, outcomeUnknown: true }, 'IMPORT', 'WRONG_ACTION', text);
      await db.tallyJob.update({ where: { id: job.id }, data: { ...(r.ids.masterId && job.action === 'CREATE' ? { tallyMasterId: BigInt(r.ids.masterId), tallyEpoch: conn.epoch } : {}) } });
      await this.attempt(db, job, connector, 'IMPORT', body, r.outcome, text, 'WRONG_ACTION');
      return;
    }
    await this.attempt(db, job, connector, 'IMPORT', body, r.outcome, completed ? `${did} It completed the copy Tally had kept hidden when it refused this document: no other voucher was changed.` : did);
    await this.nextStep(db, job, 'READ_BACK', now, {
      attempts: job.attempts + 1, outcomeUnknown: false, errorCode: null, errorText: null, movedTries: 0, counterSeen: null,
      ...(r.ids.masterId ? { tallyMasterId: BigInt(r.ids.masterId), tallyEpoch: conn.epoch } : {}),
      ...(r.ids.alterId ? { tallyAlterId: BigInt(r.ids.alterId) } : {}),
      ...(r.ids.guid ? { tallyGuid: r.ids.guid } : {}),
    });
    // A master's change number is of Tally's other counter
    if (job.lane === 'VOUCHER') await this.reconcile.ownChanges(db, conn, [r.ids.alterId]);
  }

  /**
   * The number was entered in Tally directly and left out of the app with a note: what can actually be done (demo simReceive). 0.2.0
   * step 5-1: only a voucher of the job's financial year, as a number is used once a year in a series.
   */
  private async leftOut(db: Db, job: TallyJob): Promise<string | null> {
    if (!job.voucherType || !job.voucherNo) return null;
    const year = financialYearOf(fromDbDate(job.docDate));
    const settled = await db.tallyDifference.findFirst({ where: { companyId: job.companyId, mode: job.mode, kind: 'DIRECT', state: 'RESOLVED', voucherType: job.voucherType, number: job.voucherNo, date: { gte: toDbDate(year.start), lte: toDbDate(year.end) } }, select: { id: true } });
    return settled ? `Tally already has ${job.voucherType} number ${job.voucherNo}, entered there directly and left out of the app with a note.` : null;
  }

  /**
   * Our voucher in an export (P4 5.6): by our reference. By Tally's id only in this epoch, and only when its reference, or its
   * type, number and date, agree: 'OTHER' when another voucher holds the id. Type, number and date alone never make it ours. A voucher
   * typed in Tally that a direct-entry job acts on (0.2.0 step 4-4) carries no reference of ours: by its Tally id (`directId`) with no
   * reference and its type and number agreeing (its date is Tally's, which the change may move), else, asked by type and number, the one
   * voucher with no reference that has them in the job's financial year (0.2.0 step 5-1: a number is used once a year, so the same
   * number of another year is another voucher).
   */
  private findOurs(job: TallyJob, conn: TallyConnection, exp: Answer, directId: number | null = null): ExportedVoucher | 'OTHER' | null {
    if (isDirectEntry(job.payloadXml)) {
      const sent = parsedOf({ compareTo: null, payloadXml: job.payloadXml });
      const named = (v: ExportedVoucher) => !v.remoteId && !!sent && sameTallyName(v.parsed.voucherType, job.voucherType ?? sent.voucherType) && v.parsed.number === (job.voucherNo ?? sent.number);
      if (directId != null) {
        const byId = exp.vouchers.find((v) => v.masterId === directId);
        if (!byId) return null;
        return named(byId) ? byId : 'OTHER';
      }
      const fy = financialYearOf(fromDbDate(job.docDate)).label;
      const all = exp.vouchers.filter((v) => named(v) && financialYearOf(v.parsed.date).label === fy);
      return all.length === 1 ? all[0] : all.length > 1 ? 'OTHER' : null;
    }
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
  private async notOurs(db: Db, job: TallyJob, connector: RequestConnector, step: 'LOOKUP' | 'READ_BACK', body: ResultDto) {
    const text = 'Tally holds another voucher under the id it gave for this one. It may have been restored from a backup.';
    await this.toPerson(db, job, step, 'IDENTITY_MISMATCH', text);
    await this.attempt(db, job, connector, step, body, 'REJECTED', text, 'IDENTITY_MISMATCH');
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
  private async stopsHere(db: Db, job: TallyJob, conn: TallyConnection, connector: RequestConnector, body: ResultDto): Promise<boolean> {
    const fresh = await db.tallyConnection.findUnique({ where: { id: conn.id } });
    if (!fresh?.heldCode && !fresh?.breakerAt && !fresh?.recheckSince) return false;
    await db.tallyJob.update({ where: { id: job.id }, data: { state: 'QUEUED', outcomeUnknown: true, lookupBy: null, leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, nextAttemptAt: null, sendNow: false } });
    await this.attempt(db, job, connector, 'LOOKUP', body, 'NOT_SENT', 'Sending stopped for this company: back in line, not sent.');
    return true;
  }

  /**
   * Never twice (business logic section 8): a lost reply is looked up by the ERP reference before anything is sent again, and a
   * change or a cancellation is compared with what was last agreed before it is sent at all (P4 4.5).
   */
  private async onLookup(db: Db, job: TallyJob, conn: TallyConnection, connector: RequestConnector, body: ResultDto, exp: Answer, now: Date) {
    const poison = job.stops > job.stopsSeen;
    if (job.lane === 'MASTER' && job.lookupBy === BY_GUID) return this.onMasterByGuid(db, job, connector, body, exp, now);
    if (job.lane === 'MASTER') return this.onMasterLookup(db, job, conn, connector, body, exp, poison, now);
    if (job.lookupBy === NUMBER_FIRST) return this.onNumberFirst(db, job, conn, connector, body, exp, now);
    if (AFTER_REFUSAL.includes(job.lookupBy)) return this.onRefused(db, job, conn, connector, body, exp, now);
    // 0.2.0 step 7-1c (D2-61 change 1): a look-up through the party's ledger is taken only when it shows exactly one voucher, ours by
    // reference and by the MasterID of its link in this epoch. Nothing, two, or another id is never concluded from (the ledger sees only
    // its own vouchers, and carries no witnesses): the whole book by our reference next, as before. The checks below are the same
    let via = 'over the whole book';
    if (job.lookupBy === LEDGER_FIRST) {
      const link = await db.tallyVoucherLink.findFirst({ where: { companyId: job.companyId, mode: job.mode, epoch: conn.epoch, ref: job.ref, deleted: false }, select: { masterId: true } });
      const mine = exp.vouchers.filter((v) => !!job.remoteId && v.remoteId === job.remoteId);
      const one = exp.vouchers.length === 1 && mine.length === 1 && !!link && mine[0].masterId != null && BigInt(mine[0].masterId) === link.masterId;
      if (!one) {
        const why = !exp.vouchers.length ? 'not found among its party’s vouchers' : mine.length > 1 ? `${mine.length} vouchers with its reference there` : `not exactly one voucher of it there (${exp.vouchers.length} shown, ${mine.length} with its reference)`;
        return this.ledgerFallback(db, job, connector, body, now, why, !exp.vouchers.length ? 'nothing found' : mine.length > 1 ? 'more than one with its reference' : 'not exactly one, ours');
      }
      via = 'through its party’s ledger';
      this.logger.log(`Pre-change look-up of job ${job.id} (${job.action}): found through its party’s ledger`);
    }
    const directId = isDirectEntry(job.payloadXml) ? await this.directMasterId(db, job, conn) : null;
    const found = this.findOurs(job, conn, exp, directId);
    if (found === 'OTHER') return this.notOurs(db, job, connector, 'LOOKUP', body);
    if (!found && isDirectEntry(job.payloadXml) && directLookupByLedger(job, directId)) {
      // Not in its party's ledger: cancelled there (a cancelled voucher has no ledger lines), renamed or moved. Never concluded from that
      // read, which carries no witnesses: looked up by its Tally id with witnesses next, as a read-back is (0.2.0 step 4-4)
      await this.attempt(db, job, connector, 'LOOKUP', body, 'RETRY', 'Not found among its party’s vouchers: looked up by its Tally id next.');
      await this.nextStep(db, job, 'LOOKUP', now, { lookupBy: BY_MASTERID });
      return;
    }
    if (!found) {
      if (this.unproven(exp)) return this.notShown(db, job, conn, connector, 'LOOKUP', body, exp, now);
      if (job.action !== 'CREATE') {
        const text = `Tally no longer has this voucher, so it cannot be ${job.action === 'CANCEL' ? 'cancelled' : 'altered'}. It may have been deleted there.`;
        await this.toPerson(db, job, 'LOOKUP', 'VOUCHER_MISSING', text);
        await this.attempt(db, job, connector, 'LOOKUP', body, 'REJECTED', text, 'VOUCHER_MISSING');
        return;
      }
      // Cancelled in the app while its reply was lost, and Tally does not hold it: withdrawn with its cancel, nothing sent (D-N10)
      if (await this.withdrawUnsent(db, job, connector, body, now)) return;
      if (poison) return this.poisoned(db, job, connector, body);
      if (job.lostReplies > MAX_LOST_REPLIES) return this.lostTooOften(db, job, connector, 'LOOKUP', body);
      if (await this.stopsHere(db, job, conn, connector, body)) return;
      await this.attempt(db, job, connector, 'LOOKUP', body, 'NOT_SENT', 'Not in Tally (looked up by ERP reference): it is sent now.');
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
      await this.attempt(db, job, connector, 'LOOKUP', body, 'FOUND_ALREADY', 'Already in Tally (found by ERP reference): not posted again.');
      await this.nextStep(db, job, 'READ_BACK', now, { outcomeUnknown: false, errorCode: null, errorText: null, ...ids });
      return;
    }
    if (poison) return this.poisoned(db, job, connector, body);
    // Compared with what was last agreed: an edit made in Tally is never overwritten by a change that did not know of it. One that
    // made it what is about to be sent loses nothing
    const agreed = await this.lastAgreed(db, job, conn);
    // Compared where the answer carries it: a limited fetch never reads as "changed"
    const lawSame = agreed.sent ? !statutoryDiffs(agreed.sent, found.parsed.statutory, agreed).length : sameStatutory(agreed.parsed?.statutory, found.parsed.statutory);
    const same = isTarget || (!!agreed.parsed && agreed.cancelled === found.cancelled && (found.cancelled || (sameVoucher(agreed.parsed, found.parsed) && lawSame)));
    if (!same) return this.changedInTally(db, job, conn, connector, body, found, agreed.parsed, now);
    // F-e (0.2.0 piece 12a): Tally's change number of the voucher, read by this filtered look-up, must still be the one our last read-back
    // saw. Equal content is not enough: Tally takes an alteration made on an older version without a word (TALLY-DATA-CHECK 6b). None
    // recorded: a person first, never sent blind
    const since = await this.changedSinceRead(db, job, conn, found);
    if (since) return this.changedInTally(db, job, conn, connector, body, found, agreed.parsed, now, since);
    // F-d (0.2.0 piece 13a): not cancelled while Tally holds another voucher set against its bill, as Tally has the voucher now (a
    // receipt typed there counts). A person's; Retry looks it up and checks again
    if (job.action === 'CANCEL' && SET_AGAINST_KINDS.includes(job.kind)) {
      const other = await this.queue.setAgainst(db, conn, { ref: job.ref, remoteId: job.remoteId, masterId: found.masterId != null ? BigInt(found.masterId) : null }, found.parsed);
      if (other) {
        const text = setAgainstText(other);
        await this.toPerson(db, job, 'LOOKUP', 'SET_AGAINST', text);
        await this.attempt(db, job, connector, 'LOOKUP', body, 'REJECTED', text, 'SET_AGAINST');
        return;
      }
    }
    if (job.lostReplies > MAX_LOST_REPLIES) return this.lostTooOften(db, job, connector, 'LOOKUP', body);
    if (await this.stopsHere(db, job, conn, connector, body)) return;
    await this.attempt(db, job, connector, 'LOOKUP', body, 'NOT_SENT', `In Tally as last agreed (looked up ${via}): the change is sent now.`);
    // Its change number now: the alteration is confirmed only when Tally's is higher afterwards. A cancellation is final from here (F-c)
    await this.nextStep(db, job, 'IMPORT', now, {
      outcomeUnknown: false, ...ids, alterIdBefore: found.alterId != null ? BigInt(found.alterId) : null, counterSeen: this.counterToSendBy(job, body), ...(job.action === 'CANCEL' ? { cancelSentAt: now } : {}),
    });
  }

  /**
   * 0.2.0 step 7-1c: the look-up through the party's ledger said nothing usable; looked up over the whole book by our reference next,
   * with witnesses, on the same lease (nothing sent, no attempt of the job's used). `logWhy` never names a ledger.
   */
  private async ledgerFallback(db: Db, job: TallyJob, connector: RequestConnector, body: ResultDto, now: Date, why: string, logWhy = 'no usable answer') {
    this.logger.log(`Pre-change look-up of job ${job.id} (${job.action}): through its party’s ledger, ${logWhy}; over the whole book next`);
    await this.attempt(db, job, connector, 'LOOKUP', body, 'RETRY', `Looked up through its party’s ledger: ${why}. Looked up over the whole book next.`);
    await this.nextStep(db, job, 'LOOKUP', now, { lookupBy: null });
  }

  /**
   * F-e (0.2.0 piece 12a): why an ALTER or CANCEL may not go on this look-up, or null. The link of the voucher in this epoch holds the
   * change number of our last read-back (readBackAlterId; a bring-in, or a person's accept, resolve or re-send, set it too). Another
   * number now, or none recorded, is a person's.
   */
  private async changedSinceRead(db: Db, job: TallyJob, conn: TallyConnection, found: ExportedVoucher): Promise<string | null> {
    const link = found.masterId != null ? await db.tallyVoucherLink.findUnique({ where: { companyId_mode_epoch_masterId: { companyId: job.companyId, mode: job.mode, epoch: conn.epoch, masterId: BigInt(found.masterId) } }, select: { readBackAlterId: true } }) : null;
    const seen = link?.readBackAlterId ?? null;
    if (seen == null) return 'No read-back of this voucher is recorded since Tally last changed it, so a change made there cannot be ruled out: the app’s change waits and is never sent blind. See Differences.';
    if (found.alterId == null || BigInt(found.alterId) !== seen) return `Changed in Tally since our last read of it (its change number is ${found.alterId ?? 'not shown'}, it was ${seen}): the app’s change waits. See Differences.`;
    return null;
  }

  /**
   * A CREATE looked up after a lost reply, not in Tally (proved: the answer shows its date), whose document was cancelled meanwhile:
   * its CANCEL waits behind it. Both are withdrawn (D-N10), so nothing is sent and then cancelled; the number is never used.
   */
  private async withdrawUnsent(db: Db, job: TallyJob, connector: RequestConnector, body: ResultDto, now: Date): Promise<boolean> {
    if (job.action !== 'CREATE') return false;
    const cancel = await db.tallyJob.findFirst({ where: { companyId: job.companyId, mode: job.mode, ref: job.ref, action: 'CANCEL', state: { in: ['QUEUED', 'HELD'] } }, orderBy: { seq: 'desc' }, select: { id: true, docDate: true } });
    if (!cancel) return false;
    const text = 'Not in Tally (looked up by ERP reference), and cancelled in the app meanwhile: withdrawn, nothing goes to Tally.';
    await db.tallyJob.update({
      where: { id: job.id },
      data: { state: 'WITHDRAWN', outcomeUnknown: false, lookupBy: null, leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, nextAttemptAt: null, sendNow: false, heldReason: null, errorCode: null, errorText: null },
    });
    await this.attempt(db, job, connector, 'LOOKUP', body, 'WITHDRAWN', text);
    // Its owner applies the cancel now: nothing of it is in Tally (0.2.0 piece 13a)
    await this.outcomes.withdrawn(db, job, now);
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
   * Masters by GUID (0.2.0 step 3, TALLY-NUMBERS-AND-IDS section 5): why the master Tally holds under this job's name is not ours, or
   * null when it is. Ours: linked to this ref by its GUID (tally_master_links); or the one a person chose to link (Retry, masterCheck.link);
   * or, for a CREATE whose import was handed out and its reply lost, the one that holds exactly what was sent; or, for an ALTER of a
   * master never linked yet (one from before the pairing, known by its name), any not linked to another of ours. A GUID linked to
   * another ref is never ours; a same-named master found before our own create is a person's. One without a GUID cannot be told.
   */
  private async notOurMaster(db: Db, job: TallyJob, found: ExportedMaster): Promise<string | null> {
    const what = found.type === 'STOCKITEM' ? 'stock item' : 'ledger';
    if (!found.guid) return `Tally's ${what} "${found.name}" was read without its Tally id, so whether it is this one cannot be told.`;
    const [link, holder] = await Promise.all([
      db.tallyMasterLink.findUnique({ where: { companyId_mode_ref: { companyId: job.companyId, mode: job.mode, ref: job.ref } } }),
      db.tallyMasterLink.findUnique({ where: { companyId_mode_guid: { companyId: job.companyId, mode: job.mode, guid: found.guid } } }),
    ]);
    if (holder && holder.ref !== job.ref) return `Tally's ${what} "${found.name}" is linked to another master of the app, so it is not taken for this one.`;
    const check = (job.masterCheck ?? null) as MasterCheck | null;
    // The one a person chose to link comes first (0.2.0 3-2): a master made again in Tally gets a new GUID, and their Retry links it
    if (check?.link === found.guid) return null;
    // A link whose GUID Tally no longer has, once a person chose to look it up by its name (MASTER_NOT_IN_TALLY): as one never linked
    if (link && check?.guidGone !== link.guid) return link.guid === found.guid ? null : `Tally's ${what} "${found.name}" is not the one linked to this master (its Tally id differs): it may have been renamed or made again there.`;
    if (job.action !== 'CREATE') return null;
    const sent = sentValues(job.payloadXml);
    if (job.outcomeUnknown && sent && !readBackDiffs(sent.type, sent.values, found.values).length) return null;
    return `Tally already has a ${what} named "${found.name}" that is not linked to this one, so it is not taken over by its name alone.`;
  }

  /**
   * The GUID a linked master is looked up by before it is pushed (0.2.0 3-2), or null: no link (by its name, as before), or the link a
   * person chose to look past because Tally no longer has its GUID (MASTER_NOT_IN_TALLY, masterCheck.guidGone). By the link's key.
   */
  private async guidToCheck(db: Db | PrismaService, job: Pick<TallyJob, 'companyId' | 'mode' | 'ref' | 'masterCheck'>): Promise<string | null> {
    const link = await db.tallyMasterLink.findUnique({ where: { companyId_mode_ref: { companyId: job.companyId, mode: job.mode, ref: job.ref } }, select: { guid: true } });
    if (!link) return null;
    return ((job.masterCheck ?? null) as MasterCheck | null)?.guidGone === link.guid ? null : link.guid;
  }

  /**
   * A linked master looked up by its GUID (0.2.0 3-2). Tally's name compared with the name last agreed (the link's), not the job's: an
   * ALTER of ours may itself rename. The same: the by-name look-up follows, with all its checks. Already our new name: the link takes it,
   * and the same. Another name (renamed in Tally): a person's, never renamed by itself on either side. Not found: deleted or made again
   * there, a person's. Vouchers are not looked up so per push: a voucher naming a renamed ledger is refused by Tally with its line error.
   */
  private async onMasterByGuid(db: Db, job: TallyJob, connector: RequestConnector, body: ResultDto, exp: Answer, now: Date) {
    const where = { companyId_mode_ref: { companyId: job.companyId, mode: job.mode, ref: job.ref } };
    const link = await db.tallyMasterLink.findUnique({ where });
    const type = job.payloadXml.startsWith('<STOCKITEM') ? 'STOCKITEM' : 'LEDGER';
    const what = type === 'STOCKITEM' ? 'stock item' : 'ledger';
    const ours = safeAttr(job.payloadXml, 'NAME') ?? job.docNo;
    if (!link) {
      await this.attempt(db, job, connector, 'LOOKUP', body, 'NOT_SENT', 'No longer linked by its Tally id: looked up by its name next.');
      await this.nextStep(db, job, 'LOOKUP', now);
      return;
    }
    const held = exp.masters.find((m) => m.type === type && m.guid === link.guid);
    if (!held) {
      const text = `Tally no longer has the ${what} linked to this one by its Tally id (last named "${link.name}"): it was deleted there, or made again. Check it in Tally, then Retry: it is looked up by its name.`;
      await this.toPerson(db, job, 'LOOKUP', 'MASTER_NOT_IN_TALLY', text);
      await this.attempt(db, job, connector, 'LOOKUP', body, 'REJECTED', text.slice(0, MAX_TEXT), 'MASTER_NOT_IN_TALLY');
      return;
    }
    if (!sameTallyName(held.name, link.name) && !sameTallyName(held.name, ours)) {
      const text = `Tally's ${what} linked to this one by its Tally id is now named "${held.name}", not "${link.name}": it was renamed in Tally. Rename it back in Tally, or give this one that name in the app, then Retry.`;
      const subject = MASTER_SUBJECT[job.kind as TallyJobKind];
      await this.toPerson(db, job, 'LOOKUP', 'MASTER_RENAMED_IN_TALLY', text, subject ? { kind: subject, id: job.docId, name: ours } : Prisma.DbNull);
      await db.tallyJob.update({ where: { id: job.id }, data: { masterCheck: { ...((job.masterCheck ?? {}) as MasterCheck), seenName: held.name } as unknown as Prisma.InputJsonValue } });
      await this.attempt(db, job, connector, 'LOOKUP', body, 'REJECTED', text.slice(0, MAX_TEXT), 'MASTER_RENAMED_IN_TALLY');
      return;
    }
    // Tally already holds our new name (renamed there as in the app): the name agreed is that one now
    const renamed = !sameTallyName(held.name, link.name);
    if (renamed) await db.tallyMasterLink.update({ where, data: { name: held.name } });
    await this.attempt(db, job, connector, 'LOOKUP', body, 'NOT_SENT', `Found in Tally by its Tally id${renamed ? `, already under its new name "${held.name}"` : ''}: looked up by its name next.`.slice(0, MAX_TEXT));
    await this.nextStep(db, job, 'LOOKUP', now);
  }

  /** A same-named master that is not ours (notOurMaster): a person's, with what was seen, so Retry can link it and Fix can rename ours. */
  private async masterNameTaken(db: Db, job: TallyJob, connector: RequestConnector, body: ResultDto, found: ExportedMaster, why: string) {
    const text = `${why} Check it in Tally: if it is the same, Retry links it; if not, Fix gives this one another name.`;
    const subject = MASTER_SUBJECT[job.kind as TallyJobKind];
    const name = safeAttr(job.payloadXml, 'NAME') ?? job.docNo;
    await this.toPerson(db, job, 'LOOKUP', 'MASTER_NAME_TAKEN', text, subject ? { kind: subject, id: job.docId, name } : Prisma.DbNull);
    await db.tallyJob.update({ where: { id: job.id }, data: { masterCheck: { ...((job.masterCheck ?? {}) as MasterCheck), link: undefined, seenGuid: found.guid ?? undefined } as unknown as Prisma.InputJsonValue } });
    await this.attempt(db, job, connector, 'LOOKUP', body, 'REJECTED', text.slice(0, MAX_TEXT), 'MASTER_NAME_TAKEN');
  }

  /**
   * After a master's read-back (0.2.0 step 3): its link by GUID, stored or brought up to date (MasterID, name). By the person who chose
   * it when a Retry linked it, else system. The GUID belongs to this ref alone: the lookup refused one linked to another. A new link, or
   * another GUID than the one linked, is announced once (master.linked, 0.2.0 3-2) in this transaction; a refresh of the name or the
   * MasterID is not.
   */
  /**
   * A ledger or item read back is in Tally's list of names at once (0.2.0 step 5-5), with its Tally id, so pre-flight and the setup find it
   * before the next list or read by change number; another name of the same id (it was renamed) goes. The next whole list replaces it.
   */
  private async nameHeld(db: Db, job: TallyJob, held: ExportedMaster, now: Date) {
    const key = { companyId: job.companyId, type: held.type, name: held.name };
    const data = { parent: held.parent, guid: held.guid, runId: job.id, seenAt: now };
    await db.tallyMasterName.upsert({ where: { companyId_type_name: key }, create: { ...key, ...data }, update: data });
    if (held.guid) await db.tallyMasterName.deleteMany({ where: { companyId: job.companyId, type: held.type, guid: held.guid, name: { not: held.name } } });
  }

  private async linkMaster(db: Db, job: TallyJob, held: ExportedMaster, now: Date) {
    if (!held.guid) return;
    const check = (job.masterCheck ?? null) as MasterCheck | null;
    const where = { companyId_mode_ref: { companyId: job.companyId, mode: job.mode, ref: job.ref } };
    const before = await db.tallyMasterLink.findUnique({ where, select: { guid: true } });
    const data = { guid: held.guid, masterId: held.masterId != null ? BigInt(held.masterId) : null, name: held.name, linkedAt: now };
    const linkedBy = check?.link === held.guid ? check.linkBy ?? 'person' : 'system';
    // A GUID that changes is linked by whoever made it this one now, as a new link is
    const link = await db.tallyMasterLink.upsert({
      where,
      create: { companyId: job.companyId, mode: job.mode, ref: job.ref, ...data, linkedBy },
      update: before && before.guid !== held.guid ? { ...data, linkedBy } : data,
    });
    if (!before || before.guid !== held.guid) await this.outcomes.masterLinked(db, job, { ...link, previousGuid: before?.guid ?? null }, now);
  }

  /**
   * A ledger or item before it is sent. A create Tally already holds is not sent, and read back. An alteration is compared with what
   * was last agreed on (domain/masters.ts): a value someone set in Tally since is never written over without a person.
   */
  private async onMasterLookup(db: Db, job: TallyJob, conn: TallyConnection, connector: RequestConnector, body: ResultDto, exp: Answer, poison: boolean, now: Date) {
    const found = this.masterIn(job, exp);
    const ids = found ? { ...(found.masterId ? { tallyMasterId: BigInt(found.masterId), tallyEpoch: conn.epoch } : {}) } : {};
    // Masters by GUID (0.2.0 step 3): a master of that name is ours only by its GUID, never by the name alone
    const taken = found ? await this.notOurMaster(db, job, found) : null;
    if (taken) return this.masterNameTaken(db, job, connector, body, found!, taken);
    if (found && job.action === 'CREATE') {
      await this.attempt(db, job, connector, 'LOOKUP', body, 'FOUND_ALREADY', 'Already in Tally, ours by its Tally id: not created again.');
      await this.nextStep(db, job, 'READ_BACK', now, { outcomeUnknown: false, ...ids });
      return;
    }
    if (!found && job.action !== 'CREATE') {
      // Renamed or deleted in Tally: an alteration of a name it does not hold would make a second one
      const name = safeAttr(job.payloadXml, 'NAME') ?? job.docNo;
      const code: TallyErrorCode = job.payloadXml.startsWith('<STOCKITEM') ? 'UNKNOWN_ITEM' : 'UNKNOWN_LEDGER';
      const text = `Tally has no ${code === 'UNKNOWN_ITEM' ? 'stock item' : 'ledger'} named "${name}", so it cannot be altered. It may have been renamed there.`;
      await this.toPerson(db, job, 'LOOKUP', code, text, { kind: 'RENAMED', id: name, name });
      await this.attempt(db, job, connector, 'LOOKUP', body, 'REJECTED', text, code);
      return;
    }
    const sent = sentValues(job.payloadXml);
    if (found && sent) {
      const before = job.outcomeUnknown && job.tallyEpoch === conn.epoch ? job.alterIdBefore : null;
      const landed = before != null && found.alterId != null && BigInt(found.alterId) > before && !readBackDiffs(sent.type, sent.values, found.values).length;
      if (landed) {
        await this.attempt(db, job, connector, 'LOOKUP', body, 'FOUND_ALREADY', 'Already changed in Tally: not sent again.');
        await this.nextStep(db, job, 'READ_BACK', now, { outcomeUnknown: false, ...ids });
        return;
      }
    }
    if (poison) return this.poisoned(db, job, connector, body);
    if (found && sent) {
      const check = (job.masterCheck ?? null) as MasterCheck | null;
      const agreed = check?.over ?? (await this.reconcile.lastAgreedMaster(db, job)) ?? check?.fallback ?? null;
      const diffs = changedSince(sent.type, sent.values, agreed, found.values);
      if (diffs.length) {
        const text = `Changed in Tally since it was last agreed on. ${diffText(diffs)}.`;
        await this.toPerson(db, job, 'LOOKUP', 'MASTER_CHANGED', text);
        await db.tallyJob.update({ where: { id: job.id }, data: { masterCheck: { ...(check ?? {}), over: undefined, seen: found.values, diffs } as unknown as Prisma.InputJsonValue } });
        await this.attempt(db, job, connector, 'LOOKUP', body, 'REJECTED', text.slice(0, MAX_TEXT), 'MASTER_CHANGED');
        return;
      }
    }
    if (job.lostReplies > MAX_LOST_REPLIES) return this.lostTooOften(db, job, connector, 'LOOKUP', body);
    if (await this.stopsHere(db, job, conn, connector, body)) return;
    await this.attempt(db, job, connector, 'LOOKUP', body, 'NOT_SENT', found ? 'In Tally as last agreed: the change is sent now.' : 'Not in Tally: it is sent now.');
    await this.nextStep(db, job, 'IMPORT', now, { outcomeUnknown: false, ...ids, alterIdBefore: found?.alterId != null ? BigInt(found.alterId) : null, counterSeen: this.counterToSendBy(job, body) });
  }

  /** Looked up after Tally stopped on it, and not there: a person decides, whatever its tries. It is never sent again by itself. */
  private async poisoned(db: Db, job: TallyJob, connector: RequestConnector, body: ResultDto) {
    const text = `Tally stopped while this was sent, and ${job.action === 'CREATE' ? 'does not hold it' : 'does not hold the change'}. It is not sent again by itself.`;
    await this.toPerson(db, job, 'LOOKUP', 'TALLY_STOPPED_ON_IT', text);
    await this.attempt(db, job, connector, 'LOOKUP', body, 'REJECTED', text, 'TALLY_STOPPED_ON_IT');
  }

  /**
   * Tally's version is not what was last agreed (fault F2): the app's change waits, held, and both versions go to a person with
   * it. Nothing is sent. Settling the difference releases or replaces the change (differences.service.ts).
   */
  private async changedInTally(db: Db, job: TallyJob, conn: TallyConnection, connector: RequestConnector, body: ResultDto, found: ExportedVoucher, agreed: ParsedVoucher | null, now: Date, why?: string) {
    const text = why ?? 'Changed in Tally since the app and Tally last agreed: the app’s change waits. See Differences.';
    const memo = await this.reconcile.memoTypes(db, job.companyId);
    const { link } = await this.reconcile.confirmed(db, conn, ownedBy(job), found, now, memo);
    await db.tallyJob.update({
      where: { id: job.id },
      data: {
        state: 'HELD', errorCode: 'CHANGED_IN_TALLY', errorText: text, heldReason: text, outcomeUnknown: false, lookupBy: null, leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, nextAttemptAt: null, sendNow: false,
      },
    });
    await this.attempt(db, job, connector, 'LOOKUP', body, 'REJECTED', text, 'CHANGED_IN_TALLY');
    // Judged by the job last agreed on, so the difference shows that version beside Tally's and the change that waits
    const judged = await this.reconcile.lastConfirmed(db, conn, job.ref, job.id);
    if (judged && judged.state !== 'DRIFT') await db.tallyJob.updateMany({ where: { id: judged.id, state: judged.state }, data: { state: 'DRIFT' } });
    const s = judged ? statutoryOfJob(judged) : null;
    const law = s && !(judged!.action === 'CANCEL' && !judged!.compareTo) ? statutoryDiffs(s.sent, found.parsed.statutory, s) : [];
    if (link) await this.reconcile.raise(db, conn, link, 'EDITED', judged ?? job, 'LOOKUP', found.parsed, now, { agreed, waitingJobId: job.id, statutory: law });
  }

  /**
   * A data exception whose words named the ledger or item Tally lacks (16 Dec 2026, round trip point 16: TallyPrime answers a voucher to a
   * renamed ledger so, with EXCEPTIONS 1 and no ERRORS): a person's, with that name, so Fix mapping can give the one Tally holds. Tally may
   * still have kept it hidden, so the outcome stays unknown: what goes next is looked up first. False: the exception named none.
   */
  private async lackedName(db: Db, job: TallyJob, connector: RequestConnector, body: ResultDto, found: string): Promise<boolean> {
    const kept = (job.problem ?? null) as unknown as ProblemSubject | null;
    if (!kept?.lacks) return false;
    const what = kept.lacks === 'UNKNOWN_ITEM' ? 'stock item' : 'ledger';
    const text = `Tally has no ${what} named "${maskDigits(kept.name)}": it was renamed or deleted there. Nothing was counted as done: ${found}. Give the name Tally holds (Fix mapping and retry). If it stays refused, look in Tally’s data exceptions (Display More Reports > Exception Reports).`;
    await this.toPerson(db, { ...job, outcomeUnknown: true }, 'LOOKUP', kept.lacks, text, { kind: kept.kind, id: kept.id, name: kept.name });
    await this.attempt(db, job, connector, 'LOOKUP', body, 'REJECTED', text.slice(0, MAX_TEXT), kept.lacks);
    return true;
  }

  /**
   * Tally refused an import without saying why (fault F3), or answered it with a data exception (0.2.0 3-2). Ours under the number:
   * it is there, so it is read back (a change it refused is a person's, after a data exception too: the voucher found does not say
   * the change is in it). Another's: named. Nothing: a person, and after a data exception Tally may hold it hidden.
   */
  private async onRefused(db: Db, job: TallyJob, conn: TallyConnection, connector: RequestConnector, body: ResultDto, exp: Answer, now: Date) {
    const exception = job.lookupBy === EXCEPTION_NUMBER || job.lookupBy === EXCEPTION_REF;
    // A voucher typed in Tally (direct entry, 0.2.0 step 4-4) is ours by its Tally id, or its type and number, never by a reference
    const direct = isDirectEntry(job.payloadXml);
    const mine = direct ? this.findOurs(job, conn, exp, await this.directMasterId(db, job, conn)) : null;
    const ours = direct ? (mine && mine !== 'OTHER' ? mine : undefined) : job.remoteId ? exp.vouchers.find((v) => v.remoteId === job.remoteId) : undefined;
    // A change it refused is a person's, whatever Tally holds: equal content does not say that the change is in it
    if (ours && (job.action === 'CREATE' || (job.action === 'CANCEL' && ours.cancelled))) {
      await this.attempt(db, job, connector, 'LOOKUP', body, 'FOUND_ALREADY', 'Already in Tally under its number and reference: not posted again.');
      await this.nextStep(db, job, 'READ_BACK', now, { outcomeUnknown: false, ...(ours.masterId ? { tallyMasterId: BigInt(ours.masterId), tallyEpoch: conn.epoch } : {}), ...(ours.alterId ? { tallyAlterId: BigInt(ours.alterId) } : {}) });
      return;
    }
    if (ours && exception) {
      if (await this.lackedName(db, job, connector, body, 'the voucher is in Tally, but this change may not be in it')) return;
      // A change answered with a data exception: the voucher is there, the change may not be (or half made). Never counted done
      const text = 'Tally answered the change with a data exception: the voucher is in Tally but the change may not be. Check Tally’s data exceptions (Display More Reports > Exception Reports) and the voucher before trying again.';
      await this.toPerson(db, { ...job, outcomeUnknown: true }, 'LOOKUP', 'TALLY_EXCEPTION', text);
      await this.attempt(db, job, connector, 'LOOKUP', body, 'REJECTED', text, 'TALLY_EXCEPTION');
      return;
    }
    const docDate = fromDbDate(job.docDate);
    const holders = ours ? [] : exp.vouchers.filter((v) => sameTallyName(v.parsed.voucherType, job.voucherType) && !!job.voucherNo && v.parsed.number === job.voucherNo);
    // A number is used once a year in a series: only the holder of the same financial year (0.2.0 step 5-1; the same number of
    // another year is another voucher and never named as the clash)
    const fy = financialYearOf(docDate).label;
    const holder = holders.find((v) => financialYearOf(v.parsed.date).label === fy);
    if (!ours && !holder && (job.lookupBy === 'NUMBER' || job.lookupBy === EXCEPTION_NUMBER) && job.remoteId) {
      // A reference Tally already holds is refused the same way (no line error): ours under another number is asked for next
      await this.attempt(db, job, connector, 'LOOKUP', body, 'RETRY', 'Nobody holds its number: looking it up by its reference.', exception ? 'TALLY_EXCEPTION' : 'TALLY_ERROR');
      await this.nextStep(db, job, 'LOOKUP', now, { outcomeUnknown: true, lookupBy: exception ? EXCEPTION_REF : 'REFUSED', errorCode: null, errorText: null });
      return;
    }
    if (exception && !holder) {
      if (await this.lackedName(db, job, connector, body, 'the voucher was not found in Tally by a normal read')) return;
      // Not found by a normal read after a data exception: Tally may hold it hidden (TALLY-DATA-CHECK test 8). Never sent again
      // blind: a person checks Tally's data exceptions first, and its Retry looks it up again
      const text = 'Tally answered with a data exception and the voucher was not found by a normal read: check Tally’s data exceptions (Display More Reports > Exception Reports) before trying again.';
      await this.toPerson(db, { ...job, outcomeUnknown: true }, 'LOOKUP', 'TALLY_EXCEPTION', text);
      await this.attempt(db, job, connector, 'LOOKUP', body, 'REJECTED', text, 'TALLY_EXCEPTION');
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
    // A cancellation Tally refused, its voucher shown not cancelled: it never reached it, so it is not final (F-c)
    await db.tallyJob.update({ where: { id: job.id }, data: { outcomeUnknown: false, ...(job.action === 'CANCEL' && ours && !ours.cancelled ? { cancelSentAt: null } : {}) } });
    await this.toPerson(db, { ...job, outcomeUnknown: false, tallyMasterId: job.action === 'CREATE' ? null : job.tallyMasterId }, 'IMPORT', code, text);
    await this.attempt(db, job, connector, 'LOOKUP', body, 'REJECTED', text, code);
  }

  /**
   * A CREATE queued by moving the sync start back, looked up by its number first (0.2.0 piece 12): a voucher typed in Tally while the
   * document was outside the sync start has no reference of ours, so only its number finds it. Ours under it: read back, never posted
   * twice. Another voucher holding the number in the same financial year: a person decides (link it, or resolve with a note). Nobody:
   * the usual look-up by our reference follows, then the import.
   */
  private async onNumberFirst(db: Db, job: TallyJob, conn: TallyConnection, connector: RequestConnector, body: ResultDto, exp: Answer, now: Date) {
    const ours = job.remoteId ? exp.vouchers.find((v) => v.remoteId === job.remoteId) : undefined;
    if (ours) {
      await this.attempt(db, job, connector, 'LOOKUP', body, 'FOUND_ALREADY', 'Already in Tally under its number and reference: not posted again.');
      await this.nextStep(db, job, 'READ_BACK', now, { outcomeUnknown: false, numberFirst: false, ...(ours.masterId ? { tallyMasterId: BigInt(ours.masterId), tallyEpoch: conn.epoch } : {}), ...(ours.alterId ? { tallyAlterId: BigInt(ours.alterId) } : {}) });
      return;
    }
    const fy = financialYearOf(fromDbDate(job.docDate)).label;
    const holder = exp.vouchers.find((v) => sameTallyName(v.parsed.voucherType, job.voucherType) && !!job.voucherNo && v.parsed.number === job.voucherNo && financialYearOf(v.parsed.date).label === fy);
    if (holder) {
      const whose = !holder.remoteId ? 'typed in Tally, with no reference' : (await this.reconcile.ourReferences(db, conn, [holder.remoteId])).size ? 'sent by the app for another document' : 'with a reference that is not the app’s';
      const text = `Tally already has ${holder.parsed.voucherType} number ${holder.parsed.number} of ${holder.parsed.date}, ${whose}. This document was queued when the sync start was moved back, so it may have been entered in Tally meanwhile: it was not posted. Link it, or resolve it with a note.`;
      await db.tallyJob.update({ where: { id: job.id }, data: { numberFirst: false } });
      // Nothing of ours reached Tally on this job unless an earlier reply was lost
      const held = job.outcomeUnknown ? job : { ...job, outcomeUnknown: false, tallyMasterId: null };
      await this.toPerson(db, held, job.outcomeUnknown ? 'LOOKUP' : 'IMPORT', 'DUPLICATE_NUMBER', text);
      await this.attempt(db, job, connector, 'LOOKUP', body, 'REJECTED', text.slice(0, MAX_TEXT), 'DUPLICATE_NUMBER');
      return;
    }
    await this.attempt(db, job, connector, 'LOOKUP', body, 'NOT_SENT', 'Nobody in Tally holds its number: looked up by its reference next.');
    await this.nextStep(db, job, 'LOOKUP', now, { numberFirst: false });
  }

  /** Done means no errors in the reply and a read-back that matches what was sent (business logic section 9). */
  private async onReadBack(db: Db, job: TallyJob, conn: TallyConnection, mapping: MappingData, connector: RequestConnector, body: ResultDto, exp: Answer, now: Date) {
    if (job.lane === 'MASTER') {
      const held = this.masterIn(job, exp);
      if (!held) return this.readBackMissing(db, job, connector, body, now);
      const sent = sentValues(job.payloadXml);
      if (job.action === 'ALTER' && held.alterId != null && job.alterIdBefore != null && BigInt(held.alterId) <= job.alterIdBefore) {
        const text = 'Tally answered that it took the change, but this ledger or item has not changed there since it was looked up: the change was not applied.';
        await this.toPerson(db, job, 'READ_BACK', 'NOT_APPLIED', text);
        await this.attempt(db, job, connector, 'READ_BACK', body, 'REJECTED', text, 'NOT_APPLIED');
        return;
      }
      const diffs = sent ? readBackDiffs(sent.type, sent.values, held.values) : [];
      if (diffs.length) {
        const text = `Read back from Tally with other values than were sent. ${diffText(diffs)}.`;
        await this.toPerson(db, job, 'READ_BACK', 'MASTER_DIFFERS', text);
        await db.tallyJob.update({ where: { id: job.id }, data: { masterCheck: { ...((job.masterCheck ?? {}) as MasterCheck), over: undefined, seen: held.values, diffs } as unknown as Prisma.InputJsonValue } });
        await this.attempt(db, job, connector, 'READ_BACK', body, 'REJECTED', text.slice(0, MAX_TEXT), 'MASTER_DIFFERS');
        return;
      }
      // Linked by its GUID from now on (0.2.0 step 3): a later look-up takes no same-named master for it
      await this.linkMaster(db, job, held, now);
      // Its change number of the master counter is ours, so it sets off no read by change number; and its name is known at once (0.2.0 step 5-5)
      await this.reconcile.ownMasterChanges(db, conn, [held.alterId]);
      await this.nameHeld(db, job, held, now);
      await this.synced(db, job, connector, body, now, 'Read back from Tally: it is there, with what was sent.');
      await this.afterMaster(db, job, mapping);
      return;
    }
    const found = this.findOurs(job, conn, exp, isDirectEntry(job.payloadXml) ? await this.directMasterId(db, job, conn) : null);
    if (found === 'OTHER') return this.notOurs(db, job, connector, 'READ_BACK', body);
    const direct = isDirectEntry(job.payloadXml);
    if (!found && (readBackByLedger(job) || readBackByType(job, conn, direct ? await this.directMasterId(db, job, conn) : null, direct))) {
      // Not in its party's ledger, or its type's vouchers (renamed or moved there, or not shown): never concluded from that read, which
      // carries no witnesses. Read back by its Tally id with witnesses next, as before 3-2, and by that from now on for this job
      await this.attempt(db, job, connector, 'READ_BACK', body, 'RETRY', job.party ? 'Not found among its party’s vouchers: read back by its Tally id next.' : 'Not found among its voucher type’s vouchers: read back by its Tally id next.');
      await this.nextStep(db, job, 'READ_BACK', now, { lookupBy: BY_MASTERID });
      return;
    }
    if (!found) return this.unproven(exp) ? this.notShown(db, job, conn, connector, 'READ_BACK', body, exp, now) : this.readBackMissing(db, job, connector, body, now);
    const expected = parsedOf(job);
    // An alteration is confirmed only when Tally changed the voucher since our own look-up: the same number means it was not applied,
    // whatever the content says (what is compared can be all there before it)
    if (job.action === 'ALTER' && (found.alterId == null || job.alterIdBefore == null || BigInt(found.alterId) <= job.alterIdBefore)) {
      const text = 'Tally answered that it took the change, but the voucher has not changed there since it was looked up: the change was not applied.';
      await this.toPerson(db, job, 'READ_BACK', 'NOT_APPLIED', text);
      await this.attempt(db, job, connector, 'READ_BACK', body, 'REJECTED', text, 'NOT_APPLIED');
      return;
    }
    // F-a (0.2.0 piece 12a): a cancellation is done only when the read-back shows the voucher cancelled; Tally's reply (ALTERED 1) never
    // says it. Not shown: read back again with backoff like a voucher not found, then a person; never confirmed, never a difference
    if (job.action === 'CANCEL' && !found.cancelled) return this.cancelNotShown(db, job, connector, body, now);
    const memo = await this.reconcile.memoTypes(db, job.companyId);
    const { link, twice, mark } = await this.reconcile.confirmed(db, conn, ownedBy(job), found, now, memo);
    // 0.2.0 step 3: our own voucher's number is stored and announced at once (voucher.numbered), whatever else this read-back finds; it
    // waits for no audit, pull or person (section 6b). Not while a second voucher carries the reference: which one is ours is a person's
    if (job.action === 'CREATE' && !twice && found.parsed.number) {
      const given = { number: found.parsed.number, voucherType: found.parsed.voucherType, date: found.parsed.date, masterId: found.masterId, alterId: found.alterId, guid: found.guid, epoch: conn.epoch };
      // Another voucher of ours had this number: read again now, as Tally gives a number again only once that one was deleted
      if (!(await this.outcomes.numbered(db, job, given, now))) await this.pullRequests.askRecheck(db, conn, await this.outcomes.holdersToCheck(db, job, given, now));
    }
    // F-e: the change number this read-back saw, what the next ALTER or CANCEL is compared with at its look-up
    if (link && found.alterId != null) await db.tallyVoucherLink.update({ where: { id: link.id }, data: { readBackAlterId: BigInt(found.alterId) } });
    const ids = { ...(found.masterId ? { tallyMasterId: BigInt(found.masterId), tallyEpoch: conn.epoch } : {}), ...(found.alterId ? { tallyAlterId: BigInt(found.alterId) } : {}), ...(found.guid ? { tallyGuid: found.guid } : {}) };
    const said = statutoryOfJob(job);
    // The IRN and e-way bill that were sent are part of "read back identical": one the answer does not show is not confirmed
    const law = job.action === 'CANCEL' ? [] : statutoryDiffs(said.sent, found.parsed.statutory, { readBack: true, whole: said.whole });
    const matches = !twice && !mark && (job.action === 'CANCEL' ? found.cancelled : !found.cancelled && !!expected && sameVoucher(expected, found.parsed) && !law.length);
    if (matches) return this.synced(db, job, connector, body, now, 'Read back from Tally: it matches what was sent.', ids);
    // A read-back that differs is put in front of a person (README decision 12)
    await db.tallyJob.update({ where: { id: job.id }, data: { ...ids, state: 'DRIFT', syncedAt: now, leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null, lookupBy: null, errorCode: null, errorText: null, overTally: Prisma.DbNull } });
    await this.attempt(db, job, connector, 'READ_BACK', body, 'READ_BACK', twice ? 'Read back from Tally: another voucher carries the same reference. See Differences.' : law.length ? `Read back from Tally: ${law.map((x) => x.label).join(', ')} not as sent. See Differences.` : 'Read back from Tally: it differs from what was sent. See Differences.');
    if (link) await this.reconcile.raise(db, conn, link, twice ? 'SAME_REFERENCE' : 'EDITED', job, 'READ_BACK', found.parsed, now, twice ? {} : { statutory: law });
    if (job.action === 'CREATE') await this.queue.advanceSeriesFast(db, job.companyId, job.mode, job.seriesKey, job.seriesFy);
  }

  /**
   * A read-back answered without the voucher: tried again with backoff, 5 tries in all, counted in readBackTries so the
   * import's own attempts never use them up; then a person, and any Retry looks it up first (toPerson).
   */
  private async readBackMissing(db: Db, job: TallyJob, connector: RequestConnector, body: ResultDto, now: Date, problem?: string, why: TallyErrorCode = 'TALLY_ERROR') {
    const tries = job.readBackTries + 1;
    if (tries >= MAX_ATTEMPTS) {
      const text = problem ? `Tally accepted it, but it could not be read back. ${problem}` : 'Tally accepted it, but it cannot be found when read back. It may have been deleted there.';
      const code = problem ? why : 'VOUCHER_MISSING';
      await this.toPerson(db, job, 'READ_BACK', code, text);
      await this.attempt(db, job, connector, 'READ_BACK', body, 'REJECTED', text.slice(0, MAX_TEXT), code);
      return;
    }
    const wait = backoffSeconds(tries);
    await this.readBackLater(db, job, now, wait, { readBackTries: tries });
    await this.attempt(db, job, connector, 'READ_BACK', body, 'RETRY', `Read-back ${tries} of ${MAX_ATTEMPTS} ${problem ? `was not answered (${problem})` : 'found nothing yet'}. Next try in ${wait} seconds.`.slice(0, MAX_TEXT));
  }

  /**
   * F-a (0.2.0 piece 12a): a cancellation read back with the voucher not cancelled. Tried again like a read-back that found nothing, 5
   * tries in all (readBackTries); then a person, CANCEL_NOT_CONFIRMED, and Retry looks it up first (toPerson). It stays final (F-c).
   */
  private async cancelNotShown(db: Db, job: TallyJob, connector: RequestConnector, body: ResultDto, now: Date) {
    const tries = job.readBackTries + 1;
    if (tries >= MAX_ATTEMPTS) {
      const text = `Tally answered the cancellation without an error, but ${MAX_ATTEMPTS} read-backs show the voucher not cancelled. It is not taken as done.`;
      await this.toPerson(db, job, 'READ_BACK', 'CANCEL_NOT_CONFIRMED', text);
      await this.attempt(db, job, connector, 'READ_BACK', body, 'REJECTED', text, 'CANCEL_NOT_CONFIRMED');
      return;
    }
    const wait = backoffSeconds(tries);
    await this.readBackLater(db, job, now, wait, { readBackTries: tries });
    await this.attempt(db, job, connector, 'READ_BACK', body, 'RETRY', `Read-back ${tries} of ${MAX_ATTEMPTS}: the voucher is not shown cancelled yet. Next try in ${wait} seconds.`);
  }

  /**
   * The read-back is tried again after `wait` seconds on the same lease: no attempt in hand until then (handBack gives a new
   * one), and the lease runs to the try plus a step's lease, so the wait itself is never taken for a lost reply.
   */
  private async readBackLater(db: Db, job: TallyJob, now: Date, wait: number, extra: Prisma.TallyJobUpdateInput) {
    const due = new Date(now.getTime() + wait * 1000);
    await db.tallyJob.update({ where: { id: job.id }, data: { ...extra, attemptId: null, nextAttemptAt: due, leaseExpiresAt: new Date(due.getTime() + LEASE_SECONDS * 1000) } });
  }

  private async synced(db: Db, job: TallyJob, connector: RequestConnector, body: ResultDto, now: Date, text: string, ids: Prisma.TallyJobUpdateInput = {}) {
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
    await this.attempt(db, job, connector, 'READ_BACK', body, 'READ_BACK', text);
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
   * Leases waiting exports to this connector for 10 minutes, the most urgent first (look-ups, then single reads, then lists), the
   * oldest of each first. Reads go on while the queue is paused, and stop with the breaker. A lease that ran out with no answer is a
   * read that timed out: its kind is marked suspect first and nothing of it is handed out again by itself (0.2.0 step 5-4).
   */
  async readRequests(connector: RequestConnector, companiesParam: string | undefined, limit = 5, now = new Date()) {
    const asked = companiesParam ? companiesParam.split(',').map((c) => c.trim()).filter(Boolean) : connector.companies;
    // A company loaded with another GUID than the one learned is read nothing (0.2.0 piece 12)
    const conns = (await this.pairedConnections(connector, asked)).filter((c) => !c.guidRefused);
    const byCompany = new Map(conns.map((c) => [c.companyId, c]));
    if (!conns.length || conns.some((c) => c.breakerAt)) return { requests: [] };
    const take = Math.min(Math.max(limit, 1), 20);
    await this.pullRequests.lateReads(this.prisma, now);
    const gate = await this.pullRequests.gates(this.prisma);
    // What waits of every company of the connector: one statement, ordered by priority (the enum's own order: look-ups first), then
    // age, and cut to `take` in the database (owner, 1 Dec 2026)
    const open = await this.prisma.tallyReadRequest.findMany({
      where: {
        OR: conns.map((conn) => ({
          companyId: conn.companyId,
          mode: conn.mode,
          epoch: conn.epoch,
          state: 'PENDING' as const,
          ...this.pullRequests.mayBeMade(now, conn.connectorKinds, gate(conn.mode)),
        })),
      },
      orderBy: [{ priority: 'asc' }, { createdAt: 'asc' }, { id: 'asc' }],
      take,
    });
    const out = [];
    for (const r of open) {
      // Every lease is one upload run with its own export id: parts sent under an earlier lease are refused (upload)
      const exportId = randomUUID();
      const res = await this.prisma.tallyReadRequest.updateMany({ where: { id: r.id, state: r.state, leasedAt: r.leasedAt }, data: { state: 'LEASED', leasedBy: connector.clientId, leasedAt: now, exportId, parts: null } });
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
   * with parts 1 to n all stored, so after a break the connector goes on from the next one. When every part is in, the request is
   * done and read after the answer (reads.service.ts); the scan reads anything a stopped pod left behind.
   */
  async upload(connector: RequestConnector, headerCompany: string, body: UploadDto, now = new Date()) {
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
      if (s.done && request.state === 'LEASED' && request.leasedBy === connector.clientId) await this.uploaded(request, headerCompany, body, now);
      return s;
    }
    if (request.state !== 'LEASED' || request.leasedBy !== connector.clientId) throw new ConflictException({ error: ERROR_CODES.LEASE_LOST, message: 'Unknown or expired read request.' });
    // This read moved, so those handed out with it are only waiting their turn: their ten minutes start again
    await this.pullRequests.handoutMoved(this.prisma, request, now);
    // The company the connector named in the export (0.2.0 piece 12; required from 3-2): another than the connection's is never read. The read is given
    // up as not made (a person sees it with the reads), and the connector stops this run (409)
    const conn = await this.prisma.tallyConnection.findFirst({ where: { companyId: headerCompany, status: 'ACTIVE' }, select: { tallyCompanyName: true } });
    if (conn && !sameTallyName(body.company.trim(), conn.tallyCompanyName)) {
      const text = `WRONG_COMPANY: asked of Tally's company "${body.company.trim().slice(0, 60)}", not "${conn.tallyCompanyName.slice(0, 60)}"`;
      await this.reads.notMade(request, ERROR_CODES.WRONG_COMPANY, text.slice(0, 200), now);
      this.logger.warn(`Read ${request.id} of ${headerCompany} was asked of another Tally company: not used`);
      throw new ConflictException({ error: ERROR_CODES.WRONG_COMPANY, message: `This export was asked of "${body.company.trim().slice(0, 100)}", not this connection's Tally company: it is not used.` });
    }
    if (body.xml === undefined) {
      const error = (body.error ?? 'No export was sent.').slice(0, 200);
      // A read that stopped Tally counts for the breaker in the commit that gives the read up: the connector reports it once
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
    // Done and its time in the read template, in one transaction (0.2.0 step 5-4): a timing is kept exactly when the read is done
    const done = await this.prisma.$transaction(async (db) => {
      const res = await db.tallyReadRequest.updateMany({ where: { id: request.id, state: 'LEASED', exportId: request.exportId }, data: { state: 'DONE', doneAt: now, ms } });
      if (!res.count) return false;
      if (ms != null) await this.pullRequests.recordTiming(db, request, ms, now);
      await db.tallyConnection.updateMany({ where: { companyId, status: 'ACTIVE' }, data: { lastReadAt: now } });
      return true;
    });
    if (!done) return;
    // Read after the answer: the connector never waits for the comparison
    void this.reads.process(request.id).catch((err) => this.logger.warn(`Upload ${request.id} not read yet: ${(err as Error).message}`));
  }

  /** The highest n with parts 1 to n all stored. Parts come in order, so the count is it unless one is missing. */
  private async receivedParts(requestId: string): Promise<number> {
    // Counted up to one past the most parts an export may have, in (requestId, part) order so the unique index serves it: never the whole table's
    const n = await this.prisma.tallyUpload.count({ where: { requestId }, orderBy: { part: 'asc' }, take: MAX_PARTS + 1 });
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
