import { BadRequestException, ConflictException, Injectable, Logger, NotFoundException, UnprocessableEntityException } from '@nestjs/common';
import { Prisma, TallyAttempt, TallyConnection, TallyDifference, TallyJob, TallyNightlyRun } from '@prisma/client';
import type { FastifyReply } from 'fastify';
import { ERROR_CODES, MAX_CHIP_REFS, MAX_XML_JOBS, MAX_XML_RANGE_DAYS, XML_BATCH, XML_DRAIN_TIMEOUT_MS } from '../../../common/constants/business.constants';
import { cursorPage, decodeCursor, encodeCursor } from '../../../common/dto/cursor';
import { ListSpec, nextBatch } from '../../../common/dto/bounded-list';
import { dateRange } from '../../../common/dto/list-query';
import { RequestUser } from '../../../common/decorators/current-user.decorator';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { BEFORE_START_CHIP, chipFor, KIND_LABEL, SIMULATED_BANNER, STATE_LABEL, STATES, TallyChipView, XML_HONESTY, xmlHonesty } from '../domain/labels';
import { maskBank, Names } from '../domain/mapping';
import { ALL_KINDS, CONFIRMED_STATES, ERP_REF_PREFIX, laneOf, MASTER_KINDS, parseRef, parseWait, refOf, PENDING_STATES, PERSON_STATES, SERIES_DONE_STATES, OPEN_DIFFERENCE_STATES, SILENCE_MS, INACTIVE_TYPE_WHY } from '../domain/rules';
import type { TallyJobKind, TallyJobState, TallyLane, TallyMode } from '../domain/types';
import { importEnvelope, plainLines, voucherTotal } from '../domain/xml';
import { hiddenText, stillHidden } from '../pull/period';
import { ConnectionsService } from '../connections/connections.service';
import { MappingService } from '../mapping/mapping.service';
import { QueueService } from '../queue/queue.service';
import { ReconcileService } from '../reads/reconcile.service';
import { OwnerReaderService } from '../sources/owner-reader.service';
import { datedRange, jobBounds, jobOrder, JobRange, searchJobIds } from './job-search';
import { nameFixView } from './name-fixes.service';
import { diffView, fmtAt, JOB_ROW_SELECT, jobRow, JobRowSource, parsedOf, pullView, readTemplateView, resultNotReportedView, shownNo } from './presenters';
import { CircuitState, connectorStateView } from '../domain/connector-state';
import { NUMBERS_WAITING } from '../domain/numbers-waiting';
import { dayRange, daysBetween, formatBusinessDate, fromDbDate, isRealDate, toDbDate, wallClock } from '../../../common/utils/date.util';

/** 24 hours, for the queue's 30-day average (a span of instants, not business days). */
/** The console's first pages: the lists go on with their cursors (GET /tally/jobs?view=, /differences, /nightly, /series). */
const FIRST = { needsPerson: 100, queue: 100, recent: 50, differences: 100, nightly: 30, series: 100 } as const;
/** Counts beyond this are "1,000 or more": one indexed read answers them, however long a queue is. */
const COUNT_CAP = 1000;
/** GET /tally/nightly's order: (companyId, mode, at desc, id desc). */
const NIGHTLY_ORDER: ListSpec = { sortBy: 'at', sortOrder: 'desc', date: true };
/** The console's count per state stops here. */
const STATE_CAP = 10_000;
/** What is done with is only said to be many: nobody works through it. */
const DONE_CAP = 1000;
/** Done, or withdrawn (D-N10): history, counted to the smaller cap. */
const capOf = (state: TallyJobState) => (SERIES_DONE_STATES.includes(state) && state !== 'DRIFT' ? DONE_CAP : STATE_CAP);
/** Time to reach Tally: over this many of the app's vouchers, found among at most this many newest confirmations. */
const TIME_OF = 100;
const TIME_SCAN = 1000;
/** The words a search takes. */
const SEARCH_WORDS = 10;
/** A company's voucher types, attempts and dependencies of one document: bounded by what they are. */
const ATTEMPTS_SHOWN = 1000;
const JOBS_OF_DOCUMENT = 200;
const JOB_COLUMNS = Prisma.raw(Object.keys(JOB_ROW_SELECT).map((k) => `t."${k}"`).join(', '));
const ALL_STATES: TallyJobState[] = STATES;

type Page<T> = { items: T[]; pagination: { limit: number; totalItems: number | null }; nextCursor: string | null };

/** A download checked and ready: the file is produced by `chunks` as it is written. */
export interface XmlDownload {
  filename: string;
  count: number;
  banner: string | null;
  chunks: AsyncGenerator<string>;
}

/** GET /tally/xml?jobId=: the demo's JSON for one job ({ filename, xml, count }), plus the simulated banner. */
export interface XmlJobFile {
  filename: string;
  xml: string;
  count: 1;
  banner: string | null;
}

export interface PageQuery { cursor?: string; limit?: number }
/** Business days, both included. */
export interface DatedQuery extends PageQuery { from?: string; to?: string }
export interface JobsListQuery extends DatedQuery { state?: string[]; lane?: string; kind?: string[]; view?: 'needs-person' | 'queue' | 'recent' | 'not-checked' | 'numbers-waiting' }
export interface DifferencesListQuery extends DatedQuery { state?: string[]; kind?: string[]; foundBy?: string; cause?: string }
export interface SearchQuery extends DatedQuery { q?: string }

/**
 * Waits when the socket's buffer is full, so a slow client slows the reads instead of filling memory, but never for ever
 * (AGENT.md 3.3, as analytics' export-stream.ts): after `timeoutMs` with no `drain` the socket is destroyed and the answer is
 * false, so a client that stopped reading cannot hold the download (and its batch reads) open. False too once it has gone.
 */
export function writeChunk(raw: FastifyReply['raw'], chunk: string, aborted: () => boolean, timeoutMs = XML_DRAIN_TIMEOUT_MS): Promise<boolean> {
  if (aborted() || raw.destroyed) return Promise.resolve(false);
  if (!chunk) return Promise.resolve(true);
  if (raw.write(chunk)) return Promise.resolve(true);
  return new Promise((resolve) => {
    const finish = (ok: boolean) => {
      clearTimeout(timer);
      raw.off('drain', onDrain);
      raw.off('close', onGone);
      raw.off('error', onGone);
      resolve(ok && !aborted() && !raw.destroyed);
    };
    const onDrain = () => finish(true);
    const onGone = () => finish(false);
    const timer = setTimeout(() => {
      raw.destroy();
      finish(false);
    }, timeoutMs);
    timer.unref();
    raw.once('drain', onDrain);
    raw.once('close', onGone);
    raw.once('error', onGone);
  });
}

/** The console's read side (demo console.ts read models). tally:view only, except the chip word. */
@Injectable()
export class ConsoleReadService {
  private readonly logger = new Logger(ConsoleReadService.name);

  constructor(
    private readonly prisma: PrismaService,
    private readonly connections: ConnectionsService,
    private readonly mapping: MappingService,
    private readonly owners: OwnerReaderService,
    private readonly queue: QueueService,
    private readonly reconcile: ReconcileService,
  ) {}

  /**
   * Document → chip word: the latest job per ref in the current mode that is not replaced. No values, no names. A ref is the ERP
   * reference (`choice-erp:<company>:<KIND>:<id>`, 0.2.0 step 3), or the short `<KIND>:<id>` the screens send, read as this company's;
   * the answer is keyed by the ref as asked.
   */
  async chips(companyId: string, refsParam: string | undefined): Promise<Record<string, TallyChipView>> {
    const refs = [...new Set((refsParam ?? '').split(',').map((r) => r.trim()).filter(Boolean))];
    if (refs.length > MAX_CHIP_REFS) throw new BadRequestException({ error: ERROR_CODES.TOO_MANY_REFS, message: `At most ${MAX_CHIP_REFS} refs at a time.` });
    if (!refs.length) throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'refs is required: <KIND>:<id>, comma separated.' });
    const asked = new Map<string, string>();
    for (const r of refs) {
      const full = r.startsWith(ERP_REF_PREFIX) ? r : `${ERP_REF_PREFIX}${companyId}:${r}`;
      if (r.length > 160 || !parseRef(full, companyId) || !/^[A-Za-z0-9._:-]+$/.test(r)) throw new BadRequestException({ error: ERROR_CODES.INVALID_REF, message: `${r.slice(0, 160)} is not a <KIND>:<id> ref of this company.` });
      asked.set(full, r);
    }
    const conn = await this.connections.active(companyId);
    const mode = this.connections.modeOf(conn);
    const jobs = await this.queue.readLatest(this.prisma, { companyId, mode }, [...asked.keys()]);
    const standings = await this.reconcile.standings(this.prisma, { companyId, mode }, [...asked.keys()]);
    const out: Record<string, TallyChipView> = {};
    for (const [ref, j] of jobs) {
      const chip = chipFor(j.state as TallyJobState, !!j.notCheckedSince, standings.get(ref));
      if (chip) out[asked.get(ref) ?? ref] = chip;
    }
    if (conn) for (const ref of await this.beforeStart(conn, [...asked.keys()].filter((r) => !jobs.has(r)))) out[asked.get(ref) ?? ref] = BEFORE_START_CHIP;
    return out;
  }

  /**
   * Of the documents with no job, those that never get one: ready, and last changed before the sync start (the scan's own rule,
   * scan.service.ts decideRows). Read by id from the owner's view. One that cannot be read shows no chip, as before.
   */
  private async beforeStart(conn: TallyConnection, refs: string[]): Promise<string[]> {
    const ids = new Map<TallyJobKind, string[]>();
    for (const ref of refs) {
      const r = parseRef(ref, conn.companyId);
      if (r && !MASTER_KINDS.includes(r.kind)) ids.set(r.kind, [...(ids.get(r.kind) ?? []), r.docId]);
    }
    const found = await Promise.all([...ids].map(async ([kind, of]) => {
      try {
        const sources = (await this.owners.headersByIds(kind, conn.companyId, of)).map((row) => this.owners.toSource(kind, row));
        return sources.filter((s) => s.ready && s.tallyMasterId == null && (s.changedAt ?? s.at) < conn.syncStart).map((s) => refOf(conn.companyId, kind, s.docId));
      } catch (err) {
        this.logger.warn(`Chips of ${conn.companyId}: ${kind} could not be read: ${(err as Error).message}`);
        return [];
      }
    }));
    return found.flat();
  }

  /**
   * How fresh Tally's side is (P4 section 7), shown beside every figure fed by Tally: one indexed read, so it is asked as often
   * as a screen likes and never of Tally. Counts stop at 1,000.
   */
  async freshness(companyId: string, now = new Date()) {
    const [c] = await this.prisma.$queryRaw<FreshRow[]>`/* freshness */
      SELECT c.mode, c."clientId", c."lastHelloAt", c."counterAt", c."tallyReachable", c."tallyTroubleText", c."companyOpen", c.backup, c."breakerAt", c."heldCode", c."vchCounter",
             (SELECT p.position FROM tally_pull_cursors p WHERE p."companyId" = c."companyId" AND p.mode = c.mode AND p.epoch = c.epoch AND p.stream = 'CHANGES' AND p.tile = '') AS position,
             EXISTS (SELECT 1 FROM tally_pull_cursors p WHERE p."companyId" = c."companyId" AND p.mode = c.mode AND p.epoch = c.epoch AND p."parkedAt" IS NOT NULL) AS stopped,
             c.paused, c."recheckSince", c."noCounterSince", c."priorToCheck", c."hiddenFrom", c."hiddenTo", c."hiddenUntil", c."deletionsTo", c."deletionsFrom", c."deletionsUpTo", n.at AS "runAt", s."viewFails",
             EXISTS (SELECT 1 FROM tally_pull_cursors p WHERE p."companyId" = c."companyId" AND p.mode = c.mode AND p.epoch = c.epoch AND p.stream = 'MASTERS' AND p.tile = '' AND p."movedAt" IS NOT NULL) AS names,
             (SELECT COUNT(*)::int FROM (SELECT 1 FROM tally_read_requests r WHERE r."runId" = n.id AND r.state IN ('PENDING', 'LEASED') LIMIT ${COUNT_CAP}::int) x) AS lists,
             (SELECT COUNT(*)::int FROM (SELECT 1 FROM tally_wanted_bodies w WHERE w."companyId" = c."companyId" AND w.mode = c.mode AND w.epoch = c.epoch ORDER BY w."masterId" LIMIT ${COUNT_CAP}::int) x) AS bodies,
             (SELECT COUNT(*)::int FROM (SELECT 1 FROM tally_differences d WHERE d."companyId" = c."companyId" AND d.mode = c.mode AND d.state IN ('OPEN', 'BRINGING_IN') LIMIT ${COUNT_CAP}::int) x) AS differences,
             (SELECT COUNT(*)::int FROM (SELECT 1 FROM tally_jobs j WHERE j."companyId" = c."companyId" AND j.mode = c.mode AND j.state IN ('QUEUED', 'HELD', 'SENDING', 'FAILED', 'DLQ') LIMIT ${COUNT_CAP}::int) x) AS pushes,
             (SELECT COUNT(*)::int FROM (SELECT 1 FROM tally_jobs j WHERE j."companyId" = c."companyId" AND j.mode = c.mode AND j."notCheckedSince" IS NOT NULL AND j.state IN ('SYNCED', 'VERIFIED') LIMIT ${COUNT_CAP}::int) x) AS unchecked
        FROM tally_connections c
        LEFT JOIN LATERAL (SELECT r.id, r.at FROM tally_nightly_runs r WHERE r."companyId" = c."companyId" AND r.mode = c.mode AND r.state = 'WAITING_FOR_TALLY' ORDER BY r.at DESC LIMIT 1) n ON TRUE
        LEFT JOIN tally_scan_states s ON s."companyId" = c."companyId" AND s.mode = c.mode
       WHERE c."companyId" = ${companyId} AND c.status = 'ACTIVE' LIMIT 1`;
    if (!c) return { company: companyId, paired: false as const, mode: null, tallyAnswers: false, countersAt: null, notAnsweringSince: null, tallySays: null, changesNotRead: 0, openDifferences: 0, waitingPushes: 0, notChecked: 0, atLeast: false, readingStopped: false, held: null, paused: false, notSending: null, documentsNotRead: [], deletions: null, text: 'Not paired with Tally.' };
    // Tally's own list and nothing else: a hello repeats an older list while Tally does not answer
    const heard = c.counterAt ?? (c.noCounterSince ? c.lastHelloAt : null);
    const answers = !!c.clientId && c.tallyReachable && c.companyOpen && !!heard && now.getTime() - heard.getTime() <= SILENCE_MS;
    const behind = c.vchCounter != null && c.position != null && BigInt(c.vchCounter) > BigInt(c.position) ? Number(BigInt(c.vchCounter) - BigInt(c.position)) : 0;
    const changes = behind + c.bodies;
    const notRead = viewFailsView(c.viewFails);
    const n = (k: number, one: string, many: string) => `${k >= COUNT_CAP ? `${COUNT_CAP} or more` : k} ${k === 1 ? one : many}`;
    // Why nothing is sent, in words; null when it is. Said before how fresh Tally's side is
    const notSending = c.heldCode ? 'Tally was restored from a backup: nothing is sent until someone releases it'
      : c.breakerAt ? 'Stopped: Tally stopped twice in half an hour'
      : c.recheckSince ? 'Tally stopped, restarted or fell silent: what it holds is checked before anything is sent'
      : c.paused ? 'Sending to Tally is paused'
      : null;
    const waits = [c.pushes ? n(c.pushes, 'document not in Tally yet', 'documents not in Tally yet') : null, c.differences ? n(c.differences, 'difference open', 'differences open') : null].filter(Boolean).join(', ');
    const text = !answers
      ? heard ? `Tally not answering since ${timeOf(heard)}` : 'Tally has not answered yet'
      : notSending ?? (
        c.noCounterSince || c.vchCounter == null ? 'Tally has not given its change counter: what is changed there is not read'
        : c.stopped ? 'Reading from Tally stopped: someone must look'
        : stillHidden(c, now) ? hiddenText(c)
        : c.unchecked ? `${c.unchecked} document${c.unchecked === 1 ? '' : 's'} not checked again after Tally stopped`
        : notRead.length ? `Documents of the app could not be read since ${timeOf(new Date(notRead[0].since))}: some are not queued for Tally`
        : changes ? `${changes} change${changes === 1 ? '' : 's'} in Tally not read yet`
        : c.names ? 'Names changed in Tally not read yet'
        : waits ? `Read from Tally at ${timeOf(heard!)}: ${waits}`
        : `In step with Tally at ${timeOf(heard!)}`);
    return {
      company: companyId,
      paired: true as const,
      mode: c.mode,
      simulated: c.mode === 'SIMULATED',
      tallyAnswers: answers,
      countersAt: fmtAt(c.counterAt),
      notAnsweringSince: answers ? null : fmtAt(heard),
      // What the connector says of a Tally that does not answer as it should (hello tally.trouble, 0.2.0 3-2): not running, not
      // answering (an error window to look for, for example) or slow; null when it answers
      tallySays: c.tallyTroubleText,
      changesNotRead: changes,
      openDifferences: c.differences,
      waitingPushes: c.pushes,
      // Confirmed just before Tally stopped, and not read again since
      notChecked: c.unchecked,
      atLeast: c.bodies >= COUNT_CAP || c.differences >= COUNT_CAP || c.pushes >= COUNT_CAP || c.unchecked >= COUNT_CAP,
      readingStopped: c.stopped || !!c.breakerAt,
      held: c.heldCode,
      paused: c.paused,
      notSending,
      // After a restore: what was sent before it is not compared with whole lists yet
      restoreToCompare: c.priorToCheck,
      // The dates the period open in Tally does not show: nothing dated then is sent, nothing is called missing
      notShown: stillHidden(c, now) ? { from: fromDbDate(c.hiddenFrom), to: fromDbDate(c.hiddenTo), text: hiddenText(c) } : null,
      // Owners' views not read whole: their documents are not queued
      documentsNotRead: notRead,
      deletions: deletionsView(c),
      text,
    };
  }

  /** The dashboard's small count (demo notYetInTally). */
  async notYet(companyId: string) {
    const mode = this.connections.modeOf(await this.connections.active(companyId));
    const [lanes, needsPerson, differences] = await Promise.all([
      this.waitingByLane(companyId, mode),
      this.waitingIn(companyId, mode, PERSON_STATES),
      this.prisma.tallyDifference.count({ where: { companyId, mode, state: { in: OPEN_DIFFERENCE_STATES } }, orderBy: [{ state: 'asc' }, { foundAt: 'desc' }, { id: 'desc' }], take: COUNT_CAP }),
    ]);
    return { count: lanes.VOUCHER, masters: lanes.MASTER, needsPerson, differences, atLeast: [lanes.VOUCHER, lanes.MASTER, needsPerson, differences].some((k) => k >= STATE_CAP || k === COUNT_CAP) };
  }

  /** Waiting jobs of each lane, each state counted up to its cap on its own range of [companyId, mode, state, lane, seq, id]. */
  private async waitingByLane(companyId: string, mode: TallyMode): Promise<Record<TallyLane, number>> {
    const rows = await this.prisma.$queryRaw<{ lane: TallyLane; n: number }[]>`/* waiting-by-lane */
      SELECT l.lane, LEAST(SUM((SELECT COUNT(*) FROM (SELECT 1 FROM tally_jobs t WHERE t."companyId" = ${companyId} AND t.mode = ${mode}::"TallyMode" AND t.state = s.state::"TallyJobState" AND t.lane = l.lane::"TallyLane" LIMIT ${STATE_CAP}::int) x)), ${STATE_CAP}::int)::int AS n
        FROM unnest(ARRAY['MASTER', 'VOUCHER']::text[]) AS l(lane) CROSS JOIN unnest(${PENDING_STATES}::text[]) AS s(state) GROUP BY l.lane LIMIT 2`;
    const out: Record<TallyLane, number> = { MASTER: 0, VOUCHER: 0 };
    for (const r of rows) out[r.lane] = r.n;
    return out;
  }

  /** Jobs in these states, each counted up to its cap. */
  private async waitingIn(companyId: string, mode: TallyMode, states: TallyJobState[]): Promise<number> {
    const counted = await this.stateCounts(companyId, mode);
    return counted.filter((g) => states.includes(g.state)).reduce((s, g) => s + g.n, 0);
  }

  async console(companyId: string, now = new Date()) {
    const conn = await this.connections.active(companyId);
    const mode = this.connections.modeOf(conn);
    const mappingRow = await this.mapping.ensure(this.prisma, companyId);
    const mapping = this.mapping.toData(mappingRow);
    const [notChecked, counted, lanes, oldest, needsPerson, queue, recent, differences, nightly, series, delay, unsafeTypes, waitingNumbers] = await Promise.all([
      this.listJobs(companyId, { view: 'not-checked', limit: FIRST.needsPerson }, mode),
      this.stateCounts(companyId, mode),
      this.waitingByLane(companyId, mode),
      // The oldest waiting job by seq (the order jobs were made in): one index entry of each waiting state
      this.oldestWaiting(companyId, mode),
      this.listJobs(companyId, { view: 'needs-person', limit: FIRST.needsPerson }, mode),
      this.listJobs(companyId, { view: 'queue', limit: FIRST.queue }, mode),
      this.listJobs(companyId, { view: 'recent', limit: FIRST.recent }, mode),
      this.consoleDifferences(companyId, mode),
      this.listNightly(companyId, { limit: FIRST.nightly }, mode),
      this.listSeries(companyId, { limit: FIRST.series }, mode),
      this.timeToTally(companyId, mode),
      // The types to warn of: unsafe ones unless the check is off, and (0.2.0 step 5-6) any not active in Tally, whatever the check says
      this.prisma.tallyVoucherType.findMany({ where: { companyId, OR: [...(mapping.typeCheck === 'OFF' ? [] : [{ unsafe: { not: null } }]), { active: false }] }, orderBy: { nameKey: 'asc' }, take: 500, select: { name: true, unsafe: true, active: true } }),
      this.numbersWaiting(companyId, mode, now),
    ]);
    const counts = Object.fromEntries(STATES.map((s) => [s, 0])) as Record<TallyJobState, number>;
    for (const g of counted) counts[g.state] = g.n;
    // Only the types this company's vouchers use: the rest of Tally's types are its own affair
    const used = new Set(Object.values(mapping.voucherTypes).map((t) => t.toLowerCase()));
    const { systemLedgers, banks } = await this.ownerParts(companyId, mapping);
    return {
      banner: mode === 'SIMULATED' ? SIMULATED_BANNER : null,
      xmlHonesty: XML_HONESTY,
      company: companyId,
      tallyCompany: conn?.tallyCompanyName ?? mapping.tallyCompany,
      mode,
      health: {
        connector: this.connections.connectorAlive(conn, now),
        connectorVersion: conn?.connectorVersion ?? null,
        lastHelloAt: fmtAt(conn?.lastHelloAt),
        reachable: !!conn?.tallyReachable,
        companyOpen: !!conn?.companyOpen,
        backup: !!conn?.backup,
        paused: !!conn?.paused,
        lastSendAt: fmtAt(conn?.lastSendAt),
        lastReadAt: fmtAt(conn?.lastReadAt),
        text: this.connections.healthText(conn, now),
        // Why Tally does not answer as it should (0.2.0 3-2), and a result the connector could not report (the RESULT_NOT_REPORTED alert)
        tallyTrouble: conn?.tallyTrouble ?? null,
        tallyTroubleText: conn?.tallyTroubleText ?? null,
        resultNotReported: resultNotReportedView(conn?.reportFailing ?? null),
        // The connector's own state (0.2.0 3-3): its circuit toward Tally and the journal step the service has not taken yet
        connectorState: connectorStateView({ journalPending: conn?.journalPending ?? null, oldestPendingAt: conn?.oldestPendingAt ?? null, circuit: (conn?.circuit ?? null) as CircuitState | null, circuitSince: conn?.circuitSince ?? null }, fmtAt),
      },
      syncStart: fmtAt(conn?.syncStart),
      counts,
      // A state with this many jobs or more: its count stops there, so the console costs the same whatever the history
      countsAtLeast: counted.filter((g) => g.n >= capOf(g.state)).map((g) => g.state),
      lanes,
      oldestAgeMs: oldest ? now.getTime() - oldest.getTime() : null,
      // S1-21 / D-N5: from each document's own time to Tally confirming it, over the last 100 sent (yardstick: 95 within 10 s)
      averageDelayMs: delay.meanMs,
      timeToTally: delay,
      // The app's vouchers still waiting for Tally's number (0.2.0 3-3, "keep the ERP working while Tally is down"); the list is
      // GET /tally/jobs?view=numbers-waiting. The time from a voucher to its number is timeToTally: the number is stored at read-back.
      numbersWaiting: waitingNumbers,
      needsPerson: needsPerson.items,
      // Confirmed just before Tally stopped, and not read again since
      notChecked: notChecked.items,
      queue: queue.items,
      recent: recent.items,
      differences: differences.items,
      nightly: nightly.items,
      series: series.items,
      // Where each list goes on: GET /tally/jobs?view=needs-person|not-checked|queue|recent, /differences, /nightly, /series
      cursors: {
        needsPerson: needsPerson.nextCursor, notChecked: notChecked.nextCursor, queue: queue.nextCursor, recent: recent.nextCursor, differencesOpen: differences.openCursor, nightly: nightly.nextCursor, series: series.nextCursor,
      },
      typeWarnings: unsafeTypes.filter((t) => used.has(t.name.toLowerCase())).map((t) => ({ voucherType: t.name, why: !t.active ? INACTIVE_TYPE_WHY : t.unsafe! })),
      mapping: { ...mapping, tenderBanks: mapping.tenderBanks },
      systemLedgers,
      banks,
      units: mapping.units,
    };
  }

  /** The owners' ledgers and banks for the console. An owner that cannot be read leaves its part empty, not the console. */
  private async ownerParts(companyId: string, mapping: ReturnType<MappingService['toData']>) {
    try {
      const [base, overrides] = await Promise.all([this.owners.loadBase(companyId), this.mapping.overrides(this.prisma, companyId)]);
      const names = new Names({ companyId, mapping, settings: base.settings, overrides });
      return {
        systemLedgers: { discount: names.setting('DISCOUNT'), freight: names.setting('FREIGHT'), officeCash: names.setting('OFFICE_CASH'), mdCash: names.setting('MD_CASH') },
        banks: [...base.banks.values()].map((b) => ({ id: b.bank_id, name: maskBank(b.name), active: b.active })),
      };
    } catch (err) {
      this.logger.warn(`Console for ${companyId} without owner data: ${(err as Error).message}`);
      return { systemLedgers: null, banks: [] as { id: string; name: string; active: boolean }[] };
    }
  }

  /**
   * Who did it: staff names by id from auth's v_staff_directory, one bounded read. When the directory cannot be read the names
   * stay null and the ids still show; the console never fails for it.
   */
  private async staffNames(ids: (string | null | undefined)[]): Promise<Map<string, string>> {
    try {
      return await this.owners.staffNames(ids);
    } catch (err) {
      this.logger.warn(`Staff names not read: ${(err as Error).message}`);
      return new Map();
    }
  }

  /**
   * The job each document is judged by, whole: the last one Tally confirmed (a change that only waits to go is not the app's side
   * of a difference), else the latest. One index entry a document, then the rows by id.
   */
  private async judgedJobs(companyId: string, mode: TallyMode, refs: string[]): Promise<Map<string, TallyJob>> {
    const wanted = [...new Set(refs)];
    if (!wanted.length) return new Map();
    const confirmed = await this.prisma.$queryRaw<{ id: string; ref: string }[]>`/* judged-jobs */
      SELECT j.id, j.ref FROM unnest(${wanted}::text[]) AS r(ref)
       CROSS JOIN LATERAL (
         SELECT t.id, t.ref FROM tally_jobs t
          WHERE t."companyId" = ${companyId} AND t.mode = ${mode}::"TallyMode" AND t.ref = r.ref AND t.state = ANY(${CONFIRMED_STATES}::"TallyJobState"[])
          ORDER BY t.seq DESC LIMIT 1) j`;
    const known = new Set(confirmed.map((c) => c.ref));
    const latest = await this.queue.readLatest(this.prisma, { companyId, mode }, wanted.filter((r) => !known.has(r)));
    const ids = [...confirmed.map((c) => c.id), ...[...latest.values()].map((j) => j.id)];
    const jobs = ids.length ? await this.prisma.tallyJob.findMany({ where: { id: { in: ids } }, take: ids.length }) : [];
    return new Map(jobs.map((j) => [j.ref, j]));
  }

  /**
   * Time to reach Tally (S1-21, D-N5): from each document's own time (the owner view's `at`, kept as docAt) to Tally confirming it,
   * over the last 100 vouchers the app created there; median, 95th percentile, mean, and how many took 10 s or less (the yardstick:
   * 95 of 100). Bounded: the newest 1,000 confirmations read backwards on [companyId, mode, syncedAt], then the first 100 of them that
   * are the app's own voucher creates. Brought-in documents, alterations, cancels and masters do not count.
   */
  private async timeToTally(companyId: string, mode: TallyMode): Promise<{ of: number; medianMs: number | null; p95Ms: number | null; meanMs: number | null; withinTenSeconds: number }> {
    const [r] = await this.prisma.$queryRaw<{ n: number; median: number | null; p95: number | null; mean: number | null; within: number }[]>`/* time-to-tally */
      SELECT COUNT(*)::int AS n, percentile_cont(0.5) WITHIN GROUP (ORDER BY y.ms)::float8 AS median, percentile_cont(0.95) WITHIN GROUP (ORDER BY y.ms)::float8 AS p95,
             AVG(y.ms)::float8 AS mean, (COUNT(*) FILTER (WHERE y.ms <= 10000))::int AS within
        FROM (SELECT x.ms FROM (
                SELECT j."syncedAt", GREATEST(EXTRACT(EPOCH FROM (j."syncedAt" - j."docAt")) * 1000, 0) AS ms, j.origin, j.action, j.lane FROM tally_jobs j
                 WHERE j."companyId" = ${companyId} AND j.mode = ${mode}::"TallyMode" AND j."syncedAt" IS NOT NULL
                 ORDER BY j."syncedAt" DESC LIMIT ${TIME_SCAN}::int) x
               WHERE x.origin = 'APP' AND x.action = 'CREATE' AND x.lane = 'VOUCHER'
               ORDER BY x."syncedAt" DESC LIMIT ${TIME_OF}::int) y`;
    const round = (v: number | null | undefined) => (v == null ? null : Math.round(v));
    return { of: r?.n ?? 0, medianMs: round(r?.median), p95Ms: round(r?.p95), meanMs: round(r?.mean), withinTenSeconds: r?.within ?? 0 };
  }

  /**
   * How many jobs each state holds, counted up to its cap on the state's own range of [companyId, mode, state, seq]. Bounded by the
   * whole key and in its order: with plain equalities and a limit, a rare state was counted by reading the whole table.
   */
  private stateCounts(companyId: string, mode: TallyMode): Promise<{ state: TallyJobState; n: number }[]> {
    return this.prisma.$queryRaw<{ state: TallyJobState; n: number }[]>`/* state-counts */
      SELECT s.state, (SELECT COUNT(*)::int FROM (
               SELECT t.seq FROM tally_jobs t
                WHERE (t."companyId", t.mode, t.state) >= (${companyId}, ${mode}::"TallyMode", s.state::"TallyJobState") AND (t."companyId", t.mode, t.state) <= (${companyId}, ${mode}::"TallyMode", s.state::"TallyJobState")
                ORDER BY t."companyId", t.mode, t.state, t.seq LIMIT s.cap) x) AS n
        FROM unnest(${ALL_STATES}::text[], ${ALL_STATES.map(capOf)}::int[]) AS s(state, cap)`;
  }

  /** How many of the app's vouchers wait for Tally's number, up to COUNT_CAP, and the oldest by seq: tally_jobs_numbers_waiting. */
  private async numbersWaiting(companyId: string, mode: TallyMode, now: Date): Promise<{ count: number; atLeast: boolean; oldestAt: string | null; oldestAgeMs: number | null }> {
    const [r] = await this.prisma.$queryRaw<{ n: number; oldest: Date | null }[]>`/* numbers-waiting */
      SELECT (SELECT COUNT(*)::int FROM (SELECT 1 FROM tally_jobs t WHERE t."companyId" = ${companyId} AND t.mode = ${mode}::"TallyMode" AND ${NUMBERS_WAITING} LIMIT ${COUNT_CAP}::int) x) AS n,
             (SELECT t."createdAt" FROM tally_jobs t WHERE t."companyId" = ${companyId} AND t.mode = ${mode}::"TallyMode" AND ${NUMBERS_WAITING} ORDER BY t.seq LIMIT 1) AS oldest`;
    const n = r?.n ?? 0;
    return { count: n, atLeast: n >= COUNT_CAP, oldestAt: fmtAt(r?.oldest ?? null), oldestAgeMs: r?.oldest ? Math.max(now.getTime() - r.oldest.getTime(), 0) : null };
  }

  /** The numbers-waiting list, oldest first by seq, on tally_jobs_numbers_waiting. */
  private numbersPage(companyId: string, mode: TallyMode, after: bigint, limit: number): Promise<JobRowSource[]> {
    return this.prisma.$queryRaw<JobRowSource[]>`/* numbers-page */
      SELECT ${JOB_COLUMNS} FROM tally_jobs t
       WHERE t."companyId" = ${companyId} AND t.mode = ${mode}::"TallyMode" AND ${NUMBERS_WAITING} AND t.seq > ${after}::bigint
       ORDER BY t.seq LIMIT ${limit}::int`;
  }

  /** The oldest job still to go: the first of each waiting state, on [companyId, mode, state, seq]. */
  private async oldestWaiting(companyId: string, mode: TallyMode): Promise<Date | null> {
    const [oldest] = await this.prisma.$queryRaw<{ createdAt: Date }[]>`/* oldest-waiting */
      SELECT j."createdAt" FROM unnest(${PENDING_STATES}::text[]) AS s(state)
       CROSS JOIN LATERAL (
         SELECT t.seq, t."createdAt" FROM tally_jobs t
          WHERE (t."companyId", t.mode, t.state) >= (${companyId}, ${mode}::"TallyMode", s.state::"TallyJobState") AND (t."companyId", t.mode, t.state) <= (${companyId}, ${mode}::"TallyMode", s.state::"TallyJobState")
          ORDER BY t."companyId", t.mode, t.state, t.seq LIMIT 1) j
       ORDER BY j.seq LIMIT 1`;
    return oldest?.createdAt ?? null;
  }

  /** Every open difference before any settled one, newest first: the console's first page of both. */
  private async consoleDifferences(companyId: string, mode: TallyMode) {
    const open = await this.listDifferences(companyId, { state: [...OPEN_DIFFERENCE_STATES], limit: FIRST.differences }, mode);
    const left = FIRST.differences - open.items.length;
    const settled = left > 0 ? await this.listDifferences(companyId, { state: ['RESENT', 'ACCEPTED', 'BROUGHT_IN', 'RESOLVED'], limit: left }, mode) : null;
    return { items: [...open.items, ...(settled?.items ?? [])], openCursor: open.nextCursor };
  }

  /** The other company's summary, or null when there is none or the caller may not open it (README decision 17). */
  async sister(companyId: string, user: RequestUser) {
    const other = companyId === 'CTL' ? 'FS' : 'CTL';
    if (!user.companies?.includes(other)) return null;
    const conn = await this.connections.active(other);
    if (!conn) return null;
    const mode = conn.mode;
    const [pending, needsPerson] = await Promise.all([this.waitingIn(other, mode, PENDING_STATES), this.waitingIn(other, mode, PERSON_STATES)]);
    return {
      company: other, tallyCompany: conn.tallyCompanyName, mode, reachable: conn.tallyReachable, companyOpen: conn.companyOpen, backup: conn.backup, paused: conn.paused,
      pending, needsPerson, lastSendAt: fmtAt(conn.lastSendAt), lastReadAt: fmtAt(conn.lastReadAt),
    };
  }

  /**
   * Every word must appear in a number (the app's or Tally's), party, document id, ref or kind label, brackets aside, as a row shows
   * its number: "FI-9008 (ORD-2027-0013)"; newest first, or newest document first with
   * document dates. Read to a fixed depth behind its cursor (searchJobIds).
   */
  async search(companyId: string, q: SearchQuery): Promise<Page<ReturnType<typeof jobRow>>> {
    const words = (q.q ?? '').toLowerCase().split(/[\s()]+/).filter(Boolean).slice(0, SEARCH_WORDS);
    const limit = q.limit ?? 50;
    if (!words.length) return { items: [], pagination: { limit, totalItems: null }, nextCursor: null };
    const mode = this.connections.modeOf(await this.connections.active(companyId));
    const { range, sortBy, valueOf } = this.newestFirst(companyId, mode, q);
    const ids = await searchJobIds(this.prisma, range, words, limit + 1);
    const read = new Map((ids.length ? await this.prisma.tallyJob.findMany({ where: { id: { in: ids } }, take: ids.length, select: JOB_ROW_SELECT }) : []).map((j) => [j.id, j]));
    const page = cursorPage(ids.flatMap((id) => read.get(id) ?? []), limit, sortBy, 'desc', valueOf);
    return { ...page, items: page.items.map(jobRow) };
  }

  /** Where a list of jobs goes on from: by seq, or with document dates by (docDate, seq), which the cursor then carries. */
  private newestFirst(companyId: string, mode: TallyMode, q: DatedQuery): { range: JobRange; sortBy: string; valueOf: (r: JobRowSource) => string } {
    dayRange(q.from, q.to);
    if (!datedRange(q)) {
      const position = q.cursor ? decodeCursor(q.cursor, 'seq', 'desc') : null;
      return { range: { companyId, mode, before: { seq: position ? seqOf(position.value) : MAX_SEQ } }, sortBy: 'seq', valueOf: (r) => String(r.seq) };
    }
    const position = q.cursor ? decodeCursor(q.cursor, 'docDate', 'desc') : null;
    const [docDate, seq] = position ? String(position.value).split(':') : [];
    if (position && !isRealDate(docDate)) throw new BadRequestException({ error: 'INVALID_CURSOR', message: 'The cursor is not valid' });
    return {
      // A cursor of a later range starts this one, never past its end
      range: { companyId, mode, from: q.from, to: q.to, before: position && (!q.to || docDate <= q.to) ? { docDate, seq: seqOf(seq ?? null) } : { seq: MAX_SEQ } },
      sortBy: 'docDate',
      valueOf: (r) => `${fromDbDate(r.docDate)}:${r.seq}`,
    };
  }

  private async findJob(companyId: string, id: string): Promise<TallyJob> {
    const j = await this.prisma.tallyJob.findFirst({ where: { id, companyId } });
    if (!j) throw new NotFoundException({ error: ERROR_CODES.TALLY_JOB_NOT_FOUND, message: `Tally job ${id} not found.` });
    return j;
  }

  private envelope(tallyCompany: string, j: TallyJob) {
    return importEnvelope(tallyCompany, j.lane === 'MASTER' ? 'All Masters' : 'Vouchers', j.payloadXml);
  }

  private async tallyCompanyOf(companyId: string) {
    const conn = await this.connections.active(companyId);
    if (conn) return { conn, name: conn.tallyCompanyName };
    const row = await this.mapping.ensure(this.prisma, companyId);
    return { conn, name: row.tallyCompany };
  }

  /** One job: plain lines, the exact XML, ids, dependencies and the document's whole history. Values at cost on a Stock Journal. */
  async job(companyId: string, id: string) {
    const j = await this.findJob(companyId, id);
    const { conn, name } = await this.tallyCompanyOf(companyId);
    const parsed = parsedOf(j);
    const deps = j.dependsOn.filter((d) => !d.startsWith('wait:'));
    const [depJobs, related] = await Promise.all([
      deps.length ? this.prisma.tallyJob.findMany({ where: { id: { in: deps.slice(0, JOBS_OF_DOCUMENT) } }, take: JOBS_OF_DOCUMENT, select: { id: true, docNo: true, voucherNo: true, tallyNumber: true, state: true } }) : Promise.resolve([]),
      this.prisma.tallyJob.findMany({ where: { companyId, mode: j.mode, ref: j.ref }, orderBy: { seq: 'desc' }, take: JOBS_OF_DOCUMENT, select: { id: true, action: true } }),
    ]);
    const actionOf = new Map(related.map((r) => [r.id, r.action]));
    // The newest ATTEMPTS_SHOWN attempts of the document's jobs, oldest first: both orders and the limit in the database
    const attempts = related.length
      ? await this.prisma.$queryRaw<TallyAttempt[]>`
          SELECT * FROM (SELECT * FROM tally_attempts WHERE "jobId" = ANY(${related.map((r) => r.id)}::uuid[])
                          ORDER BY at DESC, id DESC LIMIT ${ATTEMPTS_SHOWN}::int) newest
           ORDER BY at, id`
      : [];
    const names = await this.staffNames(attempts.map((a) => a.by));
    // A job linked to a document brought in from Tally: who brought it in (the owner view's tally_brought_in_by) and when
    const broughtIn = j.origin === 'BROUGHT_IN' ? attempts.find((a) => a.jobId === j.id && a.outcome === 'BROUGHT_IN') ?? null : null;
    return {
      ...jobRow(j),
      broughtIn: broughtIn ? { at: fmtAt(broughtIn.at), by: broughtIn.by, byName: broughtIn.by ? names.get(broughtIn.by) ?? null : null } : null,
      banner: (conn?.mode ?? j.mode) === 'SIMULATED' ? SIMULATED_BANNER : null,
      xml: j.payloadXml ? this.envelope(name, j) : '',
      plain: parsed ? plainLines(parsed) : [],
      total: parsed ? voucherTotal(parsed) : null,
      tallyIds: j.tallyMasterId != null ? { masterId: Number(j.tallyMasterId), alterId: j.tallyAlterId != null ? Number(j.tallyAlterId) : null, guid: j.tallyGuid } : null,
      dependsOn: [
        ...depJobs.map((x) => ({ id: x.id, docNo: shownNo(x), state: x.state, stateLabel: STATE_LABEL[x.state as TallyJobState] })),
        ...j.dependsOn.filter((d) => d.startsWith('wait:')).map((d) => ({ id: null, docNo: parseWait(d, j.companyId)?.label ?? d, state: null, stateLabel: 'No job yet' })),
      ],
      history: attempts.map((h) => ({ at: fmtAt(h.at), outcome: h.outcome, code: h.code, text: h.text, by: h.by, byName: h.by ? names.get(h.by) ?? null : null, step: h.step, action: actionOf.get(h.jobId) ?? null, ms: h.ms })),
      honesty: xmlHonesty(j),
    };
  }

  /**
   * One job's import file, whole, as the demo answers it: `{ filename, xml, count }` (and the simulated banner). One
   * envelope around one payload, so it is small enough to hold in a string. Works with the Tally PC off.
   */
  async xmlJob(companyId: string, jobId: string): Promise<XmlJobFile> {
    const { conn, name } = await this.tallyCompanyOf(companyId);
    const banner = this.connections.modeOf(conn) === 'SIMULATED' ? SIMULATED_BANNER : null;
    const j = await this.findJob(companyId, jobId);
    if (!j.payloadXml) throw new ConflictException({ error: ERROR_CODES.NO_XML, message: 'This job has no XML: it failed the pre-flight check.' });
    return { filename: `tally-${companyId}-${j.docNo.replace(/[^A-Za-z0-9-]+/g, '_')}.xml`, xml: this.envelope(name, j), count: 1, banner };
  }

  /**
   * One job, or every voucher dated in a range, as one import envelope naming the company, ready to stream. Works with the
   * Tally PC off. Everything that can refuse is checked here, before a byte is sent: an unknown job, no XML, a bad range, an
   * empty range, and a range holding more than MAX_XML_JOBS vouchers (cap + 1 seqs are read: never a silently cut file).
   * The vouchers themselves are read only as the file is written, XML_BATCH payloads a statement by seq, up to the last seq
   * counted here.
   */
  async xmlDownload(companyId: string, q: { jobId?: string; from?: string; to?: string }): Promise<XmlDownload> {
    if (q.jobId) {
      const { filename, xml, count, banner } = await this.xmlJob(companyId, q.jobId);
      return { filename, count, banner, chunks: (async function* () { yield xml; })() };
    }
    const { conn, name } = await this.tallyCompanyOf(companyId);
    const banner = this.connections.modeOf(conn) === 'SIMULATED' ? SIMULATED_BANNER : null;
    const { from, to } = q;
    const valid = (d?: string): d is string => isRealDate(d);
    if (!valid(from) || !valid(to) || from! > to!) throw new BadRequestException({ error: ERROR_CODES.DATE_RANGE, message: 'Choose a from date and a to date.' });
    // Both dates inclusive: the days counted with both ends, MAX_XML_RANGE_DAYS at most
    if (daysBetween(from!, to!) + 1 > MAX_XML_RANGE_DAYS) throw new BadRequestException({ error: ERROR_CODES.DATE_RANGE, message: `Choose at most ${MAX_XML_RANGE_DAYS} days.` });
    const mode = this.connections.modeOf(conn);
    const where = { companyId, mode, lane: 'VOUCHER' as const, docDate: { gte: toDbDate(from!), lte: toDbDate(to!) }, state: { not: 'SUPERSEDED' as const }, payloadXml: { not: '' } };
    const seqs = await this.prisma.tallyJob.findMany({ where, orderBy: { seq: 'asc' }, take: MAX_XML_JOBS + 1, select: { seq: true } });
    if (!seqs.length) throw new ConflictException({ error: ERROR_CODES.NOTHING, message: 'No voucher falls in those dates.' });
    if (seqs.length > MAX_XML_JOBS) {
      throw new UnprocessableEntityException({ error: ERROR_CODES.RANGE_TOO_LARGE, message: `More than ${MAX_XML_JOBS} vouchers fall in those dates: choose a shorter range.` });
    }
    const lastSeq = seqs[seqs.length - 1].seq;
    const prisma = this.prisma;
    const [head, tail] = importEnvelope(name, 'Vouchers', '\u0000').split('\u0000');
    async function* chunks(): AsyncGenerator<string> {
      yield head;
      let after: bigint | null = null;
      for (;;) {
        const page: { seq: bigint; payloadXml: string }[] = await prisma.tallyJob.findMany({
          where: { ...where, seq: { lte: lastSeq, ...(after != null ? { gt: after } : {}) } },
          orderBy: { seq: 'asc' },
          take: XML_BATCH,
          select: { seq: true, payloadXml: true },
        });
        if (page.length) yield page.map((p) => p.payloadXml).join('');
        if (page.length < XML_BATCH) break;
        after = page[page.length - 1].seq;
      }
      yield tail;
    }
    return { filename: `tally-${companyId}-${from}-to-${to}.xml`, count: seqs.length, banner, chunks: chunks() };
  }

  /**
   * GET /tally/xml with a date range: the download written straight to the socket, batch by batch, waiting for `drain` when the client reads
   * slowly. A client that goes away stops the reads (the generator is closed). A failure before the first byte is an ordinary
   * error reply; after it the connection is cut, so a broken file never looks complete.
   */
  async streamXml(companyId: string, q: { jobId?: string; from?: string; to?: string }, reply: FastifyReply) {
    const d = await this.xmlDownload(companyId, q);
    reply.hijack();
    const raw = reply.raw;
    let aborted = false;
    const onClose = () => {
      if (!raw.writableEnded) aborted = true;
    };
    // A write to a socket the client reset emits 'error': without a listener it would crash the process
    const onError = () => {
      aborted = true;
    };
    raw.on('close', onClose);
    raw.on('error', onError);
    try {
      for (const [header, value] of Object.entries(reply.getHeaders())) if (value !== undefined) raw.setHeader(header, value as any);
      raw.setHeader('Content-Type', 'application/xml; charset=utf-8');
      raw.setHeader('Cache-Control', 'no-store'); // reply.hijack skips the service's onSend hook
      raw.setHeader('Content-Disposition', `attachment; filename="${d.filename}"`);
      raw.setHeader('X-Tally-Count', String(d.count));
      if (d.banner) raw.setHeader('X-Tally-Banner', d.banner);
      raw.statusCode = 200;
      // Leaving the loop (a client gone, or one that stopped reading and was cut) closes the generator: no further batch is read
      for await (const chunk of d.chunks) {
        if (aborted) break;
        if (!(await writeChunk(raw, chunk, () => aborted))) {
          if (!aborted) this.logger.warn(`XML download for ${companyId}: the client did not read for ${XML_DRAIN_TIMEOUT_MS} ms, connection closed`);
          aborted = true;
          break;
        }
      }
      if (!aborted) raw.end();
    } catch (err) {
      this.logger.error(`XML download for ${companyId} stopped: ${(err as Error).message}`);
      raw.destroy();
    } finally {
      // The error listener stays: a late 'error' from the socket must still not crash the process
      raw.off('close', onClose);
    }
  }

  // ---------------------------------------------------------------------------
  // Paged lists (AGENT.md §3.3 keyset): every job and every difference, beyond the console's fixed summary
  // ---------------------------------------------------------------------------

  /**
   * Job rows newest first by seq, at most `limit`, of some states and kinds. Every state (and kind) asked for is one range of an
   * index whose last column is seq, ordered and bounded by the index's whole key (background-jobs.md 1a): with plain equalities
   * and ORDER BY seq PostgreSQL walked the unique index on seq and threw the other states away (200,000 rows for a page, PG 18).
   */
  private jobsPage(companyId: string, mode: TallyMode, q: { states: TallyJobState[] | null; kinds: TallyJobKind[] | null; before: bigint | null; limit: number }): Promise<JobRowSource[]> {
    const before = q.before ?? MAX_SEQ;
    if (q.kinds) {
      return this.prisma.$queryRaw<JobRowSource[]>`/* jobs-by-kind */
        SELECT j.* FROM unnest(${q.kinds}::text[]) AS k(kind) CROSS JOIN unnest(${q.states ?? ALL_STATES}::text[]) AS s(state)
         CROSS JOIN LATERAL (
           SELECT ${JOB_COLUMNS} FROM tally_jobs t
            WHERE (t."companyId", t.mode, t.kind, t.state, t.seq) < (${companyId}, ${mode}::"TallyMode", k.kind::"TallyJobKind", s.state::"TallyJobState", ${before}::bigint)
              AND (t."companyId", t.mode, t.kind, t.state) >= (${companyId}, ${mode}::"TallyMode", k.kind::"TallyJobKind", s.state::"TallyJobState")
            ORDER BY t."companyId" DESC, t.mode DESC, t.kind DESC, t.state DESC, t.seq DESC LIMIT ${q.limit}::int) j
         ORDER BY j.seq DESC LIMIT ${q.limit}::int`;
    }
    if (q.states) {
      return this.prisma.$queryRaw<JobRowSource[]>`/* jobs-by-state */
        SELECT j.* FROM unnest(${q.states}::text[]) AS s(state)
         CROSS JOIN LATERAL (
           SELECT ${JOB_COLUMNS} FROM tally_jobs t
            WHERE (t."companyId", t.mode, t.state, t.seq) < (${companyId}, ${mode}::"TallyMode", s.state::"TallyJobState", ${before}::bigint)
              AND (t."companyId", t.mode, t.state) >= (${companyId}, ${mode}::"TallyMode", s.state::"TallyJobState")
            ORDER BY t."companyId" DESC, t.mode DESC, t.state DESC, t.seq DESC LIMIT ${q.limit}::int) j
         ORDER BY j.seq DESC LIMIT ${q.limit}::int`;
    }
    return this.prisma.$queryRaw<JobRowSource[]>`/* jobs-newest */
      SELECT ${JOB_COLUMNS} FROM tally_jobs t
       WHERE (t."companyId", t.mode, t.seq) < (${companyId}, ${mode}::"TallyMode", ${before}::bigint) AND (t."companyId", t.mode) >= (${companyId}, ${mode}::"TallyMode")
       ORDER BY t."companyId" DESC, t.mode DESC, t.seq DESC LIMIT ${q.limit}::int`;
  }

  /** The console's queue order: masters first, then by seq, across the waiting states, each one range of [companyId, mode, state, lane, seq]. */
  private queuePage(companyId: string, mode: TallyMode, after: { lane: TallyLane; seq: bigint } | null, limit: number): Promise<JobRowSource[]> {
    const lane = after?.lane ?? 'MASTER';
    const seq = after?.seq ?? BigInt(0);
    return this.prisma.$queryRaw<JobRowSource[]>`/* queue-page */
      SELECT j.* FROM unnest(${['QUEUED', 'HELD', 'SENDING']}::text[]) AS s(state)
       CROSS JOIN LATERAL (
         SELECT ${JOB_COLUMNS} FROM tally_jobs t
          WHERE (t."companyId", t.mode, t.state, t.lane, t.seq) > (${companyId}, ${mode}::"TallyMode", s.state::"TallyJobState", ${lane}::"TallyLane", ${seq}::bigint)
            AND (t."companyId", t.mode, t.state) <= (${companyId}, ${mode}::"TallyMode", s.state::"TallyJobState")
          ORDER BY t."companyId", t.mode, t.state, t.lane, t.seq LIMIT ${limit}::int) j
       ORDER BY j.lane, j.seq LIMIT ${limit}::int`;
  }

  /** The needs-a-person list, oldest first, each state one range of [companyId, mode, state, seq]. */
  private personPage(companyId: string, mode: TallyMode, after: bigint, limit: number): Promise<JobRowSource[]> {
    return this.prisma.$queryRaw<JobRowSource[]>`/* person-page */
      SELECT j.* FROM unnest(${PERSON_STATES}::text[]) AS s(state)
       CROSS JOIN LATERAL (
         SELECT ${JOB_COLUMNS} FROM tally_jobs t
          WHERE (t."companyId", t.mode, t.state, t.seq) > (${companyId}, ${mode}::"TallyMode", s.state::"TallyJobState", ${after}::bigint)
            AND (t."companyId", t.mode, t.state) <= (${companyId}, ${mode}::"TallyMode", s.state::"TallyJobState")
          ORDER BY t."companyId", t.mode, t.state, t.seq LIMIT ${limit}::int) j
       ORDER BY j.seq LIMIT ${limit}::int`;
  }

  /**
   * The jobs of a range of document dates, newest document first. Each state asked for is one range of [companyId, mode, state,
   * docDate, seq] (0.2.0 step 5-17, LISTS-AND-QUERIES Q18 to Q21), read by itself and merged: before, the state was checked row by
   * row inside the dates, so a rare state (a refused job in a year of synced ones) read every job of the window. A kind is checked
   * row by row inside its state's dates (a lane or a kind is one of a dozen, not a rare value); with no state, the dates' own index.
   */
  private datedPage(range: JobRange, q: { states: TallyJobState[] | null; kinds: TallyJobKind[] | null; limit: number }): Promise<JobRowSource[]> {
    const kinds = q.kinds ? Prisma.sql` AND t.kind = ANY(${q.kinds}::text[]::"TallyJobKind"[])` : Prisma.empty;
    if (q.states) {
      return this.prisma.$queryRaw<JobRowSource[]>`/* jobs-by-state-and-date */
        SELECT j.* FROM unnest(${q.states}::text[]) AS s(state)
         CROSS JOIN LATERAL (
           SELECT ${JOB_COLUMNS} FROM tally_jobs t
            WHERE (t."companyId", t.mode, t.state, t."docDate", t.seq) < (${range.companyId}, ${range.mode}::"TallyMode", s.state::"TallyJobState", ${range.before.docDate ?? range.to ?? 'infinity'}::date, ${range.before.seq}::bigint)
              AND (t."companyId", t.mode, t.state, t."docDate") >= (${range.companyId}, ${range.mode}::"TallyMode", s.state::"TallyJobState", ${range.from ?? '-infinity'}::date)${kinds}
            ORDER BY t."companyId" DESC, t.mode DESC, t.state DESC, t."docDate" DESC, t.seq DESC LIMIT ${q.limit}::int) j
         ORDER BY j."docDate" DESC, j.seq DESC LIMIT ${q.limit}::int`;
    }
    return this.prisma.$queryRaw<JobRowSource[]>`/* jobs-by-date */
      SELECT ${JOB_COLUMNS} FROM tally_jobs t WHERE ${jobBounds(range)}${kinds}
       ORDER BY ${jobOrder(range)} LIMIT ${q.limit}::int`;
  }

  /**
   * GET /tally/jobs: job rows newest first by seq, or by document date inside from/to, filtered by state, lane and kind, or one
   * of the console's lists (`view`, which takes no dates); `cursor` continues.
   */
  async listJobs(companyId: string, q: JobsListQuery, inMode?: TallyMode): Promise<Page<ReturnType<typeof jobRow>>> {
    const mode = inMode ?? this.connections.modeOf(await this.connections.active(companyId));
    const limit = q.limit ?? 25;
    let rows: JobRowSource[];
    let sortBy = 'seq';
    let order: 'asc' | 'desc' = 'desc';
    let valueOf = (r: JobRowSource) => String(r.seq);
    if (q.view && datedRange(q)) throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'from and to go with state, lane and kind, not with a view.' });
    if (q.view === 'queue') {
      sortBy = 'lane';
      order = 'asc';
      valueOf = (r) => `${r.lane}:${r.seq}`;
      const position = q.cursor ? decodeCursor(q.cursor, sortBy, order) : null;
      const [lane, seq] = position ? String(position.value).split(':') : [];
      if (position && ((lane !== 'MASTER' && lane !== 'VOUCHER') || !/^\d{1,19}$/.test(seq ?? ''))) throw new BadRequestException({ error: 'INVALID_CURSOR', message: 'The cursor is not valid' });
      rows = await this.queuePage(companyId, mode, position ? { lane: lane as TallyLane, seq: BigInt(seq) } : null, limit + 1);
    } else if (q.view === 'not-checked') {
      // On its own small index: the few that could not be read again after a stop
      const position = q.cursor ? decodeCursor(q.cursor, sortBy, order) : null;
      rows = await this.prisma.tallyJob.findMany({
        where: { companyId, mode, notCheckedSince: { not: null }, state: { in: ['SYNCED', 'VERIFIED'] }, ...(position ? { seq: { lt: seqOf(position.value) } } : {}) },
        orderBy: [{ companyId: 'desc' }, { mode: 'desc' }, { seq: 'desc' }],
        take: limit + 1,
        select: JOB_ROW_SELECT,
      });
    } else if (q.view === 'numbers-waiting') {
      order = 'asc';
      const position = q.cursor ? decodeCursor(q.cursor, sortBy, order) : null;
      rows = await this.numbersPage(companyId, mode, position ? seqOf(position.value) : BigInt(0), limit + 1);
    } else if (q.view === 'needs-person') {
      order = 'asc';
      const position = q.cursor ? decodeCursor(q.cursor, sortBy, order) : null;
      rows = await this.personPage(companyId, mode, position ? seqOf(position.value) : BigInt(0), limit + 1);
    } else {
      const place = this.newestFirst(companyId, mode, q);
      ({ sortBy, valueOf } = place);
      const kinds = q.kind?.length ? (q.kind as TallyJobKind[]) : null;
      // A lane is its kinds: masters are four, vouchers the rest
      const ofLane = q.lane ? ALL_KINDS.filter((k) => laneOf(k) === q.lane) : null;
      // Recent: what went, was replaced or settled, and what was withdrawn before it went (D-N10)
      const states = q.view === 'recent' ? SERIES_DONE_STATES : q.state?.length ? (q.state as TallyJobState[]) : null;
      const wanted = q.view === 'recent' ? null : kinds && ofLane ? kinds.filter((k) => ofLane.includes(k)) : kinds ?? ofLane;
      if (wanted && !wanted.length) rows = [];
      else if (datedRange(q)) rows = await this.datedPage(place.range, { states, kinds: wanted, limit: limit + 1 });
      else rows = await this.jobsPage(companyId, mode, { states, kinds: wanted, before: place.range.before.seq, limit: limit + 1 });
    }
    const page = cursorPage(rows, limit, sortBy, order, valueOf);
    return { ...page, items: page.items.map(jobRow) };
  }

  /**
   * GET /tally/differences: difference views newest first by (foundAt, id), filtered by state, kind, how and when (from/to on
   * foundAt) it was found; `cursor` continues. Each state (and kind) asked for is one range of its index, read by itself and merged.
   */
  async listDifferences(companyId: string, q: DifferencesListQuery, inMode?: TallyMode): Promise<Page<ReturnType<typeof diffView>>> {
    const mode = inMode ?? this.connections.modeOf(await this.connections.active(companyId));
    const limit = q.limit ?? 25;
    const order = 'desc' as const;
    const position = q.cursor ? decodeCursor(q.cursor, 'foundAt', order) : null;
    const foundAt = dateRange(q.from, q.to);
    const states = q.state?.length ? (q.state as TallyDifference['state'][]) : q.kind?.length ? DIFFERENCE_STATES : [null];
    const kinds = q.kind?.length ? (q.kind as TallyDifference['kind'][]) : [null];
    const ranges = kinds.flatMap((kind) => states.map((state) => ({ ...(kind ? { kind } : {}), ...(state ? { state } : {}) })));
    // Each (kind, state) asked for is one range of its index, ordered and limited there; the page is ordered and cut over their
    // union, all in one statement: nothing is merged, sorted or cut in memory (owner, 1 Dec 2026)
    const after = position ? { at: new Date(String(position.value)), id: position.id } : null;
    if (after && Number.isNaN(after.at.getTime())) throw new BadRequestException({ error: 'INVALID_CURSOR', message: 'The cursor is not valid' });
    const arms = ranges.map((range) => Prisma.sql`(
      SELECT * FROM tally_differences
       WHERE "companyId" = ${companyId} AND mode = ${mode}::"TallyMode"
         ${range.kind ? Prisma.sql`AND kind = ${range.kind}::"TallyDifferenceKind"` : Prisma.empty}
         ${range.state ? Prisma.sql`AND state = ${range.state}::"TallyDifferenceState"` : Prisma.empty}
         ${q.foundBy ? Prisma.sql`AND "foundBy" = ${q.foundBy}::"TallyFoundBy"` : Prisma.empty}
         ${q.cause ? Prisma.sql`AND cause = ${q.cause}` : Prisma.empty}
         ${foundAt?.gte ? Prisma.sql`AND "foundAt" >= ${foundAt.gte}` : Prisma.empty}
         ${foundAt?.lt ? Prisma.sql`AND "foundAt" < ${foundAt.lt}` : Prisma.empty}
         ${after ? Prisma.sql`AND ("foundAt", id) < (${after.at}, ${after.id}::uuid)` : Prisma.empty}
       ORDER BY "foundAt" DESC, id DESC
       LIMIT ${limit + 1}::int)`);
    const rows = await this.prisma.$queryRaw<TallyDifference[]>`
      SELECT * FROM (${Prisma.join(arms, ' UNION ALL ')}) d ORDER BY "foundAt" DESC, id DESC LIMIT ${limit + 1}::int`;
    const page = cursorPage(rows, limit, 'foundAt', order, (r) => r.foundAt.toISOString());
    return { ...page, items: await this.diffViews(companyId, mode, page.items) };
  }

  /** Both sides of each difference, with when each was read and the app's change that waits: a few reads for the page. */
  private async diffViews(companyId: string, mode: TallyMode, diffs: TallyDifference[]) {
    if (!diffs.length) return [];
    const jobs = await this.judgedJobs(companyId, mode, diffs.map((d) => d.jobRef).filter((r): r is string => !!r));
    const linkIds = [...new Set(diffs.map((d) => d.voucherLinkId))];
    const links = new Map((await this.prisma.tallyVoucherLink.findMany({ where: { id: { in: linkIds } }, take: linkIds.length, select: { id: true, foreignRef: true, lastReadAt: true, deleted: true, mark: true } })).map((l) => [l.id, l]));
    const waitingIds = [...new Set(diffs.map((d) => d.waitingJobId).filter((w): w is string => !!w))];
    const waiting = new Map((waitingIds.length ? await this.prisma.tallyJob.findMany({ where: { id: { in: waitingIds } }, take: waitingIds.length }) : []).map((j) => [j.id, j]));
    const names = await this.staffNames(diffs.map((d) => d.settledBy));
    return diffs.map((d) => {
      const job = d.jobRef ? jobs.get(d.jobRef) ?? null : null;
      const change = d.waitingJobId ? waiting.get(d.waitingJobId) ?? null : null;
      // The waiting change is the latest job: the app's side shown is what was last agreed, and the change beside it
      return diffView(d, job && change && job.id === change.id && d.agreed ? ({ ...job, compareTo: d.agreed } as TallyJob) : job, names, { link: links.get(d.voucherLinkId) ?? null, waiting: change });
    });
  }

  /** GET /tally/nightly: runs newest first by (at, id), or those of from/to (at). */
  async listNightly(companyId: string, q: DatedQuery, inMode?: TallyMode) {
    const mode = inMode ?? this.connections.modeOf(await this.connections.active(companyId));
    const limit = q.limit ?? 25;
    const position = q.cursor ? decodeCursor(q.cursor, 'at', 'desc') : null;
    const at = dateRange(q.from, q.to);
    // The exact ranges of bounded-list.ts after the cursor (same at, an id past; then an older at), each its own index range
    const where: Prisma.TallyNightlyRunWhereInput = { companyId, mode, ...(at ? { at } : {}) };
    const rows = await nextBatch(NIGHTLY_ORDER, where, position ? ({ id: position.id, at: position.value } as unknown as TallyNightlyRun) : null, limit + 1, (args) =>
      this.prisma.tallyNightlyRun.findMany({ ...(args as Prisma.TallyNightlyRunFindManyArgs) }),
    );
    const page = cursorPage(rows, limit, 'at', 'desc', (r) => r.at.toISOString());
    return { ...page, items: page.items.map((n) => ({ ...n, at: fmtAt(n.at), finishedAt: fmtAt(n.finishedAt), windowFrom: fromDbDate(n.windowFrom) })) };
  }

  /** GET /tally/series: each series and year's expected next number, with how many jobs wait in it. */
  async listSeries(companyId: string, q: PageQuery, inMode?: TallyMode) {
    const mode = inMode ?? this.connections.modeOf(await this.connections.active(companyId));
    const limit = q.limit ?? 25;
    const position = q.cursor ? decodeCursor(q.cursor, 'seriesKey', 'asc') : null;
    const [key, fy] = position ? [String(position.value), position.id] : [null, null];
    const rows = await this.prisma.seriesExpected.findMany({
      where: { companyId, mode, ...(key ? { seriesKey: { gte: key }, OR: [{ seriesKey: { gt: key } }, { seriesKey: key, fy: { gt: fy! } }] } : {}) },
      orderBy: [{ companyId: 'asc' }, { mode: 'asc' }, { seriesKey: 'asc' }, { fy: 'asc' }],
      take: limit + 1,
    });
    const items = rows.slice(0, limit);
    const held = await this.heldPerSeries(companyId, mode, items);
    const last = items[items.length - 1];
    return {
      items: items.map((s, i) => ({ seriesKey: s.seriesKey, fy: s.fy, expectedNext: s.expectedNext, held: held[i] ?? 0 })),
      pagination: { limit, totalItems: null as number | null },
      nextCursor: rows.length > limit && last ? encodeCursor({ value: last.seriesKey, id: last.fy }, 'seriesKey', 'asc') : null,
    };
  }

  /**
   * How many numbered CREATE jobs are held in each series of a page, up to COUNT_CAP each: one statement for the page (Q12, 0.2.0
   * step 2a-1), each series a range of tally_jobs_open_series that stops at the cap. Answers the counts in the page's order.
   */
  private async heldPerSeries(companyId: string, mode: TallyMode, page: { seriesKey: string; fy: string }[]): Promise<number[]> {
    if (!page.length) return [];
    const rows = await this.prisma.$queryRaw<{ i: number; held: number }[]>`/* series-held */
      SELECT k.i::int AS i, c.held FROM unnest(${page.map((s) => s.seriesKey)}::text[], ${page.map((s) => s.fy)}::text[]) WITH ORDINALITY AS k(key, fy, i)
       CROSS JOIN LATERAL (
         SELECT count(*)::int AS held FROM (
           SELECT 1 FROM tally_jobs j
            WHERE j."companyId" = ${companyId} AND j.mode = ${mode}::"TallyMode" AND j."seriesKey" = k.key AND j."seriesFy" = k.fy AND j."seriesNo" IS NOT NULL
              AND j.action = 'CREATE' AND j.state = 'HELD'
            LIMIT ${COUNT_CAP}::int) capped) c`;
    const held: number[] = new Array(page.length).fill(0);
    for (const r of rows) held[r.i - 1] = r.held;
    return held;
  }

  /** GET /tally/voucher-types: the types as Tally holds them, by name. */
  async listVoucherTypes(companyId: string, q: PageQuery) {
    const limit = q.limit ?? 25;
    const position = q.cursor ? decodeCursor(q.cursor, 'nameKey', 'asc') : null;
    const rows = await this.prisma.tallyVoucherType.findMany({
      where: { companyId, ...(position ? { nameKey: { gt: String(position.value) } } : {}) },
      orderBy: [{ companyId: 'asc' }, { nameKey: 'asc' }],
      take: limit + 1,
    });
    const items = rows.slice(0, limit);
    const last = items[items.length - 1];
    return {
      items: items.map((t) => ({ name: t.name, parent: t.parent, series: t.series, unsafe: t.unsafe, seenAt: fmtAt(t.seenAt) })),
      pagination: { limit, totalItems: null as number | null },
      nextCursor: rows.length > limit && last ? encodeCursor({ value: last.nameKey, id: last.nameKey }, 'nameKey', 'asc') : null,
    };
  }

  /** GET /tally/pull: what is read from Tally in this epoch, in the order each was first asked. */
  async listPull(companyId: string, q: PageQuery) {
    const conn = await this.connections.active(companyId);
    const limit = q.limit ?? 25;
    const position = q.cursor ? decodeCursor(q.cursor, 'id', 'asc') : null;
    const rows = await this.prisma.tallyPullCursor.findMany({
      where: { companyId, mode: this.connections.modeOf(conn), epoch: conn?.epoch ?? 0, ...(position ? { id: { gt: position.id } } : {}) },
      orderBy: [{ companyId: 'asc' }, { mode: 'asc' }, { epoch: 'asc' }, { id: 'asc' }],
      take: limit + 1,
    });
    const page = cursorPage(rows, limit, 'id', 'asc', (r) => r.id);
    return { ...page, items: page.items.map(pullView) };
  }

  /**
   * The read templates of the mode this company's connection is in (0.2.0 step 5-4): one small list, a fixed set of kinds, so no
   * paging. The same rows serve both companies (one Tally engine).
   */
  async listReadTemplates(companyId: string) {
    const conn = await this.connections.active(companyId);
    const mode = this.connections.modeOf(conn);
    const rows = await this.prisma.tallyReadTemplate.findMany({ where: { mode }, orderBy: [{ mode: 'asc' }, { kind: 'asc' }], take: 50 });
    return { mode, items: rows.map(readTemplateView) };
  }

  /** The company's TallyMapping. The name fixes are their own list (GET /tally/name-fixes): the newest of them are shown here. */
  async mappingView(companyId: string) {
    const row = await this.mapping.ensure(this.prisma, companyId);
    const overrides = await this.prisma.tallyNameOverride.findMany({ where: { companyId }, orderBy: [{ createdAt: 'desc' }, { id: 'desc' }], take: MAPPING_FIXES + 1 });
    const shown = overrides.slice(0, MAPPING_FIXES);
    const last = shown[shown.length - 1];
    return {
      ...this.mapping.toData(row),
      updatedAt: fmtAt(row.updatedAt),
      overrides: shown.map((o) => nameFixView(o)),
      overridesNextCursor: overrides.length > MAPPING_FIXES && last ? encodeCursor({ value: last.createdAt.toISOString(), id: last.id }, 'createdAt', 'desc') : null,
    };
  }
}

/** The name fixes the mapping shows before its list goes on. */
const MAPPING_FIXES = 100;
/** Above any seq: the first page of a list by seq descending. */
const MAX_SEQ = BigInt('9223372036854775807');
const DIFFERENCE_STATES: TallyDifference['state'][] = ['OPEN', 'RESENT', 'ACCEPTED', 'BROUGHT_IN', 'RESOLVED', 'BRINGING_IN'];

/** How far what was deleted in Tally is known: the last whole night check, and the lists the present one still waits for. */
function deletionsView(c: Pick<FreshRow, 'deletionsTo' | 'deletionsFrom' | 'deletionsUpTo' | 'runAt' | 'lists'>) {
  const to = fromDbDate(c.deletionsTo);
  const from = fromDbDate(c.deletionsFrom);
  const upTo = fromDbDate(c.deletionsUpTo);
  // The last lists covered only what the period open in Tally showed: that is all that was checked then
  const part = from && upTo ? `, since then only vouchers dated ${formatBusinessDate(from)} to ${formatBusinessDate(upTo)} (the period open in Tally)` : '';
  const checked = (to ? `Deletions checked up to ${formatBusinessDate(to)}` : part ? 'Deletions not checked whole yet' : 'Deletions not checked yet') + part;
  return { checkedTo: to, onlyFrom: from, onlyTo: upTo, listsLeft: c.lists, waitingSince: fmtAt(c.runAt), text: c.runAt ? `${checked}, ${c.lists} list${c.lists === 1 ? '' : 's'} left` : checked };
}

interface FreshRow {
  mode: TallyMode; clientId: string | null; lastHelloAt: Date | null; counterAt: Date | null; tallyReachable: boolean; companyOpen: boolean; backup: boolean; breakerAt: Date | null; heldCode: string | null;
  paused: boolean; recheckSince: Date | null; noCounterSince: Date | null; priorToCheck: boolean; hiddenFrom: Date | null; hiddenTo: Date | null; hiddenUntil: Date | null; deletionsFrom: Date | null; deletionsUpTo: Date | null; viewFails: unknown; names: boolean;
  tallyTroubleText: string | null; deletionsTo: Date | null; runAt: Date | null; lists: number; vchCounter: bigint | null; position: bigint | null; stopped: boolean; bodies: number; differences: number; pushes: number; unchecked: number;
}

/** What of an owner is not read, since when and for how many rounds: kinds and counts, never a document. */
function viewFailsView(raw: unknown) {
  return Object.entries((raw ?? {}) as Record<string, { since: string; rounds: number; rows?: string[] }>)
    .map(([what, f]) => ({ what: KIND_LABEL[what as TallyJobKind] ?? 'The whole round', since: f.since, rounds: f.rounds, documents: f.rows?.length || null }))
    .sort((a, b) => a.since.localeCompare(b.since));
}

/** A cursor's seq, or 400: a cursor is a position, never a way to fail. */
function seqOf(value: string | number | null): bigint {
  const s = String(value ?? '');
  if (!/^\d{1,19}$/.test(s)) throw new BadRequestException({ error: 'INVALID_CURSOR', message: 'The cursor is not valid' });
  return BigInt(s);
}

/** "11:52" on the business zone's clock. */
function timeOf(at: Date): string {
  const m = wallClock(undefined, at).minutes;
  return `${String(Math.floor(m / 60)).padStart(2, '0')}:${String(m % 60).padStart(2, '0')}`;
}
