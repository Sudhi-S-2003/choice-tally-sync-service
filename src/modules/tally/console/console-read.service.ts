import { BadRequestException, ConflictException, Injectable, Logger, NotFoundException, UnprocessableEntityException } from '@nestjs/common';
import { Prisma, TallyDifference, TallyJob } from '@prisma/client';
import type { FastifyReply } from 'fastify';
import { ERROR_CODES, MAX_CHIP_REFS, MAX_XML_JOBS, MAX_XML_RANGE_DAYS, XML_BATCH, XML_DRAIN_TIMEOUT_MS } from '../../../common/constants/business.constants';
import { cursorPage, decodeCursor, keysetWhere, orderByKeyset } from '../../../common/dto/cursor';
import { RequestUser } from '../../../common/decorators/current-user.decorator';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { chipFor, KIND_LABEL, SIMULATED_BANNER, STATE_LABEL, STATES, TallyChipView, XML_HONESTY } from '../domain/labels';
import { maskBank, Names } from '../domain/mapping';
import { parseRef, PENDING_STATES, PERSON_STATES, DONE_STATES, OPEN_DIFFERENCE_STATES } from '../domain/rules';
import type { TallyJobKind, TallyJobState, TallyLane } from '../domain/types';
import { importEnvelope, plainLines, voucherTotal } from '../domain/xml';
import { ConnectionsService } from '../connections/connections.service';
import { MappingService } from '../mapping/mapping.service';
import { OwnerReaderService } from '../sources/owner-reader.service';
import { diffView, fmtAt, JOB_ROW_SELECT, jobRow, parsedOf } from './presenters';
import { toDbDate } from '../queue/queue.service';

const ISO_DATE = /^\d{4}-\d{2}-\d{2}$/;
const DAY_MS = 24 * 60 * 60 * 1000;
/** The console shows at most this many differences: every open one first. */
const CONSOLE_DIFFERENCES = 100;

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

export interface JobsListQuery { cursor?: string; limit?: number; state?: string[]; lane?: string; kind?: string[] }
export interface DifferencesListQuery { cursor?: string; limit?: number; state?: string[]; kind?: string[] }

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
  ) {}

  /** Document → chip word: the latest job per ref in the current mode that is not replaced. No values, no names. */
  async chips(companyId: string, refsParam: string | undefined): Promise<Record<string, TallyChipView>> {
    const refs = [...new Set((refsParam ?? '').split(',').map((r) => r.trim()).filter(Boolean))];
    if (refs.length > MAX_CHIP_REFS) throw new BadRequestException({ error: ERROR_CODES.TOO_MANY_REFS, message: `At most ${MAX_CHIP_REFS} refs at a time.` });
    if (!refs.length) throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'refs is required: <KIND>:<id>, comma separated.' });
    for (const r of refs) {
      if (r.length > 100 || !parseRef(r) || !/^[A-Za-z0-9._:-]+$/.test(r)) throw new BadRequestException({ error: ERROR_CODES.INVALID_REF, message: `${r.slice(0, 100)} is not a <KIND>:<id> ref.` });
    }
    const mode = this.connections.modeOf(await this.connections.active(companyId));
    const jobs = await this.prisma.tallyJob.findMany({ where: { companyId, mode, ref: { in: refs }, state: { not: 'SUPERSEDED' } }, orderBy: { seq: 'desc' }, select: { ref: true, state: true } });
    const out: Record<string, TallyChipView> = {};
    for (const j of jobs) {
      if (out[j.ref]) continue;
      const chip = chipFor(j.state as TallyJobState);
      if (chip) out[j.ref] = chip;
    }
    return out;
  }

  /** The dashboard's small count (demo notYetInTally). */
  async notYet(companyId: string) {
    const mode = this.connections.modeOf(await this.connections.active(companyId));
    const [vouchers, masters, needsPerson, differences] = await Promise.all([
      this.prisma.tallyJob.count({ where: { companyId, mode, lane: 'VOUCHER', state: { in: PENDING_STATES } } }),
      this.prisma.tallyJob.count({ where: { companyId, mode, lane: 'MASTER', state: { in: PENDING_STATES } } }),
      this.prisma.tallyJob.count({ where: { companyId, mode, state: { in: PERSON_STATES } } }),
      this.prisma.tallyDifference.count({ where: { companyId, mode, state: { in: OPEN_DIFFERENCE_STATES } } }),
    ]);
    return { count: vouchers, masters, needsPerson, differences };
  }

  async console(companyId: string, now = new Date()) {
    const conn = await this.connections.active(companyId);
    const mode = this.connections.modeOf(conn);
    const mappingRow = await this.mapping.ensure(this.prisma, companyId);
    const mapping = this.mapping.toData(mappingRow);
    const where = { companyId, mode };
    const [grouped, laneGroups, oldest, needsPerson, queue, recent, openDiffs, nightly, series, heldBySeries, delay] = await Promise.all([
      this.prisma.tallyJob.groupBy({ by: ['state'], where, _count: { _all: true } }),
      this.prisma.tallyJob.groupBy({ by: ['lane'], where: { ...where, state: { in: PENDING_STATES } }, _count: { _all: true } }),
      // The oldest waiting job by seq (the order jobs were made in), on the [companyId, mode, state, lane, seq] index
      this.prisma.tallyJob.findFirst({ where: { ...where, state: { in: PENDING_STATES } }, orderBy: { seq: 'asc' }, select: { createdAt: true } }),
      this.prisma.tallyJob.findMany({ where: { ...where, state: { in: PERSON_STATES } }, orderBy: { seq: 'asc' }, take: 200, select: JOB_ROW_SELECT }),
      this.prisma.tallyJob.findMany({ where: { ...where, state: { in: ['QUEUED', 'HELD', 'SENDING'] } }, orderBy: [{ lane: 'asc' }, { seq: 'asc' }], take: 200, select: JOB_ROW_SELECT }),
      this.prisma.tallyJob.findMany({ where: { ...where, state: { in: DONE_STATES } }, orderBy: { seq: 'desc' }, take: 50, select: JOB_ROW_SELECT }),
      // Open differences first, newest first, on [companyId, mode, state, foundAt, id]; the rest fill up to 100 below
      this.prisma.tallyDifference.findMany({ where: { ...where, state: { in: OPEN_DIFFERENCE_STATES } }, orderBy: [{ foundAt: 'desc' }, { id: 'desc' }], take: CONSOLE_DIFFERENCES }),
      this.prisma.tallyNightlyRun.findMany({ where, orderBy: { at: 'desc' }, take: 30 }),
      this.prisma.seriesExpected.findMany({ where, orderBy: [{ seriesKey: 'asc' }, { fy: 'asc' }], take: 200 }),
      this.prisma.tallyJob.groupBy({ by: ['seriesKey', 'seriesFy'], where: { ...where, state: 'HELD', action: 'CREATE', seriesKey: { not: null } }, _count: { _all: true } }),
      this.prisma.$queryRaw<{ ms: number | null }[]>`SELECT AVG(EXTRACT(EPOCH FROM ("syncedAt" - "createdAt")) * 1000)::float8 AS ms FROM tally_jobs WHERE "companyId" = ${companyId} AND mode = ${mode}::"TallyMode" AND origin = 'APP' AND "syncedAt" IS NOT NULL AND "createdAt" >= ${new Date(now.getTime() - 30 * DAY_MS)}`,
    ]);
    const counts = Object.fromEntries(STATES.map((s) => [s, 0])) as Record<TallyJobState, number>;
    for (const g of grouped) counts[g.state as TallyJobState] = g._count._all;
    const lanes: Record<TallyLane, number> = { MASTER: 0, VOUCHER: 0 };
    for (const g of laneGroups) lanes[g.lane as TallyLane] = g._count._all;
    // Masters first in the queue (lane MASTER sorts before VOUCHER). Every open difference shows before any settled one
    const settled = openDiffs.length < CONSOLE_DIFFERENCES
      ? await this.prisma.tallyDifference.findMany({ where: { ...where, state: { notIn: OPEN_DIFFERENCE_STATES } }, orderBy: [{ foundAt: 'desc' }, { id: 'desc' }], take: CONSOLE_DIFFERENCES - openDiffs.length })
      : [];
    const diffs = [...openDiffs, ...settled];
    const diffJobs = await this.latestVoucherJobs(companyId, mode, diffs.map((d) => d.jobRef).filter((r): r is string => !!r));
    const held = new Map(heldBySeries.map((h) => [`${h.seriesKey}|${h.seriesFy}`, h._count._all]));
    const { systemLedgers, banks } = await this.ownerParts(companyId, mapping);
    const names = await this.staffNames(diffs.map((d) => d.settledBy));
    return {
      banner: mode === 'SIMULATED' ? SIMULATED_BANNER : null,
      xmlHonesty: XML_HONESTY,
      company: companyId,
      tallyCompany: conn?.tallyCompanyName ?? mapping.tallyCompany,
      mode,
      health: {
        agent: this.connections.agentAlive(conn, now),
        agentVersion: conn?.agentVersion ?? null,
        lastHelloAt: fmtAt(conn?.lastHelloAt),
        reachable: !!conn?.tallyReachable,
        companyOpen: !!conn?.companyOpen,
        backup: !!conn?.backup,
        paused: !!conn?.paused,
        lastSendAt: fmtAt(conn?.lastSendAt),
        lastReadAt: fmtAt(conn?.lastReadAt),
        text: this.connections.healthText(conn, now),
      },
      syncStart: fmtAt(conn?.syncStart),
      counts,
      lanes,
      oldestAgeMs: oldest ? now.getTime() - oldest.createdAt.getTime() : null,
      averageDelayMs: delay[0]?.ms != null ? Math.round(delay[0].ms) : null,
      needsPerson: needsPerson.map(jobRow),
      queue: queue.map(jobRow),
      recent: recent.map(jobRow),
      differences: diffs.map((d) => diffView(d, d.jobRef ? diffJobs.get(d.jobRef) ?? null : null, names)),
      nightly: nightly.map((n) => ({ ...n, at: fmtAt(n.at), finishedAt: fmtAt(n.finishedAt), windowFrom: n.windowFrom.toISOString().slice(0, 10) })),
      series: series.map((s) => ({ seriesKey: s.seriesKey, fy: s.fy, expectedNext: s.expectedNext, held: held.get(`${s.seriesKey}|${s.fy}`) ?? 0 })),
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

  private async latestVoucherJobs(companyId: string, mode: string, refs: string[]): Promise<Map<string, TallyJob>> {
    if (!refs.length) return new Map();
    const jobs = await this.prisma.tallyJob.findMany({ where: { companyId, mode: mode as any, ref: { in: [...new Set(refs)] }, lane: 'VOUCHER' }, orderBy: { seq: 'desc' } });
    const out = new Map<string, TallyJob>();
    for (const j of jobs) if (!out.has(j.ref)) out.set(j.ref, j);
    return out;
  }

  /** The other company's summary, or null when there is none or the caller may not open it (README decision 17). */
  async sister(companyId: string, user: RequestUser) {
    const other = companyId === 'CTL' ? 'FS' : 'CTL';
    if (!user.companies?.includes(other)) return null;
    const conn = await this.connections.active(other);
    if (!conn) return null;
    const mode = conn.mode;
    const [pending, needsPerson] = await Promise.all([
      this.prisma.tallyJob.count({ where: { companyId: other, mode, state: { in: PENDING_STATES } } }),
      this.prisma.tallyJob.count({ where: { companyId: other, mode, state: { in: PERSON_STATES } } }),
    ]);
    return {
      company: other, tallyCompany: conn.tallyCompanyName, mode, reachable: conn.tallyReachable, companyOpen: conn.companyOpen, backup: conn.backup, paused: conn.paused,
      pending, needsPerson, lastSendAt: fmtAt(conn.lastSendAt), lastReadAt: fmtAt(conn.lastReadAt),
    };
  }

  /** Every word must appear in the number, party, document id, ref or kind label. The latest 50. */
  async search(companyId: string, q: string | undefined) {
    const words = (q ?? '').trim().toLowerCase().split(/\s+/).filter(Boolean).slice(0, 10);
    if (!words.length) return [];
    const mode = this.connections.modeOf(await this.connections.active(companyId));
    // Kind labels match by word; numbers, parties and ERP references by the trigram-indexed docNo, party and ref (the ref is
    // <KIND>:<document id>, so it holds the document id: no separate docId arm, which no index could serve)
    const kinds = (Object.keys(KIND_LABEL) as TallyJobKind[]).filter((k) => words.some((w) => KIND_LABEL[k].toLowerCase().includes(w)));
    const longest = [...words].sort((a, b) => b.length - a.length)[0];
    const candidates = await this.prisma.tallyJob.findMany({
      where: {
        companyId, mode,
        OR: [
          { docNo: { contains: longest, mode: 'insensitive' } },
          { party: { contains: longest, mode: 'insensitive' } },
          { ref: { contains: longest, mode: 'insensitive' } },
          ...(kinds.length ? [{ kind: { in: kinds } }] : []),
        ],
      },
      orderBy: { seq: 'desc' },
      take: 500,
      select: JOB_ROW_SELECT,
    });
    return candidates
      .filter((j) => words.every((w) => `${j.docNo} ${j.party ?? ''} ${j.ref} ${KIND_LABEL[j.kind as TallyJobKind]}`.toLowerCase().includes(w)))
      .slice(0, 50)
      .map(jobRow);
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
      deps.length ? this.prisma.tallyJob.findMany({ where: { id: { in: deps } }, select: { id: true, docNo: true, state: true } }) : Promise.resolve([]),
      this.prisma.tallyJob.findMany({ where: { companyId, mode: j.mode, ref: j.ref }, orderBy: { seq: 'asc' }, select: { id: true, action: true } }),
    ]);
    const actionOf = new Map(related.map((r) => [r.id, r.action]));
    const attempts = await this.prisma.tallyAttempt.findMany({ where: { jobId: { in: related.map((r) => r.id) } }, orderBy: { at: 'asc' }, take: 1000 });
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
        ...depJobs.map((x) => ({ id: x.id, docNo: x.docNo, state: x.state, stateLabel: STATE_LABEL[x.state as TallyJobState] })),
        ...j.dependsOn.filter((d) => d.startsWith('wait:')).map((d) => ({ id: null, docNo: d.split(':').slice(3).join(':') || d, state: null, stateLabel: 'No job yet' })),
      ],
      history: attempts.map((h) => ({ at: fmtAt(h.at), outcome: h.outcome, code: h.code, text: h.text, by: h.by, byName: h.by ? names.get(h.by) ?? null : null, step: h.step, action: actionOf.get(h.jobId) ?? null, ms: h.ms })),
      honesty: XML_HONESTY,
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
    const valid = (d?: string) => !!d && ISO_DATE.test(d) && !Number.isNaN(toDbDate(d).getTime()) && toDbDate(d).toISOString().startsWith(d);
    if (!valid(from) || !valid(to) || from! > to!) throw new BadRequestException({ error: ERROR_CODES.DATE_RANGE, message: 'Choose a from date and a to date.' });
    if ((toDbDate(to!).getTime() - toDbDate(from!).getTime()) / DAY_MS > MAX_XML_RANGE_DAYS) throw new BadRequestException({ error: ERROR_CODES.DATE_RANGE, message: `Choose at most ${MAX_XML_RANGE_DAYS} days.` });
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

  /** GET /tally/jobs: job rows newest first by seq, filtered by state, lane and kind; `cursor` continues. */
  async listJobs(companyId: string, q: JobsListQuery) {
    const mode = this.connections.modeOf(await this.connections.active(companyId));
    const limit = q.limit ?? 25;
    const order = 'desc' as const;
    const where: Prisma.TallyJobWhereInput = {
      companyId, mode,
      ...(q.state?.length ? { state: { in: q.state as TallyJobState[] } } : {}),
      ...(q.lane ? { lane: q.lane as TallyLane } : {}),
      ...(q.kind?.length ? { kind: { in: q.kind as TallyJobKind[] } } : {}),
    };
    const position = q.cursor ? decodeCursor(q.cursor, 'seq', order) : null;
    const rows = await this.prisma.tallyJob.findMany({
      where: position ? { AND: [where, keysetWhere('seq', position, order, (v) => BigInt(v)) as unknown as Prisma.TallyJobWhereInput] } : where,
      orderBy: orderByKeyset('seq', order) as unknown as Prisma.TallyJobOrderByWithRelationInput[],
      take: limit + 1,
      select: JOB_ROW_SELECT,
    });
    const page = cursorPage(rows, limit, 'seq', order, (r) => String(r.seq));
    return { ...page, items: page.items.map(jobRow) };
  }

  /** GET /tally/differences: difference views newest first by (foundAt, id), filtered by state and kind; `cursor` continues. */
  async listDifferences(companyId: string, q: DifferencesListQuery) {
    const mode = this.connections.modeOf(await this.connections.active(companyId));
    const limit = q.limit ?? 25;
    const order = 'desc' as const;
    const where: Prisma.TallyDifferenceWhereInput = {
      companyId, mode,
      ...(q.state?.length ? { state: { in: q.state as TallyDifference['state'][] } } : {}),
      ...(q.kind?.length ? { kind: { in: q.kind as TallyDifference['kind'][] } } : {}),
    };
    const position = q.cursor ? decodeCursor(q.cursor, 'foundAt', order) : null;
    const rows = await this.prisma.tallyDifference.findMany({
      where: position ? { AND: [where, keysetWhere('foundAt', position, order, (v) => new Date(String(v))) as unknown as Prisma.TallyDifferenceWhereInput] } : where,
      orderBy: orderByKeyset('foundAt', order) as unknown as Prisma.TallyDifferenceOrderByWithRelationInput[],
      take: limit + 1,
    });
    const page = cursorPage(rows, limit, 'foundAt', order, (r) => r.foundAt.toISOString());
    const jobs = await this.latestVoucherJobs(companyId, mode, page.items.map((d) => d.jobRef).filter((r): r is string => !!r));
    const names = await this.staffNames(page.items.map((d) => d.settledBy));
    return { ...page, items: page.items.map((d) => diffView(d, d.jobRef ? jobs.get(d.jobRef) ?? null : null, names)) };
  }

  /** The company's TallyMapping and its overrides (bank labels masked). */
  async mappingView(companyId: string) {
    const row = await this.mapping.ensure(this.prisma, companyId);
    const overrides = await this.prisma.tallyNameOverride.findMany({ where: { companyId }, orderBy: { createdAt: 'desc' }, take: 1000 });
    return {
      ...this.mapping.toData(row),
      updatedAt: fmtAt(row.updatedAt),
      overrides: overrides.map((o) => ({
        subjectKind: o.subjectKind,
        subjectId: o.subjectId,
        label: o.subjectKind === 'BANK' ? maskBank(o.tallyName) : `${o.subjectKind} ${o.subjectId}`,
        tallyName: o.subjectKind === 'BANK' ? maskBank(o.tallyName) : o.tallyName,
        source: o.source,
        createdAt: fmtAt(o.createdAt),
      })),
    };
  }
}

