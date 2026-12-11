import { Injectable, Logger } from '@nestjs/common';
import { Prisma, TallyConnection, TallyListingRow, TallyPullCursor, TallyReadRequest, TallyVoucherLink } from '@prisma/client';
import { isTransientJobError, JOB_CHUNK_SIZE, JOB_MAX_ATTEMPTS, jobErrorCode } from '../../../common/jobs/job-runner';
import { businessDateOf, fromDbDate, toDbDate } from '../../../common/utils/date.util';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { NightlyService } from '../console/nightly.service';
import { LightRow } from '../domain/reconcile';
import type { ExportedVoucher } from '../domain/tally-reply';
import { withCompanyLock } from '../queue/company-lock';
import { markDirty } from './day-marks';
import { ReconcileService, sameIdentity } from '../reads/reconcile.service';
import { PullRequestsService } from './requests.service';

type Db = Prisma.TransactionClient;

/** Steps one tick takes for a company at most: the rest is left to the next tick, or another pod. */
const STEPS_PER_TICK = 2000;
/** Stage rows removed in one step. */
const CLEAN_PAGE = 5000;
/** Rows the wrong-shape guard looks at in one statement. */
const GUARD_PAGE = 1000;
/** After a restore, a change this near the counter first heard may be one made since: its body is read, never taken as the same. */
const FLOOR_MARGIN = BigInt(100);
const STEP = { wait: false, timeoutMs: 60_000, lockTimeoutMs: 5_000, quiet: true } as const;

/**
 * Listed rows into the stage, however many, as one JSON value, so the text never changes. Prisma's createMany writes the columns in a new
 * order each time: every 500 rows would be a new prepared statement of over 1 MB in PostgreSQL's memory, up to 200 of them per
 * connection (analytics' activity feed took staging's database down so, 16 Dec 2026).
 */
const STAGE_ROWS = `
  INSERT INTO tally_listing_rows ("runId", "masterId", "companyId", mode, epoch, "requestId", "alterId", guid, "remoteId", "voucherType", number, date, party, amount,
    cancelled, optional, "postDated")
  SELECT u."runId", u."masterId", u."companyId", u.mode, u.epoch, u."requestId", u."alterId", u.guid, u."remoteId", u."voucherType", u.number, u.date, u.party, u.amount,
    u.cancelled, u.optional, u."postDated"
  FROM jsonb_to_recordset($1::jsonb) AS u("runId" uuid, "masterId" bigint, "companyId" text, mode "TallyMode", epoch int, "requestId" uuid, "alterId" bigint, guid text,
    "remoteId" text, "voucherType" text, number text, date date, party text, amount numeric, cancelled boolean, optional boolean, "postDated" boolean)
  ON CONFLICT DO NOTHING`;

/** A wrong-shape answer (fault F19): nothing of it is used, and a person is told. */
export const EXPORT_SHAPE = 'EXPORT_SHAPE';

/**
 * The pull worker (P4 sections 5 and 6): what Tally listed is in the stage, and is compared 100 rows at a time, rows and cursor
 * in one short transaction under the company's lock, which is also the claim: one worker works a company, whichever pod it is.
 * It follows background-jobs.md with the shared runner's own names and rules (chunk size, what counts as a failure, the fifth
 * failure parks, the house park alert through the outbox in the same commit), and not its class: a cursor here is moved by
 * Tally's answers as much as by work, and its position, its window and what it waits for live on its own row, which the
 * freshness screen reads. A runner cursor would be a second status to keep in step (as notification's fan-out).
 */
@Injectable()
export class PullService {
  private readonly logger = new Logger(PullService.name);
  private readonly running = new Set<string>();

  constructor(
    private readonly prisma: PrismaService,
    private readonly reconcile: ReconcileService,
    private readonly requests: PullRequestsService,
    private readonly nightly: NightlyService,
  ) {}

  // ---------------------------------------------------------------------------
  // The worker
  // ---------------------------------------------------------------------------

  /** Works a company's pull until nothing is left to do, or another worker has it. One loop per company in this process. */
  async work(conn: TallyConnection, now?: Date): Promise<number> {
    if (this.running.has(conn.companyId)) return 0;
    this.running.add(conn.companyId);
    let steps = 0;
    try {
      for (; steps < STEPS_PER_TICK; steps++) if (!(await this.step(conn.companyId, now ?? new Date()))) break;
    } finally {
      this.running.delete(conn.companyId);
    }
    return steps;
  }

  /** One step of one cursor. False: nothing to do, another worker has the company, or the step failed. */
  async step(companyId: string, now: Date): Promise<boolean> {
    let claimed: TallyPullCursor | null = null;
    try {
      const res = await withCompanyLock(this.prisma, companyId, async (db) => {
        const conn = await db.tallyConnection.findFirst({ where: { companyId, status: 'ACTIVE' } });
        // Nothing moves before Tally's history is checked
        if (conn?.recheckSince) return 'none' as const;
        claimed = await this.claim(db, companyId);
        if (!claimed) return 'none' as const;
        return this.take(db, claimed, conn, now);
      }, STEP);
      if (!res.ran || res.value === 'none' || res.value === 'wait') return false;
      if (res.value === 'report') {
        const conn = await this.prisma.tallyConnection.findFirst({ where: { companyId, status: 'ACTIVE' } });
        if (conn) await this.nightly.report(claimed!, conn, now);
      }
      return true;
    } catch (err) {
      await this.failed(claimed, err, now);
      return false;
    }
  }

  /** The next cursor with work, on its partial index. The company's lock is held, so SKIP LOCKED only guards against a person's resume. */
  private async claim(db: Db, companyId: string): Promise<TallyPullCursor | null> {
    const [row] = await db.$queryRaw<{ id: string }[]>`/* claim-cursor */
      SELECT id FROM tally_pull_cursors
       WHERE "companyId" = ${companyId} AND state NOT IN ('IDLE', 'WAITING') AND "parkedAt" IS NULL
         AND NOT (state = 'REPORT' AND "claimedUntil" IS NOT NULL AND "claimedUntil" > now())
       ORDER BY "companyId", id LIMIT 1 FOR UPDATE SKIP LOCKED`;
    return row ? db.tallyPullCursor.findUnique({ where: { id: row.id } }) : null;
  }

  private async take(db: Db, cur: TallyPullCursor, conn: TallyConnection | null, now: Date): Promise<'worked' | 'wait' | 'report' | 'none'> {
    // Another mode, an older epoch, or no pairing: what it staged is of no use any more
    const stale = !conn || conn.mode !== cur.mode || conn.epoch !== cur.epoch;
    if (stale && cur.state !== 'CLEAN') {
      await db.tallyPullCursor.updateMany({ where: { id: cur.id }, data: { state: 'CLEAN', page: BigInt(0), upper: null } });
      return 'worked';
    }
    switch (cur.state) {
      case 'STAGED':
        await this.comparePage(db, cur, conn!, now);
        break;
      case 'MISSING':
        // Waiting for the changes heard of to be read: the changes stream has its turn
        if (!(await this.nightly.missingStep(db, cur, conn!, now))) return this.other(db, cur, conn!, now);
        break;
      case 'TOTALS':
        // Waiting for whole vouchers of this run: another cursor of the company may have work
        if (!(await this.nightly.totalsStep(db, cur, conn!, now))) return this.other(db, cur, conn!, now);
        break;
      case 'REPORT':
        return (await this.nightly.claimReport(db, cur, now)) ? 'report' : 'wait';
      case 'CLEAN':
        await this.cleanPage(db, cur);
        break;
      default:
        return 'none';
    }
    if (cur.attempts) await db.tallyPullCursor.updateMany({ where: { id: cur.id }, data: { attempts: 0, lastErrorCode: null } });
    return 'worked';
  }

  /** A night run that waits for bodies must not keep the changes stream from its turn. */
  private async other(db: Db, waiting: TallyPullCursor, conn: TallyConnection, now: Date): Promise<'worked' | 'wait'> {
    const next = await db.tallyPullCursor.findFirst({ where: { companyId: waiting.companyId, id: { not: waiting.id }, state: { in: ['STAGED', 'CLEAN'] }, parkedAt: null }, orderBy: { id: 'asc' } });
    if (!next) return 'wait';
    await this.take(db, next, conn, now);
    return 'worked';
  }

  /** A failed step rolled back whole: counted in its own small transaction, the fifth in a row parks the cursor with its alert. */
  private async failed(cur: TallyPullCursor | null, err: unknown, now: Date): Promise<void> {
    const code = jobErrorCode(err);
    if (!cur || isTransientJobError(err)) {
      this.logger.debug(`Pull step left for later: ${code}`);
      return;
    }
    this.logger.warn(`Pull step of ${cur.stream} (${cur.id}) failed: ${code}`);
    await this.prisma.$transaction(async (db) => {
      const res = await db.tallyPullCursor.updateMany({ where: { id: cur.id, parkedAt: null }, data: { attempts: { increment: 1 }, lastErrorCode: code } });
      const fresh = res.count ? await db.tallyPullCursor.findUnique({ where: { id: cur.id } }) : null;
      if (fresh && fresh.attempts >= JOB_MAX_ATTEMPTS) await this.requests.park(db, cur.id, code, now);
    }).catch(() => undefined);
  }

  // ---------------------------------------------------------------------------
  // Light rows into the stage
  // ---------------------------------------------------------------------------

  /** The rows of one part of a list or window. A voucher listed twice (it moved between two types) keeps its newest change. */
  async stage(db: Db, r: TallyReadRequest, rows: LightRow[]): Promise<void> {
    const runId = r.runId ?? r.id;
    for (let i = 0; i < rows.length; i += 500) {
      const part = rows.slice(i, i + 500);
      const data = part.map((x) => ({
        runId, requestId: r.id, companyId: r.companyId, mode: r.mode, epoch: r.epoch, masterId: BigInt(x.masterId), alterId: BigInt(x.alterId), guid: x.guid, remoteId: x.remoteId, voucherType: x.voucherType,
        number: x.number, date: toDbDate(x.date), party: x.party, amount: x.amount, cancelled: x.cancelled, optional: x.optional, postDated: x.postDated,
      }));
      const made = await db.$executeRawUnsafe(STAGE_ROWS, JSON.stringify(data, (_key, v) => (typeof v === 'bigint' ? String(v) : v)));
      if (made === data.length) continue;
      for (const d of data) await db.tallyListingRow.updateMany({ where: { runId, masterId: d.masterId, alterId: { lt: d.alterId } }, data: d });
    }
  }

  /**
   * The wrong-shape guard on the stage: one of ours, recognisable, listed without its reference. The read's rows a page at a
   * time, each looked up by its master id; no lock is held, and nothing of the read is used before it has passed.
   */
  async stageLacksReference(r: Pick<TallyReadRequest, 'id' | 'companyId' | 'mode' | 'epoch'>): Promise<boolean> {
    let after = BigInt(0);
    for (;;) {
      const [page] = await this.prisma.$queryRaw<{ last: bigint | null; n: number; bare: boolean | null }[]>`/* shape-guard */
        WITH page AS (
          SELECT r."masterId", r."remoteId", r."voucherType", r.number, r.date FROM tally_listing_rows r
           WHERE (r."requestId", r."masterId") > (${r.id}::uuid, ${after}::bigint) AND r."requestId" <= ${r.id}::uuid
           ORDER BY r."requestId", r."masterId" LIMIT ${GUARD_PAGE}::int)
        SELECT MAX(page."masterId") AS last, COUNT(*)::int AS n, BOOL_OR(page."remoteId" IS NULL AND ours.hit) AS bare
          FROM page LEFT JOIN LATERAL (
            SELECT TRUE AS hit FROM tally_voucher_links l
             WHERE l."companyId" = ${r.companyId} AND l.mode = ${r.mode}::"TallyMode" AND l.epoch = ${r.epoch}::int AND l."masterId" = page."masterId"
               AND l."remoteId" IS NOT NULL AND NOT l.deleted AND lower(l."voucherType") = lower(page."voucherType") AND l.number IS NOT DISTINCT FROM page.number AND l.date = page.date
             LIMIT 1) ours ON TRUE LIMIT 1`;
      if (page?.bare) return true;
      if (!page || page.n < GUARD_PAGE || page.last == null) return false;
      after = BigInt(page.last);
    }
  }

  /** A read's rows are dropped, whole: it was refused, or is being made again. */
  async unstage(db: Db, requestId: string): Promise<void> {
    await db.tallyListingRow.deleteMany({ where: { requestId } });
  }

  // ---------------------------------------------------------------------------
  // Comparing, 100 rows at a time
  // ---------------------------------------------------------------------------

  /**
   * One page of the stage, in master id order on its primary key. The same change as the one kept: nothing. Anything else of a
   * voucher this service must know asks for its body, and nothing is concluded from a light row alone; the body wanted, the
   * change accounted for and the cursor move in this one transaction, so a stop anywhere goes on at the next page, no row twice
   * and none missed.
   */
  private async comparePage(db: Db, cur: TallyPullCursor, conn: TallyConnection, now: Date): Promise<void> {
    const runId = cur.runId!;
    const rows = await db.tallyListingRow.findMany({ where: { runId, masterId: { gt: cur.page } }, orderBy: [{ runId: 'asc' }, { masterId: 'asc' }], take: JOB_CHUNK_SIZE });
    const base = { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch };
    if (rows.length) {
      const links = new Map((await db.tallyVoucherLink.findMany({ where: { ...base, masterId: { in: rows.map((r) => r.masterId) } }, take: rows.length })).map((l) => [String(l.masterId), l]));
      const ours = await this.reconcile.ourReferences(db, conn, rows.map((r) => r.remoteId));
      const syncDay = businessDateOf(conn.syncStart);
      const memo = await this.reconcile.memoTypes(db, conn.companyId);
      const want: TallyListingRow[] = [];
      const settled: TallyListingRow[] = [];
      const matched: bigint[] = [];
      for (const r of rows) {
        const link = links.get(String(r.masterId)) ?? null;
        const verdict = link ? this.known(link, r) : await this.unknown(db, conn, r, ours, memo, syncDay, now);
        if (verdict === 'WANT') want.push(r);
        else settled.push(r);
        if (verdict === 'SAME' && link) matched.push(r.masterId);
      }
      const night = cur.stream === 'NIGHT_LIST';
      const reason = night ? 'NIGHTLY' : 'CHANGES';
      await this.requests.want(db, conn, want.map((r) => ({ masterId: r.masterId, alterId: r.alterId })), reason, night ? runId : null);
      await this.reconcile.ownChanges(db, conn, settled.map((r) => r.alterId));
      if (matched.length) await this.keepTotals(db, conn, rows, links);
      if (night && matched.length) {
        const verified = await this.verify(db, conn, matched, runId, now);
        if (verified) await db.tallyNightlyRun.updateMany({ where: { id: runId }, data: { verified: { increment: verified } } });
      }
    }
    if (rows.length === JOB_CHUNK_SIZE) {
      await db.tallyPullCursor.updateMany({ where: { id: cur.id }, data: { page: rows[rows.length - 1].masterId } });
      return;
    }
    if (cur.stream === 'NIGHT_LIST') await this.nightly.compared(db, cur);
    else await db.tallyPullCursor.updateMany({ where: { id: cur.id }, data: { state: 'CLEAN', page: BigInt(0) } });
    await this.requests.askBodies(db, conn, now);
  }

  /** A voucher with a link in this epoch. */
  private known(link: TallyVoucherLink, r: TallyListingRow): 'SAME' | 'NEWER' | 'WANT' {
    const row = { remoteId: r.remoteId, voucherType: r.voucherType, number: r.number, date: fromDbDate(r.date) };
    // Read since the list was made: what is kept is newer
    if (link.alterId > r.alterId && !link.deleted) return 'NEWER';
    if (!sameIdentity(link, row) || link.deleted || link.alterId !== r.alterId || link.cancelled !== r.cancelled) return 'WANT';
    return 'SAME';
  }

  /** A voucher with none: ours, an entry made only in Tally, or one of no concern. */
  private async unknown(db: Db, conn: TallyConnection, r: TallyListingRow, ours: Map<string, string>, memo: Set<string>, syncDay: string, now: Date): Promise<'SAME' | 'WANT' | 'NONE'> {
    const date = fromDbDate(r.date);
    const isOurs = !!r.remoteId && ours.has(r.remoteId);
    if (isOurs && (await this.carryOver(db, conn, r, now))) return 'NONE';
    if (isOurs) return 'WANT';
    if (conn.epoch > 0 && !r.remoteId) {
      // After a restore an entry without a reference may be one already known: only its body tells
      const prior = await db.tallyVoucherLink.findFirst({ where: { companyId: conn.companyId, mode: conn.mode, epoch: { lt: conn.epoch }, masterId: r.masterId }, select: { id: true } });
      if (prior) return 'WANT';
    }
    if (date < syncDay || r.cancelled) return 'NONE';
    const mark = this.reconcile.markOf({ optional: r.optional, postDated: r.postDated, voucherType: r.voucherType, date }, memo, now);
    return mark === 'OPTIONAL' || mark === 'MEMORANDUM' ? 'NONE' : 'WANT';
  }

  /**
   * After a restore, one of ours by its reference: when nothing about it moved since before the restore (its change number is
   * well under the counter first heard, and all a list shows is the same), what was known of it holds in this epoch too, with
   * no read. Anything else is read whole.
   */
  private async carryOver(db: Db, conn: TallyConnection, r: TallyListingRow, now: Date): Promise<boolean> {
    if (conn.epoch <= 0 || conn.epochFloor == null || r.alterId > BigInt(conn.epochFloor) - FLOOR_MARGIN) return false;
    const prior = await db.tallyVoucherLink.findFirst({ where: { companyId: conn.companyId, mode: conn.mode, remoteId: r.remoteId, epoch: { lt: conn.epoch } }, orderBy: { epoch: 'desc' } });
    if (!prior || prior.alterId !== r.alterId || prior.cancelled !== r.cancelled || !sameIdentity(prior, { remoteId: r.remoteId, voucherType: r.voucherType, number: r.number, date: fromDbDate(r.date) })) return false;
    const taken = await db.tallyVoucherLink.findFirst({ where: { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, remoteId: r.remoteId, deleted: false }, select: { id: true } });
    if (taken) return false;
    // Something is open about it (it was not in an earlier list, say): read whole, so that is settled by what Tally holds
    if (await db.tallyDifference.findFirst({ where: { voucherLinkId: prior.id, state: 'OPEN' }, select: { id: true } })) return false;
    const link = await db.tallyVoucherLink.create({
      data: {
        companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, masterId: r.masterId, alterId: r.alterId, guid: r.guid, remoteId: r.remoteId, foreignRef: null, ref: prior.ref, voucherType: prior.voucherType, number: prior.number,
        date: prior.date, party: prior.party, amount: r.amount ?? prior.amount, parsed: prior.parsed as Prisma.InputJsonValue, mark: prior.mark, cancelled: prior.cancelled, deleted: false, lastReadAt: now, irn: prior.irn, ewayNo: prior.ewayNo,
      },
    });
    await this.reconcile.carry(db, prior, link);
    await db.tallyJob.updateMany({ where: { companyId: conn.companyId, mode: conn.mode, ref: prior.ref ?? '', lane: 'VOUCHER', state: { in: ['SYNCED', 'VERIFIED', 'DRIFT'] }, tallyMasterId: { not: null } }, data: { tallyMasterId: r.masterId, tallyEpoch: conn.epoch } });
    await markDirty(db, conn.companyId, conn.mode, [prior.date]);
    return true;
  }

  /** Tally's own total of a voucher, from the first list that shows it: what a re-match after a restore compares (P4 3.6.5). */
  private async keepTotals(db: Db, conn: TallyConnection, rows: TallyListingRow[], links: Map<string, TallyVoucherLink>): Promise<void> {
    for (const r of rows) {
      const l = links.get(String(r.masterId));
      if (l && l.amount == null && r.amount != null && l.alterId === r.alterId) await db.tallyVoucherLink.updateMany({ where: { id: l.id, alterId: r.alterId, amount: null }, data: { amount: r.amount } });
    }
  }

  /** Jobs whose voucher the night list shows unchanged since it matched: VERIFIED. Only the latest job of its document. */
  private async verify(db: Db, conn: TallyConnection, masterIds: bigint[], runId: string, now: Date): Promise<number> {
    // Not checked again after a stop: a list asked for after it shows it
    await db.$executeRaw`/* checked-page */
      UPDATE tally_jobs j SET "notCheckedSince" = NULL
       WHERE j."companyId" = ${conn.companyId} AND j.mode = ${conn.mode}::"TallyMode" AND j."notCheckedSince" IS NOT NULL AND j.lane = 'VOUCHER' AND j."tallyEpoch" = ${conn.epoch}::int AND j."tallyMasterId" = ANY(${masterIds}::bigint[])
         AND j."notCheckedSince" < (SELECT n.at FROM tally_nightly_runs n WHERE n.id = ${runId}::uuid)`;
    return db.$executeRaw`/* verify-page */
      UPDATE tally_jobs j SET state = 'VERIFIED', "verifiedAt" = ${now}::timestamptz
       WHERE j."companyId" = ${conn.companyId} AND j.mode = ${conn.mode}::"TallyMode" AND j."tallyEpoch" = ${conn.epoch}::int AND j."tallyMasterId" = ANY(${masterIds}::bigint[])
         AND j.state = 'SYNCED' AND j.lane = 'VOUCHER' AND j.action <> 'CANCEL'
         AND NOT EXISTS (SELECT 1 FROM tally_jobs n WHERE n."companyId" = j."companyId" AND n.mode = j.mode AND n.ref = j.ref AND n.seq > j.seq AND n.state NOT IN ('SUPERSEDED', 'RESOLVED'))`;
  }

  /** The read's rows leave the stage a page at a time; then the changes position moves to where the window ended. */
  private async cleanPage(db: Db, cur: TallyPullCursor): Promise<void> {
    if (cur.runId) {
      // The page by the whole key, its rows by where they stand: never a scan of the stage, however many rows of it are dead
      const gone = await db.$executeRaw`/* clean-page */
        DELETE FROM tally_listing_rows WHERE ctid = ANY(ARRAY(
          SELECT l.ctid FROM tally_listing_rows l
           WHERE (l."runId", l."masterId") > (${cur.runId}::uuid, -1::bigint) AND l."runId" <= ${cur.runId}::uuid
           ORDER BY l."runId", l."masterId" LIMIT ${CLEAN_PAGE}::int))`;
      if (gone === CLEAN_PAGE) return;
    }
    if (cur.stream === 'CHANGES' && cur.upper != null) return this.requests.moveTo(db, cur, cur.upper);
    await db.tallyPullCursor.updateMany({ where: { id: cur.id }, data: { state: 'IDLE', runId: null, page: BigInt(0), upper: null, claimedUntil: null } });
  }

  // ---------------------------------------------------------------------------
  // Whole vouchers
  // ---------------------------------------------------------------------------

  /**
   * Whole vouchers as Tally has them now, at most a page a transaction: recognised, kept, compared. Returns the differences
   * opened. A voucher wanted for a newer change than the one read stays wanted.
   */
  async takeBodies(db: Db, conn: TallyConnection, vouchers: ExportedVoucher[], foundBy: 'READ' | 'NIGHTLY' | 'RECHECK' | 'RESTORE', now: Date): Promise<number> {
    const ctx = { ours: await this.reconcile.ourReferences(db, conn, vouchers.map((v) => v.remoteId)), memo: await this.reconcile.memoTypes(db, conn.companyId) };
    let opened = 0;
    // By Tally's change number, so of two versions of one voucher the newer is the last word (P4 section 7)
    for (const v of [...vouchers].sort((a, b) => (a.alterId ?? 0) - (b.alterId ?? 0))) opened += (await this.reconcile.consider(db, conn, v, foundBy, now, ctx)).opened;
    return opened;
  }

}
