import { Injectable } from '@nestjs/common';
import { Prisma, TallyConnection } from '@prisma/client';
import { fromDbDate } from '../../../common/utils/date.util';
import { parsedOf } from '../console/presenters';
import { round2, round3 } from '../domain/calc';
import { effectOf } from '../domain/reconcile';
import { ParsedVoucher } from '../domain/xml';
import { NIL_UUID } from '../../../common/utils/uuidv7.util';

type Db = Prisma.TransactionClient;
type Conn = Pick<TallyConnection, 'companyId' | 'mode' | 'epoch'>;

const JOBS_PAGE = 100;
const LINKS_PAGE = 500;
const WRITE_PAGE = 500;
/** Keys summed in one statement: each is the days of one ledger or item, on (companyId, mode, dimension, key, day). */
const KEYS_PAGE = 500;

interface Cell { appAmount: number; appQty: number; appCount: number; tallyAmount: number; tallyQty: number; tallyCount: number }
export interface KeyDifference { key: string; app: number; tally: number }
export interface TypeDifference { key: string; day: string; appCount: number; appAmount: number; tallyCount: number; tallyAmount: number }

/**
 * One row per company, day and voucher type, ledger or stock item: what the app's documents do and what Tally's vouchers do
 * (P4 6.2). Counted again only for days a job or link changed on, one day a transaction; a balance is a sum of these rows, never
 * of every voucher (fault F16).
 */
@Injectable()
export class DayTotalsService {
  /**
   * Counts one dirty day again, in one transaction that holds the day's marker row: a change made meanwhile waits for it and
   * marks the day again. False when no day is dirty. The app's side is each document's latest job, as the app holds it: not
   * cancelled, and not resolved unless a person closed it with a note; a brought-in document as Tally accepted it.
   */
  async recountOne(db: Db, conn: Conn): Promise<string | null> {
    const [marker] = await db.$queryRaw<{ day: Date }[]>`/* dirty-day */
      SELECT day FROM tally_day_totals
       WHERE "companyId" = ${conn.companyId} AND mode = ${conn.mode}::"TallyMode" AND dirty AND dimension = 'DAY' AND key = ''
       ORDER BY day LIMIT 1 FOR UPDATE SKIP LOCKED`;
    if (!marker) return null;
    const day = fromDbDate(marker.day);
    const cells = new Map<string, Cell>();
    const cell = (dimension: 'TYPE' | 'LEDGER' | 'ITEM', key: string): Cell => {
      const k = `${dimension}|${key}`;
      let c = cells.get(k);
      if (!c) cells.set(k, (c = { appAmount: 0, appQty: 0, appCount: 0, tallyAmount: 0, tallyQty: 0, tallyCount: 0 }));
      return c;
    };
    const add = (side: 'app' | 'tally', p: ParsedVoucher) => {
      const e = effectOf(p);
      const t = cell('TYPE', p.voucherType);
      t[`${side}Count`] += 1;
      t[`${side}Amount`] = round2(t[`${side}Amount`] + e.total);
      for (const [k, v] of e.ledgers) {
        const c = cell('LEDGER', k);
        c[`${side}Count`] += 1;
        c[`${side}Amount`] = round2(c[`${side}Amount`] + v);
      }
      for (const [k, v] of e.items) {
        const c = cell('ITEM', k);
        c[`${side}Count`] += 1;
        c[`${side}Qty`] = round3(c[`${side}Qty`] + v);
      }
    };
    let afterSeq = BigInt(0);
    for (;;) {
      const page = await this.dayJobs(db, conn, day, afterSeq);
      for (const j of page) {
        const p = j.origin === 'BROUGHT_IN' ? parsedOf(j as any) : parsedOf({ compareTo: null, payloadXml: j.payloadXml });
        if (p) add('app', p);
      }
      if (page.length < JOBS_PAGE) break;
      afterSeq = BigInt(page[page.length - 1].seq);
    }
    let afterId = NIL_UUID;
    for (;;) {
      const page = await this.dayLinks(db, conn, day, afterId);
      for (const l of page) if (!l.deleted && !l.cancelled && !l.mark) add('tally', l.parsed as unknown as ParsedVoucher);
      if (page.length < LINKS_PAGE) break;
      afterId = page[page.length - 1].id;
    }
    const where = { companyId: conn.companyId, mode: conn.mode, day: marker.day };
    await db.tallyDayTotal.deleteMany({ where: { ...where, dimension: { not: 'DAY' } } });
    const rows = [...cells].map(([k, c]) => {
      const cut = k.indexOf('|');
      return { ...where, dimension: k.slice(0, cut) as 'TYPE' | 'LEDGER' | 'ITEM', key: k.slice(cut + 1), ...c };
    });
    for (let i = 0; i < rows.length; i += WRITE_PAGE) await db.tallyDayTotal.createMany({ data: rows.slice(i, i + WRITE_PAGE) });
    await db.tallyDayTotal.updateMany({ where: { ...where, dimension: 'DAY', key: '' }, data: { dirty: false } });
    return day;
  }

  /** A day's vouchers in Tally, a page at a time on the whole (companyId, mode, epoch, date, id) key. */
  private dayLinks(db: Db, conn: Conn, day: string, afterId: string) {
    return db.$queryRaw<{ id: string; parsed: unknown; deleted: boolean; cancelled: boolean; mark: string | null }[]>`/* day-links */
      SELECT l.id, l.parsed, l.deleted, l.cancelled, l.mark FROM tally_voucher_links l
       WHERE (l."companyId", l.mode, l.epoch, l.date, l.id) > (${conn.companyId}, ${conn.mode}::"TallyMode", ${conn.epoch}::int, ${day}::date, ${afterId}::uuid)
         AND (l."companyId", l.mode, l.epoch, l.date) <= (${conn.companyId}, ${conn.mode}::"TallyMode", ${conn.epoch}::int, ${day}::date)
       ORDER BY l."companyId", l.mode, l.epoch, l.date, l.id LIMIT ${LINKS_PAGE}::int`;
  }

  /** A day's documents, the latest job of each, a page at a time on the whole (companyId, mode, docDate, seq) key. */
  private dayJobs(db: Db, conn: Conn, day: string, afterSeq: bigint) {
    return db.$queryRaw<{ seq: bigint; origin: string; compareTo: unknown; payloadXml: string }[]>`/* day-jobs */
      SELECT j.seq, j.origin, j."compareTo", j."payloadXml" FROM tally_jobs j
       WHERE (j."companyId", j.mode, j."docDate", j.seq) > (${conn.companyId}, ${conn.mode}::"TallyMode", ${day}::date, ${afterSeq}::bigint)
         AND (j."companyId", j.mode, j."docDate") <= (${conn.companyId}, ${conn.mode}::"TallyMode", ${day}::date)
         AND j.lane = 'VOUCHER' AND j.state <> 'SUPERSEDED' AND j.state <> 'WITHDRAWN' AND j.action <> 'CANCEL' AND (j.state <> 'RESOLVED' OR j."resolvedNote" IS NOT NULL)
         AND NOT EXISTS (SELECT 1 FROM tally_jobs n
                          WHERE n."companyId" = j."companyId" AND n.mode = j.mode AND n.ref = j.ref AND n.seq > j.seq AND n.state <> 'SUPERSEDED')
       ORDER BY j."companyId", j.mode, j."docDate", j.seq LIMIT ${JOBS_PAGE}::int`;
  }

  /** Every ledger (amounts) or item (quantities) whose two sides differ from a day on, KEYS_PAGE keys a statement. */
  async *keyDifferences(db: Db | Prisma.TransactionClient, conn: Pick<Conn, 'companyId' | 'mode'>, dimension: 'LEDGER' | 'ITEM', from: string): AsyncGenerator<KeyDifference[]> {
    let after = '';
    for (;;) {
      // The next keys one index step each, then each key's days: a page never reads the days of any other key
      const page = await db.$queryRaw<{ key: string; app: unknown; tally: unknown }[]>`/* key-sums */
        WITH RECURSIVE k AS (
          (SELECT t.key, 1 AS n FROM tally_day_totals t
            WHERE (t."companyId", t.mode, t.dimension, t.key) > (${conn.companyId}, ${conn.mode}::"TallyMode", ${dimension}::"TallyDayDimension", ${after})
              AND (t."companyId", t.mode, t.dimension) <= (${conn.companyId}, ${conn.mode}::"TallyMode", ${dimension}::"TallyDayDimension")
            ORDER BY t."companyId", t.mode, t.dimension, t.key LIMIT 1)
          UNION ALL
          SELECT x.key, k.n + 1 FROM k CROSS JOIN LATERAL (
            SELECT t.key FROM tally_day_totals t
             WHERE (t."companyId", t.mode, t.dimension, t.key) > (${conn.companyId}, ${conn.mode}::"TallyMode", ${dimension}::"TallyDayDimension", k.key)
               AND (t."companyId", t.mode, t.dimension) <= (${conn.companyId}, ${conn.mode}::"TallyMode", ${dimension}::"TallyDayDimension")
             ORDER BY t."companyId", t.mode, t.dimension, t.key LIMIT 1) x
           WHERE k.n < ${KEYS_PAGE}::int)
        SELECT k.key, s.app, s.tally FROM k CROSS JOIN LATERAL (
          SELECT COALESCE(SUM(CASE WHEN ${dimension} = 'ITEM' THEN t."appQty" ELSE t."appAmount" END), 0) AS app, COALESCE(SUM(CASE WHEN ${dimension} = 'ITEM' THEN t."tallyQty" ELSE t."tallyAmount" END), 0) AS tally
            FROM tally_day_totals t
           WHERE t."companyId" = ${conn.companyId} AND t.mode = ${conn.mode}::"TallyMode" AND t.dimension = ${dimension}::"TallyDayDimension" AND t.key = k.key AND t.day >= ${from}::date) s
         ORDER BY k.n`;
      yield page.map((r) => ({ key: r.key, app: Number(r.app), tally: Number(r.tally) })).filter((r) => r.app !== r.tally);
      if (page.length < KEYS_PAGE) return;
      after = page[page.length - 1].key;
    }
  }

  /** Voucher types whose count or total differs on a day of the window, oldest day first, at most `limit`. */
  async typeDifferences(db: Db | Prisma.TransactionClient, conn: Pick<Conn, 'companyId' | 'mode'>, from: string, to: string, limit: number): Promise<TypeDifference[]> {
    const rows = await db.$queryRaw<{ key: string; day: Date; appCount: number; appAmount: unknown; tallyCount: number; tallyAmount: unknown }[]>`/* type-differences */
      SELECT key, day, "appCount", "appAmount", "tallyCount", "tallyAmount" FROM tally_day_totals
       WHERE "companyId" = ${conn.companyId} AND mode = ${conn.mode}::"TallyMode" AND dimension = 'TYPE' AND day >= ${from}::date AND day <= ${to}::date
         AND ("appCount" <> "tallyCount" OR "appAmount" <> "tallyAmount")
       ORDER BY "companyId", mode, dimension, day, key LIMIT ${limit}::int`;
    return rows.map((r) => ({ key: r.key, day: fromDbDate(r.day), appCount: r.appCount, appAmount: Number(r.appAmount), tallyCount: r.tallyCount, tallyAmount: Number(r.tallyAmount) }));
  }
}
