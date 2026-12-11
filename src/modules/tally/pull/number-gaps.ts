// The number-gap audit (0.2.0 step 3, TALLY-NUMBERS-AND-IDS section 6b): with Tally giving the numbers, a hole in one of its series is
// a voucher deleted in Tally, or dated outside what Tally has loaded. Found with no Tally read at all: only the vouchers the change pull
// and the read-backs already stored (tally_voucher_links), and only up to where the change pull has read (its CHANGES position), so a
// span the read budget held back is never audited early. A hole is recorded once (tally_number_gaps), never looked up in Tally, and
// alerted once a run. Our own voucher is never held by any of this: its number is stored and announced at its read-back.
import { Prisma, TallyConnection } from '@prisma/client';
import { addDays } from '../../../common/utils/date.util';

type Db = Prisma.TransactionClient;

/** Holes kept from one run: more is a broken series, which the first ones already show. */
export const MAX_GAPS = 500;

/** The first day of the financial year a business date (YYYY-MM-DD) is in: series restart on 1 April. */
export function fyStart(day: string): string {
  const [y, m] = day.split('-').map(Number);
  return `${m >= 4 ? y : y - 1}-04-01`;
}

/** A zero-filled series' digit count (Tally's "prefill with zero"), from the number before the hole; null when it is not zero-filled. */
export interface NumberGap { voucherType: string; fy: number; pattern: string; fromNo: bigint; toNo: bigint; padTo?: number | null }

/** "Look again" (0.2.0 step 4-4): gaps re-audited after one move of the change pull, at most (one chunk, claimed in the move's transaction). */
export const LOOK_AGAIN_CHUNK = 100;
/** A hole wider than this is looked at for its first numbers only: it can then be PARTLY_FILLED at best (a broken series, not a few deletions). */
export const LOOK_AT_MOST = 1000;
export type LookAgainResult = 'FILLED' | 'PARTLY_FILLED' | 'STILL_MISSING';

/**
 * The holes of the series of these voucher types since the start of last financial year (this year's and, in April and May, the
 * one just closed: a voucher can still be dated into it), up to the change pull's position. A number is its last run of digits
 * before an optional "/suffix" (CW-10171/26-27, CTL/CN-281/26-27, RCT-41, 7); the rest, with that run as #, is its series. Only holes
 * between two numbers seen: what is below the first is before the sync start. A voucher cancelled in Tally keeps its number; a deleted
 * one (missing from a whole night list) leaves its hole.
 *
 * Read by tally_voucher_links_companyId_mode_epoch_date_id_idx (the date range), one statement, at most MAX_GAPS rows back.
 */
export async function findGaps(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode' | 'epoch'>, types: string[], position: bigint, today: string): Promise<NumberGap[]> {
  if (!types.length || position <= BigInt(0)) return [];
  const from = fyStart(addDays(fyStart(today), -1));
  return db.$queryRaw<NumberGap[]>`/* number gaps */
    WITH n AS (
      SELECT k."voucherType" AS vt,
             (CASE WHEN EXTRACT(MONTH FROM k.date) >= 4 THEN EXTRACT(YEAR FROM k.date) ELSE EXTRACT(YEAR FROM k.date) - 1 END)::int AS fy,
             regexp_replace(k.number, '[0-9]{1,15}((/[^/]*)?)$', '#\\1') AS pattern,
             substring(k.number FROM '([0-9]{1,15})(?:/[^/]*)?$')::bigint AS no,
             substring(k.number FROM '([0-9]{1,15})(?:/[^/]*)?$') AS digits
        FROM tally_voucher_links k
       WHERE k."companyId" = ${conn.companyId} AND k.mode = ${conn.mode}::"TallyMode" AND k.epoch = ${conn.epoch}::int
         AND k.date >= ${from}::date AND k."voucherType" = ANY(${types}::text[]) AND NOT k.deleted AND k."alterId" <= ${position}::bigint
         AND k.number ~ '[0-9](/[^/]*)?$'
    ), s AS (
      SELECT vt, fy, pattern, no, digits, LEAD(no) OVER (PARTITION BY vt, fy, pattern ORDER BY no) AS nx FROM n
    )
    SELECT vt AS "voucherType", fy, pattern, no + 1 AS "fromNo", nx - 1 AS "toNo", CASE WHEN digits LIKE '0%' THEN length(digits) END AS "padTo" FROM s WHERE nx > no + 1
     ORDER BY vt, fy, pattern, no LIMIT ${MAX_GAPS}`;
}

/**
 * The audit, in the caller's transaction (the nightly run's own finish, which one pod wins: exactly once). Types with one of our
 * vouchers whose reply was lost are left out until its look-up settles it (its number may be the hole). Returns the holes new to
 * tally_number_gaps; a hole already recorded is never counted again. A hole closed by "Look again" (filledAt) stays closed while the audit
 * does not find it; found again (a voucher that filled it deleted since), it opens again, with this run's time, and counts as new: by the
 * hole's unique key, one statement, only for a hole already recorded.
 */
export async function auditNumberGaps(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode' | 'epoch'>, types: string[], today: string, runId: string | null, now: Date): Promise<NumberGap[]> {
  const cursor = await db.tallyPullCursor.findFirst({ where: { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, stream: 'CHANGES' }, select: { position: true } });
  if (!cursor) return [];
  // tally_jobs_lost_reply (its predicate written as literals, so the planner can prove it): none, or the few whose reply was lost
  const lost = types.length
    ? await db.$queryRaw<{ voucherType: string }[]>`/* lost replies */
        SELECT DISTINCT j."voucherType" FROM tally_jobs j
         WHERE j."companyId" = ${conn.companyId} AND j.mode = ${conn.mode}::"TallyMode" AND j."outcomeUnknown" AND j.lane = 'VOUCHER' AND j."voucherType" = ANY(${types}::text[])
         LIMIT 500`
    : [];
  const skip = new Set(lost.map((j) => j.voucherType));
  const gaps = await findGaps(db, conn, types.filter((t) => !skip.has(t)), cursor.position, today);
  const fresh: NumberGap[] = [];
  for (const g of gaps) {
    const made = await db.tallyNumberGap.createMany({ data: [{ companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, ...g, padTo: g.padTo ?? null, foundAt: now, runId }], skipDuplicates: true });
    if (made.count) {
      fresh.push(g);
      continue;
    }
    const reopened = await db.tallyNumberGap.updateMany({
      where: { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, voucherType: g.voucherType, fy: g.fy, pattern: g.pattern, fromNo: g.fromNo, filledAt: { not: null } },
      data: { toNo: g.toNo, padTo: g.padTo ?? null, foundAt: now, runId, filledAt: null, lookAgainAt: null, lookAgainBy: null, lookAgainAfter: null, lookedAgainAt: null, lookAgainResult: null, lookAgainFound: null },
    });
    if (reopened.count) fresh.push(g);
  }
  return fresh;
}

/** The first day of the financial year `fy` (2026: 1 Apr 2026) and of the next, as YYYY-MM-DD. */
const fyBounds = (fy: number) => ({ from: `${fy}-04-01`, to: `${fy + 1}-04-01` });

/**
 * The numbers of a hole as Tally writes them (its pattern with each number in place of #, zero-filled to padTo when the series is), the
 * first LOOK_AT_MOST of them. Pure.
 */
export function holeNumbers(g: Pick<NumberGap, 'pattern' | 'fromNo' | 'toNo' | 'padTo'>): string[] {
  const out: string[] = [];
  for (let n = g.fromNo; n <= g.toNo && out.length < LOOK_AT_MOST; n += BigInt(1)) out.push(g.pattern.replace('#', g.padTo ? String(n).padStart(g.padTo, '0') : String(n)));
  return out;
}

/** What a look found: every number of the hole, some, or none. Pure. */
export function lookAgainResultOf(g: Pick<NumberGap, 'fromNo' | 'toNo'>, found: number): LookAgainResult {
  const width = g.toNo - g.fromNo + BigInt(1);
  if (found > 0 && BigInt(found) >= width) return 'FILLED';
  return found > 0 ? 'PARTLY_FILLED' : 'STILL_MISSING';
}

/** A look as a person reads it. */
export function lookAgainText(g: NumberGap, result: LookAgainResult, found: number): string {
  if (result === 'FILLED') return `${gapText(g)}: found in Tally now, the gap is closed.`;
  if (result === 'PARTLY_FILLED') return `${gapText(g)}: ${found} of the numbers found in Tally now, the rest still missing.`;
  return `${gapText(g)}: still not found in Tally (deleted there, or dated outside what Tally has loaded).`;
}

/**
 * "Look again" (0.2.0 step 4-4, section 6b): the change pull moved to `position` (requests.service.ts moveTo, in the transaction of a move
 * that took effect, under the company's lock). The gaps of this company, mode and epoch a person asked to be looked at again before the
 * pull passed where it stood then (lookAgainAfter < position) are re-audited, one chunk of at most LOOK_AGAIN_CHUNK, claimed with FOR UPDATE
 * SKIP LOCKED (tally_number_gaps_look_again) so two pods never take one; the rest go with the next move. No Tally read: each hole's numbers
 * are looked for among the vouchers already read (tally_voucher_links_type_number: the type and each exact number, in the hole's financial
 * year). Each gap is re-audited once per ask (lookedAgainAt). Returns how many were re-audited.
 */
export async function reauditLookAgain(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode' | 'epoch'>, position: bigint, now: Date): Promise<number> {
  const due = await db.$queryRaw<(NumberGap & { id: string })[]>`/* look again due */
    SELECT g.id, g."voucherType", g.fy, g.pattern, g."fromNo", g."toNo", g."padTo" FROM tally_number_gaps g
     WHERE g."companyId" = ${conn.companyId} AND g.mode = ${conn.mode}::"TallyMode" AND g.epoch = ${conn.epoch}::int
       AND g."lookAgainAt" IS NOT NULL AND g."lookedAgainAt" IS NULL AND g."lookAgainAfter" < ${position}::bigint
     ORDER BY g."lookAgainAfter" LIMIT ${LOOK_AGAIN_CHUNK}::int
     FOR UPDATE SKIP LOCKED`;
  for (const g of due) {
    const { from, to } = fyBounds(g.fy);
    const [hit] = await db.$queryRaw<{ found: number }[]>`/* look again numbers */
      SELECT count(*)::int AS found FROM (
       SELECT DISTINCT k.number FROM tally_voucher_links k
        WHERE k."companyId" = ${conn.companyId} AND k.mode = ${conn.mode}::"TallyMode" AND k.epoch = ${conn.epoch}::int AND k."voucherType" = ${g.voucherType}
         AND k.number = ANY(${holeNumbers(g)}::text[]) AND NOT k.deleted AND k.number IS NOT NULL AND k.date >= ${from}::date AND k.date < ${to}::date
        LIMIT ${LOOK_AT_MOST}::int) x`;
    const found = hit?.found ?? 0;
    const result = lookAgainResultOf(g, found);
    await db.tallyNumberGap.updateMany({ where: { id: g.id, lookedAgainAt: null }, data: { lookedAgainAt: now, lookAgainResult: result, lookAgainFound: found, filledAt: result === 'FILLED' ? now : null } });
  }
  return due.length;
}

/** A hole as a person reads it: "Sales (R) Retail CW-10168/26-27 to CW-10170/26-27" (zero-filled as the series is: CW-00012/26-27). */
export const gapText = (g: NumberGap) => {
  const n = (x: bigint) => g.pattern.replace('#', g.padTo ? String(x).padStart(g.padTo, '0') : String(x));
  return `${g.voucherType} ${g.fromNo === g.toNo ? n(g.fromNo) : `${n(g.fromNo)} to ${n(g.toNo)}`}`;
};
