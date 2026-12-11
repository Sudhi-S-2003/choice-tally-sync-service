// The opening-bills read at cut-over (0.2.0 step 4-4, review 11.2; TALLY-NUMBERS-AND-IDS section 5 "Opening balances"): every bill Tally
// holds open, customers' and suppliers', read once per company, mode and Tally history (epoch) through the connector's fixed read template
// EXPORT_OPEN_BILLS (read only; timed on the local TallyPrime on 7 Dec 2026: about 10 s and 6 MB for the larger company, so a heavy read).
// What is read goes to tally_opening_bills; a receipt or supplier payment set against one of those bills is then no longer held as a bill
// Tally may lack (queue.service.ts billTallyMayLack), and the jobs already held for it (BILL_NOT_IN_TALLY) are built again.
//
// This file holds the parts the reads service runs when the answer arrives (store, finish, fail, release); the person's ask and the view
// are console/opening-bills.service.ts. No I/O of its own beyond the caller's transaction.
import { Prisma, TallyConnection, TallyOpeningBillRun, TallyReadRequest } from '@prisma/client';
import type { OpenBillEntry } from '../domain/reconcile';
import type { QueueService } from '../queue/queue.service';
import { safeParse } from '../queue/queue.service';

type Db = Prisma.TransactionClient;

export const OPEN_BILLS_KIND = 'EXPORT_OPEN_BILLS' as const;
/** The read request's reason. */
export const OPENING_BILLS = 'OPENING_BILLS';
/** Bills written in one statement. */
export const BILLS_PAGE = 500;
/** Held jobs looked at a page at a time, by tally_jobs_bill_not_in_tally. */
export const RELEASE_PAGE = 200;
/** The bills of a run counted at most (one company holds some thousands open; a count past it is shown as this many). */
export const BILLS_COUNTED = 200_000;
const MAX_ERROR = 200;

/** One part's bills, each (ledger, name) once: an INSERT ... ON CONFLICT DO UPDATE may not touch one row twice. Pure. */
export function uniqueBills(bills: OpenBillEntry[]): OpenBillEntry[] {
  const byKey = new Map<string, OpenBillEntry>();
  for (const b of bills) byKey.set(`${b.ledger}\u0000${b.name}`, b);
  return [...byKey.values()];
}

/**
 * Writes bills of the run, in the caller's transaction (one part's, after its takePart won, so a part is written once). Idempotent: a
 * bill read again (a repeat delivery, a failed read asked again) takes the newer values, by the primary key. Returns rows written.
 */
export async function storeOpenBills(db: Db, run: Pick<TallyOpeningBillRun, 'id' | 'companyId' | 'mode' | 'epoch'>, bills: OpenBillEntry[], now: Date): Promise<number> {
  let written = 0;
  const rows = uniqueBills(bills);
  for (let i = 0; i < rows.length; i += BILLS_PAGE) {
    const page = rows.slice(i, i + BILLS_PAGE);
    written += await db.$executeRaw`/* opening bills */
      INSERT INTO tally_opening_bills ("companyId", mode, epoch, ledger, name, "billDate", closing, "runId", "readAt")
      SELECT ${run.companyId}, ${run.mode}::"TallyMode", ${run.epoch}::int, x.ledger, x.name, NULLIF(x.d, '')::date, x.c::numeric, ${run.id}::uuid, ${now}::timestamptz
        FROM unnest(${page.map((b) => b.ledger)}::text[], ${page.map((b) => b.name)}::text[], ${page.map((b) => b.billDate ?? '')}::text[], ${page.map((b) => b.closing.toFixed(2))}::text[]) AS x(ledger, name, d, c)
      ON CONFLICT ("companyId", mode, epoch, ledger, name) DO UPDATE SET "billDate" = EXCLUDED."billDate", closing = EXCLUDED.closing, "runId" = EXCLUDED."runId", "readAt" = EXCLUDED."readAt"`;
  }
  return written;
}

/** The waiting run this read belongs to (its latest ask), or null: a read asked again after a failure leaves the old request behind. */
export function runOfRequest(db: Db | { tallyOpeningBillRun: Db['tallyOpeningBillRun'] }, requestId: string) {
  return db.tallyOpeningBillRun.findFirst({ where: { requestId }, orderBy: { askedAt: 'desc' } });
}

/**
 * The read could not be used (refused, given up): its run fails with the reason, once, and may be asked again by a person. Bills a part
 * already wrote stay: each is a bill Tally showed open in this history, which is all the hold asks.
 */
export async function failOpenBills(db: Db, r: Pick<TallyReadRequest, 'id'>, reason: string, now: Date): Promise<boolean> {
  const res = await db.tallyOpeningBillRun.updateMany({ where: { requestId: r.id, state: 'WAITING' }, data: { state: 'FAILED', error: reason.slice(0, MAX_ERROR), doneAt: now } });
  return res.count > 0;
}

/** The Agst Ref bills of a held job's payload, on its ledger lines (a receipt's or payment's party line carries them). Pure. */
export function agstBillsOfPayload(xml: string): { ledger: string; name: string }[] {
  const out = new Map<string, { ledger: string; name: string }>();
  for (const l of safeParse(xml)?.ledgers ?? []) for (const b of l.bills) if (b.type === 'Agst Ref' && b.name.trim()) out.set(`${l.ledger}\u0000${b.name}`, { ledger: l.ledger, name: b.name });
  return [...out.values()];
}

/**
 * Every part is in: the run is DONE (compare-and-set on the run and its request, so one pod finishes it), with the bills of this history
 * counted, and the jobs held BILL_NOT_IN_TALLY of the company whose bill Tally now shows open are built again (released). Jobs whose bills
 * are all still unknown stay held, untouched. In the caller's transaction under the company's lock. Returns the jobs released, or -1 when
 * another pod finished it first.
 */
export async function finishOpenBills(db: Db, queue: Pick<QueueService, 'buildAgain'>, r: Pick<TallyReadRequest, 'id'>, conn: Pick<TallyConnection, 'companyId' | 'mode' | 'epoch'>, skipped: number, now: Date): Promise<number> {
  const run = await runOfRequest(db, r.id);
  if (!run || run.state !== 'WAITING') return -1;
  // The bills of this history: the primary key's prefix, once per run, counted up to BILLS_COUNTED
  const rows = await db.tallyOpeningBill.count({ where: { companyId: run.companyId, mode: run.mode, epoch: run.epoch }, take: BILLS_COUNTED });
  const res = await db.tallyOpeningBillRun.updateMany({ where: { id: run.id, requestId: r.id, state: 'WAITING' }, data: { state: 'DONE', rows, skipped, doneAt: now, error: null } });
  if (!res.count) return -1;
  const released = await releaseKnownBills(db, queue, conn, now);
  await db.tallyOpeningBillRun.updateMany({ where: { id: run.id }, data: { released } });
  return released;
}

/**
 * The jobs held BILL_NOT_IN_TALLY (with a person, never sent: their payload kept) of this company whose payload sets against a bill the
 * opening bills of this history now hold: built again (queue.buildAgain, the attempt says why), so the scan builds them in seq order and
 * billTallyMayLack lets them go; one still set against another bill Tally may lack is held again by that build. A page at a time on
 * tally_jobs_bill_not_in_tally; each page's bills looked up in one statement on tally_opening_bills' primary key. Returns jobs released.
 */
export async function releaseKnownBills(db: Db, queue: Pick<QueueService, 'buildAgain'>, conn: Pick<TallyConnection, 'companyId' | 'mode' | 'epoch'>, now: Date): Promise<number> {
  let released = 0;
  let after = BigInt(0);
  for (;;) {
    // The index's predicate written as literals, so the planner can prove it (as tally_jobs_lost_reply)
    const page = await db.$queryRaw<{ id: string; seq: bigint; payloadXml: string }[]>`/* held for a bill */
      SELECT j.id, j.seq, j."payloadXml" FROM tally_jobs j
       WHERE j."companyId" = ${conn.companyId} AND j.mode = ${conn.mode}::"TallyMode" AND j.state = 'DLQ' AND j."errorCode" = 'BILL_NOT_IN_TALLY' AND j.seq > ${after}::bigint
       ORDER BY j.seq LIMIT ${RELEASE_PAGE}::int`;
    if (!page.length) return released;
    const wanted = page.map((j) => ({ id: j.id, bills: agstBillsOfPayload(j.payloadXml) }));
    const pairs = wanted.flatMap((w) => w.bills);
    const known = new Set<string>();
    if (pairs.length) {
      const hits = await db.$queryRaw<{ ledger: string; name: string }[]>`/* opening bills known */
        SELECT b.ledger, b.name FROM tally_opening_bills b
          JOIN unnest(${pairs.map((p) => p.ledger)}::text[], ${pairs.map((p) => p.name)}::text[]) AS x(ledger, name) ON b.ledger = x.ledger AND b.name = x.name
         WHERE b."companyId" = ${conn.companyId} AND b.mode = ${conn.mode}::"TallyMode" AND b.epoch = ${conn.epoch}::int
         LIMIT ${pairs.length}::int`;
      for (const h of hits) known.add(`${h.ledger}\u0000${h.name}`);
    }
    const free = wanted.filter((w) => w.bills.some((b) => known.has(`${b.ledger}\u0000${b.name}`)));
    for (const w of free) {
      const bill = w.bills.find((b) => known.has(`${b.ledger}\u0000${b.name}`))!;
      const text = `Tally's open bills were read at cut-over and show bill ${bill.name} on ${bill.ledger}: built again, in line.`;
      released += (await queue.buildAgain(db, conn, { id: w.id, state: 'DLQ', errorCode: 'BILL_NOT_IN_TALLY' }, { outcome: 'RETRY', text }, now)).length;
    }
    if (page.length < RELEASE_PAGE) return released;
    after = page[page.length - 1].seq;
  }
}
