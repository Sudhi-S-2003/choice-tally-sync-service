import { Prisma, TallyCostClass, TallyMode, TallyReadKind, TallyReadRequest, TallyReadTemplate } from '@prisma/client';
import { READ_LEASE_SECONDS } from '../domain/rules';

/**
 * The read templates (0.2.0 step 5-4; TALLY-NUMBERS-AND-IDS section 6, TALLY-LINK-FIXES section 1): every kind of read Tally is
 * sent is named, with its cost class, its last and p95 time and a suspect flag. One row per kind and mode in
 * tally_read_templates, the same for both companies (one Tally engine serves them both). Each write is one statement, so two pods
 * recording at once never lose a timing, and the flag is set by a compare-and-set.
 */

type Db = Prisma.TransactionClient;

/**
 * Reads whose cost grows with the books: HEAVY whatever they measured. The connector's own list (choice-tally-connector
 * `src/common/constants/export-kinds.constant.ts` HEAVY_KINDS), compared with it by test:real-connector.
 */
export const GROWS_WITH_BOOKS: readonly TallyReadKind[] = ['EXPORT_LIST_BY_TYPE', 'EXPORT_ALTERED_WINDOW', 'EXPORT_MASTERS', 'EXPORT_OPEN_BILLS'];

/**
 * The first timing of each kind, from the T0 runs on the client's data (TALLY-DATA-CHECK; the slower company's), so a new install
 * is not "unknown" for the reads it has always made. The real times replace it within SAMPLES reads.
 */
export const T0_MS: Readonly<Record<TallyReadKind, number>> = {
  // Section 4: a filtered collection of the vouchers reads the whole open period whatever it asks for (17.5 s): the window's form
  EXPORT_ALTERED_WINDOW: 17_500,
  // Section 6e: the busiest voucher type over the whole period from Tally's index (69.7 s); a month took 1.4 s
  EXPORT_LIST_BY_TYPE: 69_700,
  // Section 4: the same filtered collection, by MasterIDs (several at the cost of one)
  EXPORT_VOUCHERS_BY_MASTERIDS: 17_500,
  // Section 6f: 1.8 s and 0.15 s
  EXPORT_VOUCHER_TYPES: 1_800,
  // Section 6f: 85 s and 153 s
  EXPORT_MASTERS: 153_000,
  // Section 6i: 9.97 s and 6.29 s
  EXPORT_OPEN_BILLS: 9_970,
  // Section 6k (0.2.0 step 5-5): the last 1,000 changes of the busiest type 0.64 s; every ledger or item of a company from change 0
  // at most 0.69 s. Light even at every master, so not on the grows-with-the-books list
  EXPORT_MASTERS_ALTERED: 690,
  // Section 6k: a ledger 71 ms, a group 26 to 37 ms
  EXPORT_MASTER_BY_NAME: 71,
  // Section 6k: 24 to 26 ms
  EXPORT_LEDGER_BALANCE: 26,
};

/** p95 is worked out over this many of the latest times. */
export const SAMPLES = 20;
/** A kind whose p95 is at most this is LIGHT; at most MEDIUM_MS, MEDIUM (the 10-second target); above, HEAVY. */
export const LIGHT_MS = 2_000;
export const MEDIUM_MS = 10_000;
/** Late leases looked at in one go. */
const LATE_PAGE = 20;
/** The time of a hand-out's reads is written again at most this often. */
const HANDOUT_STEP_MS = 30_000;

/** Plain words for each kind (the console's template list). */
export const READ_KIND_LABEL: Readonly<Record<TallyReadKind, string>> = {
  EXPORT_ALTERED_WINDOW: 'Changes made in Tally (by change number)',
  EXPORT_LIST_BY_TYPE: 'Vouchers of one type (the night check)',
  EXPORT_VOUCHERS_BY_MASTERIDS: 'Whole vouchers, up to 50 at a time',
  EXPORT_VOUCHER_TYPES: 'Voucher types and their number series',
  EXPORT_MASTERS: 'Every ledger, group and item name',
  EXPORT_OPEN_BILLS: 'Every bill still open',
  EXPORT_MASTERS_ALTERED: 'Ledgers, groups, items and units changed in Tally (by change number)',
  EXPORT_MASTER_BY_NAME: 'One ledger or group by its name (the setup check)',
  EXPORT_LEDGER_BALANCE: "One ledger's balance",
};

const KINDS = Object.values(TallyReadKind) as TallyReadKind[];

/** The class of a kind from its p95 (null: no timing at all). The same rule as CLASS_SQL. */
export function costClassOf(growsWithBooks: boolean, p95Ms: number | null): TallyCostClass {
  if (growsWithBooks || p95Ms == null) return 'HEAVY';
  if (p95Ms <= LIGHT_MS) return 'LIGHT';
  if (p95Ms <= MEDIUM_MS) return 'MEDIUM';
  return 'HEAVY';
}

const classSql = (grows: Prisma.Sql, p95: Prisma.Sql) =>
  Prisma.sql`(CASE WHEN ${grows} OR ${p95} IS NULL THEN 'HEAVY' WHEN ${p95} <= ${LIGHT_MS}::int THEN 'LIGHT' WHEN ${p95} <= ${MEDIUM_MS}::int THEN 'MEDIUM' ELSE 'HEAVY' END)::"TallyCostClass"`;

/**
 * Every kind has its row in both modes, with its T0 timing (a row already there keeps what it measured). A kind's place on the
 * grows-with-the-books list follows the code, and its class with it. At start-up, and by the tests after they empty the tables.
 */
export async function ensureTemplates(db: Db, now = new Date()): Promise<void> {
  const rows = (['SIMULATED', 'REAL'] as TallyMode[]).flatMap((mode) => KINDS.map((kind) => ({ mode, kind, grows: GROWS_WITH_BOOKS.includes(kind), ms: T0_MS[kind] })));
  await db.$executeRaw`
    INSERT INTO tally_read_templates AS t (mode, kind, "growsWithBooks", "costClass", samples, "p95Ms", "updatedAt")
    SELECT x.m::"TallyMode", x.k::"TallyReadKind", x.g, ${classSql(Prisma.sql`x.g`, Prisma.sql`x.ms`)}, ARRAY[x.ms], x.ms, ${now}
    FROM unnest(${rows.map((r) => r.mode)}::text[], ${rows.map((r) => r.kind)}::text[], ${rows.map((r) => r.grows)}::boolean[], ${rows.map((r) => r.ms)}::int[]) AS x(m, k, g, ms)
    ON CONFLICT (mode, kind) DO UPDATE SET "growsWithBooks" = EXCLUDED."growsWithBooks", "costClass" = ${classSql(Prisma.sql`EXCLUDED."growsWithBooks"`, Prisma.sql`t."p95Ms"`)}, "updatedAt" = ${now}
    WHERE t."growsWithBooks" IS DISTINCT FROM EXCLUDED."growsWithBooks"`;
}

/**
 * One read's time, in the transaction that records its result. The first statement keeps the time (an upsert: it takes the row's
 * lock, so a second pod's waits and then adds its own; none is lost); the second works out p95 and the class from the times kept,
 * in SQL, under that lock.
 */
export async function recordTiming(db: Db, mode: TallyMode, kind: TallyReadKind, ms: number, now: Date): Promise<void> {
  const t = Math.max(0, Math.round(ms));
  const grows = GROWS_WITH_BOOKS.includes(kind);
  await db.$executeRaw`
    INSERT INTO tally_read_templates AS t (mode, kind, "growsWithBooks", samples, "lastMs", "lastAt", runs, "updatedAt")
    VALUES (${mode}::"TallyMode", ${kind}::"TallyReadKind", ${grows}, ARRAY[${t}::int], ${t}::int, ${now}, 1, ${now})
    ON CONFLICT (mode, kind) DO UPDATE SET
      samples = (COALESCE(t.samples, '{}') || ${t}::int)[GREATEST(1, cardinality(COALESCE(t.samples, '{}')) + 2 - ${SAMPLES}::int):],
      "lastMs" = ${t}::int, "lastAt" = ${now}, runs = t.runs + 1, "updatedAt" = ${now}`;
  await db.$executeRaw`
    UPDATE tally_read_templates t SET "p95Ms" = s.p, "costClass" = ${classSql(Prisma.sql`t."growsWithBooks"`, Prisma.sql`s.p`)}
    FROM (SELECT percentile_disc(0.95) WITHIN GROUP (ORDER BY x) AS p FROM tally_read_templates t2, unnest(t2.samples) AS x WHERE t2.mode = ${mode}::"TallyMode" AND t2.kind = ${kind}::"TallyReadKind") s
    WHERE t.mode = ${mode}::"TallyMode" AND t.kind = ${kind}::"TallyReadKind"`;
}

/**
 * A read of this kind timed out, or stopped Tally: the kind is suspect, and no read of it is handed out (in this mode, for either
 * company) until a person turns it back on. True when this call set it (it was not suspect before): the caller raises the alert.
 */
export async function markSuspect(db: Db, mode: TallyMode, kind: TallyReadKind, reason: string, requestId: string | null, now: Date): Promise<boolean> {
  const grows = GROWS_WITH_BOOKS.includes(kind);
  const n = await db.$executeRaw`
    INSERT INTO tally_read_templates AS t (mode, kind, "growsWithBooks", suspect, "suspectAt", "suspectReason", "suspectRequestId", "updatedAt")
    VALUES (${mode}::"TallyMode", ${kind}::"TallyReadKind", ${grows}, true, ${now}, ${reason.slice(0, 300)}, ${requestId}::uuid, ${now})
    ON CONFLICT (mode, kind) DO UPDATE SET suspect = true, "suspectAt" = EXCLUDED."suspectAt", "suspectReason" = EXCLUDED."suspectReason", "suspectRequestId" = EXCLUDED."suspectRequestId", "updatedAt" = EXCLUDED."updatedAt"
    WHERE NOT t.suspect`;
  return n > 0;
}

/**
 * A person turned a suspect kind back on (the caller audits it with the note). What a lease that ran out still held is given
 * back to wait its turn, so it is not taken for a new timeout. False when it was not suspect.
 */
export async function releaseSuspect(db: Db, mode: TallyMode, kind: TallyReadKind, by: string, now: Date): Promise<boolean> {
  const res = await db.tallyReadTemplate.updateMany({ where: { mode, kind, suspect: true }, data: { suspect: false, releasedBy: by.slice(0, 100), releasedAt: now } });
  if (!res.count) return false;
  const stale = new Date(now.getTime() - READ_LEASE_SECONDS * 1000);
  await db.tallyReadRequest.updateMany({ where: { mode, kind, state: 'LEASED', leasedAt: { lt: stale } }, data: { state: 'PENDING', leasedBy: null, leasedAt: null, exportId: null, parts: null, notBefore: null } });
  return true;
}

/**
 * The connector takes up to five reads at a time and makes them one by one, so those still in line have not been asked of Tally yet.
 * Something arrived of one of them (a part, or why it was not made): the time of every read it still holds of that hand-out starts
 * again, so a read is late only when nothing of its hand-out moved for READ_LEASE_SECONDS. The hand-out is its (leasedBy, leasedAt),
 * moved as one statement: what a connector that restarted no longer holds is another hand-out, and still runs out. Written at most
 * once in HANDOUT_STEP_MS, whatever the number of parts.
 */
export async function handoutMoved(db: Db, r: Pick<TallyReadRequest, 'leasedBy' | 'leasedAt'>, now: Date): Promise<void> {
  if (!r.leasedBy || !r.leasedAt || now.getTime() - r.leasedAt.getTime() < HANDOUT_STEP_MS) return;
  // (state, createdAt): only LEASED rows are walked, and they are few
  await db.tallyReadRequest.updateMany({ where: { state: 'LEASED', leasedBy: r.leasedBy, leasedAt: r.leasedAt }, data: { leasedAt: now } });
}

/** Leases the connector held past their time with no answer: a read that timed out. The oldest first, a page at a time. */
export async function lateLeases(db: Db, now: Date): Promise<{ id: string; mode: TallyMode; kind: TallyReadKind; companyId: string }[]> {
  const stale = new Date(now.getTime() - READ_LEASE_SECONDS * 1000);
  // (state, createdAt): only LEASED rows are walked, and they are few (one hand-out per connector)
  return db.tallyReadRequest.findMany({ where: { state: 'LEASED', leasedAt: { lt: stale } }, orderBy: [{ state: 'asc' }, { createdAt: 'asc' }], take: LATE_PAGE, select: { id: true, mode: true, kind: true, companyId: true } });
}

/** What may be handed out in a mode: kinds that are suspect (never), kinds with no timing (not in office hours), HEAVY kinds (only in the budget in office hours). */
export interface ReadGate {
  suspect: TallyReadKind[];
  untimed: TallyReadKind[];
  heavy: TallyReadKind[];
}

/** The templates of every mode (a fixed set: two modes by six kinds). */
export function templatesOf(db: Db): Promise<TallyReadTemplate[]> {
  return db.tallyReadTemplate.findMany({ orderBy: [{ mode: 'asc' }, { kind: 'asc' }], take: 100 });
}

/** The gate of each mode. A kind with no row counts as untimed and HEAVY (unknown counts as heavy). */
export function gateOf(rows: Pick<TallyReadTemplate, 'mode' | 'kind' | 'suspect' | 'p95Ms' | 'costClass'>[], mode: TallyMode): ReadGate {
  const byKind = new Map(rows.filter((r) => r.mode === mode).map((r) => [r.kind, r]));
  const gate: ReadGate = { suspect: [], untimed: [], heavy: [] };
  for (const kind of KINDS) {
    const r = byKind.get(kind);
    if (r?.suspect) gate.suspect.push(kind);
    if (r?.p95Ms == null) gate.untimed.push(kind);
    if (!r || r.costClass === 'HEAVY') gate.heavy.push(kind);
  }
  return gate;
}

/** A kind's p95 in a mode, or null when it has no timing at all. */
export async function p95Of(db: Db, mode: TallyMode, kind: TallyReadKind): Promise<number | null> {
  const r = await db.tallyReadTemplate.findUnique({ where: { mode_kind: { mode, kind } }, select: { p95Ms: true } });
  return r?.p95Ms ?? null;
}
