/**
 * Each read and write of the Tally sync reads its own index: a small proof on a throwaway PostgreSQL (owner, 1 Dec 2026, in place of
 * the volume suite test/sync-volume.ts and its million jobs). About ten rows a table, analysed; the real services do each piece of
 * their work once (the claim, the holds, the sweeps, the counters, the night's compare, totals and report, the screens), every
 * statement they send on a table that grows with the books is captured from Prisma as it was sent, and planned with EXPLAIN in a
 * transaction with SET LOCAL enable_seqscan = off: the plan must name the index the statement was written for. Then the behaviour
 * the volume suite checked on the way, at the same small size: a span of our own changes moves the position with no request,
 * every dirty day is counted, the report finds the party that differs; and the owners' view of pending effects as its reader role.
 *
 *   npm run test:index-plans-db     (SYNC_TEST_ADMIN_URL: the admin address of a throwaway PostgreSQL, never on port 5432; the
 *                                    suite makes and drops its own database, choice_tally_test_index_plans_<pid>)
 */
import * as assert from 'assert';
import { createHash } from 'crypto';
import { PrismaClient } from '@prisma/client';
import { Client } from 'pg';
import { adminUrl, dropDatabases, makeDatabase, readerUrl, urlOf } from './db';
import { FakeReaders } from './fakes';
import { FakeTally } from './fake-tally';
import { auditNumberGaps } from '../src/modules/tally/pull/number-gaps';
import { reauditLookAgain } from '../src/modules/tally/pull/number-gaps';
import { BILLS_COUNTED, releaseKnownBills, storeOpenBills } from '../src/modules/tally/reads/opening-bills';
import { handoutMoved, lateLeases, releaseSuspect } from '../src/modules/tally/pull/read-templates';
import { connectorOf, CLIENT, configOf, connOf, INSTANCE, DAY, heard, hello, ownerViews, pair, services, Services } from './harness';
import { OutboxRelayService } from '../src/infrastructure/messaging/outbox-relay.service';
import { MetricsController } from '../src/modules/health/metrics.controller';
import { metricsPlanChecks } from './metrics-plans';
import { NameFixesService } from '../src/modules/tally/console/name-fixes.service';
import { GroupWriteBackService } from '../src/modules/tally/writeback/group-write-back.service';

// ---------------------------------------------------------------------------------------------------------------------------
// The throwaway server
// ---------------------------------------------------------------------------------------------------------------------------
const admin = (() => {
  try {
    return new URL(adminUrl());
  } catch (err: any) {
    console.error(`Refused: ${err.message}`);
    return process.exit(2);
  }
})();
if ((admin.port || '5432') === '5432') {
  console.error('Refused: SYNC_TEST_ADMIN_URL is on port 5432. Point it at a throwaway PostgreSQL on another port; the suite makes and drops its own database there.');
  process.exit(2);
}
const DB_NAME_SUFFIX = `index_plans_${process.pid}`;

// D2-22b: ids are native uuid. Rows made in SQL take md5(<key>)::uuid there, and md5Id(key) names the same row here.
const md5Id = (k: string): string => {
  const h = createHash('md5').update(k).digest('hex');
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
};

// ---------------------------------------------------------------------------------------------------------------------------
// Plans (the block of every service's test/index-plans-db.ts; here a statement may read several tables, so `only` names the
// indexes of each, and a scan is told by its table)
// ---------------------------------------------------------------------------------------------------------------------------
interface Statement {
  sql: string;
  params: unknown[];
}
interface ScanNode {
  table: string;
  index: string;
  cond: string;
  filter: string;
}
interface PlanFacts {
  scans: ScanNode[];
  sorted: boolean;
  seq: string[];
  text: string;
}

/**
 * The values of a statement as Prisma logged them: JSON, but for dates, and numbers too large for a double. Prisma does not
 * escape the quotes of a text value (a JSON document sent as text, as the holds' one write is), so when the line is not JSON it
 * is split into exactly the statement's count of values, each text value running to the quote its comma or the end follows.
 */
const parseParams = (params: string, sql: string): unknown[] => {
  const fixed = params.replace(/(^|[[,])(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d+)? UTC)/g, (_m, a, d) => `${a}"${d}"`).replace(/(^|[[,])(-?\d{16,})(?=[\],])/g, (_m, a, n) => `${a}"${n}"`);
  try {
    return JSON.parse(fixed);
  } catch (err) {
    const count = Math.max(0, ...[...sql.matchAll(/\$(\d+)/g)].map((m) => Number(m[1])));
    const split = (rest: string, left: number): unknown[] | null => {
      if (left === 0) return rest === '' ? [] : null;
      const ends: number[] = [];
      for (let k = 0; k <= rest.length; k++) if (k === rest.length || rest[k] === ',') ends.push(k);
      for (const k of ends) {
        if ((left === 1) !== (k === rest.length)) continue;
        const one = rest.slice(0, k);
        let value: unknown;
        if (/^".*"$/s.test(one)) value = one.slice(1, -1);
        else {
          try {
            value = JSON.parse(one);
          } catch {
            continue;
          }
        }
        const tail = split(rest.slice(k + 1), left - 1);
        if (tail) return [value, ...tail];
      }
      return null;
    };
    const values = fixed.startsWith('[') && fixed.endsWith(']') ? split(fixed.slice(1, -1), count) : null;
    if (!values) throw err;
    return values;
  }
};
const bind = (params: unknown[]) => params.map((p) => (Array.isArray(p) || p === null ? p : typeof p === 'object' ? JSON.stringify(p) : String(p)));

let db: Client;
let captured: Statement[] | null = null;
/** Index name to its table, for a Bitmap Index Scan, which names its index only. */
const tableOfIndex = new Map<string, string>();

/** The work's answer and every statement it sent. */
async function capture<R>(run: () => Promise<R>): Promise<{ result: R; statements: Statement[] }> {
  captured = [];
  try {
    const result = await run();
    // Prisma reports a query after answering it
    await new Promise((r) => setTimeout(r, 30));
    return { result, statements: captured };
  } finally {
    captured = null;
  }
}

function walk(node: any, facts: PlanFacts): void {
  if (node['Index Name']) facts.scans.push({ table: node['Relation Name'] ?? tableOfIndex.get(node['Index Name']) ?? '', index: node['Index Name'], cond: node['Index Cond'] ?? '', filter: node['Filter'] ?? '' });
  if (/Sort/.test(node['Node Type'])) facts.sorted = true;
  if (node['Node Type'] === 'Seq Scan') facts.seq.push(node['Relation Name']);
  for (const child of node.Plans ?? []) walk(child, facts);
}

/**
 * The planner's settings of a plan check, for its transaction only: sequential scans off, and the work of a row priced a
 * hundred times its default against a page, as it weighs on a table of millions (a sort of ten rows is then no bargain).
 */
const PLAN_SETTINGS = ['enable_seqscan = off', 'random_page_cost = 1', 'cpu_tuple_cost = 1', 'cpu_index_tuple_cost = 0.5', 'cpu_operator_cost = 0.25'];

/**
 * The plan of a statement, in a transaction of its own that is rolled back. With `only`, each named table's other indexes are
 * dropped in that transaction first (the primary key and the indexes of constraints stay, and the unique ones an ON CONFLICT
 * needs): on ten rows every index costs the same within the planner's fuzz (its estimates stop at one row), so which one it
 * picks among several that could serve says nothing. Alone, the index the statement was written for must serve it: named in the
 * plan, with an index condition, none of its own columns left to a filter (a cast on the column, a type that does not match).
 */
async function planOf(sql: string, params: unknown[], only?: Record<string, string[]>): Promise<PlanFacts> {
  await db.query('BEGIN');
  try {
    for (const [table, indexes] of Object.entries(only ?? {})) {
      const { rows } = await db.query(
        `SELECT c.relname FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
          WHERE i.indrelid = $1::regclass AND NOT i.indisprimary AND NOT EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conindid = i.indexrelid)
            AND NOT ($3 AND i.indisunique) AND c.relname <> ALL($2::text[])`,
        [table, indexes, /ON CONFLICT/i.test(sql)],
      );
      for (const r of rows) await db.query(`DROP INDEX "${r.relname}"`);
    }
    for (const setting of PLAN_SETTINGS) await db.query(`SET LOCAL ${setting}`);
    const json = await db.query(`EXPLAIN (FORMAT JSON) ${sql}`, bind(params));
    const text = await db.query(`EXPLAIN (COSTS OFF) ${sql}`, bind(params));
    const facts: PlanFacts = { scans: [], sorted: false, seq: [], text: text.rows.map((r: any) => r['QUERY PLAN']).join('\n') };
    walk(json.rows[0]['QUERY PLAN'][0].Plan, facts);
    return facts;
  } finally {
    await db.query('ROLLBACK');
  }
}

const keyColumns = new Map<string, string[]>();
async function columnsOf(index: string): Promise<string[]> {
  if (!keyColumns.has(index)) {
    const { rows } = await db.query(
      `SELECT a.attname FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) WHERE i.indexrelid = $1::regclass`,
      [`"${index}"`],
    );
    keyColumns.set(index, rows.map((r) => r.attname));
  }
  return keyColumns.get(index)!;
}

/**
 * A plan reads this table only by these indexes (every scan of it: a statement may read a table twice), each with an index
 * condition and none of its own columns left to a plain filter. Answers the indexes read.
 */
async function assertIndex(facts: PlanFacts, table: string, indexes: string[], what: string, sorted = true): Promise<string[]> {
  const scans = facts.scans.filter((s) => s.table === table);
  const wrong = scans.filter((s) => !indexes.includes(s.index)).map((s) => s.index);
  assert.ok(scans.length && !wrong.length && !facts.seq.includes(table), `${what}: ${table} expected by ${indexes.join(' or ')}, the plan uses ${[...scans.map((s) => s.index), ...(facts.seq.includes(table) ? ['a sequential scan'] : [])].join(', ') || 'no index'}\n${facts.text}`);
  for (const scan of scans) {
    assert.ok(scan.cond, `${what}: ${scan.index} is read whole, without an index condition\n${facts.text}`);
    // An OR of conditions, or a "not this value", is a filter by its nature (a lease expired or a retry due): only a plain
    // condition on a column of the index that the index does not take is a sign of a cast or a type that does not match
    let plain = scan.filter.replace(/\('[^']*'::cstring\)/g, 'V');
    for (let before = ''; before !== plain; ) [before, plain] = [plain, plain.replace(/\([^()]*(\bOR\b|<>)[^()]*\)/g, '')];
    const filtered = (await columnsOf(scan.index)).filter((c) => new RegExp(`(^|[\\s(])("${c}"|${c})(?=[\\s)]|$)`).test(plain));
    assert.deepStrictEqual(filtered, [], `${what}: ${filtered.join(', ')} of ${scan.index} filtered, not in its index condition\n${facts.text}`);
  }
  assert.ok(sorted || !facts.sorted, `${what}: sorted, not read in its index's order\n${facts.text}`);
  return scans.map((s) => s.index);
}

/**
 * The trigram half of searchList (0.2.0 step 5-17): the first look along the list is answered "a full window, nothing on the
 * page" (what a common word behind a long run of rows gives at volume), so the trigram read runs for real, in its own transaction.
 */
function trigramOnly(real: PrismaClient): any {
  return new Proxy(real as any, {
    get(target, prop) {
      if (prop === '$queryRaw') {
        return (strings: TemplateStringsArray, ...values: unknown[]) =>
          strings.join('').includes('looked AS MATERIALIZED') ? Promise.resolve([{ examined: 1_000_000_000, found: 0, ids: [] }]) : target.$queryRaw(strings, ...values);
      }
      const value = target[prop];
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}

const results: [string, boolean, string?][] = [];
async function check(name: string, run: () => Promise<void>): Promise<void> {
  try {
    await run();
    results.push([name, true]);
  } catch (err: any) {
    results.push([name, false, err?.message ?? String(err)]);
  }
}

/** Tables that grow with the books (the volume suite's list). */
const BIG = ['tally_jobs', 'tally_voucher_links', 'tally_listing_rows', 'tally_day_totals', 'tally_differences', 'tally_own_changes', 'tally_attempts', 'tally_pending_effects', 'tally_name_overrides', 'tally_master_names', 'tally_wanted_bodies'];
type Expect = Record<string, string[]>;
const discover = process.env.INDEX_PLANS_DISCOVER === '1';

/**
 * A piece of work, done once: every statement it sent that reads a growing table reads each such table by one of the indexes
 * named for it (planOf with the others dropped), and every index named serves at least one statement. Statements of the same
 * shape are planned once. INDEX_PLANS_DISCOVER=1 prints what the planner takes for each, with every index there.
 */
async function op(name: string, expect: Expect, work: () => Promise<unknown>): Promise<void> {
  let statements: Statement[] = [];
  let error: unknown = null;
  try {
    statements = (await capture(work)).statements;
  } catch (err) {
    error = err;
  }
  await planned(name, expect, statements, error);
}

/** The check of op, on statements already captured (the night's phases are captured step by step). */
async function planned(name: string, expect: Expect, statements: Statement[], error: unknown = null): Promise<void> {
  const tables = Object.keys(expect).join(', ');
  await check(`${name}: ${Object.entries(expect).map(([t, i]) => `${t} by ${i.join(' or ')}`).join('; ') || 'no growing table'}`, async () => {
    if (error) throw error;
    const seen = new Set<string>();
    const shapes = new Set<string>();
    let count = 0;
    for (const s of statements) {
      if (!BIG.some((t) => s.sql.includes(`"${t}"`) || new RegExp(`\\b${t}\\b`).test(s.sql)) || /pg_advisory|set_config/.test(s.sql)) continue;
      const shape = s.sql.replace(/\$\d+/g, '$').replace(/(\$,)+/g, '$,');
      if (shapes.has(shape)) continue;
      shapes.add(shape);
      const natural = await planOf(s.sql, s.params);
      const read = [...new Set([...natural.scans.map((x) => x.table), ...natural.seq])].filter((t) => BIG.includes(t));
      if (discover) console.log(`DISCOVER ${name} | ${read.map((t) => `${t}: ${natural.scans.filter((x) => x.table === t).map((x) => x.index).join('+') || 'SEQ'}`).join('; ')} | ${s.sql.replace(/\s+/g, ' ')}`);
      if (!read.length) continue;
      count++;
      const unexpected = read.filter((t) => !expect[t]);
      assert.deepStrictEqual(unexpected, [], `reads ${unexpected.join(', ')}, not named: ${s.sql.replace(/\s+/g, ' ').slice(0, 300)}\n${natural.text}`);
      const only = Object.fromEntries(read.map((t) => [t, expect[t]]));
      const alone = await planOf(s.sql, s.params, only);
      for (const t of read) for (const i of await assertIndex(alone, t, expect[t], s.sql.replace(/\s+/g, ' ').slice(0, 300))) seen.add(i);
    }
    const unused = Object.values(expect).flat().filter((i) => !seen.has(i));
    assert.deepStrictEqual(unused, [], `named and not read (${count} statements on ${tables || 'no growing table'}): ${unused.join(', ')}`);
  });
}

// ---------------------------------------------------------------------------------------------------------------------------
// tally-sync: about ten rows a table
// ---------------------------------------------------------------------------------------------------------------------------
const JOBS = 10;
const doc = (n: number) => md5Id(`doc-${n}`);
const RUN = md5Id('run-index-plans');
const REQ = md5Id('req-index-plans');
const PACED = md5Id('run-paced');

async function seed(pg: Client) {
  const xml = `'<VOUCHER VCHTYPE="Sales (R) Retail" ACTION="Create"><DATE>' || to_char(d, 'YYYYMMDD') || '</DATE><VOUCHERTYPENAME>Sales (R) Retail</VOUCHERTYPENAME><VOUCHERNUMBER>CR-' || n || '</VOUCHERNUMBER><ALLLEDGERENTRIES.LIST><LEDGERNAME>Party ' || (n % 4) || '</LEDGERNAME><ISPARTYLEDGER>Yes</ISPARTYLEDGER><AMOUNT>-100.00</AMOUNT></ALLLEDGERENTRIES.LIST><ALLLEDGERENTRIES.LIST><LEDGERNAME>GST SALES</LEDGERNAME><AMOUNT>100.00</AMOUNT></ALLLEDGERENTRIES.LIST></VOUCHER>'`;
  // Ten jobs: sales, receipts and a purchase; one of each state that matters, the newest waiting
  await pg.query(`
    INSERT INTO tally_jobs (id, "companyId", mode, ref, kind, action, lane, "docId", "docNo", "docDate", "docAt", party, "dependsOn", "voucherType", "voucherNo", "payloadXml", "remoteId", key, state, "tallyMasterId", "tallyEpoch", "tallyAlterId", "createdAt", "syncedAt", "errorCode", "resolvedNote", "seriesKey", "seriesFy", "seriesNo", "notCheckedSince")
    SELECT md5('job-' || n)::uuid, 'CTL', 'SIMULATED', 'choice-erp:CTL:' || k || ':' || md5('doc-' || n)::uuid, k::"TallyJobKind", 'CREATE', 'VOUCHER', md5('doc-' || n)::uuid, 'CR-' || n, d, d::timestamptz, 'Party ' || (n % 4), '{}', 'Sales (R) Retail', 'CR-' || n, ${xml}, 'choice-erp:CTL:' || k || ':' || md5('doc-' || n)::uuid, '', s::"TallyJobState",
           CASE WHEN s IN ('VERIFIED', 'SYNCED', 'DRIFT', 'SUPERSEDED') THEN 1000000 + n END, CASE WHEN s IN ('VERIFIED', 'SYNCED', 'DRIFT', 'SUPERSEDED') THEN 0 END, 2000000 + n, d::timestamptz, CASE WHEN s IN ('VERIFIED', 'SYNCED', 'DRIFT') THEN d::timestamptz END,
           CASE WHEN s = 'FAILED' THEN 'TALLY_DOWN' WHEN s = 'DLQ' THEN 'DATE_LOCKED' END, CASE WHEN s = 'RESOLVED' THEN 'closed' END, CASE WHEN k = 'SALES' THEN 'CR' END, CASE WHEN k = 'SALES' THEN '26-27' END, CASE WHEN k = 'SALES' THEN n END,
           CASE WHEN s = 'SYNCED' THEN now() END
      FROM (SELECT n, (DATE '2023-12-01' + (n - 1) * 100) AS d,
                   CASE WHEN n <= 6 THEN 'SALES' WHEN n <= 9 THEN 'RECEIPT' ELSE 'PURCHASE' END AS k,
                   (ARRAY['VERIFIED', 'VERIFIED', 'DRIFT', 'SUPERSEDED', 'RESOLVED', 'FAILED', 'DLQ', 'SYNCED', 'HELD', 'QUEUED'])[n] AS s
              FROM generate_series(1, ${JOBS}) AS n) x`);
  // Ten links, the newer half of the jobs' and some typed in Tally with no reference
  await pg.query(`
    INSERT INTO tally_voucher_links (id, "companyId", mode, epoch, "masterId", "alterId", guid, "remoteId", ref, "voucherType", number, date, party, amount, parsed, "lastReadAt")
    SELECT md5('link-' || n)::uuid, 'CTL', 'SIMULATED', 0, 1000000 + n, 2000000 + n, 'g-' || n, CASE WHEN n % 3 > 0 THEN 'choice-erp:CTL:SALES:' || md5('doc-' || n)::uuid END, CASE WHEN n % 3 > 0 THEN 'choice-erp:CTL:SALES:' || md5('doc-' || n)::uuid END,
           'Sales (R) Retail', 'CR-' || n, d, 'Party ' || (n % 4), 100,
           jsonb_build_object('voucherType', 'Sales (R) Retail', 'number', 'CR-' || n, 'date', to_char(d, 'YYYY-MM-DD'), 'party', 'Party ' || (n % 4), 'narration', NULL, 'stock', '[]'::jsonb,
             'ledgers', jsonb_build_array(jsonb_build_object('ledger', 'Party ' || (n % 4), 'amount', -100, 'party', TRUE, 'bills', '[]'::jsonb), jsonb_build_object('ledger', 'GST SALES', 'amount', 100, 'party', FALSE, 'bills', '[]'::jsonb))), now() - interval '2 days'
      FROM (SELECT n, (DATE '2023-12-01' + (n - 1) * 100) AS d FROM generate_series(1, 10) AS n) x`);
  await pg.query(`INSERT INTO tally_own_changes ("companyId", mode, epoch, "alterId") SELECT 'CTL', 'SIMULATED', 0, 3000000 + n FROM generate_series(1, 10) n`);
  await pg.query(`
    INSERT INTO tally_differences (id, "companyId", mode, kind, state, "voucherLinkId", "voucherType", date, "foundAt", "foundBy", tally, "jobRef", cause)
    SELECT md5('diff-' || n)::uuid, 'CTL', 'SIMULATED', (ARRAY['DIRECT', 'EDITED', 'DELETED'])[1 + n % 3]::"TallyDifferenceKind", (CASE WHEN n % 5 = 0 THEN 'OPEN' WHEN n % 3 = 0 THEN 'ACCEPTED' ELSE 'RESOLVED' END)::"TallyDifferenceState",
           md5('link-' || n)::uuid, 'Sales (R) Retail', CURRENT_DATE, now() - n * interval '1 minute', 'READ',
           '{"voucherType":"Sales (R) Retail","number":"1","date":"2026-11-01","party":null,"narration":null,"ledgers":[],"stock":[]}', 'choice-erp:CTL:SALES:' || md5('doc-' || n)::uuid, CASE WHEN n >= 9 THEN 'STATUTORY' END
      FROM generate_series(1, 10) n`);
  await pg.query(`INSERT INTO tally_master_names ("companyId", type, name, parent, "runId", "seenAt") SELECT 'CTL', t, t || ' ' || n, 'Sundry Debtors', md5('r')::uuid, now() FROM unnest(ARRAY['LEDGER', 'STOCKITEM']) t, generate_series(1, 5) n`);
  // Pre-flight reads the names only once a whole list is stored (step 7-1): the MASTERS cursor of that list says so
  await pg.query(`INSERT INTO tally_pull_cursors (id, "companyId", mode, epoch, stream, tile, rows, "updatedAt") VALUES (md5('cursor-masters')::uuid, 'CTL', 'SIMULATED', 0, 'MASTERS', '', 10, now())
    ON CONFLICT ("companyId", mode, epoch, stream, tile) DO UPDATE SET rows = 10`);
  await pg.query(`INSERT INTO tally_name_overrides (id, "companyId", "subjectKind", "subjectId", "tallyName", source, "createdBy", "createdAt", "updatedAt") SELECT md5('ovr-' || c || n)::uuid, c, 'CUSTOMER', 'cust-' || n, 'Party ' || n, CASE WHEN n % 3 = 0 THEN 'FIXED' ELSE 'CREATED' END, 'system', now() - n * interval '1 second', now() FROM unnest(ARRAY['CTL', 'FS']) c, generate_series(1, 5) n`);
  await pg.query(`INSERT INTO tally_wanted_bodies ("companyId", mode, epoch, "masterId", "alterId", reason) SELECT 'FS', 'SIMULATED', 0, n, n, 'CHANGES' FROM generate_series(1, 10) n`);
  await pg.query(`
    INSERT INTO tally_day_totals ("companyId", mode, day, dimension, key, "appAmount", "appCount", "tallyAmount", "tallyCount", "appQty", "tallyQty")
    SELECT 'CTL', 'SIMULATED', DATE '2023-12-01' + day, dim::"TallyDayDimension", dim || ' ' || k, 100, 1, 100, 1, 0, 0 FROM generate_series(0, 2) day, unnest(ARRAY['LEDGER', 'ITEM', 'TYPE']) dim, generate_series(1, 1) k`);
  await pg.query(`INSERT INTO tally_day_totals ("companyId", mode, day, dimension, key, dirty) SELECT 'CTL', 'SIMULATED', DATE '2023-12-01' + day, 'DAY', '', day > 7 FROM generate_series(0, 9) day`);
  await pg.query(`INSERT INTO tally_pending_effects (id, "companyId", mode, "differenceId", "voucherLinkId", kind, key, amount, "voucherType", date) SELECT md5('eff-' || n)::uuid, 'CTL', 'SIMULATED', md5('d-' || n)::uuid, md5('l-' || n)::uuid, 'PARTY', 'Party ' || (n % 4), 5, 'Receipt', CURRENT_DATE FROM generate_series(1, 10) n`);
  await pg.query('ANALYZE');
}

// ---------------------------------------------------------------------------------------------------------------------------
// GET /metrics (0.2.0 step 5-19b): every read of the scrape on its index (test/metrics-plans.ts, the same file in every service of
// the step)
// ---------------------------------------------------------------------------------------------------------------------------
async function metricsChecks(url: string) {
  const text = await metricsPlanChecks(
    url,
    (p) => new MetricsController(p as any, { readiness: () => 'ok' } as any, { get: () => undefined } as any).collect(),
    {
      outbox: { outbox_events: ['outbox_events_publishedAt_nextAttemptAt_idx'] },
      parked: { failed_events: ['failed_events_status_parkedAt_id_idx'] },
      'tally jobs': { tally_jobs: ['tally_jobs_invoice_next', 'tally_jobs_companyId_mode_state_seq_idx'] },
      'tally night check': { tally_nightly_runs: ['tally_nightly_runs_companyId_mode_at_id_idx'] },
      'tally read templates': { tally_read_templates: ['tally_read_templates_pkey'] },
    },
    check,
  );
  await check('metrics: every figure read', async () => {
    for (const family of ['tally_outbox_unpublished', 'tally_outbox_oldest_seconds', 'tally_failed_events_parked', 'tally_invoice_lane_depth', 'tally_needs_person_jobs', 'tally_needs_person_oldest_seconds', 'tally_reconcile_mismatches', 'tally_read_template_suspect', 'tally_kafka_ready', 'tally_metrics_read_errors']) assert.match(text, new RegExp(`^${family}(\\{[^}]*\\})? \\d+(\\.\\d+)?$`, 'm'), family);
  });
}

const J = 'tally_jobs';
const L = 'tally_voucher_links';
const D = 'tally_differences';

(async () => {
  const keepAlive = setInterval(() => undefined, 1_000);
  const name = await makeDatabase(DB_NAME_SUFFIX);
  if (!/throwaway|test|scratch|tmp|temp/.test(name)) throw new Error(`not a throwaway database: ${name}`);
  const prisma = new PrismaClient({ datasourceUrl: `${urlOf(name)}&connection_limit=6`, log: [{ emit: 'event', level: 'query' }] });
  (prisma as any).$on('query', (e: { query: string; params: string }) => {
    if (captured && /^\s*(\/\*[^*]*\*\/)?\s*(SELECT|UPDATE|DELETE|INSERT|WITH)/i.test(e.query)) captured.push({ sql: e.query, params: parseParams(e.params, e.query) });
  });
  const readers = new FakeReaders();
  ownerViews(readers, 'CTL');
  // Office hours all day: what is paced, and what may be given out, are the costlier questions then
  const s: Services = services(prisma, readers, configOf({ TALLY_OFFICE_HOURS: '00:00-23:59' }));
  const tally = new FakeTally();
  tally.alter = 3_000_050;
  await pair(s, 'CTL', tally, CLIENT, { syncStart: new Date('2023-11-30T06:00:00Z') });
  db = new Client({ connectionString: urlOf(name).replace(/\?.*$/, '') });
  await db.connect();
  for (const r of (await db.query(`SELECT c.relname AS index, t.relname AS table FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_class t ON t.oid = i.indrelid`)).rows) tableOfIndex.set(r.index, r.table);
  await seed(db);
  const connector = connectorOf(CLIENT);
  const conn = async () => (await connOf(s, 'CTL'))!;
  const version = (await db.query('SHOW server_version')).rows[0].server_version;

  // Push: the claim, a result, the holds, the sweeps
  await s.prisma.tallyJob.updateMany({ where: { state: 'FAILED' }, data: { stops: 1 } });
  await db.query('ANALYZE tally_jobs');
  await op('lease: the next job', { [J]: ['tally_jobs_state_leaseExpiresAt_idx', 'tally_jobs_stopped', 'tally_jobs_away', 'tally_jobs_invoice_next', 'tally_jobs_send_next', 'tally_jobs_companyId_mode_state_lane_seq_id_idx', 'tally_jobs_companyId_mode_remoteId_idx', 'tally_jobs_pkey'] }, () => s.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 } as any, '0.2.0', INSTANCE));
  await op('expired leases', { [J]: ['tally_jobs_state_leaseExpiresAt_idx'] }, () => s.queue.expireLeases(s.prisma, new Date()));
  await op('wake: one look for all polls', { [J]: ['tally_jobs_companyId_mode_state_lane_seq_id_idx'] }, async () => {
    const w: any = s.wake;
    w.waiters.add({ companies: ['CTL'], wake: () => undefined });
    await w.look();
    w.waiters.clear();
  });
  await op('holds: the waiting jobs', { [J]: ['tally_jobs_companyId_mode_state_lane_seq_id_idx', 'tally_jobs_pkey'] }, async () => s.queue.refreshHolds(s.prisma, await conn(), s.mapping.toData(await s.mapping.ensure(s.prisma, 'CTL'))));
  await op('series step', { [J]: ['tally_jobs_open_series'], tally_name_overrides: ['tally_name_overrides_companyId_subjectKind_subjectId_key'], tally_master_names: ['tally_master_names_pkey'] }, async () => s.queue.prepareSeries(s.prisma, await s.queue.context(s.prisma, await conn())));
  await op('latest job of 5 documents', { [J]: ['tally_jobs_companyId_mode_ref_seq_idx'] }, async () => s.queue.readLatest(s.prisma, await conn(), [1, 3, 5, 7, 9].map((n) => `choice-erp:CTL:SALES:${doc(n)}`)));
  await op('held and not built yet', { [J]: ['tally_jobs_unbuilt'], tally_name_overrides: ['tally_name_overrides_companyId_subjectKind_subjectId_key'], tally_master_names: ['tally_master_names_pkey'] }, async () => s.queue.prepareWaiting(s.prisma, await s.queue.context(s.prisma, await conn())));
  await op('back after an outage', { [J]: ['tally_jobs_companyId_mode_state_seq_idx', 'tally_jobs_away'] }, () => s.queue.requeueAfterOutage(s.prisma, 'CTL', 'SIMULATED', new Date()));
  await op('a frozen name looked for among the waiting', { [J]: ['tally_jobs_companyId_mode_state_lane_seq_id_idx'] }, async () => s.queue.rebuildFrozenName(s.prisma, await conn(), 'No such name', 'x', new Date()));
  await op('after a restart: the last 10 minutes', { [J]: ['tally_jobs_companyId_mode_syncedAt_idx'] }, async () => s.requests.recheck(s.prisma, await conn(), new Date(), new Date()));

  // Counters and changes
  await op('counter check: a span of our own changes', { tally_own_changes: ['tally_own_changes_pkey'], tally_wanted_bodies: ['tally_wanted_bodies_pkey'] }, async () => {
    await s.prisma.tallyPullCursor.updateMany({ where: { stream: 'CHANGES' }, data: { position: BigInt(3_000_000), state: 'IDLE' } });
    await s.requests.askChanges(s.prisma, { ...(await conn()), vchCounter: BigInt(3_000_010) } as any, new Date());
  });
  await check('A span of our own changes moves the position with no request', async () => {
    assert.strictEqual(Number((await s.prisma.tallyPullCursor.findFirst({ where: { stream: 'CHANGES' } })).position), 3_000_010);
  });
  await s.prisma.tallyPullCursor.updateMany({ where: { stream: 'CHANGES' }, data: { position: BigInt(3_000_050), state: 'IDLE' } });
  await op('counters said: the highest change known', { tally_own_changes: ['tally_own_changes_pkey'], [J]: ['tally_jobs_companyId_mode_state_lane_seq_id_idx'] }, async () => heard(s, 'CTL', tally));
  await op('the last agreed of a document, before its alteration', { [J]: ['tally_jobs_companyId_mode_ref_seq_idx'] }, async () => {
    for (const n of [1, 5, 9]) await s.reconcile.lastConfirmed(s.prisma, await conn(), `choice-erp:CTL:SALES:${doc(n)}`, md5Id('x'));
    await s.reconcile.lastAgreedMaster(s.prisma, { companyId: 'CTL', mode: 'SIMULATED', ref: 'choice-erp:CTL:LEDGER_CUSTOMER:none', id: md5Id('x') } as any);
  });
  await op('the job a read voucher is judged by', { [J]: ['tally_jobs_companyId_mode_ref_seq_idx'] }, async () => s.reconcile.jobOf(s.prisma, await conn(), `choice-erp:CTL:SALES:${doc(5)}`));
  await op('the references of 5 rows', { [J]: ['tally_jobs_companyId_mode_remoteId_idx'] }, async () => s.reconcile.ourReferences(s.prisma, await conn(), [1, 2, 3, 4, 5].map((n) => `choice-erp:CTL:SALES:${doc(n)}`)));
  // 0.2.0 piece 12a: the cancellation that makes a reference final (F-c), at the build and at the lease; what Tally may hold of a
  // document's IRN and e-way bill before its alteration (F-b), matched in the database, never fetched
  await op('a final cancellation of a reference', { [J]: ['tally_jobs_companyId_mode_remoteId_idx'] }, async () => s.queue.finalCancel(s.prisma, 'CTL', 'SIMULATED', `choice-erp:CTL:SALES:${doc(3)}`));
  await op('the IRN and e-way bill Tally may hold of a document', { [J]: ['tally_jobs_companyId_mode_ref_seq_idx'], [L]: ['tally_voucher_links_companyId_mode_ref_idx'] }, async () =>
    s.prisma.$transaction((tx: any) => s.queue.carriedLaw(tx, { companyId: 'CTL', mode: 'SIMULATED' }, `choice-erp:CTL:SALES:${doc(2)}`, false)));
  // 0.2.0 3-2: a later change of a brought-in document names its voucher as Tally holds it (type, number, date): its link, by the ref index
  await op('the link of a brought-in document, for its direct-entry form', { [L]: ['tally_voucher_links_companyId_mode_ref_idx'] }, async () =>
    (s.queue as any).directEntryBuild(s.prisma, { conn: await conn() }, 'CANCEL', `choice-erp:CTL:SALES:${doc(2)}`, { xml: '<VOUCHER></VOUCHER>', voucherType: 'Sales (R) Retail', docNo: 'x', docDate: '2026-12-06', party: null, remoteId: null }, []));
  // 0.2.0 step 4-4: the Tally id of a brought-in voucher a direct-entry job acts on, for its look-up and read-back: its link, by the ref index
  await op('the Tally id of a brought-in voucher, for its direct-entry look-up', { [L]: ['tally_voucher_links_companyId_mode_ref_idx'] }, async () =>
    (s.connector as any).directMasterId(s.prisma, { companyId: 'CTL', mode: 'SIMULATED', ref: `choice-erp:CTL:SALES:${doc(2)}`, tallyMasterId: null, tallyEpoch: null }, await conn()));
  // 0.2.0 step 7-1c: whether an ALTER's or CANCEL's look-up may read its party's ledger: its link in this epoch and its create, each by
  // its (companyId, mode, ref) index
  const ledgerFirstJobs: any[] = [];
  for (const n of [1, 5, 9]) {
    const ref = `choice-erp:CTL:SALES:${doc(n)}`;
    const link = await s.prisma.tallyVoucherLink.findFirst({ where: { companyId: 'CTL', mode: 'SIMULATED', ref }, select: { remoteId: true } });
    ledgerFirstJobs.push({ companyId: 'CTL', mode: 'SIMULATED', ref, lane: 'VOUCHER', action: 'ALTER', remoteId: link?.remoteId ?? ref, payloadXml: '<VOUCHER ACTION="Alter"></VOUCHER>', outcomeUnknown: false, lostReplies: 0, stops: 0, stopsSeen: 0, tallyMasterId: null, tallyEpoch: null });
  }
  const ledgerFirstConn = await conn();
  await op('the link and the create of a document, before its look-up through the party’s ledger', { [J]: ['tally_jobs_companyId_mode_ref_seq_idx'], [L]: ['tally_voucher_links_companyId_mode_ref_idx'] }, async () => {
    for (const job of ledgerFirstJobs) await (s.connector as any).ledgerFirst(s.prisma, job, ledgerFirstConn);
  });

  // The night: the listed rows compared, then what is missing, the totals and the report. Each step's statements are kept by
  // the phase the night was in when it began; one party's ledger differs, so the report has a cause to gather
  await db.query(`INSERT INTO tally_day_totals ("companyId", mode, day, dimension, key, "appAmount", "appCount", "tallyAmount", "tallyCount") SELECT 'CTL', 'SIMULATED', DATE '2023-12-01' + d, 'LEDGER', 'Hotel Sea Pearl', 90, 1, 100, 1 FROM generate_series(0, 4) d`);
  await s.prisma.tallyNightlyRun.create({ data: { id: RUN, companyId: 'CTL', mode: 'SIMULATED', state: 'WAITING_FOR_TALLY', by: 'system', at: new Date(), windowFrom: new Date(Date.now() - 30 * DAY), compared: { reason: 'NIGHTLY' }, vouchers: [], parties: [], items: [] } });
  await s.prisma.tallyReadRequest.create({ data: { id: REQ, companyId: 'CTL', mode: 'SIMULATED', kind: 'EXPORT_LIST_BY_TYPE', params: { voucherType: 'Sales (R) Retail' }, reason: 'NIGHTLY', runId: RUN, state: 'DONE', stagedAt: new Date() } });
  await db.query(
    `INSERT INTO tally_listing_rows ("runId", "masterId", "companyId", mode, epoch, "requestId", "alterId", guid, "remoteId", "voucherType", number, date, party, amount)
     SELECT $1, l."masterId", 'CTL', 'SIMULATED', 0, $2, l."alterId", l.guid, l."remoteId", l."voucherType", l.number, l.date, l.party, 100 FROM tally_voucher_links l ORDER BY l."masterId" DESC LIMIT 8`,
    [RUN, REQ],
  );
  await db.query('ANALYZE tally_listing_rows');
  await op('the wrong-shape guard, a page of the list', { tally_listing_rows: ['tally_listing_rows_requestId_masterId_idx'], [L]: ['tally_voucher_links_companyId_mode_epoch_masterId_key'] }, () =>
    s.pull.stageLacksReference({ id: REQ, companyId: 'CTL', mode: 'SIMULATED', epoch: 0 } as any),
  );
  const night = await s.requests.cursor(s.prisma, await conn(), 'NIGHT_LIST');
  await s.prisma.tallyPullCursor.update({ where: { id: night.id }, data: { state: 'STAGED', runId: RUN, page: BigInt(0) } });
  const phases: Record<string, Statement[]> = {};
  const nightState = async () => (await s.prisma.tallyPullCursor.findUnique({ where: { id: night.id } })).state as string;
  let nightError: unknown = null;
  let reachedReport = false;
  let runAtReport = '';
  try {
    for (let i = 0; i < 60; i++) {
      const before = await nightState();
      if (before === 'IDLE' && i > 0) break;
      const { statements } = await capture(() => s.pull.step('CTL', new Date()));
      (phases[before] ??= []).push(...statements);
      const after = await nightState();
      if (before === 'TOTALS' && after === 'REPORT') {
        reachedReport = true;
        runAtReport = (await s.prisma.tallyNightlyRun.findUnique({ where: { id: RUN } })).state;
      }
    }
  } catch (err) {
    nightError = err;
  }
  if (discover) console.log(`DISCOVER night phases: ${Object.entries(phases).map(([p, st]) => `${p} ${st.length}`).join(', ')}`);
  await planned('compare: the pages of listed rows', { tally_listing_rows: ['tally_listing_rows_pkey'], [L]: ['tally_voucher_links_companyId_mode_epoch_masterId_key'], [J]: ['tally_jobs_companyId_mode_remoteId_idx', 'tally_jobs_not_checked', 'tally_jobs_companyId_mode_tallyEpoch_tallyMasterId_idx', 'tally_jobs_companyId_mode_ref_seq_idx'], tally_wanted_bodies: ['tally_wanted_bodies_pkey'] }, phases.STAGED ?? [], nightError);
  // The night reads them in raw SQL that writes the mark out (nightly.service.ts), so the partial index applies
  const postDated = (st: Statement) => /"?mark"? = /.test(st.sql);
  await planned('missing: the links against the stage', { [L]: ['tally_voucher_links_companyId_mode_epoch_masterId_key'], tally_listing_rows: ['tally_listing_rows_runId_date_idx', 'tally_listing_rows_requestId_masterId_idx'], tally_wanted_bodies: ['tally_wanted_bodies_pkey'] }, (phases.MISSING ?? []).filter((st) => !postDated(st)), nightError);
  // The post-dated links due: their own partial index (mark = POST_DATED, not deleted), so the walk reads them alone
  await planned('missing: the post-dated links come due', { [L]: ['tally_voucher_links_post_dated'] }, (phases.MISSING ?? []).filter(postDated), nightError);
  await planned('totals: the dirty days counted again', { tally_day_totals: ['tally_day_totals_dirty', 'tally_day_totals_companyId_mode_dimension_day_key_idx', 'tally_day_totals_pkey'], [J]: ['tally_jobs_companyId_mode_docDate_seq_idx', 'tally_jobs_companyId_mode_ref_seq_idx'], [L]: ['tally_voucher_links_companyId_mode_epoch_date_id_idx'], tally_wanted_bodies: ['tally_wanted_bodies_pkey'] }, phases.TOTALS ?? [], nightError);
  await check('Every dirty day is counted, and the run is still at its work then', async () => {
    assert.ok(reachedReport, `the night went ${Object.keys(phases).join(' > ')}`);
    assert.strictEqual(runAtReport, 'WAITING_FOR_TALLY');
  });
  await planned('report: balances, counts and causes', { tally_day_totals: ['tally_day_totals_companyId_mode_dimension_key_day_idx'], [D]: ['tally_differences_companyId_mode_state_foundAt_id_idx'], [J]: ['tally_jobs_companyId_mode_state_lane_seq_id_idx', 'tally_jobs_closed_with_note', 'tally_jobs_companyId_mode_ref_seq_idx'], [L]: ['tally_voucher_links_pkey'], tally_listing_rows: ['tally_listing_rows_runId_date_idx'], tally_name_overrides: ['tally_name_overrides_companyId_subjectKind_subjectId_key'], tally_wanted_bodies: ['tally_wanted_bodies_pkey'], tally_master_names: ['tally_master_names_pkey'] }, phases.REPORT ?? [], nightError);
  await check('The report is done, with the party that differs', async () => {
    const done = await s.prisma.tallyNightlyRun.findUnique({ where: { id: RUN } });
    assert.ok(done.state === 'DONE' && done.parties.length === 1, `${done.state}, ${JSON.stringify(done.parties).slice(0, 200)}`);
  });
  await planned('the stage cleared', { tally_listing_rows: ['tally_listing_rows_pkey'] }, phases.CLEAN ?? phases.CLEANING ?? [], nightError);

  // Screens
  const deep = async (q: any) => {
    let cursor: string | undefined;
    for (let i = 0; i < 2; i++) cursor = (await s.read.listJobs('CTL', { ...q, limit: 2, cursor })).nextCursor ?? undefined;
    return cursor;
  };
  await op('console', { [J]: ['tally_jobs_companyId_mode_state_seq_idx', 'tally_jobs_not_checked', 'tally_jobs_numbers_waiting', 'tally_jobs_companyId_mode_syncedAt_idx', 'tally_jobs_companyId_mode_state_lane_seq_id_idx', 'tally_jobs_companyId_mode_ref_seq_idx', 'tally_jobs_pkey'], [D]: ['tally_differences_companyId_mode_state_foundAt_id_idx'], [L]: ['tally_voucher_links_pkey'], tally_name_overrides: ['tally_name_overrides_companyId_subjectKind_subjectId_key'] }, () => s.read.console('CTL'));
  await op('freshness', { [J]: ['tally_jobs_companyId_mode_state_seq_idx', 'tally_jobs_not_checked'], [D]: ['tally_differences_companyId_mode_state_foundAt_id_idx'], tally_wanted_bodies: ['tally_wanted_bodies_pkey'] }, () => s.read.freshness('CTL'));
  await s.prisma.tallyNightlyRun.create({ data: { id: PACED, companyId: 'CTL', mode: 'SIMULATED', state: 'WAITING_FOR_TALLY', by: 'system', at: new Date(Date.now() - 2 * DAY), windowFrom: new Date(), compared: { reason: 'NIGHTLY' }, vouchers: [], parties: [], items: [] } });
  await s.prisma.tallyReadRequest.createMany({ data: Array.from({ length: 5 }, (_, i) => ({ companyId: 'CTL', mode: 'SIMULATED' as const, kind: 'EXPORT_LIST_BY_TYPE' as const, params: { voucherType: `T${i}` }, reason: 'NIGHTLY', runId: PACED })) });
  await op('one more list of a missed night', { [J]: ['tally_jobs_companyId_mode_state_seq_idx'], tally_wanted_bodies: ['tally_wanted_bodies_pkey'] }, async () => s.nightly.paced(s.prisma, { ...(await conn()), tallyReachable: true, companyOpen: true } as any, new Date()));
  await op('the reads a connector may be given', {}, () => s.connector.readRequests(connector, 'CTL', 20));
  await s.prisma.tallyReadRequest.deleteMany({ where: { runId: PACED } });
  await op('the vouchers of the highest change numbers, asked after a silence', { [L]: ['tally_voucher_links_companyId_mode_epoch_alterId_idx', 'tally_voucher_links_companyId_mode_epoch_date_id_idx'] }, async () => s.requests.askHistory(s.prisma, (await conn()) as any));
  await s.prisma.tallyReadRequest.deleteMany({ where: { reason: 'HISTORY' } });
  const unread = [1_000_008, 1_000_003, 1_000_004];
  await op('3 vouchers found again after a stop', { [J]: ['tally_jobs_companyId_mode_tallyEpoch_tallyMasterId_idx'] }, async () => s.requests.checked(s.prisma, (await conn()) as any, unread));
  await op('3 vouchers not read again after a stop', { [J]: ['tally_jobs_companyId_mode_tallyEpoch_tallyMasterId_idx'] }, async () => s.requests.notChecked(s.prisma, (await conn()) as any, unread, new Date()));
  await op('a resume asks for all not read again', { [J]: ['tally_jobs_not_checked'], [L]: ['tally_voucher_links_companyId_mode_epoch_date_id_idx'] }, async () => s.requests.recheckNotChecked(s.prisma, (await conn()) as any));
  await s.prisma.tallyReadRequest.deleteMany({ where: { reason: 'RECHECK' } });
  await op('not yet in Tally', { [J]: ['tally_jobs_companyId_mode_state_seq_idx'], [D]: ['tally_differences_companyId_mode_state_foundAt_id_idx'] }, () => s.read.notYet('CTL'));
  await op('chips for 5 documents', { [J]: ['tally_jobs_companyId_mode_ref_seq_idx'], [L]: ['tally_voucher_links_companyId_mode_ref_idx'] }, () => s.read.chips('CTL', [1, 2, 3, 4, 5].map((n) => `choice-erp:CTL:SALES:${doc(n)}`).join(',')));
  const seq = Buffer.from(JSON.stringify({ v: String(Math.floor(JOBS / 2)), i: md5Id('x'), s: 'seq', o: 'desc' })).toString('base64url');
  await op('jobs, page from the middle', { [J]: ['tally_jobs_companyId_mode_seq_idx'] }, () => s.read.listJobs('CTL', { limit: 2, cursor: seq } as any));
  await op('jobs by state, from the middle', { [J]: ['tally_jobs_companyId_mode_state_seq_idx'] }, () => s.read.listJobs('CTL', { limit: 2, cursor: seq, state: ['DLQ', 'DRIFT'] } as any));
  await op('jobs by kind, from the middle', { [J]: ['tally_jobs_companyId_mode_kind_state_seq_idx'] }, () => s.read.listJobs('CTL', { limit: 2, cursor: seq, kind: ['PURCHASE'] } as any));
  await op('jobs of the master lane (none)', { [J]: ['tally_jobs_companyId_mode_kind_state_seq_idx'] }, () => s.read.listJobs('CTL', { limit: 2, lane: 'MASTER' } as any));
  await op('jobs of a rare kind and state', { [J]: ['tally_jobs_companyId_mode_kind_state_seq_idx'] }, () => s.read.listJobs('CTL', { limit: 2, kind: ['CONTRA', 'PURCHASE'], state: ['FAILED'] } as any));
  const views: Record<string, string[]> = { 'needs-person': ['tally_jobs_companyId_mode_state_seq_idx'], 'not-checked': ['tally_jobs_not_checked'], queue: ['tally_jobs_companyId_mode_state_lane_seq_id_idx'], recent: ['tally_jobs_companyId_mode_state_seq_idx'] };
  for (const [view, idx] of Object.entries(views)) {
    const cursor = await deep({ view });
    await op(`jobs, the console's ${view}, page 3`, { [J]: idx }, () => s.read.listJobs('CTL', { view, limit: 2, cursor } as any));
  }
  await op('differences, page from the middle', { [D]: ['tally_differences_companyId_mode_foundAt_id_idx'], [J]: ['tally_jobs_companyId_mode_ref_seq_idx', 'tally_jobs_pkey'], [L]: ['tally_voucher_links_pkey'] }, () => s.read.listDifferences('CTL', { limit: 2, cursor: Buffer.from(JSON.stringify({ v: new Date(Date.now() - 5 * 60_000).toISOString(), i: '00000000-0000-0000-0000-000000000000', s: 'foundAt', o: 'desc' })).toString('base64url') } as any));
  await op("differences whose IRN is not the app's", { [D]: ['tally_differences_statutory'], [J]: ['tally_jobs_companyId_mode_ref_seq_idx'], [L]: ['tally_voucher_links_pkey'] }, () => s.read.listDifferences('CTL', { limit: 2, cause: 'STATUTORY' } as any));
  await op('differences by kind and state', { [D]: ['tally_differences_companyId_mode_kind_state_foundAt_id_idx'] }, () => s.read.listDifferences('CTL', { limit: 2, kind: ['DIRECT'], state: ['OPEN'] } as any));
  await op('search by number', { [J]: ['tally_jobs_companyId_mode_seq_idx', 'tally_jobs_pkey'] }, () => s.read.search('CTL', { q: 'CR-7', limit: 50 } as any));
  await op('name fixes, searched', { tally_name_overrides: ['tally_name_overrides_companyId_createdAt_id_idx', 'tally_name_overrides_pkey'] }, () => s.fixes.list('CTL', { limit: 2, search: 'Party 3' } as any));
  // 0.2.0 step 5-17 (LISTS-AND-QUERIES Q18 to Q21): the name fixes' search (search-list.ts), the first rows of the list, else the
  // trigram indexes; the page's rows by their ids
  await check('name fixes, searched: the one fix with the text, then none past it', async () => {
    const found = await s.fixes.list('CTL', { limit: 2, search: 'Party 3' } as any);
    assert.deepStrictEqual(found.items.map((f: any) => f.tallyName), ['Party 3']);
    const either = await s.fixes.list('CTL', { limit: 2, search: 'cust-' } as any);
    const next = await s.fixes.list('CTL', { limit: 2, search: 'cust-', cursor: either.nextCursor } as any);
    assert.deepStrictEqual([...either.items, ...next.items].map((f: any) => f.subjectId), ['cust-1', 'cust-2', 'cust-3', 'cust-4'], 'newest first, page after page');
  });
  await op('name fixes, the trigram half of a search', { tally_name_overrides: ['tally_name_overrides_tally_name_trgm', 'tally_name_overrides_subject_id_trgm', 'tally_name_overrides_pkey'] }, async () => {
    const fixes = new NameFixesService(trigramOnly(s.prisma), s.connections, s.queue, s.audit);
    const found = await fixes.list('CTL', { limit: 2, search: 'Party 3' } as any);
    assert.deepStrictEqual(found.items.map((f: any) => f.tallyName), ['Party 3']);
  });
  // A state inside document dates: one range a state of (companyId, mode, state, docDate, seq), merged
  const docDates = { from: '2023-01-01', to: '2026-12-31' };
  await op('jobs by state inside document dates', { [J]: ['tally_jobs_companyId_mode_state_docDate_seq_idx'] }, () => s.read.listJobs('CTL', { limit: 2, state: ['DLQ', 'DRIFT', 'VERIFIED'], ...docDates } as any));
  await check('jobs by state inside document dates: newest document first, page after page, as the jobs read whole', async () => {
    const want = (await db.query(`SELECT id FROM tally_jobs WHERE "companyId" = 'CTL' AND mode = 'SIMULATED' AND state IN ('DLQ','DRIFT','VERIFIED') AND "docDate" BETWEEN '2023-01-01' AND '2026-12-31' ORDER BY "docDate" DESC, seq DESC`)).rows.map((r) => r.id);
    const first = await s.read.listJobs('CTL', { limit: 2, state: ['DLQ', 'DRIFT', 'VERIFIED'], ...docDates } as any);
    const next = await s.read.listJobs('CTL', { limit: 2, state: ['DLQ', 'DRIFT', 'VERIFIED'], ...docDates, cursor: first.nextCursor } as any);
    assert.ok(want.length > 2, 'more than a page');
    assert.deepStrictEqual([...first.items, ...next.items].map((j: any) => j.id), want.slice(0, 4));
  });
  const datedFirst = await s.read.listJobs('CTL', { limit: 2, state: ['DLQ', 'DRIFT', 'VERIFIED'], ...docDates } as any);
  await op('jobs by state and kind inside document dates, page 2', { [J]: ['tally_jobs_companyId_mode_state_docDate_seq_idx'] }, () => s.read.listJobs('CTL', { limit: 2, state: ['DLQ', 'DRIFT', 'VERIFIED'], kind: ['SALES', 'RECEIPT'], ...docDates, cursor: datedFirst.nextCursor } as any));
  await op('jobs inside document dates, no state', { [J]: ['tally_jobs_companyId_mode_docDate_seq_idx'] }, () => s.read.listJobs('CTL', { limit: 2, ...docDates } as any));
  // The customer group write-backs still to make: the partial index, in seq order; each settled by its id
  await s.prisma.$executeRaw`UPDATE tally_jobs SET "writeBack" = 'PENDING' WHERE id IN (${md5Id('job-1')}::uuid, ${md5Id('job-2')}::uuid)`;
  await check('the group write-backs still to make: read in seq order on the partial tally_jobs_write_back_pending_idx; each settled by its id', async () => {
    const { result, statements } = await capture(() => new GroupWriteBackService(s.prisma as any, { ready: true, report: async () => ({ ok: true, updated: true }) } as any).flush());
    assert.strictEqual(result, 2);
    const read = statements.find((x) => /WHERE "writeBack" = 'PENDING' AND seq >/.test(x.sql));
    assert.ok(read, `the read was sent: ${statements.map((x) => x.sql.slice(0, 80)).join(' | ')}`);
    await assertIndex(await planOf(read!.sql, read!.params, { [J]: ['tally_jobs_write_back_pending_idx'] }), J, ['tally_jobs_write_back_pending_idx'], 'the write-backs to make', false);
    const settle = statements.find((x) => /UPDATE "public"\."tally_jobs" SET "writeBack"/.test(x.sql));
    assert.ok(settle, 'a write-back settled');
    await assertIndex(await planOf(settle!.sql, settle!.params, { [J]: ['tally_jobs_pkey'] }), J, ['tally_jobs_pkey'], 'a write-back settled');
  });
  await check('the outbox relay claims on the partial outbox_events_unpublished_seq_idx and _topic_key_seq_idx; prunes on outbox_events_publishedAt_nextAttemptAt_idx', async () => {
    const relay = new OutboxRelayService(s.prisma as any, { send: async () => undefined } as any, { get: (_k: string, d: string) => d } as any);
    const { statements } = await capture(() => relay.runOnce());
    const claim = statements.find((x) => /UPDATE outbox_events/.test(x.sql));
    assert.ok(claim, `the claim was sent: ${statements.map((x) => x.sql.slice(0, 80)).join(' | ')}`);
    const keep = ['outbox_events_pkey', 'outbox_events_unpublished_seq_idx', 'outbox_events_unpublished_topic_key_seq_idx'];
    // As receivables checks it: the unpublished events walked in seq order on the one partial index (no sort, no sequential scan),
    // and the check of an earlier event of the same topic and key on the other; on ten rows the planner reads them whole, in order
    const facts = await planOf(claim!.sql, claim!.params, { outbox_events: keep });
    assert.ok(!facts.seq.includes('outbox_events') && !facts.sorted, `the claim: no sequential scan, no sort\n${facts.text}`);
    assert.match(facts.text, /outbox_events_unpublished_seq_idx on outbox_events o\b/, 'the claim walks the unpublished events in seq order');
    assert.match(facts.text, /outbox_events_unpublished_topic_key_seq_idx on outbox_events earlier/, 'the check of an earlier event, on its partial index');
    const pruned = await capture(() => (relay as any).prune());
    const prune = pruned.statements.find((x) => /DELETE FROM "public"\."outbox_events"/.test(x.sql));
    assert.ok(prune, `the prune was sent: ${pruned.statements.map((x) => x.sql.slice(0, 80)).join(' | ')}`);
    await assertIndex(await planOf(prune!.sql, prune!.params, { outbox_events: ['outbox_events_publishedAt_nextAttemptAt_idx'] }), 'outbox_events', ['outbox_events_publishedAt_nextAttemptAt_idx'], 'the prune');
  });
  await op('names and overrides read for a round', { tally_master_names: ['tally_master_names_pkey'], tally_name_overrides: ['tally_name_overrides_companyId_subjectKind_subjectId_key'] }, async () => {
    await s.mapping.known(s.prisma, 'CTL', 'SIMULATED');
    await s.mapping.overrides(s.prisma, 'CTL');
  });
  await op('a difference settled', { tally_pending_effects: ['tally_pending_effects_differenceId_kind_key_key'] }, async () => s.prisma.tallyPendingEffect.deleteMany({ where: { differenceId: md5Id('d-7') } }));
  await op('a result reported, its holds refreshed', { [J]: ['tally_jobs_companyId_mode_state_lane_seq_id_idx', 'tally_jobs_away'] }, async () => hello(s, 'CTL', tally));

  // 0.2.0 piece 13a: the outcome sweep's claim and publish, on one due Cancel; F-d's look for a voucher set against a bill
  await db.query(`
    INSERT INTO tally_jobs (id, "companyId", mode, ref, kind, action, lane, "docId", "docNo", "docDate", "docAt", "dependsOn", "payloadXml", "remoteId", key, state, "createdAt", "syncedAt", "cancelSentAt")
    VALUES (md5('job-cancel')::uuid, 'CTL', 'SIMULATED', 'choice-erp:CTL:SALES:' || md5('doc-1')::uuid, 'SALES', 'CANCEL', 'VOUCHER', md5('doc-1')::uuid, 'CR-1', DATE '2023-12-01', now(), '{}', '', 'choice-erp:CTL:SALES:' || md5('doc-1')::uuid, '', 'SYNCED', now(), now(), now())`);
  await db.query('ANALYZE tally_jobs');
  await op('the outcome sweep: due jobs claimed, each told', { [J]: ['tally_jobs_outcome_due', 'tally_jobs_number_to_tell', 'tally_jobs_pkey'] }, async () => {
    const r = await s.outcomes.sweep(s.prisma, 'CTL', 'SIMULATED' as any);
    assert.ok(r.claimed === 1 && r.published === 1, `one due, told (${JSON.stringify(r)})`);
  });
  await op('F-d: a voucher set against a bill, by JSON containment', { [L]: ['tally_voucher_links_parsed_idx'] }, async () => {
    const parsed = { voucherType: 'Sales (R) Retail', number: 'CR-1', date: '2023-12-01', party: 'Party 1', narration: null, stock: [], ledgers: [{ ledger: 'Party 1', amount: -100, party: true, bills: [{ name: 'CR-1', type: 'New Ref', amount: -100 }] }] };
    const other = await s.queue.setAgainst(s.prisma, await conn(), { ref: `choice-erp:CTL:SALES:${doc(1)}`, remoteId: `choice-erp:CTL:SALES:${doc(1)}`, masterId: BigInt(1000001) }, parsed);
    assert.strictEqual(other, null, 'nothing is set against it');
  });
  // 0.2.0 step 3-1, open item 2: an Agst Ref to a bill from before the sync start, looked for in the vouchers read from Tally (JSON
  // containment, the same GIN index); not found, the receipt waits for a person
  await op('open item 2: a bill Tally may lack, by JSON containment', { [L]: ['tally_voucher_links_parsed_idx'] }, async () => {
    const lacking = await s.queue.billTallyMayLack(s.prisma as any, await conn(), { agstBills: [{ ledger: 'Party 1', name: 'OLD-1', parent: null, opening: true }], remoteId: 'choice-erp:CTL:RECEIPT:x' }, new Set());
    assert.ok(lacking?.name === 'OLD-1', 'not in any voucher read: held');
  });
  // 0.2.0 step 3-1, section 6b: the number-gap audit, no Tally read: the vouchers read so far by date, our lost replies by their own index
  await op('number-gap audit: the series read so far', { [L]: ['tally_voucher_links_companyId_mode_epoch_date_id_idx'], [J]: ['tally_jobs_lost_reply'] }, async () =>
    auditNumberGaps(s.prisma as any, await conn(), ['Sales (R) Retail'], '2026-12-06', null, new Date()));
  // 0.2.0 step 3-1 (D2-51): a job held for a voucher type not read; the scan's "does one wait for the types", and what a types read
  // does with them (here the type is still not listed, so it goes to a person): the held jobs by state and seq, their holds by job.
  // In a transaction rolled back, so the seeded jobs stay as they are
  await op('voucher types read: the jobs held for a type not known', { [J]: ['tally_jobs_companyId_mode_state_seq_idx', 'tally_jobs_pkey'], tally_attempts: ['tally_attempts_jobId_at_idx'] }, async () => {
    const undo = new Error('rolled back');
    await s.prisma.$transaction(async (tx: any) => {
      await tx.$executeRaw`UPDATE tally_jobs SET state = 'HELD', "errorCode" = 'VOUCHER_TYPE_NOT_READ', "payloadXml" = '', "voucherType" = 'A Type Tally Lacks' WHERE id = ${md5Id('job-9')}::uuid`;
      await tx.tallyAttempt.create({ data: { jobId: md5Id('job-9'), outcome: 'NOT_SENT', code: 'VOUCHER_TYPE_NOT_READ', text: 'Held', at: new Date(Date.now() - 3_600_000) } });
      if (!(await s.queue.waitsForTypes(tx, { companyId: 'CTL', mode: 'SIMULATED' }))) throw new Error('the held job is not seen');
      const r = await s.queue.typesRead(tx, { companyId: 'CTL', mode: 'SIMULATED' }, new Date(), new Date());
      if (r.toPerson !== 1) throw new Error(`not handed to a person: ${JSON.stringify(r)}`);
      throw undo;
    }).catch((e: unknown) => { if (e !== undo) throw e; });
  });
  // 0.2.0 step 2a-1, row 1: the cursor lists on bounded-list's exact ranges (nextBatch). A page from the middle is the rows with the
  // cursor's own value and an id past its, then the rows past the value: each statement one range of the list's index, read in its
  // order (no sort), with every other index of the table dropped; walked page by page, each row comes once, newest first
  await db.query(`INSERT INTO tally_nightly_runs (id, "companyId", mode, state, "by", "windowFrom", compared, vouchers, parties, items, at)
    SELECT md5('night-' || n)::uuid, 'CTL', 'SIMULATED', 'DONE', 'system', DATE '2023-12-01', '{}', '{}', '{}', '{}', TIMESTAMPTZ '2026-11-01 01:00:00+00' + (n / 2) * interval '1 day' FROM generate_series(1, 5) n`);
  await db.query(`INSERT INTO tally_connections (id, "companyId", "tallyCompanyName", "syncStart", "baselineAt", "createdBy", "updatedAt", status, "createdAt")
    SELECT md5('conn-old-' || n)::uuid, 'CTL', 'OLD ' || n, now(), now(), 'system', now(), 'DISABLED', TIMESTAMPTZ '2023-10-01 00:00:00+00' + (n / 2) * interval '1 day' FROM generate_series(1, 4) n`);
  await db.query(`UPDATE tally_name_overrides SET "createdAt" = TIMESTAMPTZ '2026-10-01 00:00:00+00' + ((md5(id::text) < '8') ::int) * interval '1 hour' WHERE "companyId" = 'CTL'`);
  await db.query('ANALYZE tally_nightly_runs; ANALYZE tally_connections; ANALYZE tally_name_overrides');
  const walked = async (name: string, table: string, index: string, list: (cursor?: string) => Promise<{ items: { id: string }[]; nextCursor: string | null }>, order: string) => {
    await check(`${name}: each exact range of a page from the middle reads ${index} alone, in its order; the walk gives every row once`, async () => {
      const seen: string[] = [];
      let cursor: string | undefined;
      let ranges = 0;
      for (let page = 0; page < 20; page++) {
        const { result, statements } = await capture(() => list(cursor));
        if (cursor) {
          for (const st of statements.filter((x) => x.sql.includes(`"${table}"`))) {
            await assertIndex(await planOf(st.sql, st.params, { [table]: [index] }), table, [index], st.sql.replace(/\s+/g, ' ').slice(0, 240), false);
            ranges++;
          }
        }
        seen.push(...result.items.map((r) => r.id));
        if (!result.nextCursor) break;
        cursor = result.nextCursor;
      }
      const all = (await db.query(`SELECT id FROM ${table} WHERE "companyId" = 'CTL' ${order}`)).rows.map((r) => r.id);
      assert.deepStrictEqual(seen, all, 'every row once, in (sort desc, id desc)');
      assert.ok(ranges >= 2, `the same-value range and the past-the-value range were each planned (${ranges} statements)`);
    });
  };
  await walked('nightly runs (GET /tally/nightly)', 'tally_nightly_runs', 'tally_nightly_runs_companyId_mode_at_id_idx', (cursor) => s.read.listNightly('CTL', { limit: 2, cursor } as any, 'SIMULATED' as any), `AND mode = 'SIMULATED' ORDER BY at DESC, id DESC`);
  await walked('connections (GET /tally/connections)', 'tally_connections', 'tally_connections_companyId_createdAt_id_idx', (cursor) => s.admin.list('CTL', { limit: 2, cursor }), 'ORDER BY "createdAt" DESC, id DESC');
  await walked('name fixes (GET /tally/name-fixes)', 'tally_name_overrides', 'tally_name_overrides_companyId_createdAt_id_idx', (cursor) => s.fixes.list('CTL', { limit: 2, cursor } as any), 'ORDER BY "createdAt" DESC, id DESC');

  // Row 7 (Q12): the series screen's held counts in one statement for the page, each series a capped range of
  // tally_jobs_open_series; refreshHolds' series reads one statement per kind (with a year, with none) and its changed holds one
  // write; advanceSeriesFast's look at the next number a findFirst. Five jobs of two series, removed after
  const seriesJob = (key: string, no: number, fy: string | null, state: string) => `
    INSERT INTO tally_jobs (id, "companyId", mode, ref, kind, action, lane, "docId", "docNo", "docDate", "docAt", "dependsOn", "payloadXml", "remoteId", key, state, "createdAt", "seriesKey", "seriesFy", "seriesNo")
    VALUES (md5('job-series-${key}-${no}')::uuid, 'CTL', 'SIMULATED', 'choice-erp:CTL:SALES:' || md5('doc-series-${key}-${no}')::uuid, 'SALES', 'CREATE', 'VOUCHER', md5('doc-series-${key}-${no}')::uuid, '${key}-${no}', DATE '2026-11-01', now(), '{}', '<VOUCHER/>', 'choice-erp:CTL:SALES:' || md5('doc-series-${key}-${no}')::uuid, '', '${state}', now(), '${key}', ${fy ? `'${fy}'` : 'NULL'}, ${no})`;
  for (const sql of [seriesJob('CR', 20, '26-27', 'QUEUED'), seriesJob('CR', 21, '26-27', 'HELD'), seriesJob('CW', 5, '26-27', 'HELD'), seriesJob('CW', 7, '26-27', 'QUEUED'), seriesJob('CW', 3, null, 'QUEUED')]) await db.query(sql);
  await db.query(`INSERT INTO series_expected ("companyId", mode, "seriesKey", fy, "expectedNext", "updatedAt") VALUES ('CTL', 'SIMULATED', 'CR', '26-27', 6, now()), ('CTL', 'SIMULATED', 'CW', '25-26', 1, now())
                  ON CONFLICT ("companyId", mode, "seriesKey", fy) DO UPDATE SET "expectedNext" = EXCLUDED."expectedNext"`);
  await db.query('ANALYZE tally_jobs');
  await check('series screen: held per series of the page in one statement, each a capped range of tally_jobs_open_series, read in order', async () => {
    const { result, statements } = await capture(() => s.read.listSeries('CTL', { limit: 10 } as any, 'SIMULATED' as any));
    const held = statements.filter((x) => /series-held/.test(x.sql));
    assert.strictEqual(held.length, 1, `one statement for the page (${statements.filter((x) => x.sql.includes('tally_jobs')).length} on tally_jobs)`);
    assert.ok(!statements.some((x) => /SELECT COUNT\(\*\) FROM \(SELECT "public"\."tally_jobs"/.test(x.sql)), 'no count per series');
    await assertIndex(await planOf(held[0].sql, held[0].params, { [J]: ['tally_jobs_open_series'] }), J, ['tally_jobs_open_series'], 'series held', false);
    const cr = result.items.find((i: any) => i.seriesKey === 'CR' && i.fy === '26-27');
    const cw = result.items.find((i: any) => i.seriesKey === 'CW' && i.fy === '25-26');
    assert.ok(cr?.held === 1 && cw?.held === 0, `CR 26-27 holds one, CW 25-26 none: ${JSON.stringify(result.items)}`);
  });
  await op('holds with series: one read per kind of series, one write', { [J]: ['tally_jobs_companyId_mode_state_lane_seq_id_idx', 'tally_jobs_pkey', 'tally_jobs_companyId_mode_seriesKey_seriesFy_seriesNo_idx', 'tally_jobs_open_series'] }, async () =>
    s.queue.refreshHolds(s.prisma, { ...(await conn()), hiddenFrom: null, hiddenTo: null, hiddenUntil: null, backup: false } as any, { ...s.mapping.toData(await s.mapping.ensure(s.prisma, 'CTL')), backupWindows: [] } as any),
  );
  await check('holds with series: the series checks as before (Q12): the job at the expected number holds a later one, the lowest open number holds a higher one, a series with no year on its own', async () => {
    const rows = new Map((await db.query(`SELECT "docNo", state::text AS state, "heldReason" FROM tally_jobs WHERE "docNo" IN ('CR-20', 'CR-21', 'CW-5', 'CW-7', 'CW-3')`)).rows.map((r) => [r.docNo, r]));
    assert.ok(/Waits for CR-6: this series posts in number order/.test(rows.get('CR-20')?.heldReason ?? '') && rows.get('CR-20')?.state === 'HELD', `CR-20 waits for CR-6, not done: ${JSON.stringify(rows.get('CR-20'))}`);
    assert.ok(/Waits for CR-6/.test(rows.get('CR-21')?.heldReason ?? ''), `CR-21 too: ${JSON.stringify(rows.get('CR-21'))}`);
    assert.ok(rows.get('CW-5')?.state === 'QUEUED' && rows.get('CW-5')?.heldReason === null, `CW-5 is the lowest open of CW 26-27: released in the one write: ${JSON.stringify(rows.get('CW-5'))}`);
    assert.ok(/Waits for CW-5: this series posts in number order/.test(rows.get('CW-7')?.heldReason ?? '') && rows.get('CW-7')?.state === 'HELD', `CW-7 waits for CW-5: ${JSON.stringify(rows.get('CW-7'))}`);
    assert.ok(rows.get('CW-3')?.state === 'QUEUED', `CW-3, of no year, is the lowest of its own: ${JSON.stringify(rows.get('CW-3'))}`);
  });
  await op('series moves on: the next number looked at once', { [J]: ['tally_jobs_companyId_mode_seriesKey_seriesFy_seriesNo_idx'] }, async () => {
    await db.query(`UPDATE tally_jobs SET state = 'VERIFIED' WHERE "docNo" = 'CR-20'`);
    await db.query(`UPDATE series_expected SET "expectedNext" = 20 WHERE "seriesKey" = 'CR' AND fy = '26-27'`);
    await s.queue.advanceSeriesFast(s.prisma, 'CTL', 'SIMULATED', 'CR', '26-27');
    const [row] = (await db.query(`SELECT "expectedNext" FROM series_expected WHERE "seriesKey" = 'CR' AND fy = '26-27'`)).rows;
    assert.strictEqual(row.expectedNext, 21, 'CR-20 done and CR-21 has a job: the expected number moves to 21');
  });
  // 0.2.0 3-3: the vouchers that wait for Tally's number (the series jobs above carry none): their list from the middle, and the alert
  // check that counts them, each on tally_jobs_numbers_waiting
  await db.query('ANALYZE tally_jobs');
  const waitingFirst = await s.read.listJobs('CTL', { view: 'numbers-waiting', limit: 2 } as any);
  await check('numbers waiting: the series jobs sent without a number are listed, oldest first', async () => {
    assert.ok(waitingFirst.items.length === 2 && !!waitingFirst.nextCursor, `a first page and more (${waitingFirst.items.map((i: any) => i.docNo).join()})`);
  });
  await op('jobs, numbers waiting, page 2', { [J]: ['tally_jobs_numbers_waiting'] }, () => s.read.listJobs('CTL', { view: 'numbers-waiting', limit: 2, cursor: waitingFirst.nextCursor } as any));
  await op('the alert check of a company', { [J]: ['tally_jobs_numbers_waiting', 'tally_jobs_companyId_mode_state_seq_idx'] }, () => s.alertCheck.check());
  // 0.2.0 step 3-4: the guided setup's view (the names the mapping wants, by primary key; the newest read, one row backwards) and its ask
  const setupReads = { tally_master_names: ['tally_master_names_pkey', 'tally_master_names_companyId_seenAt_idx'], tally_name_overrides: ['tally_name_overrides_companyId_subjectKind_subjectId_key'] };
  await op('the setup view of a Tally PC', setupReads, () => s.setup.view('CTL'));
  await op("the setup's lists asked again", setupReads, () => s.setup.check('CTL', { id: md5Id('admin'), roleCode: 'ADMIN' } as any));
  await db.query(`DELETE FROM tally_jobs WHERE "docNo" IN ('CR-20', 'CR-21', 'CW-5', 'CW-7', 'CW-3')`);
  await db.query(`DELETE FROM series_expected WHERE ("seriesKey", fy) IN (('CR', '26-27'), ('CW', '25-26'))`);

  // 0.2.0 step 4-1: sales invoices and credit notes numbered by Tally. The bills a receipt, note or refund is set against (each parent's
  // latest create and latest confirmed job with a bill name), the number an alteration carries (the latest create and the link), the
  // scan's rename (the latest create), the number a read judges by: each by the latest-job-per-document index (and the link by ref)
  const refs41 = [1, 2, 3].map((n) => `choice-erp:CTL:SALES:${doc(n)}`);
  const ctx41 = await s.queue.context(s.prisma, await conn());
  await op('4-1 the bills of 3 parents', { [J]: ['tally_jobs_companyId_mode_ref_seq_idx'] }, async () =>
    s.prisma.$transaction(async (tx: any) => s.queue.parentBills(tx, ctx41, new Map(refs41.map((r) => [r, 'its invoice'])))));
  await op('4-1 the numbers Tally gave 3 documents', { [J]: ['tally_jobs_companyId_mode_ref_seq_idx'], [L]: ['tally_voucher_links_companyId_mode_ref_idx'] }, async () =>
    s.prisma.$transaction(async (tx: any) => s.queue.heldNumbers(tx, await conn(), refs41)));
  await op("4-1 the scan's rename: the numbers read back of 3 documents", { [J]: ['tally_jobs_companyId_mode_ref_seq_idx'] }, async () => s.queue.renameNumbers(s.prisma, await conn(), refs41));
  await op('4-1 the number a read judges a change by', { [J]: ['tally_jobs_companyId_mode_ref_seq_idx'] }, async () =>
    (s.reconcile as any).tallyGaveNumber(s.prisma, await conn(), { kind: 'SALES', broughtIn: false, action: 'ALTER', ref: refs41[0] }));
  // Date order: the type Tally numbers, two unnumbered creates of it waiting (the later dated made first). The holds read the first of the
  // type still to go (one range of tally_jobs_date_order), and a result brings in the next of its type by the same index
  await db.query(`UPDATE tally_voucher_types SET series = '[{"name":"Default","method":"Automatic","preventDuplicates":true}]' WHERE "companyId" = 'CTL' AND "nameKey" = 'sales (r) retail'`);
  const dated = (n: number, day: string) => `
    INSERT INTO tally_jobs (id, "companyId", mode, ref, kind, action, lane, "docId", "docNo", "docDate", "docAt", "dependsOn", "voucherType", "payloadXml", "remoteId", key, state, "createdAt")
    VALUES (md5('job-dated-${n}')::uuid, 'CTL', 'SIMULATED', 'choice-erp:CTL:SALES:' || md5('doc-dated-${n}')::uuid, 'SALES', 'CREATE', 'VOUCHER', md5('doc-dated-${n}')::uuid, 'SO-D${n}', DATE '${day}', now(), '{}', 'Sales (R) Retail', '<VOUCHER/>', 'choice-erp:CTL:SALES:' || md5('doc-dated-${n}')::uuid, '', 'QUEUED', now())`;
  for (const sql of [dated(1, '2026-11-03'), dated(2, '2026-11-02')]) await db.query(sql);
  await db.query('ANALYZE tally_jobs');
  const holdConn = async () => ({ ...(await conn()), hiddenFrom: null, hiddenTo: null, hiddenUntil: null, backup: false }) as any;
  const holdMapping = async () => ({ ...s.mapping.toData(await s.mapping.ensure(s.prisma, 'CTL')), backupWindows: [] }) as any;
  await op('4-1 date order: the holds read the first unnumbered create of the type', { [J]: ['tally_jobs_companyId_mode_state_lane_seq_id_idx', 'tally_jobs_pkey', 'tally_jobs_date_order'] }, async () => s.queue.refreshHolds(s.prisma, await holdConn(), await holdMapping()));
  await check('4-1 date order: the later dated waits for the earlier, whatever the order they were made in', async () => {
    const rows = new Map((await db.query(`SELECT "docNo", state::text AS state, "heldReason" FROM tally_jobs WHERE "docNo" IN ('SO-D1', 'SO-D2')`)).rows.map((r) => [r.docNo, r]));
    assert.ok(rows.get('SO-D2')?.state === 'QUEUED' && rows.get('SO-D1')?.state === 'HELD' && /Waits for SO-D2: Tally numbers Sales \(R\) Retail in the order they arrive/.test(rows.get('SO-D1')?.heldReason ?? ''), JSON.stringify([...rows.values()]));
  });
  await db.query(`UPDATE tally_jobs SET state = 'SYNCED', "tallyNumber" = '1' WHERE "docNo" = 'SO-D2'`);
  await op('4-1 date order: a result brings in the next of its type', { [J]: ['tally_jobs_pkey', 'tally_jobs_date_order'] }, async () =>
    s.prisma.$transaction(async (tx: any) => s.queue.refreshAfter(tx, await holdConn(), await holdMapping(), { id: md5Id('job-dated-2'), seriesKey: null, seriesFy: null, state: 'QUEUED', action: 'CREATE', kind: 'SALES', voucherType: 'Sales (R) Retail', voucherNo: null } as any)));
  await check('4-1 date order: the earlier one done, the next goes', async () => {
    const [row] = (await db.query(`SELECT state::text AS state FROM tally_jobs WHERE "docNo" = 'SO-D1'`)).rows;
    assert.strictEqual(row.state, 'QUEUED');
  });
  await db.query(`DELETE FROM tally_jobs WHERE "docNo" IN ('SO-D1', 'SO-D2')`);
  await db.query(`UPDATE tally_voucher_types SET series = '[{"name":"Default","method":"Manual","preventDuplicates":true}]' WHERE "companyId" = 'CTL' AND "nameKey" = 'sales (r) retail'`);
  await check('4-1 who numbers each series (v_tally_numbering), as its reader role: the latest voucher of a type from tally_voucher_links_type_latest', async () => {
    const sql = `SELECT series_key, voucher_type, numbered_by, last_number, last_number_date FROM v_tally_numbering WHERE company_id = 'CTL' ORDER BY series_key LIMIT 100`;
    await assertIndex(await planOf(sql, [], { [L]: ['tally_voucher_links_type_latest'] }), L, ['tally_voucher_links_type_latest'], 'v_tally_numbering');
    const reader = new Client({ connectionString: await readerUrl(name, 'choice_tally_reader') });
    await reader.connect();
    try {
      await reader.query('BEGIN');
      for (const setting of PLAN_SETTINGS) await reader.query(`SET LOCAL ${setting}`);
      const { rows } = await reader.query(`EXPLAIN (FORMAT JSON) ${sql}`);
      const text = (await reader.query(`EXPLAIN (COSTS OFF) ${sql}`)).rows.map((r: any) => r['QUERY PLAN']).join('\n');
      await reader.query('ROLLBACK');
      const facts: PlanFacts = { scans: [], sorted: false, seq: [], text };
      walk(rows[0]['QUERY PLAN'][0].Plan, facts);
      await assertIndex(facts, L, ['tally_voucher_links_type_latest'], "the reader's plan");
      const all = (await reader.query(sql)).rows;
      const cr = all.find((r: any) => r.series_key === 'CR');
      assert.ok(all.length === 12 && cr?.voucher_type === 'Sales (R) Retail' && cr.numbered_by === 'ERP' && cr.last_number === 'CR-10', `12 series of CTL; CR's type, Manual, its latest voucher (${JSON.stringify(cr)})`);
    } finally {
      await reader.end();
    }
  });

  // The counts given their take (row 1, the scan's new rule): an export's parts, and its parts that could not be read, each counted
  // on tally_uploads_requestId_part_key and stopping at the cap
  await check('counts of one export: on tally_uploads_requestId_part_key, capped', async () => {
    const { statements } = await capture(async () => {
      await (s.connector as any).receivedParts(REQ);
      await s.prisma.tallyUpload.count({ where: { requestId: REQ, error: { not: null } }, orderBy: { part: 'asc' }, take: 10_000 });
    });
    const counts = statements.filter((x) => /COUNT/i.test(x.sql) && x.sql.includes('tally_uploads'));
    assert.strictEqual(counts.length, 2, 'two counts');
    for (const st of counts) {
      assert.match(st.sql, /LIMIT/, 'capped');
      await assertIndex(await planOf(st.sql, st.params, { tally_uploads: ['tally_uploads_requestId_part_key'] }), 'tally_uploads', ['tally_uploads_requestId_part_key'], st.sql.slice(0, 200));
    }
  });

  await check("The document's Tally state (v_tally_document_states), as its reader role: one document from tally_jobs_companyId_mode_ref_seq_idx", async () => {
    const sql = `SELECT in_tally, waiting, cancel_sent FROM v_tally_document_states WHERE company_id = 'CTL' AND ref = 'choice-erp:CTL:SALES:${doc(1)}'`;
    // The plan with the other indexes of tally_jobs dropped (planOf, as the suite plans every statement), then the reader role's own
    await assertIndex(await planOf(sql, [], { [J]: ['tally_jobs_companyId_mode_ref_seq_idx'] }), J, ['tally_jobs_companyId_mode_ref_seq_idx'], 'the document state');
    const reader = new Client({ connectionString: await readerUrl(name, 'choice_tally_reader') });
    await reader.connect();
    try {
      await reader.query('BEGIN');
      for (const setting of PLAN_SETTINGS) await reader.query(`SET LOCAL ${setting}`);
      const { rows } = await reader.query(`EXPLAIN (FORMAT JSON) ${sql}`);
      const text = (await reader.query(`EXPLAIN (COSTS OFF) ${sql}`)).rows.map((r: any) => r['QUERY PLAN']).join('\n');
      await reader.query('ROLLBACK');
      const facts: PlanFacts = { scans: [], sorted: false, seq: [], text };
      walk(rows[0]['QUERY PLAN'][0].Plan, facts);
      assert.ok(!facts.seq.includes(J), `the reader's plan reads tally_jobs by an index\n${text}`);
      const [row] = (await reader.query(sql)).rows;
      assert.deepStrictEqual(row, { in_tally: true, waiting: false, cancel_sent: true }, 'in Tally, its cancel sent');
    } finally {
      await reader.end();
    }
  });

  // 0.2.0 step 5-3: an owner's catch-up reads Tally's numbers of a page of documents (at most 100 refs) by ref = ANY
  await check("5-3: a page of documents' Tally numbers (v_tally_document_states by ref = ANY), as its reader role: tally_jobs_companyId_mode_ref_seq_idx", async () => {
    await db.query(`UPDATE tally_jobs SET "tallyNumber" = 'CR-2', "numberedAt" = now() WHERE id = md5('job-2')::uuid`);
    const refs = [1, 2, 3].map((n) => `'choice-erp:CTL:SALES:${doc(n)}'`).join(', ');
    const sql = `SELECT doc_id, tally_number, voucher_date::text AS voucher_date FROM v_tally_document_states WHERE company_id = 'CTL' AND ref = ANY(ARRAY[${refs}]) ORDER BY doc_id`;
    const reader = new Client({ connectionString: await readerUrl(name, 'choice_tally_reader') });
    await reader.connect();
    try {
      await assertIndex(await planOf(sql, [], { [J]: ['tally_jobs_companyId_mode_ref_seq_idx'] }), J, ['tally_jobs_companyId_mode_ref_seq_idx'], 'a page of numbers');
      await reader.query('BEGIN');
      for (const setting of PLAN_SETTINGS) await reader.query(`SET LOCAL ${setting}`);
      const { rows } = await reader.query(`EXPLAIN (FORMAT JSON) ${sql}`);
      const text = (await reader.query(`EXPLAIN (COSTS OFF) ${sql}`)).rows.map((r: any) => r['QUERY PLAN']).join('\n');
      await reader.query('ROLLBACK');
      const facts: PlanFacts = { scans: [], sorted: false, seq: [], text };
      walk(rows[0]['QUERY PLAN'][0].Plan, facts);
      assert.ok(!facts.seq.includes(J), `the reader's plan reads tally_jobs by an index\n${text}`);
      const got = new Map((await reader.query(sql)).rows.map((r: any) => [r.doc_id, [r.tally_number, r.voucher_date]]));
      assert.deepStrictEqual([got.size, got.get(doc(1)), got.get(doc(2)), got.get(doc(3))], [3, [null, null], ['CR-2', '2024-03-10'], [null, null]], 'only the numbered one carries its number and voucher date');
    } finally {
      await reader.end();
      await db.query(`UPDATE tally_jobs SET "tallyNumber" = NULL, "numberedAt" = NULL WHERE id = md5('job-2')::uuid`);
    }
  });

  // The owners' view, as the reader role reads it
  await check("The owners' view of pending effects, as its reader role: one key from tally_pending_effects_companyId_mode_kind_key_idx", async () => {
    const reader = new Client({ connectionString: await readerUrl(name, 'choice_tally_reader') });
    await reader.connect();
    try {
      await reader.query('BEGIN');
      for (const setting of PLAN_SETTINGS) await reader.query(`SET LOCAL ${setting}`);
      const sql = `SELECT key, SUM(amount) FROM v_tally_pending_effects WHERE company_id = 'CTL' AND mode_key = 'SIMULATED' AND kind_key = 'PARTY' AND key = 'Party 3' GROUP BY key`;
      const { rows } = await reader.query(`EXPLAIN (FORMAT JSON) ${sql}`);
      const text = (await reader.query(`EXPLAIN (COSTS OFF) ${sql}`)).rows.map((r: any) => r['QUERY PLAN']).join('\n');
      await reader.query('ROLLBACK');
      const facts: PlanFacts = { scans: [], sorted: false, seq: [], text };
      walk(rows[0]['QUERY PLAN'][0].Plan, facts);
      await assertIndex(facts, 'tally_pending_effects', ['tally_pending_effects_companyId_mode_kind_key_idx'], 'the owners\' view');
      assert.strictEqual(Number((await reader.query(sql)).rows[0]?.sum), 5, 'Party 3: effect 7 settled, effect 3 left');
    } finally {
      await reader.end();
    }
  });

  // 0.2.0 step 4-4 items 3 and 4: the tables of the opening-bills read and of "Look again" are not in BIG (they grow with bills and gaps,
  // not every voucher), so their statements are planned here one by one, each with the index it was written for left alone (planOf)
  {
    const c = await conn();
    const key = { companyId: 'CTL', mode: c.mode, epoch: c.epoch };
    const OB_RUN = md5Id('run-opening-bills');
    await s.prisma.tallyOpeningBillRun.create({ data: { id: OB_RUN, ...key, state: 'WAITING', askedBy: 'plan', askedAt: new Date() } });
    const OB = 'tally_opening_bills';
    const G = 'tally_number_gaps';
    const of = (statements: { sql: string; params: unknown[] }[], table: string) => statements.filter((x) => new RegExp(`\\b${table}\\b`).test(x.sql) && !/pg_advisory|set_config/.test(x.sql));
    const ROLLBACK = new Error('rolled back');
    const undone = async (work: (db: any) => Promise<unknown>) => s.prisma.$transaction(async (db: any) => { await work(db); throw ROLLBACK; }).catch((e: unknown) => { if (e !== ROLLBACK) throw e; });

    await check('4-4 opening bills written: one INSERT per page, ON CONFLICT on tally_opening_bills_pkey, no scan', async () => {
      const { statements } = await capture(() => storeOpenBills(s.prisma as any, { id: OB_RUN, ...key }, [{ ledger: 'Party 1', name: 'OB-PLAN-1', billDate: '2025-03-31', closing: -100 }, { ledger: 'Party 2', name: 'OB-PLAN-2', billDate: null, closing: 50 }], new Date()));
      const inserts = of(statements, OB);
      assert.strictEqual(inserts.length, 1, 'one statement for the page');
      const facts = await planOf(inserts[0].sql, inserts[0].params);
      assert.ok(/Conflict Arbiter Indexes: tally_opening_bills_pkey/.test(facts.text) && !facts.seq.length, `arbiter the primary key, nothing scanned\n${facts.text}`);
    });
    await check('4-4 a bill Tally may lack: an opening bill found by tally_opening_bills_pkey, exact (ledger, name)', async () => {
      const { result, statements } = await capture(async () => s.queue.billTallyMayLack(s.prisma as any, c, { agstBills: [{ ledger: 'Party 1', name: 'OB-PLAN-1', parent: null, opening: true }], remoteId: 'choice-erp:CTL:RECEIPT:plan' }, new Set()));
      assert.strictEqual(result, null, 'Tally showed it open: not lacking');
      const reads = of(statements, OB);
      assert.ok(reads.length >= 1, 'looked up');
      for (const st of reads) await assertIndex(await planOf(st.sql, st.params, { [OB]: [] }), OB, ['tally_opening_bills_pkey'], st.sql.slice(0, 200));
    });
    await check('4-4 the bills of a run counted: the primary key\'s prefix', async () => {
      const { statements } = await capture(() => s.prisma.tallyOpeningBill.count({ where: key, take: BILLS_COUNTED }));
      for (const st of of(statements, OB)) await assertIndex(await planOf(st.sql, st.params, { [OB]: [] }), OB, ['tally_opening_bills_pkey'], st.sql.slice(0, 200));
    });
    await check('4-4 held jobs released: a page on tally_jobs_bill_not_in_tally in seq order, their bills looked up on tally_opening_bills_pkey', async () => {
      const payload = '<VOUCHER VCHTYPE="Receipt" ACTION="Create"><DATE>20261201</DATE><VOUCHERTYPENAME>Receipt</VOUCHERTYPENAME><VOUCHERNUMBER>RCT-1</VOUCHERNUMBER><ALLLEDGERENTRIES.LIST><LEDGERNAME>Party 1</LEDGERNAME><ISPARTYLEDGER>Yes</ISPARTYLEDGER><AMOUNT>100.00</AMOUNT><BILLALLOCATIONS.LIST><NAME>OB-PLAN-1</NAME><BILLTYPE>Agst Ref</BILLTYPE><AMOUNT>100.00</AMOUNT></BILLALLOCATIONS.LIST></ALLLEDGERENTRIES.LIST><ALLLEDGERENTRIES.LIST><LEDGERNAME>Cash</LEDGERNAME><AMOUNT>-100.00</AMOUNT></ALLLEDGERENTRIES.LIST></VOUCHER>';
      let released = -1;
      const { statements } = await capture(() => undone(async (db) => {
        await db.tallyJob.update({ where: { id: md5Id('job-7') }, data: { errorCode: 'BILL_NOT_IN_TALLY', payloadXml: payload } });
        released = await releaseKnownBills(db, { buildAgain: async () => ['RCT-1'] } as any, c, new Date());
      }));
      assert.strictEqual(released, 1, 'the job whose bill Tally shows open is released');
      const page = statements.filter((x) => /held for a bill/.test(x.sql));
      const known = statements.filter((x) => /opening bills known/.test(x.sql));
      assert.ok(page.length >= 1 && known.length === 1, `a page and one look-up (${page.length} ${known.length})`);
      await assertIndex(await planOf(page[0].sql, page[0].params, { [J]: ['tally_jobs_bill_not_in_tally'] }), J, ['tally_jobs_bill_not_in_tally'], 'the held page', false);
      await assertIndex(await planOf(known[0].sql, known[0].params, { [OB]: [] }), OB, ['tally_opening_bills_pkey'], 'their bills');
    });

    // Two gaps of this history, one asked to be looked at again before the pull passed 5
    await db.query(`INSERT INTO tally_number_gaps (id, "companyId", mode, epoch, "voucherType", fy, pattern, "fromNo", "toNo", "foundAt", "padTo", "lookAgainAt", "lookAgainBy", "lookAgainAfter")
      VALUES ($1, 'CTL', $3, $4, 'Sales (R) Retail', 2026, 'CR-#', 5, 6, now(), NULL, now(), 'plan', 5), ($2, 'CTL', $3, $4, 'Receipt', 2026, 'RCT-#', 9, 9, now() - interval '1 minute', NULL, NULL, NULL, NULL)`, [md5Id('gap-1'), md5Id('gap-2'), c.mode, c.epoch]);
    await db.query('ANALYZE tally_number_gaps');
    await check('4-4 look again on a move: the waiting looks on tally_number_gaps_look_again (FOR UPDATE SKIP LOCKED), each hole\'s numbers on tally_voucher_links_type_number', async () => {
      let n = -1;
      const { statements } = await capture(() => undone(async (db) => { n = await reauditLookAgain(db, c, BigInt(10), new Date()); }));
      assert.strictEqual(n, 1, 'one look due');
      const due = statements.filter((x) => /look again due/.test(x.sql));
      const numbers = statements.filter((x) => /look again numbers/.test(x.sql));
      assert.ok(due.length === 1 && /FOR UPDATE SKIP LOCKED/.test(due[0].sql) && /LIMIT/.test(due[0].sql) && numbers.length === 1, 'one chunk claimed, one count');
      await assertIndex(await planOf(due[0].sql, due[0].params, { [G]: ['tally_number_gaps_look_again'] }), G, ['tally_number_gaps_look_again'], 'the looks that wait', false);
      await assertIndex(await planOf(numbers[0].sql, numbers[0].params, { [L]: ['tally_voucher_links_type_number'] }), L, ['tally_voucher_links_type_number'], "the hole's numbers");
    });
    // Four more found in pairs on the same night, so a page from the middle has a same-value range and a past-the-value range (as the
    // lists above): each range must read tally_number_gaps_list alone, in its order
    await db.query(`INSERT INTO tally_number_gaps (id, "companyId", mode, epoch, "voucherType", fy, pattern, "fromNo", "toNo", "foundAt")
      SELECT md5('gap-more-' || n)::uuid, 'CTL', $1, $2, 'Journal', 2026, 'JV-#', n * 10, n * 10, TIMESTAMPTZ '2026-11-01 01:00:00+00' + (n / 2) * interval '1 day' FROM generate_series(1, 4) n`, [c.mode, c.epoch]);
    await db.query('ANALYZE tally_number_gaps');
    // As walked above, but each range is planned with every other index of the table out of the way, its primary key too: on six rows a
    // range of the same night whose cursor id is low costs the same by the primary key, backwards, within the planner's fuzz (seen on
    // PostgreSQL 18 with these ids), which says nothing about a table of years of gaps; the list's own index must serve each range alone
    const planAlone = async (sql: string, params: unknown[], table: string, index: string): Promise<PlanFacts> => {
      await db.query('BEGIN');
      try {
        const { rows } = await db.query(
          `SELECT c.relname, k.conname FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid LEFT JOIN pg_constraint k ON k.conindid = i.indexrelid WHERE i.indrelid = $1::regclass AND c.relname <> $2`,
          [table, index],
        );
        for (const r of rows) await db.query(r.conname ? `ALTER TABLE "${table}" DROP CONSTRAINT "${r.conname}"` : `DROP INDEX "${r.relname}"`);
        for (const setting of PLAN_SETTINGS) await db.query(`SET LOCAL ${setting}`);
        const json = await db.query(`EXPLAIN (FORMAT JSON) ${sql}`, bind(params));
        const text = await db.query(`EXPLAIN (COSTS OFF) ${sql}`, bind(params));
        const facts: PlanFacts = { scans: [], sorted: false, seq: [], text: text.rows.map((r: any) => r['QUERY PLAN']).join('\n') };
        walk(json.rows[0]['QUERY PLAN'][0].Plan, facts);
        return facts;
      } finally {
        await db.query('ROLLBACK');
      }
    };
    await check('number gaps (GET /tally/number-gaps): each exact range of a page from the middle reads tally_number_gaps_list alone, in its order; the walk gives every row once', async () => {
      const seen: string[] = [];
      let cursor: string | undefined;
      let ranges = 0;
      for (let page = 0; page < 20; page++) {
        const { result, statements } = await capture(() => s.numberGaps.list('CTL', { limit: 2, cursor }));
        if (cursor) {
          for (const st of statements.filter((x) => x.sql.includes(`"${G}"`))) {
            await assertIndex(await planAlone(st.sql, st.params, G, 'tally_number_gaps_list'), G, ['tally_number_gaps_list'], st.sql.replace(/\s+/g, ' ').slice(0, 240), false);
            ranges++;
          }
        }
        seen.push(...result.items.map((r) => r.id));
        if (!result.nextCursor) break;
        cursor = result.nextCursor;
      }
      const all = (await db.query(`SELECT id FROM ${G} WHERE "companyId" = 'CTL' ORDER BY "foundAt" DESC, id DESC`)).rows.map((r) => r.id);
      assert.deepStrictEqual(seen, all, 'every row once, in (foundAt desc, id desc)');
      assert.ok(ranges >= 2, `the same-value range and the past-the-value range were each planned (${ranges} statements)`);
    });
    await check('4-4 POST look-again and the audit\'s reopen: one gap by its primary key, a hole by tally_number_gaps_hole_key', async () => {
      const ask = await capture(() => undone((db) => db.tallyNumberGap.updateMany({ where: { id: md5Id('gap-2'), filledAt: null, OR: [{ lookAgainAt: null }, { lookedAgainAt: { not: null } }] }, data: { lookAgainAt: new Date(), lookAgainBy: 'plan', lookAgainAfter: BigInt(5) } })));
      for (const st of of(ask.statements, G)) await assertIndex(await planOf(st.sql, st.params, { [G]: [] }), G, ['tally_number_gaps_pkey'], st.sql.slice(0, 200));
      const reopen = await capture(() => undone((db) => db.tallyNumberGap.updateMany({ where: { ...key, voucherType: 'Receipt', fy: 2026, pattern: 'RCT-#', fromNo: BigInt(9), filledAt: { not: null } }, data: { filledAt: null, lookAgainAt: null } })));
      for (const st of of(reopen.statements, G)) await assertIndex(await planOf(st.sql, st.params, { [G]: ['tally_number_gaps_hole_key'] }), G, ['tally_number_gaps_hole_key'], st.sql.slice(0, 200));
    });

    // 0.2.0 step 5-4: the read templates (a fixed set of rows, by their primary key) and the two reads of tally_read_requests the gate
    // added or changed: the leases that ran out (LEASED, oldest first) and the reads a connector may be given (PENDING only now)
    const R = 'tally_read_requests';
    const T = 'tally_read_templates';
    await db.query(`INSERT INTO tally_read_requests (id, "companyId", mode, epoch, kind, params, reason, priority, state, "leasedBy", "leasedAt", "createdAt")
      SELECT md5('rr-' || n)::uuid, 'CTL', $1, $2, 'EXPORT_VOUCHER_TYPES', '{}', 'TYPES', 'HEAVY', CASE WHEN n <= 2 THEN 'LEASED'::"TallyReadState" ELSE 'PENDING'::"TallyReadState" END,
        CASE WHEN n <= 2 THEN 'plan' END, CASE WHEN n <= 2 THEN now() - interval '1 minute' END, now() - n * interval '1 second' FROM generate_series(1, 6) n`, [c.mode, c.epoch]);
    await db.query('ANALYZE tally_read_requests');
    await check('5-4 leases that ran out: LEASED rows on tally_read_requests_state_createdAt_idx, in its order', async () => {
      const { statements } = await capture(() => lateLeases(s.prisma as any, new Date()));
      const reads = of(statements, R);
      assert.strictEqual(reads.length, 1, 'one statement');
      await assertIndex(await planOf(reads[0].sql, reads[0].params, { [R]: ['tally_read_requests_state_createdAt_idx'] }), R, ['tally_read_requests_state_createdAt_idx'], 'the late leases', false);
    });
    await check('5-4 the time of a hand-out starts again: LEASED rows on tally_read_requests_state_createdAt_idx', async () => {
      const { statements } = await capture(() => undone((db) => handoutMoved(db, { leasedBy: 'plan', leasedAt: new Date(Date.now() - 60_000) }, new Date())));
      const moved = of(statements, R);
      assert.strictEqual(moved.length, 1, 'one statement');
      await assertIndex(await planOf(moved[0].sql, moved[0].params, { [R]: ['tally_read_requests_state_createdAt_idx'] }), R, ['tally_read_requests_state_createdAt_idx'], 'the hand-out', false);
    });
    await check('5-4 the reads a connector may be given: PENDING of its companies on tally_read_requests_companyId_state_priority_createdAt_id_idx', async () => {
      const { statements } = await capture(() => s.connector.readRequests(connector, 'CTL', 20));
      const pick = of(statements, R).filter((x) => /^\s*SELECT/i.test(x.sql) && /ORDER BY/i.test(x.sql) && /"priority"/.test(x.sql));
      assert.ok(pick.length >= 1, `the pick (${of(statements, R).length} statements on ${R})`);
      await assertIndex(await planOf(pick[0].sql, pick[0].params, { [R]: ['tally_read_requests_companyId_state_priority_createdAt_id_idx'] }), R, ['tally_read_requests_companyId_state_priority_createdAt_id_idx'], 'the pick');
    });
    await check('5-4 the templates: read, timed and marked by tally_read_templates_pkey, p95 in SQL', async () => {
      const { statements } = await capture(() => undone(async (db) => {
        await s.requests.gates(db);
        await s.requests.p95Of(db, c.mode, 'EXPORT_MASTERS');
        await s.requests.recordTiming(db, { mode: c.mode, kind: 'EXPORT_VOUCHER_TYPES' }, 1500, new Date());
        await s.requests.suspect(db, { id: md5Id('rr-1'), mode: c.mode, kind: 'EXPORT_VOUCHER_TYPES' }, 'plan', new Date());
        await releaseSuspect(db, c.mode, 'EXPORT_VOUCHER_TYPES', 'plan', new Date());
      }));
      const keyed = of(statements, T).filter((x) => !/^\s*SELECT\b[\s\S]*\bORDER BY\b[\s\S]*\bLIMIT\b/i.test(x.sql) && !/^\s*INSERT/i.test(x.sql));
      assert.ok(keyed.length >= 3, `p95Of, the p95 update and the release (${keyed.length})`);
      for (const st of keyed) await assertIndex(await planOf(st.sql, st.params, { [T]: [] }), T, ['tally_read_templates_pkey'], st.sql.replace(/\s+/g, ' ').slice(0, 200));
      // The release gives back what a lease that ran out still held: the LEASED rows, by the same index as the late leases
      const given = of(statements, R).filter((x) => /^\s*UPDATE/i.test(x.sql));
      assert.strictEqual(given.length, 1, 'one update of the read requests');
      await assertIndex(await planOf(given[0].sql, given[0].params, { [R]: ['tally_read_requests_state_createdAt_idx'] }), R, ['tally_read_requests_state_createdAt_idx'], 'the leases given back', false);
    });

    // 0.2.0 step 5-5: masters by change number (our own pushes by tally_own_master_changes' primary key, the names of a renamed master by
    // (companyId, type, guid)), the setup's names one by one and the reads that wait (tally_read_requests' company and state), and the
    // ledger balances: the weekly check's next chunk by (companyId, mode, dueAt, ledger), the list by its primary key or by differs
    const OM = 'tally_own_master_changes';
    const MN = 'tally_master_names';
    const LB = 'tally_ledger_balances';
    await db.query(`INSERT INTO tally_own_master_changes ("companyId", mode, epoch, "alterId") SELECT 'CTL', $1, $2, 500 + n FROM generate_series(1, 10) n`, [c.mode, c.epoch]);
    await db.query(`UPDATE tally_master_names SET guid = 'guid-' || name`);
    await db.query(`INSERT INTO tally_ledger_balances ("companyId", mode, ledger, kind, "subjectId", "dueAt", differs, "updatedAt")
      SELECT 'CTL', $1, 'Party ' || n, 'CUSTOMER', md5('cust-' || n)::uuid, CASE WHEN n <= 5 THEN now() - n * interval '1 minute' END, n % 3 = 0, now() FROM generate_series(1, 10) n`, [c.mode]);
    await db.query(`INSERT INTO tally_read_requests (id, "companyId", mode, epoch, kind, params, reason, priority, state, "createdAt", "stagedAt")
      SELECT md5('rr55-' || n)::uuid, 'CTL', $1, $2, (CASE WHEN n <= 3 THEN 'EXPORT_MASTER_BY_NAME' ELSE 'EXPORT_LEDGER_BALANCE' END)::"TallyReadKind", '{}', CASE WHEN n <= 3 THEN 'SETUP_NAME' ELSE 'BALANCE_WEEK' END, 'PULL_ONE', 'DONE', now() - n * interval '1 second', now() FROM generate_series(1, 6) n`, [c.mode, c.epoch]);
    for (const t of [OM, MN, LB, R]) await db.query(`ANALYZE ${t}`);
    await check('5-5 a span of our own master pushes moves the position with no read: counted and pruned by tally_own_master_changes_pkey', async () => {
      const { statements } = await capture(() => undone(async (db) => {
        const cur = await s.requests.cursor(db, c, 'MASTER_CHANGES', '', BigInt(500));
        await db.tallyPullCursor.updateMany({ where: { id: cur.id }, data: { position: BigInt(500), state: 'IDLE' } });
        await s.requests.askMasterChanges(db, { ...c, mstCounter: BigInt(510), breakerAt: null, recheckSince: null }, new Date());
        const moved = await db.tallyPullCursor.findUnique({ where: { id: cur.id } });
        assert.strictEqual(Number(moved.position), 510, 'moved with no read');
      }));
      const own = of(statements, OM);
      assert.ok(own.length >= 3, `count, page and prune (${own.length})`);
      for (const st of own) await assertIndex(await planOf(st.sql, st.params, { [OM]: [] }), OM, [`${OM}_pkey`], st.sql.replace(/\s+/g, ' ').slice(0, 200));
    });
    await check('5-5 a rename seen by change number, or at a read-back: the old names of the same Tally id by tally_master_names_companyId_type_guid_idx', async () => {
      const { statements } = await capture(() => undone(async (db) => {
        await (s.reads as any).renamed(db, 'CTL', [{ type: 'LEDGER', name: 'LEDGER 9', guid: 'guid-LEDGER 1', parent: null, decimals: null }, { type: 'STOCKITEM', name: 'STOCKITEM 9', guid: 'guid-STOCKITEM 2', parent: null, decimals: null }]);
        await db.tallyMasterName.deleteMany({ where: { companyId: 'CTL', type: 'LEDGER', guid: 'guid-LEDGER 3', name: { not: 'LEDGER 3 renamed' } } });
      }));
      const del = of(statements, MN).filter((x) => /^\s*(\/\*[^*]*\*\/)?\s*DELETE/i.test(x.sql));
      assert.strictEqual(del.length, 2, 'the read by change number and the read-back');
      for (const st of del) await assertIndex(await planOf(st.sql, st.params, { [MN]: ['tally_master_names_companyId_type_guid_idx'] }), MN, ['tally_master_names_companyId_type_guid_idx'], st.sql.replace(/\s+/g, ' ').slice(0, 200));
    });
    await check('5-5 a whole list removes only names seen before it was asked: the primary key walked, seenAt a filter', async () => {
      const r = { id: md5Id('req-list-55'), companyId: 'CTL', createdAt: new Date('2000-01-01T00:00:00Z') };
      const { statements } = await capture(() => undone(async () => (s.reads as any).dropOldNames(r)));
      const reads = of(statements, MN).filter((x) => /^\s*SELECT/i.test(x.sql));
      assert.ok(reads.length >= 1, 'the page');
      await assertIndex(await planOf(reads[0].sql, reads[0].params, { [MN]: [] }), MN, [`${MN}_pkey`], 'the page of old names');
    });
    await check('5-5 the reads that wait (the setup names, the weekly chunk): tally_read_requests_companyId_state_priority_createdAt_id_idx', async () => {
      const off = services(s.prisma, readers);
      const { statements } = await capture(async () => {
        await s.requests.namesWaiting(s.prisma, c);
        await undone((db) => off.ledgerBalances.askDue(db, { ...c, connectorKinds: ['EXPORT_LEDGER_BALANCE'], breakerAt: null, recheckSince: null } as any, new Date()));
      });
      const waits = of(statements, R).filter((x) => /^\s*SELECT/i.test(x.sql) && /"reason"/.test(x.sql));
      assert.strictEqual(waits.length, 2, `the setup's names and the weekly chunk (${waits.length})`);
      for (const st of waits) await assertIndex(await planOf(st.sql, st.params, { [R]: ['tally_read_requests_companyId_state_priority_createdAt_id_idx'] }), R, ['tally_read_requests_companyId_state_priority_createdAt_id_idx'], st.sql.replace(/\s+/g, ' ').slice(0, 200));
    });
    await check('5-5 the weekly check: the next chunk by tally_ledger_balances_companyId_mode_dueAt_ledger_idx in its order, each row by its key', async () => {
      const off = services(s.prisma, readers);
      await db.query(`UPDATE tally_read_requests SET reason = 'DONE_PLAN' WHERE reason = 'BALANCE_WEEK'`);
      const { statements } = await capture(() => undone((db) => off.ledgerBalances.askDue(db, { ...c, connectorKinds: ['EXPORT_LEDGER_BALANCE'], breakerAt: null, recheckSince: null } as any, new Date())));
      const next = of(statements, LB).filter((x) => /^\s*SELECT/i.test(x.sql) && /"dueAt"/.test(x.sql));
      assert.strictEqual(next.length, 1, 'one read of the chunk');
      await assertIndex(await planOf(next[0].sql, next[0].params, { [LB]: ['tally_ledger_balances_companyId_mode_dueAt_ledger_idx'] }), LB, ['tally_ledger_balances_companyId_mode_dueAt_ledger_idx'], 'the chunk', false);
      const each = of(statements, LB).filter((x) => /^\s*UPDATE/i.test(x.sql));
      assert.strictEqual(each.length, 5, `the five due marked asked (${each.length})`);
      await assertIndex(await planOf(each[0].sql, each[0].params, { [LB]: [] }), LB, [`${LB}_pkey`], 'a row marked asked');
    });
    await check('5-5 the balances list: by tally_ledger_balances_pkey, or with differs by tally_ledger_balances_companyId_mode_differs_ledger_idx, in its order', async () => {
      const all = await capture(() => s.ledgerBalances.list('CTL', { limit: 3 }));
      const page = of(all.statements, LB).filter((x) => /^\s*SELECT/i.test(x.sql) && /ORDER BY/i.test(x.sql));
      await assertIndex(await planOf(page[0].sql, page[0].params, { [LB]: [] }), LB, [`${LB}_pkey`], 'the list', false);
      const first = all.result as any;
      assert.ok(first.items.length === 3 && !!first.nextCursor, 'a first page and more');
      const differs = await capture(() => s.ledgerBalances.list('CTL', { limit: 3, differs: true, cursor: undefined }));
      const dpage = of(differs.statements, LB).filter((x) => /^\s*SELECT/i.test(x.sql) && /ORDER BY/i.test(x.sql));
      await assertIndex(await planOf(dpage[0].sql, dpage[0].params, { [LB]: ['tally_ledger_balances_companyId_mode_differs_ledger_idx'] }), LB, ['tally_ledger_balances_companyId_mode_differs_ledger_idx'], 'the list of those that differ', false);
      assert.ok((differs.result as any).items.every((i: any) => i.differs), 'only those that differ');
    });

    // 0.2.0 step 5-6: the voucher types that hold their jobs (not active, or unsafe when the company holds them) read on every refresh of
    // the holds, the setup's mapped types with their active flag and series, and a raised entry's mapped types (tally_mappings by its key)
    const VT = 'tally_voucher_types';
    await db.query(`INSERT INTO tally_voucher_types ("companyId", "nameKey", name, parent, series, active, "runId", "seenAt")
      SELECT 'CTL', 'type 56-' || n, 'Type 56-' || n, NULL, '[]', n % 3 <> 0, md5('run-56')::uuid, now() FROM generate_series(1, 10) n ON CONFLICT DO NOTHING`);
    await db.query(`ANALYZE ${VT}`);
    await check('5-6 the types that hold jobs, the setup\'s mapped types and a raised entry\'s mapped types: tally_voucher_types_pkey and tally_mappings_pkey', async () => {
      const { statements } = await capture(() => undone(async (db) => {
        await s.queue.refreshHolds(db, await holdConn(), { ...(await holdMapping()), typeCheck: 'HOLD' });
        await s.reconcile.typeReason(db, 'CTL', 'Journal');
        await (s.setup as any).lists(db, 'CTL', null, { types: [{ key: 'voucherTypes.receipt', name: 'Receipt' }, { key: 'voucherTypes.salesRetail', name: 'Sales (R) Retail' }], ledgers: [], groups: [] });
      }));
      const types = of(statements, VT).filter((x) => /^\s*(\/\*[^*]*\*\/)?\s*SELECT/i.test(x.sql) && !/ORDER BY "public"."tally_voucher_types"."seenAt" DESC/.test(x.sql));
      assert.ok(types.length >= 2, `the holds' types and the setup's (${types.length})`);
      for (const st of types) await assertIndex(await planOf(st.sql, st.params, { [VT]: [] }), VT, [`${VT}_pkey`], st.sql.replace(/\s+/g, ' ').slice(0, 200), false);
      const maps = of(statements, 'tally_mappings').filter((x) => /^\s*(\/\*[^*]*\*\/)?\s*SELECT/i.test(x.sql) && /"voucherTypes"/.test(x.sql) && !/"ledgers"/.test(x.sql));
      assert.strictEqual(maps.length, 1, 'the mapped types, once');
      await assertIndex(await planOf(maps[0].sql, maps[0].params, { tally_mappings: [] }), 'tally_mappings', ['tally_mappings_pkey'], 'a raised entry\'s mapped types', false);
    });
  }

  await metricsChecks(urlOf(name));

  clearInterval(keepAlive);
  for (const [n, ok, detail] of results) console.log(`${ok ? 'PASS' : 'FAIL'}  ${n}${detail ? `\n      ${detail.replace(/\n/g, '\n      ')}` : ''}`);
  const passed = results.filter(([, ok]) => ok).length;
  console.log(`\nPostgreSQL ${version}, about ten rows a table, sequential scans off`);
  console.log(`${passed} of ${results.length} checks passed`);
  await db.end();
  await prisma.$disconnect();
  await dropDatabases();
  process.exit(passed === results.length ? 0 : 1);
})().catch(async (err) => {
  console.error(err);
  await dropDatabases().catch(() => undefined);
  process.exit(1);
});
