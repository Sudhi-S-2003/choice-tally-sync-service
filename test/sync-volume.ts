// npm run test:sync-volume (P4-BUILD-CONTRACT section 9.4): 1,000,000 jobs, 500,000 links, 100,000 listed rows, 300,000 day totals, on
// PostgreSQL 18, analysed and never vacuumed (autovacuum off on the server). Every statement the service sends while it works is
// taken from Prisma as it was sent and explained with its own values: no sequential scan of a table that grows, few rows read and
// thrown away, and each inside its budget. Seeded in steps of 100,000.
import { PrismaClient } from '@prisma/client';
import { Client } from 'pg';
import { clientOf, dropDatabases, makeDatabase, urlOf } from './db';
import { FakeReaders } from './fakes';
import { FakeTally } from './fake-tally';
import { ADMIN, agentOf, CLIENT, configOf, connOf, DAY, drain, heard, hello, ownerViews, pair, services, Services } from './harness';

const JOBS = Number(process.env.VOLUME_JOBS ?? 1_000_000);
const LINKS = JOBS / 2;
const LISTED = JOBS / 10;
const STEP = 100_000;
/** Tables that grow with the books. */
const BIG = ['tally_jobs', 'tally_voucher_links', 'tally_listing_rows', 'tally_day_totals', 'tally_differences', 'tally_own_changes', 'tally_attempts', 'tally_pending_effects', 'tally_name_overrides', 'tally_master_names', 'tally_wanted_bodies'];

let passed = 0;
const failures: string[] = [];
function expect(cond: unknown, what: string) {
  if (cond) passed++;
  else failures.push(what);
}

interface Sent { query: string; params: string; ms: number }
let sent: Sent[] = [];
let listening = false;

/** The values of a statement as Prisma logged them: JSON, but for dates, and numbers too large for a double. */
function valuesOf(params: string): unknown[] {
  const text = params
    .replace(/(^|[[,])(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d+)? UTC)/g, (_m, a, d) => `${a}"${d}"`)
    .replace(/(^|[[,])(-?\d{16,})(?=[\],])/g, (_m, a, n) => `${a}"${n}"`);
  return JSON.parse(text);
}

interface Node { 'Node Type': string; 'Relation Name'?: string; 'Index Name'?: string; 'Rows Removed by Filter'?: number; 'Actual Loops'?: number; 'Actual Rows'?: number; Plans?: Node[] }
const nodes = (n: Node): Node[] => [n, ...(n.Plans ?? []).flatMap(nodes)];

const report: { op: string; statements: number; slowest: number; blocks: number; cold: number; budget: number; indexes: string[] }[] = [];

/**
 * Runs an operation once, and explains every statement it sent with its own values, in a transaction rolled back. A statement's time
 * is its second run's: the first may wait for the disk (the server here has 192 MB of buffers and shares its disk). What that costs
 * is told by the blocks it reads, which no run of another program changes; the first time is told beside it, with no budget.
 */
async function measure(pg: Client, op: string, budgetMs: number, fn: () => Promise<unknown>, opts: { removed?: number; after?: () => Promise<void> } = {}) {
  sent = [];
  listening = true;
  await fn();
  await new Promise((r) => setTimeout(r, 30));
  listening = false;
  const statements = sent.filter((s) => /^\s*(\/\*[^*]*\*\/)?\s*(SELECT|UPDATE|DELETE|INSERT|WITH)/i.test(s.query) && BIG.some((t) => s.query.includes(t)) && !/pg_advisory|set_config/.test(s.query));
  const seen = new Set<string>();
  const indexes = new Set<string>();
  let slowest = 0;
  let blocks = 0;
  let cold = 0;
  for (const s of statements) {
    const shape = s.query.replace(/\$\d+/g, '$').replace(/(\$,)+/g, '$,');
    cold = Math.max(cold, s.ms);
    if (seen.has(shape)) continue;
    seen.add(shape);
    let plan: Node;
    let ms: number;
    try {
      await pg.query('BEGIN');
      const explain = async () => {
        await pg.query('SAVEPOINT one');
        const { rows } = await pg.query(`EXPLAIN (ANALYZE, TIMING OFF, BUFFERS, FORMAT JSON) ${s.query}`, valuesOf(s.params) as any[]);
        await pg.query('ROLLBACK TO one');
        return rows[0]['QUERY PLAN'][0];
      };
      await explain();
      const second = await explain();
      plan = second.Plan;
      ms = second['Execution Time'];
      blocks = Math.max(blocks, (second.Plan['Shared Hit Blocks'] ?? 0) + (second.Plan['Shared Read Blocks'] ?? 0));
    } catch (err: any) {
      failures.push(`${op}: could not be explained: ${err.message}: ${s.query.slice(0, 200)} ${s.params.slice(0, 200)}`);
      continue;
    } finally {
      await pg.query('ROLLBACK');
    }
    slowest = Math.max(slowest, ms);
    for (const n of nodes(plan)) {
      const rel = n['Relation Name'];
      if (n['Index Name']) indexes.add(n['Index Name']);
      if (!rel || !BIG.includes(rel)) continue;
      expect(n['Node Type'] !== 'Seq Scan', `${op}: sequential scan of ${rel}: ${s.query.slice(0, 220)}`);
      const removed = (n['Rows Removed by Filter'] ?? 0) * (n['Actual Loops'] ?? 1);
      expect(removed <= (opts.removed ?? 1500), `${op}: ${removed} rows of ${rel} read and thrown away (${n['Index Name'] ?? n['Node Type']}): ${s.query.slice(0, 220)}`);
    }
  }
  expect(slowest <= budgetMs, `${op}: ${Math.round(slowest)} ms, budget ${budgetMs} ms`);
  report.push({ op, statements: statements.length, slowest: Math.round(slowest * 10) / 10, blocks, cold: Math.round(cold), budget: budgetMs, indexes: [...indexes].map((i) => i.replace(/^tally_/, '')) });
}

async function seed(pg: Client) {
  const t0 = Date.now();
  const xml = (n: string) => `'<VOUCHER VCHTYPE="Sales (R) Retail" ACTION="Create"><DATE>' || to_char(d, 'YYYYMMDD') || '</DATE><VOUCHERTYPENAME>Sales (R) Retail</VOUCHERTYPENAME><VOUCHERNUMBER>CR-' || ${n} || '</VOUCHERNUMBER><ALLLEDGERENTRIES.LIST><LEDGERNAME>Party ' || (${n} % 2000) || '</LEDGERNAME><ISPARTYLEDGER>Yes</ISPARTYLEDGER><AMOUNT>-100.00</AMOUNT></ALLLEDGERENTRIES.LIST><ALLLEDGERENTRIES.LIST><LEDGERNAME>GST SALES</LEDGERNAME><AMOUNT>100.00</AMOUNT></ALLLEDGERENTRIES.LIST></VOUCHER>'`;
  for (let from = 1; from <= JOBS; from += STEP) {
    await pg.query(`
      INSERT INTO tally_jobs (id, "companyId", mode, ref, kind, action, lane, "docId", "docNo", "docDate", "docAt", party, "dependsOn", "voucherType", "voucherNo", "payloadXml", "remoteId", key, state, "tallyMasterId", "tallyEpoch", "tallyAlterId", "createdAt", "syncedAt", "errorCode", "resolvedNote", "seriesKey", "seriesFy", "seriesNo")
      SELECT gen_random_uuid()::text, 'CTL', 'SIMULATED', k || ':doc-' || n, k::"TallyJobKind", 'CREATE', 'VOUCHER', 'doc-' || n, 'CR-' || n, d, d::timestamptz, 'Party ' || (n % 2000), '{}', 'Sales (R) Retail', 'CR-' || n, ${xml('n')}, 'doc-' || n, '', s::"TallyJobState",
             CASE WHEN s IN ('VERIFIED', 'SYNCED', 'DRIFT', 'SUPERSEDED') THEN 1000000 + n END, CASE WHEN s IN ('VERIFIED', 'SYNCED', 'DRIFT', 'SUPERSEDED') THEN 0 END, 2000000 + n, d::timestamptz, CASE WHEN s IN ('VERIFIED', 'SYNCED', 'DRIFT') THEN d::timestamptz END,
             CASE WHEN s = 'FAILED' THEN 'TALLY_DOWN' WHEN s = 'DLQ' THEN 'DATE_LOCKED' END, CASE WHEN s = 'RESOLVED' THEN 'closed' END, CASE WHEN k = 'SALES' THEN 'CR' END, CASE WHEN k = 'SALES' THEN '26-27' END, CASE WHEN k = 'SALES' THEN n END
        FROM (SELECT n, (DATE '2023-12-01' + ((n - 1) / ${Math.ceil(JOBS / 1050)})::int) AS d,
                     CASE WHEN n % 10 < 6 THEN 'SALES' WHEN n % 10 < 9 THEN 'RECEIPT' ELSE 'PURCHASE' END AS k,
                     CASE WHEN n > ${JOBS} - 2000 THEN 'QUEUED' WHEN n > ${JOBS} - 4000 THEN 'HELD' WHEN n > ${JOBS} - 5000 THEN 'SYNCED' WHEN n % 2000 = 7 THEN 'DLQ' WHEN n % 10000 = 9 THEN 'FAILED' WHEN n % 2000 = 11 THEN 'RESOLVED' WHEN n % 100 = 13 THEN 'SUPERSEDED' WHEN n % 3000 = 17 THEN 'DRIFT' ELSE 'VERIFIED' END AS s
                FROM generate_series(${from}::int, ${Math.min(from + STEP - 1, JOBS)}::int) AS n) x`);
  }
  // A thousand confirmed before a stop and not read again since
  await pg.query(`UPDATE tally_jobs SET "notCheckedSince" = now() WHERE state = 'SYNCED'`);
  for (let from = 1; from <= LINKS; from += STEP) {
    await pg.query(`
      INSERT INTO tally_voucher_links (id, "companyId", mode, epoch, "masterId", "alterId", guid, "remoteId", ref, "voucherType", number, date, party, amount, parsed, "lastReadAt")
      SELECT gen_random_uuid()::text, 'CTL', 'SIMULATED', 0, 1000000 + n + ${JOBS - LINKS}, 2000000 + n + ${JOBS - LINKS}, 'g-' || n, CASE WHEN n % 3 > 0 THEN 'doc-' || (n + ${JOBS - LINKS}) END, CASE WHEN n % 3 > 0 THEN 'SALES:doc-' || (n + ${JOBS - LINKS}) END,
             'Sales (R) Retail', 'CR-' || (n + ${JOBS - LINKS}), d, 'Party ' || (n % 2000), 100,
             jsonb_build_object('voucherType', 'Sales (R) Retail', 'number', 'CR-' || (n + ${JOBS - LINKS}), 'date', to_char(d, 'YYYY-MM-DD'), 'party', 'Party ' || (n % 2000), 'narration', NULL, 'stock', '[]'::jsonb,
               'ledgers', jsonb_build_array(jsonb_build_object('ledger', 'Party ' || (n % 2000), 'amount', -100, 'party', TRUE, 'bills', '[]'::jsonb), jsonb_build_object('ledger', 'GST SALES', 'amount', 100, 'party', FALSE, 'bills', '[]'::jsonb))), now() - interval '2 days'
        FROM (SELECT n, (DATE '2023-12-01' + ((n + ${JOBS - LINKS} - 1) / ${Math.ceil(JOBS / 1050)})::int) AS d FROM generate_series(${from}::int, ${Math.min(from + STEP - 1, LINKS)}::int) AS n) x`);
  }
  await pg.query(`INSERT INTO tally_own_changes ("companyId", mode, epoch, "alterId") SELECT 'CTL', 'SIMULATED', 0, 3000000 + n FROM generate_series(1, 50000) n`);
  await pg.query(`
    INSERT INTO tally_differences (id, "companyId", mode, kind, state, "voucherLinkId", "voucherType", date, "foundAt", "foundBy", tally, "jobRef")
    SELECT gen_random_uuid()::text, 'CTL', 'SIMULATED', (ARRAY['DIRECT', 'EDITED', 'DELETED'])[1 + n % 3]::"TallyDifferenceKind", (CASE WHEN n % 50 = 0 THEN 'OPEN' WHEN n % 3 = 0 THEN 'ACCEPTED' ELSE 'RESOLVED' END)::"TallyDifferenceState", 'link-' || n, 'Sales (R) Retail', CURRENT_DATE,
           now() - n * interval '1 minute', 'READ', '{"voucherType":"Sales (R) Retail","number":"1","date":"2026-11-01","party":null,"narration":null,"ledgers":[],"stock":[]}', 'SALES:doc-' || n
      FROM generate_series(1, 60000) n`);
  await pg.query(`INSERT INTO tally_master_names ("companyId", type, name, parent, "runId", "seenAt") SELECT 'CTL', t, t || ' ' || n, 'Sundry Debtors', 'r', now() FROM unnest(ARRAY['LEDGER', 'STOCKITEM']) t, generate_series(1, 15000) n`);
  await pg.query(`INSERT INTO tally_name_overrides (id, "companyId", "subjectKind", "subjectId", "tallyName", source, "createdBy", "createdAt", "updatedAt") SELECT gen_random_uuid()::text, c, 'CUSTOMER', 'cust-' || n, 'Party ' || n, CASE WHEN n % 9 = 0 THEN 'FIXED' ELSE 'CREATED' END, 'system', now() - n * interval '1 second', now() FROM unnest(ARRAY['CTL', 'FS']) c, generate_series(1, 100000) n`);
  await pg.query(`INSERT INTO tally_wanted_bodies ("companyId", mode, epoch, "masterId", "alterId", reason) SELECT 'FS', 'SIMULATED', 0, n, n, 'CHANGES' FROM generate_series(1, 20000) n`);
  await pg.query(`
    INSERT INTO tally_day_totals ("companyId", mode, day, dimension, key, "appAmount", "appCount", "tallyAmount", "tallyCount", "appQty", "tallyQty")
    SELECT 'CTL', 'SIMULATED', DATE '2023-12-01' + day, dim::"TallyDayDimension", dim || ' ' || k, 100, 1, 100, 1, 0, 0 FROM generate_series(0, 1080) day, unnest(ARRAY['LEDGER', 'ITEM', 'TYPE']) dim, generate_series(1, 93) k WHERE dim <> 'TYPE' OR k <= 24`);
  await pg.query(`INSERT INTO tally_day_totals ("companyId", mode, day, dimension, key, dirty) SELECT 'CTL', 'SIMULATED', DATE '2023-12-01' + day, 'DAY', '', day > 1070 FROM generate_series(0, 1080) day`);
  await pg.query(`INSERT INTO tally_pending_effects (id, "companyId", mode, "differenceId", "voucherLinkId", kind, key, amount, "voucherType", date) SELECT gen_random_uuid()::text, 'CTL', 'SIMULATED', 'd-' || n, 'l-' || n, 'PARTY', 'Party ' || (n % 500), 5, 'Receipt', CURRENT_DATE FROM generate_series(1, 20000) n`);
  await pg.query(`UPDATE tally_differences SET cause = 'STATUTORY' WHERE id IN (SELECT id FROM tally_differences ORDER BY "foundAt" LIMIT 150)`);
  // A wide spread in the index columns a plan can be misled by
  await pg.query('ANALYZE');
  const [{ v }] = (await pg.query(`SELECT COUNT(*)::int AS v FROM pg_stat_user_tables WHERE last_vacuum IS NOT NULL OR last_autovacuum IS NOT NULL`)).rows;
  expect(v === 0, 'never vacuumed');
  console.log(`seeded ${JOBS} jobs, ${LINKS} links in ${Math.round((Date.now() - t0) / 1000)} s`);
}

(async () => {
  const keepAlive = setInterval(() => undefined, 1_000);
  const name = await makeDatabase(`volume_${process.pid}`);
  const plain = clientOf(name, 6);
  await plain.$disconnect();
  const prisma = new PrismaClient({ datasourceUrl: `${urlOf(name)}&connection_limit=6`, log: [{ emit: 'event', level: 'query' }] });
  (prisma as any).$on('query', (e: any) => {
    if (listening) sent.push({ query: e.query, params: e.params, ms: e.duration });
  });
  const readers = new FakeReaders();
  ownerViews(readers, 'CTL');
  // Office hours all day: what is paced, and what may be given out, are the costlier questions then
  const s: Services = services(prisma, readers, configOf({ TALLY_OFFICE_HOURS: '00:00-23:59' }));
  const tally = new FakeTally();
  tally.alter = 3_050_000;
  await pair(s, 'CTL', tally, CLIENT, { syncStart: new Date('2023-11-30T06:00:00Z') });
  const pg = new Client({ connectionString: urlOf(name) });
  await pg.connect();
  await seed(pg);
  const agent = agentOf(CLIENT);
  const conn = async () => (await connOf(s, 'CTL'))!;
  const version = (await pg.query('SHOW server_version')).rows[0].server_version;

  // Push: the claim, a result, the holds, the sweeps
  await s.prisma.tallyJob.updateMany({ where: { state: 'FAILED' }, data: { stops: 1 } }); // a person's: they hold nothing back
  await pg.query('ANALYZE tally_jobs');
  await measure(pg, 'lease: the next job', 60, () => s.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.1.0'));
  await measure(pg, 'expired leases', 30, () => s.queue.expireLeases(s.prisma, new Date()));
  await measure(pg, 'wake: one look for all polls', 30, async () => {
    const w: any = s.wake;
    w.waiters.add({ companies: ['CTL'], wake: () => undefined });
    await w.look();
    w.waiters.clear();
  });
  await measure(pg, 'holds: 4,000 waiting jobs', 400, async () => s.queue.refreshHolds(s.prisma, await conn(), s.mapping.toData(await s.mapping.ensure(s.prisma, 'CTL'))), { removed: 5000 });
  await measure(pg, 'series step', 60, async () => s.queue.prepareSeries(s.prisma, await s.queue.context(s.prisma, await conn())), { removed: 5000 });
  await measure(pg, 'latest job of 500 documents', 60, async () => s.queue.readLatest(s.prisma, await conn(), Array.from({ length: 500 }, (_, i) => `SALES:doc-${i * 1999 + 1}`)));
  await measure(pg, 'held and not built yet', 40, async () => s.queue.prepareWaiting(s.prisma, await s.queue.context(s.prisma, await conn())));
  await measure(pg, 'back after an outage', 60, () => s.queue.requeueAfterOutage(s.prisma, 'CTL', 'SIMULATED', new Date()));
  await measure(pg, 'a frozen name looked for among the waiting', 120, async () => s.queue.rebuildFrozenName(s.prisma, await conn(), 'No such name', 'x', new Date()), { removed: 5000 });
  await measure(pg, 'after a restart: the last 10 minutes', 30, async () => s.requests.recheck(s.prisma, await conn(), new Date(), new Date()));

  // Counters and changes
  await measure(pg, 'counter check: a span of our own 10,000', 40, async () => {
    await s.prisma.tallyPullCursor.updateMany({ where: { stream: 'CHANGES' }, data: { position: BigInt(3_000_000), state: 'IDLE' } });
    await s.requests.askChanges(s.prisma, { ...(await conn()), vchCounter: BigInt(3_010_000) }, new Date());
  });
  expect(Number((await s.prisma.tallyPullCursor.findFirst({ where: { stream: 'CHANGES' } })).position) === 3_010_000, 'all ours: the position moved with no request');
  // Every change heard of is read: a deletion is concluded only then
  await s.prisma.tallyPullCursor.updateMany({ where: { stream: 'CHANGES' }, data: { position: BigInt(3_050_000), state: 'IDLE' } });
  await measure(pg, 'counters said: the highest change known', 30, async () => heard(s, 'CTL', tally));
  await measure(pg, 'the last agreed of a document, before its alteration', 20, async () => {
    for (const n of [1, JOBS / 2, JOBS - 6000]) await s.reconcile.lastConfirmed(s.prisma, await conn(), `SALES:doc-${n}`, 'x');
    await s.reconcile.lastAgreedMaster(s.prisma, { companyId: 'CTL', mode: 'SIMULATED', ref: 'LEDGER_CUSTOMER:none', id: 'x' } as any);
  });
  await measure(pg, 'the job a read voucher is judged by', 20, async () => s.reconcile.jobOf(s.prisma, await conn(), `SALES:doc-${JOBS / 2}`));
  await measure(pg, 'the references of 100 rows', 30, async () => s.reconcile.ourReferences(s.prisma, await conn(), Array.from({ length: 100 }, (_, i) => `doc-${i * 9973 + 1}`)));

  // The night: 100,000 listed rows compared, then what is missing, the totals and the report
  const runId = 'run-volume';
  await s.prisma.tallyNightlyRun.create({ data: { id: runId, companyId: 'CTL', mode: 'SIMULATED', state: 'WAITING_FOR_TALLY', by: 'system', at: new Date(), windowFrom: new Date(Date.now() - 30 * DAY), compared: { reason: 'NIGHTLY' }, vouchers: [], parties: [], items: [] } });
  await s.prisma.tallyReadRequest.create({ data: { companyId: 'CTL', mode: 'SIMULATED', kind: 'EXPORT_LIST_BY_TYPE', params: { voucherType: 'Sales (R) Retail' }, reason: 'NIGHTLY', runId, state: 'DONE', stagedAt: new Date() } });
  await pg.query(`
    INSERT INTO tally_listing_rows ("runId", "masterId", "companyId", mode, epoch, "requestId", "alterId", guid, "remoteId", "voucherType", number, date, party, amount)
    SELECT $1, l."masterId", 'CTL', 'SIMULATED', 0, 'req-volume', l."alterId", l.guid, l."remoteId", l."voucherType", l.number, l.date, l.party, 100 FROM tally_voucher_links l ORDER BY l."masterId" DESC LIMIT ${LISTED}`, [runId]);
  await pg.query('ANALYZE tally_listing_rows');
  const g0 = Date.now();
  await measure(pg, 'the wrong-shape guard, a page of 1,000', 40, () => s.pull.stageLacksReference({ id: 'req-volume', companyId: 'CTL', mode: 'SIMULATED', epoch: 0 }));
  console.log(`guard: ${Date.now() - g0} ms for a list of ${LISTED} (with its explaining)`);
  const night = await s.requests.cursor(s.prisma, await conn(), 'NIGHT_LIST');
  const lastPage = (await s.prisma.tallyListingRow.findMany({ where: { runId }, orderBy: { masterId: 'desc' }, skip: 1000, take: 1 }))[0].masterId;
  await s.prisma.tallyPullCursor.update({ where: { id: night.id }, data: { state: 'STAGED', runId, page: lastPage } });
  const t1 = Date.now();
  await measure(pg, 'compare: a page of 100 listed rows', 80, async () => s.pull.step('CTL', new Date()));
  for (let i = 0; i < 8; i++) await s.pull.step('CTL', new Date());
  const perPage = (Date.now() - t1) / 9;
  console.log(`compare: ${Math.round(perPage)} ms a page of 100 (a whole list of ${LISTED}: ${Math.round((perPage * LISTED) / 100 / 1000)} s)`);
  await s.prisma.tallyPullCursor.update({ where: { id: night.id }, data: { state: 'MISSING', page: BigInt(0), upper: null } });
  const t2 = Date.now();
  // The first pages are links no list covers (older dates): nothing is said of them
  await measure(pg, 'missing: 1,000 links against the stage', 80, async () => s.pull.step('CTL', new Date()));
  await s.prisma.tallyPullCursor.update({ where: { id: night.id }, data: { page: lastPage - BigInt(50_000) } });
  await measure(pg, 'missing: 1,000 links that are listed', 80, async () => s.pull.step('CTL', new Date()));
  console.log(`missing: ${Math.round((Date.now() - t2) / 2)} ms a page of 1,000 links`);
  await s.prisma.tallyPullCursor.update({ where: { id: night.id }, data: { page: BigInt(1_000_000 + JOBS + 10) } });
  await s.pull.step('CTL', new Date());
  // Differences to explain, so the causes are gathered: one party's ledger
  await pg.query(`INSERT INTO tally_day_totals ("companyId", mode, day, dimension, key, "appAmount", "appCount", "tallyAmount", "tallyCount") SELECT 'CTL', 'SIMULATED', DATE '2023-12-01' + d, 'LEDGER', 'Hotel Sea Pearl', 90, 1, 100, 1 FROM generate_series(0, 900) d`);
  await measure(pg, 'totals: one day counted again', 200, async () => s.pull.step('CTL', new Date()), { removed: 3000 });
  const state = async () => (await s.prisma.tallyPullCursor.findUnique({ where: { id: night.id } })).state;
  for (let i = 0; i < 40 && (await state()) === 'TOTALS'; i++) await s.pull.step('CTL', new Date());
  expect((await state()) === 'REPORT', 'every dirty day is counted');
  const t3 = Date.now();
  const run = await s.prisma.tallyNightlyRun.findUnique({ where: { id: runId } });
  expect(run.state === 'WAITING_FOR_TALLY', 'the run is still at its work');
  await measure(pg, 'report: balances, counts and causes', 1500, async () => s.pull.step('CTL', new Date()), { removed: 20_000 });
  console.log(`report: ${Math.round((Date.now() - t3) / 1000)} s`);
  const done = await s.prisma.tallyNightlyRun.findUnique({ where: { id: runId } });
  expect(done.state === 'DONE' && done.parties.length === 1, `the run is done, with the party that differs (${done.state}, ${JSON.stringify(done.parties).slice(0, 200)})`);
  await measure(pg, 'the stage cleared, 5,000 rows a step', 400, async () => s.pull.step('CTL', new Date()));

  // Screens
  const deep = async (q: any) => {
    let cursor: string | undefined;
    for (let i = 0; i < 3; i++) cursor = (await s.read.listJobs('CTL', { ...q, limit: 100, cursor })).nextCursor ?? undefined;
    return cursor;
  };
  await measure(pg, 'console', 400, () => s.read.console('CTL'), { removed: 12_000 });
  await measure(pg, 'freshness', 30, () => s.read.freshness('CTL'));
  await s.prisma.tallyNightlyRun.create({ data: { id: 'run-paced', companyId: 'CTL', mode: 'SIMULATED', state: 'WAITING_FOR_TALLY', by: 'system', at: new Date(Date.now() - 2 * DAY), windowFrom: new Date(), compared: { reason: 'NIGHTLY' }, vouchers: [], parties: [], items: [] } });
  await s.prisma.tallyReadRequest.createMany({ data: Array.from({ length: 400 }, (_, i) => ({ companyId: 'CTL', mode: 'SIMULATED' as const, kind: 'EXPORT_LIST_BY_TYPE' as const, params: { voucherType: `T${i}` }, reason: 'NIGHTLY', runId: 'run-paced' })) });
  await measure(pg, 'one more list of a missed night', 60, async () => s.nightly.paced(s.prisma, { ...(await conn()), tallyReachable: true, companyOpen: true } as any, new Date()));
  await measure(pg, 'the reads an agent may be given, 400 waiting', 60, () => s.agent.readRequests(agent, 'CTL', 20));
  await s.prisma.tallyReadRequest.deleteMany({ where: { runId: 'run-paced' } });
  await measure(pg, 'the vouchers of the highest change numbers, asked after a silence', 90, async () => s.requests.askHistory(s.prisma, (await conn()) as any));
  await s.prisma.tallyReadRequest.deleteMany({ where: { reason: 'HISTORY' } });
  const unread = Array.from({ length: 50 }, (_, i) => 1_000_000 + JOBS - 4500 + i);
  await measure(pg, '50 vouchers found again after a stop', 30, async () => s.requests.checked(s.prisma, (await conn()) as any, unread));
  await measure(pg, '50 vouchers not read again after a stop', 30, async () => s.requests.notChecked(s.prisma, (await conn()) as any, unread, new Date()));
  await measure(pg, 'a resume asks for all not read again (1,000)', 90, async () => s.requests.recheckNotChecked(s.prisma, (await conn()) as any));
  await s.prisma.tallyReadRequest.deleteMany({ where: { reason: 'RECHECK' } });
  await measure(pg, 'not yet in Tally', 60, () => s.read.notYet('CTL'));
  await measure(pg, 'chips for 100 documents', 30, () => s.read.chips('CTL', Array.from({ length: 100 }, (_, i) => `SALES:doc-${i + 1}`).join(',')));
  const seq = Buffer.from(JSON.stringify({ v: String(Math.floor(JOBS / 2)), i: 'x', s: 'seq', o: 'desc' })).toString('base64url');
  await measure(pg, 'jobs, page from the middle', 20, () => s.read.listJobs('CTL', { limit: 100, cursor: seq }));
  await measure(pg, 'jobs by state, from the middle', 20, () => s.read.listJobs('CTL', { limit: 100, cursor: seq, state: ['DLQ', 'DRIFT'] }));
  await measure(pg, 'jobs by kind, from the middle', 20, () => s.read.listJobs('CTL', { limit: 100, cursor: seq, kind: ['PURCHASE'] }));
  await measure(pg, 'jobs of the master lane (none)', 20, () => s.read.listJobs('CTL', { limit: 100, lane: 'MASTER' }));
  await measure(pg, 'jobs of a rare kind and state', 20, () => s.read.listJobs('CTL', { limit: 100, kind: ['CONTRA', 'PURCHASE'], state: ['FAILED'] }));
  for (const view of ['needs-person', 'not-checked', 'queue', 'recent'] as const) {
    const cursor = await deep({ view });
    await measure(pg, `jobs, the console's ${view}, page 4`, 30, () => s.read.listJobs('CTL', { view, limit: 100, cursor }));
  }
  await measure(pg, 'differences, page from the middle', 20, () => s.read.listDifferences('CTL', { limit: 100, cursor: Buffer.from(JSON.stringify({ v: new Date(Date.now() - 20_000 * 60_000).toISOString(), i: '00000000-0000-0000-0000-000000000000', s: 'foundAt', o: 'desc' })).toString('base64url') }));
  await measure(pg, 'differences whose IRN is not the app’s', 20, () => s.read.listDifferences('CTL', { limit: 100, cause: 'STATUTORY' }));
  await measure(pg, 'differences by kind and state', 20, () => s.read.listDifferences('CTL', { limit: 100, kind: ['DIRECT'], state: ['OPEN'] }));
  await measure(pg, 'search by number', 250, () => s.read.search('CTL', { q: 'CR-777123', limit: 50 }), { removed: 5000 });
  await measure(pg, 'name fixes, searched', 60, () => s.fixes.list('CTL', { limit: 100, search: 'Party 1477' }), { removed: 5000 });
  await measure(pg, 'names and overrides read for a round', 60, async () => { await s.mapping.known(s.prisma, 'CTL'); await s.mapping.overrides(s.prisma, 'CTL'); });
  await measure(pg, 'a difference settled', 30, async () => s.prisma.tallyPendingEffect.deleteMany({ where: { differenceId: 'd-777' } }));
  await measure(pg, 'a result reported, its holds refreshed', 400, async () => {
    await hello(s, 'CTL', tally);
  }, { removed: 5000 });

  // The owners' view, as the reader role reads it
  const rows = (await pg.query(`EXPLAIN (ANALYZE, FORMAT JSON) SELECT key, SUM(amount) FROM v_tally_pending_effects WHERE company_id = 'CTL' AND mode_key = 'SIMULATED' AND kind_key = 'PARTY' AND key = 'Party 7' GROUP BY key`)).rows[0]['QUERY PLAN'][0];
  console.log(`owners' view, one key: ${Math.round(rows['Execution Time'] * 10) / 10} ms (${nodes(rows.Plan).map((n: Node) => n['Index Name'] ?? n['Node Type']).join(', ')})`);

  console.log(`\nPostgreSQL ${version}, analysed, never vacuumed`);
  console.log('operation | statements | slowest ms | blocks | first run ms | budget ms | indexes');
  for (const r of report) console.log(`${r.op} | ${r.statements} | ${r.slowest} | ${r.blocks} | ${r.cold} | ${r.budget} | ${r.indexes.join(', ')}`);
  clearInterval(keepAlive);
  await pg.end();
  await prisma.$disconnect();
  await dropDatabases();
  console.log(`\n${passed} checks passed, ${failures.length} failed`);
  for (const f of failures) console.log(`  FAIL ${f}`);
  process.exit(failures.length ? 1 : 0);
})().catch(async (err) => {
  console.error(err);
  await dropDatabases().catch(() => undefined);
  process.exit(1);
});

void ADMIN;
void drain;
void heard;
