// One night check over N vouchers, streamed in parts of at most 5 MB, with the heap watched. Run by test/run-memory.js under a heap
// limit of 256 MB. The same N already linked, 1 in 1,000 changed in Tally and 1 in 1,000 gone from it.
import { Client } from 'pg';
import { clientOf, dropDatabases, makeDatabase, urlOf } from './db';
import { FakeReaders } from './fakes';
import { FakeTally } from './fake-tally';
import { connectorOf, CLIENT, connOf, ownerViews, pair, services, sha } from './harness';

const N = Number(process.argv[2] ?? 100_000);
const PER_PART = 9_000;
const DAYS = 300;

(async () => {
  const keepAlive = setInterval(() => undefined, 1_000);
  const name = await makeDatabase(`memory_${process.pid}`);
  const prisma = clientOf(name, 6);
  const readers = new FakeReaders();
  ownerViews(readers, 'CTL');
  const s = services(prisma, readers);
  const tally = new FakeTally();
  tally.alter = 10_000_000;
  await pair(s, 'CTL', tally, CLIENT, { syncStart: new Date(Date.now() - (DAYS + 5) * 24 * 3_600_000) });
  const pg = new Client({ connectionString: urlOf(name) });
  await pg.connect();
  for (let from = 1; from <= N; from += 50_000) {
    await pg.query(`
      INSERT INTO tally_voucher_links (id, "companyId", mode, epoch, "masterId", "alterId", "voucherType", number, date, party, amount, parsed, "lastReadAt")
      SELECT gen_random_uuid(), 'CTL', 'SIMULATED', 0, n, 100 + n, 'Journal', 'J-' || n, CURRENT_DATE - (n % ${DAYS}), 'Party ' || (n % 500), 100,
             jsonb_build_object('voucherType', 'Journal', 'number', 'J-' || n, 'date', to_char(CURRENT_DATE - (n % ${DAYS}), 'YYYY-MM-DD'), 'party', 'Party ' || (n % 500), 'narration', NULL, 'stock', '[]'::jsonb,
               'ledgers', jsonb_build_array(jsonb_build_object('ledger', 'Party ' || (n % 500), 'amount', -100, 'party', TRUE, 'bills', '[]'::jsonb), jsonb_build_object('ledger', 'Office', 'amount', 100, 'party', FALSE, 'bills', '[]'::jsonb))), now() - interval '2 days'
        FROM generate_series(${from}, ${Math.min(from + 49_999, N)}) n`);
  }
  await pg.query(`INSERT INTO tally_day_totals ("companyId", mode, day, dimension, key, dirty) SELECT 'CTL', 'SIMULATED', CURRENT_DATE - d, 'DAY', '', TRUE FROM generate_series(0, ${DAYS}) d ON CONFLICT DO NOTHING`);
  const today = (await pg.query(`SELECT to_char(CURRENT_DATE - d, 'YYYYMMDD') AS d FROM generate_series(0, ${DAYS}) d ORDER BY 1 DESC`)).rows.map((r) => r.d as string);
  await pg.query('ANALYZE');

  const t0 = Date.now();
  let peakHeap = 0;
  let peakRss = 0;
  const watch = setInterval(() => {
    const m = process.memoryUsage();
    peakHeap = Math.max(peakHeap, m.heapUsed);
    peakRss = Math.max(peakRss, m.rss);
  }, 20);
  const connector = connectorOf(CLIENT);
  const started = await s.nightly.start('CTL', { id: 'system' } as any);
  const types: any = ((await s.connector.readRequests(connector, 'CTL', 1)) as any).requests[0];
  const typesXml = '<ENVELOPE><HEADER><STATUS>1</STATUS></HEADER><BODY><DATA><VOUCHERTYPE NAME="Journal"><PARENT>Journal</PARENT><VOUCHERNUMBERSERIES.LIST><NAME>Default</NAME><NUMBERINGMETHOD>Manual</NUMBERINGMETHOD><PREVENTDUPLICATES>Yes</PREVENTDUPLICATES></VOUCHERNUMBERSERIES.LIST></VOUCHERTYPE></DATA></BODY></ENVELOPE>';
  await s.connector.upload(connector, 'CTL', { company: tally.company, requestId: types.requestId, exportId: types.exportId, part: 1, parts: 1, last: true, sha256: sha(typesXml), xml: typesXml } as any);
  await s.reads.process(types.requestId);
  const list: any = ((await s.connector.readRequests(connector, 'CTL', 1)) as any).requests[0];
  const row = (n: number) =>
    `<VOUCHER REMOTEID="own-${n}" VCHTYPE="Journal"><DATE>${today[n % DAYS]}</DATE><VOUCHERTYPENAME>Journal</VOUCHERTYPENAME><VOUCHERNUMBER>J-${n}</VOUCHERNUMBER><PARTYLEDGERNAME>Party ${n % 500}</PARTYLEDGERNAME><AMOUNT>-100.00</AMOUNT><GUID>own-${n}</GUID><REMOTEGUID/>` +
    `<MASTERID>${n}</MASTERID><ALTERID>${n % 1000 === 0 ? 20_000_000 + n : 100 + n}</ALTERID><ISCANCELLED>No</ISCANCELLED><ISOPTIONAL>No</ISOPTIONAL><ISPOSTDATED>No</ISPOSTDATED></VOUCHER>`;
  let part = 0;
  let largest = 0;
  for (let from = 1; from <= N; from += PER_PART) {
    const rows: string[] = [];
    for (let n = from; n < from + PER_PART && n <= N; n++) if (n % 1000 !== 500) rows.push(row(n));
    const xml = `<ENVELOPE><HEADER><STATUS>1</STATUS></HEADER><BODY><DESC><STATICVARIABLES><SVCURRENTCOMPANY>${tally.company}</SVCURRENTCOMPANY></STATICVARIABLES></DESC><DATA><COLLECTION>${rows.join('')}</COLLECTION></DATA></BODY></ENVELOPE>`;
    largest = Math.max(largest, Buffer.byteLength(xml));
    const last = from + PER_PART > N;
    part++;
    await s.connector.upload(connector, 'CTL', { company: tally.company, requestId: list.requestId, exportId: list.exportId, part, parts: last ? part : null, last, ms: 1, sha256: sha(xml), xml } as any);
  }
  const tUp = Date.now();
  await s.reads.process(list.requestId);
  const tCompared = Date.now();
  // The changed ones are asked for 50 at a time; here they are answered as still the same, so the run ends
  let asked = 0;
  for (let i = 0; i < 400; i++) {
    const reqs: any[] = ((await s.connector.readRequests(connector, 'CTL', 5)) as any).requests;
    if (!reqs.length) {
      await s.pull.work((await connOf(s, 'CTL'))!);
      // A tick works a bounded number of steps: the next ones go on, as the scan's rounds do
      if ((await s.prisma.tallyNightlyRun.findUnique({ where: { id: started.runId } })).state !== 'WAITING_FOR_TALLY') break;
      continue;
    }
    for (const r of reqs) {
      asked++;
      const xml = `<ENVELOPE><HEADER><STATUS>1</STATUS></HEADER><BODY><DATA>${(r.params.ids as number[]).map((n) => row(n).replace('</VOUCHER>', `<ALLLEDGERENTRIES.LIST><LEDGERNAME>Party ${n % 500}</LEDGERNAME><ISPARTYLEDGER>Yes</ISPARTYLEDGER><AMOUNT>-100.00</AMOUNT></ALLLEDGERENTRIES.LIST><ALLLEDGERENTRIES.LIST><LEDGERNAME>Office</LEDGERNAME><AMOUNT>100.00</AMOUNT></ALLLEDGERENTRIES.LIST></VOUCHER>`)).join('')}</DATA></BODY></ENVELOPE>`;
      await s.connector.upload(connector, 'CTL', { company: tally.company, requestId: r.requestId, exportId: r.exportId, part: 1, parts: 1, last: true, ms: 1, sha256: sha(xml), xml } as any);
      await s.reads.process(r.requestId);
    }
  }
  const run = await s.prisma.tallyNightlyRun.findUnique({ where: { id: started.runId } });
  clearInterval(watch);
  const gone = await s.prisma.tallyVoucherLink.count({ where: { deleted: true } });
  const mb = (b: number) => Math.round(b / 1024 / 1024);
  const want = Math.floor((N + 500) / 1000);
  const ok = run.state === 'DONE' && gone === want && mb(peakHeap) < 256;
  console.log(
    `${ok ? 'PASS' : 'FAIL'}  ${N} vouchers: run ${run.state}${run.failedReason ? ` (${run.failedReason})` : ''}, ${part} parts (largest ${mb(largest)} MB), ${gone} of ${want} found gone, ${asked} reads of bodies; peak heap ${mb(peakHeap)} MB (limit 256), peak rss ${mb(peakRss)} MB; ` +
    `upload ${Math.round((tUp - t0) / 1000)} s, stage and compare ${Math.round((tCompared - tUp) / 1000)} s, whole ${Math.round((Date.now() - t0) / 1000)} s`,
  );
  clearInterval(keepAlive);
  await pg.end();
  await prisma.$disconnect();
  await dropDatabases();
  process.exit(ok ? 0 : 1);
})().catch(async (err) => {
  console.error(err);
  await dropDatabases().catch(() => undefined);
  process.exit(1);
});
