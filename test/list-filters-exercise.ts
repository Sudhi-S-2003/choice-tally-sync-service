// The jobs', the search's, the differences' and the nightly checks' dates, on a few rows: what they answer, and the index each reads
// (filter-plans.ts).
import 'reflect-metadata';
import * as assert from 'assert';
import { plainToInstance } from 'class-transformer';
import { validateSync } from 'class-validator';
import { ConsoleReadService } from '../src/modules/tally/console/console-read.service';
import { DatedListDto, JobsListQueryDto, SearchQueryDto } from '../src/modules/tally/console/dto/console.dto';
import { searchJobIds } from '../src/modules/tally/console/job-search';
import { FilterPlans, refused } from './filter-plans';

/** "j3" as the id of a row, and back: the tables' ids are uuids. */
const uid = (name: string) => `00000000-0000-7000-8000-${name.charCodeAt(0).toString(16)}${name.slice(1).padStart(10, '0')}`;
const nameOf = (id: string) => `${String.fromCharCode(parseInt(id.slice(24, 26), 16))}${Number(id.slice(26))}`;

async function main() {
  const db = new FilterPlans();
  await db.open();
  const job = (n: number, docDate: string, over: object = {}) => ({ id: uid(`j${n}`), companyId: 'CTL', mode: 'SIMULATED', seq: n, ref: `SALES:s${n}`, kind: 'SALES', lane: 'VOUCHER', docNo: `CW-0000${n}`, docDate, party: n % 2 ? 'Orbit Foods' : 'Sea Breeze', state: 'SYNCED', ...over });
  await db.seed('tally_jobs', [job(1, '2026-11-12'), job(2, '2026-11-10'), job(3, '2026-11-12'), job(4, '2026-11-11', { state: 'FAILED' }), job(5, '2026-11-20', { kind: 'CONTRA', ref: 'CONTRA:c5', docNo: 'CT-5', party: null })]);
  // Numbered by Tally: a sale shown as "FI-9008 (ORD-7)", and a later change of a receipt, which carries the number it was given
  await db.seed('tally_jobs', [job(6, '2026-10-01', { docNo: 'ORD-7', tallyNumber: 'FI-9008', party: 'Hill View' }), job(7, '2026-10-02', { kind: 'RECEIPT', docNo: '01a2d02f-8eb1-7dd1-9678-5e679487bd3e', voucherNo: '9016', party: 'Hill View' })]);
  const tally = JSON.stringify({ voucherType: 'Payment', number: null, date: '2026-11-01', party: null, narration: '', ledgers: [], stock: [] });
  const difference = (n: number, foundAt: string, state = 'OPEN') => ({ id: uid(`f${n}`), companyId: 'CTL', mode: 'SIMULATED', kind: 'DIRECT', state, foundAt, tally });
  await db.seed('tally_differences', [difference(1, '2026-11-12T06:00:00Z'), difference(2, '2026-11-13T18:20:00Z'), difference(3, '2026-11-13T06:00:00Z', 'RESOLVED')]); // f2 is 23:50 on the 13th in IST
  await db.seed('tally_nightly_runs', [1, 2, 3].map((n) => ({ id: uid(`n${n}`), companyId: 'CTL', mode: 'SIMULATED', at: `2026-11-1${n}T20:00:00Z` }))); // 01:30 the next day in IST
  const read = new ConsoleReadService(db.prisma as any, { active: async () => null, modeOf: () => 'SIMULATED' } as any, {} as any, { staffNames: async () => new Map() } as any, {} as any, {} as any);
  const ids = (r: any) => r.items.map((i: any) => nameOf(i.id));
  const dates = { from: '2026-11-11', to: '2026-11-12' };

  await db.check('Jobs by document dates: newest document first, on (docDate, seq), by cursor; with a state too; not with a view', async () => {
    const { result, sent } = await db.of(() => read.listJobs('CTL', { ...dates, limit: 2 }));
    assert.deepStrictEqual(ids(result), ['j3', 'j1']);
    await db.uses(sent, 'tally_jobs_companyId_mode_docDate_seq_idx', /docDate/);
    assert.deepStrictEqual(ids(await read.listJobs('CTL', { ...dates, limit: 2, cursor: result.nextCursor! })), ['j4']);
    assert.deepStrictEqual(ids(await read.listJobs('CTL', { from: '2026-11-11', state: ['FAILED'] })), ['j4']);
    assert.deepStrictEqual(ids(await read.listJobs('CTL', { to: '2026-11-10' })), ['j2', 'j7', 'j6']);
    assert.deepStrictEqual(ids(await read.listJobs('CTL', {})), ['j7', 'j6', 'j5', 'j4', 'j3', 'j2', 'j1'], 'without dates as before');
    const later = await read.listJobs('CTL', { from: '2026-11-11', to: '2026-11-20', limit: 1 });
    assert.deepStrictEqual(ids(await read.listJobs('CTL', { to: '2026-11-10', cursor: later.nextCursor! })), ['j2', 'j7', 'j6'], 'a cursor never reaches past the dates');
    await refused(() => read.listJobs('CTL', { ...dates, view: 'queue' }), 'VALIDATION_FAILED');
    await refused(() => read.listJobs('CTL', { from: '2026-11-12', to: '2026-11-11' }), 'INVALID_DATE_RANGE');
    await refused(() => read.listJobs('CTL', { ...dates, cursor: Buffer.from(JSON.stringify({ v: '3', i: 'j3', s: 'seq', o: 'desc' })).toString('base64url') }), 'INVALID_CURSOR');
    for (const dto of [JobsListQueryDto, SearchQueryDto, DatedListDto]) assert.ok(validateSync(plainToInstance(dto as any, { from: '2026-02-30' }) as object).length);
  });

  await db.check('Search: every word, in document dates, by cursor; kinds by name', async () => {
    const { result, sent } = await db.of(() => read.search('CTL', { q: 'orbit cw-0000', ...dates, limit: 1 }));
    assert.deepStrictEqual(ids(result), ['j3']);
    await db.uses(sent, 'tally_jobs_companyId_mode_docDate_seq_idx', /docDate/);
    assert.deepStrictEqual(ids(await read.search('CTL', { q: 'orbit cw-0000', ...dates, cursor: result.nextCursor! })), ['j1']);
    assert.deepStrictEqual(ids(await read.search('CTL', { q: 'contra' })), ['j5']);
    assert.deepStrictEqual(ids(await read.search('CTL', { q: 'sales invoice breeze' })), ['j4', 'j2']);
    for (const [q, found] of [['fi-9008', 'j6'], ['FI-9008 (ORD-7)', 'j6'], ['9016', 'j7'], ['receipt 9016', 'j7']]) assert.deepStrictEqual(ids(await read.search('CTL', { q })), [found], `by the number Tally gave: ${q}`);
    assert.deepStrictEqual(ids(await read.search('CTL', { q: 'cw' })), [], 'two letters that name no kind');
    assert.deepStrictEqual(ids(await read.search('CTL', { q: '%%%' })), [], 'no wildcards');
  });

  await db.check('Search reads to a fixed depth: the window, then the indexes, then the first rows, then SEARCH_TOO_BROAD', async () => {
    const range = { companyId: 'CTL', mode: 'SIMULATED' as const, before: { seq: BigInt('9223372036854775807') } };
    const find = async (words: string[], depth: { window: number; hits: number; far: number }) => (await searchJobIds(db.prisma as any, range, words, 3, depth)).map(nameOf);
    const { result, sent } = await db.of(() => find(['breeze'], { window: 1, hits: 10, far: 1 }));
    assert.deepStrictEqual(result, ['j4', 'j2']);
    await db.uses(sent, 'tally_jobs_party_trgm', /ILIKE|~~\*/, ['tally_jobs_doc_no_trgm', 'tally_jobs_numbers_trgm', 'tally_jobs_ref_trgm']);
    await db.uses(sent, 'tally_jobs_companyId_mode_seq_idx', /seq/);
    for (const [word, found] of [['fi-9008', 'j6'], ['9016', 'j7']]) {
      const byNumber = await db.of(() => find([word], { window: 1, hits: 10, far: 1 }));
      assert.deepStrictEqual(byNumber.result, [found]);
      await db.uses(byNumber.sent, 'tally_jobs_numbers_trgm', /ILIKE|~~\*/, ['tally_jobs_doc_no_trgm', 'tally_jobs_party_trgm', 'tally_jobs_ref_trgm']);
    }
    const byKind = await db.of(() => find(['contra'], { window: 1, hits: 10, far: 1 }));
    assert.deepStrictEqual(byKind.result, ['j5']);
    await db.uses(byKind.sent, 'tally_jobs_companyId_mode_kind_state_seq_idx', /kind/);
    assert.deepStrictEqual(await find(['orbit'], { window: 1, hits: 1, far: 50 }), ['j3', 'j1'], 'the first rows');
    await refused(() => find(['orbit'], { window: 1, hits: 1, far: 2 }), 'SEARCH_TOO_BROAD');
  });

  await db.check('Differences found in from/to, with a state and without; nightly checks of from/to: IST days', async () => {
    const day = { from: '2026-11-13', to: '2026-11-13' };
    const open = await db.of(() => read.listDifferences('CTL', { ...day, state: ['OPEN'] }));
    assert.deepStrictEqual(ids(open.result), ['f2']);
    await db.uses(open.sent, 'tally_differences_companyId_mode_state_foundAt_id_idx', /foundAt.*>=/);
    const all = await db.of(() => read.listDifferences('CTL', day));
    assert.deepStrictEqual(ids(all.result), ['f2', 'f3']);
    await db.uses(all.sent, 'tally_differences_companyId_mode_foundAt_id_idx', /foundAt.*>=/);
    const first = await read.listDifferences('CTL', { ...day, limit: 1 });
    assert.deepStrictEqual(ids(await read.listDifferences('CTL', { ...day, limit: 1, cursor: first.nextCursor! })), ['f3']);
    const nightly = await db.of<any>(() => read.listNightly('CTL', { ...day, limit: 1 }));
    assert.deepStrictEqual(ids(nightly.result), ['n2']);
    await db.uses(nightly.sent, 'tally_nightly_runs_companyId_mode_at_id_idx', /at >=/);
    const two = await read.listNightly('CTL', { from: '2026-11-12', to: '2026-11-13', limit: 1 });
    assert.deepStrictEqual(ids(await read.listNightly('CTL', { from: '2026-11-12', to: '2026-11-13', cursor: two.nextCursor! })), ['n1'], 'the cursor stays inside the dates');
  });
  await db.end();
}

void main();
