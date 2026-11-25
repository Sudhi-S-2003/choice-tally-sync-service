// npm run test:owner-views: every statement this service sends to an owner's contract views, on databases made from the owners' own
// migrations and views, signed in as each owner's reader role. A missing grant, a column renamed or a view not applied fails here,
// where a suite run as the owner of the tables would pass. The tables are empty: what is proved is that each statement may be run.
// Our own view is read as choice_tally_reader in test/sync-db.ts. SYNC_TEST_ADMIN_URL names a throwaway server used for nothing
// else; OWNER_ROOT is the folder the sibling repositories are in (default: the one beside this).
import { join } from 'path';
import { ContractReadersService, Owner } from '../src/infrastructure/readers/contract-readers.service';
import { OwnerReaderService, SOURCES } from '../src/modules/tally/sources/owner-reader.service';
import type { Book, TallyJobKind } from '../src/modules/tally/domain/types';
import { dropDatabases, makeOwnerDatabase, readerUrl } from './db';

const ROOT = process.env.OWNER_ROOT ?? join(__dirname, '..', '..');
const OWNERS: Record<Owner, { repository: string; role: string; env: string }> = {
  auth: { repository: 'choice-auth-staff-service', role: 'choice_auth_reader', env: 'AUTH_READ_DATABASE_URL' },
  compliance: { repository: 'choice-compliance-einvoice-service', role: 'choice_compliance_reader', env: 'COMPLIANCE_READ_DATABASE_URL' },
  customer: { repository: 'choice-customer-receivables-service', role: 'choice_customer_reader', env: 'CUSTOMER_READ_DATABASE_URL' },
  inventory: { repository: 'choice-inventory-godown-service', role: 'choice_inventory_reader', env: 'INVENTORY_READ_DATABASE_URL' },
  order: { repository: 'choice-order-sales-service', role: 'choice_order_reader', env: 'ORDER_READ_DATABASE_URL' },
  procurement: { repository: 'choice-procurement-payables-service', role: 'choice_procurement_reader', env: 'PROCUREMENT_READ_DATABASE_URL' },
};

let passed = 0;
const failures: string[] = [];
async function runs(what: string, fn: () => Promise<unknown>) {
  try {
    await fn();
    passed++;
  } catch (e: any) {
    failures.push(`${what}: ${e?.cause?.message ?? e?.message ?? e}`);
  }
}

/** The reader with every statement it sent kept, and PostgreSQL's own reason when one is refused (the service hides it). */
class WatchedReaders extends ContractReadersService {
  readonly sent = new Map<Owner, Set<string>>();

  query<T = any>(owner: Owner, sql: string, params: unknown[] = []): Promise<T[]> {
    const views = this.sent.get(owner) ?? new Set<string>();
    for (const m of sql.matchAll(/\bFROM\s+(v_\w+)/g)) views.add(m[1]);
    this.sent.set(owner, views);
    return super.query<T>(owner, sql, params);
  }
}

(async () => {
  const keepAlive = setInterval(() => undefined, 1000);
  const urls: Record<string, string> = {};
  for (const [owner, o] of Object.entries(OWNERS)) {
    const name = await makeOwnerDatabase(`owner_${owner}`, join(ROOT, o.repository));
    urls[o.env] = await readerUrl(name, o.role);
  }
  const readers = new WatchedReaders({ get: (k: string, d?: string) => urls[k] ?? d } as any);
  const s = new OwnerReaderService(readers as any);
  const since = new Date(Date.now() - 86_400_000);
  const now = new Date();
  const C = 'CTL';
  const base = await s.loadBase(C).catch((e) => {
    failures.push(`loadBase: ${e?.message ?? e}`);
    return null;
  });
  const book = (): Book => ({ companyId: C, mode: 'SIMULATED', customers: new Map(), suppliers: new Map(), items: new Map(), ...(base ?? {}) } as unknown as Book);
  for (const src of SOURCES) {
    await runs(`${src.view}: headerPage`, () => (src.kind.startsWith('LEDGER') || src.kind === 'STOCK_ITEM' ? s.mastersPage(src.kind as any, C, 'x') : s.headerPage(src.kind, C, since, { at: now, id: 'x' })));
    await runs(`${src.view}: headersByIds`, () => s.headersByIds(src.kind, C, ['x']));
    await runs(`${src.view}: countBetween`, () => (src.kind.startsWith('LEDGER') || src.kind === 'STOCK_ITEM' ? Promise.resolve() : s.countBetween(src.kind, C, since, now)));
  }
  for (const kind of ['LEDGER_CUSTOMER', 'LEDGER_SUPPLIER', 'STOCK_ITEM'] as const) await runs(`${kind}: by name`, () => s.mastersByNames(kind, C, ['x'], ['y']));
  const header = { company_id: C, doc_id: 'x', doc_no: 'n', customer_id: 'c', supplier_id: 's', order_id: 'o', inspection_id: 'i', item_id: 'i', at: now };
  for (const src of SOURCES) await runs(`${src.kind}: its details`, () => s.loadDocs(book(), src.kind as TallyJobKind, [header]));
  await runs('parties and items', () => s.ensureParties(book(), { customers: ['c'], suppliers: ['s'], items: ['i'] }));
  await runs('the SALES key', () => s.salesKeys(C, ['o'], new Map()));
  await runs('staff names', () => s.staffNames(['u']));
  await runs('the company’s Tally name', () => s.companyTallyName(C));
  await runs('a parent’s header', () => s.parentHeader(C, 'SALES', 'x'));
  await runs('customer balances', () => s.customerBalancesOf(C, new Map([['c', 1]])));
  await runs('supplier balances', () => s.supplierBalancesOf(C, new Map([['s', 1]])));
  await runs('item quantities', () => s.itemQuantitiesOf(C, ['i']));
  for (const series of ['CN', 'CR']) {
    await runs(`${series}: the lowest number issued`, () => s.lowestIssued(C, series, '26-27', since));
    await runs(`${series}: the numbers issued`, () => s.issuedBetween(C, series, '26-27', 1, 5));
  }
  // A table of an owner is not for a reader
  for (const [owner, table] of [['order', 'orders'], ['customer', 'customers'], ['inventory', 'items']] as [Owner, string][]) {
    const open = await readers.query(owner, `SELECT 1 FROM ${table} LIMIT 1`).then(() => true, () => false);
    if (open) failures.push(`${owner}: its table ${table} is readable`);
    else passed++;
  }
  for (const [owner, views] of readers.sent) console.log(`        ${owner}: ${[...views].sort().join(', ')}`);
  await readers.onModuleDestroy();
  clearInterval(keepAlive);
  await dropDatabases();
  for (const f of failures) console.log(`FAIL  ${f}`);
  console.log(`\n${passed} checks passed, ${failures.length} failed`);
  process.exit(failures.length ? 1 : 0);
})().catch(async (err) => {
  console.error(err);
  await dropDatabases().catch(() => undefined);
  process.exit(1);
});
