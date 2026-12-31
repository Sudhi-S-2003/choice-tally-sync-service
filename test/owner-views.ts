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
import { NIL_UUID } from '../src/common/utils/uuidv7.util';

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
  // Ids are uuid columns (D2-22b): the nil uuid names no row, so each statement runs and returns nothing
  for (const src of SOURCES) {
    await runs(`${src.view}: headerPage`, () => (src.kind.startsWith('LEDGER') || src.kind === 'STOCK_ITEM' ? s.mastersPage(src.kind as any, C, NIL_UUID) : s.headerPage(src.kind, C, since, { at: now, id: NIL_UUID })));
    await runs(`${src.view}: headersByIds`, () => s.headersByIds(src.kind, C, [NIL_UUID]));
    await runs(`${src.view}: countBetween`, () => (src.kind.startsWith('LEDGER') || src.kind === 'STOCK_ITEM' ? Promise.resolve() : s.countBetween(src.kind, C, since, now)));
  }
  for (const kind of ['LEDGER_CUSTOMER', 'LEDGER_SUPPLIER', 'STOCK_ITEM'] as const) await runs(`${kind}: by name`, () => s.mastersByNames(kind, C, ['x'], [NIL_UUID]));
  const header = { company_id: C, doc_id: NIL_UUID, doc_no: 'n', customer_id: NIL_UUID, supplier_id: NIL_UUID, order_id: NIL_UUID, inspection_id: NIL_UUID, item_id: NIL_UUID, at: now };
  for (const src of SOURCES) await runs(`${src.kind}: its details`, () => s.loadDocs(book(), src.kind as TallyJobKind, [header]));
  // One invoice per godown: read by the order only when a sale says its order has several, so a header that says so is given
  await runs('every invoice of an order', () => s.allInvoices(C, [{ ...header, order_no: 'SO', part_no: 1, part_count: 2 } as any]));
  await runs('parties and items', () => s.ensureParties(book(), { customers: [NIL_UUID], suppliers: [NIL_UUID], items: [NIL_UUID] }));
  await runs('the SALES key', () => s.salesKeys(C, [NIL_UUID], new Map()));
  // 0.2.0 piece 13a: a credit note's e-Invoice state in its key (the statement its details read too)
  await runs('the CREDIT_NOTE key', () => s.creditNoteKeys([NIL_UUID]));
  await runs('staff names', () => s.staffNames(['u']));
  await runs('the external app of a pairing (0.2.0 step 3-4)', () => s.externalApp(NIL_UUID));
  await runs('a parent’s header', () => s.parentHeader(C, 'SALES', NIL_UUID));
  await runs('customer balances', () => s.customerBalancesOf(C, new Map([[NIL_UUID, 1]])));
  await runs('customer balances by id (5-5, one ledger at a time)', () => s.customerBalancesByIds(C, [NIL_UUID]));
  await runs('supplier balances', () => s.supplierBalancesOf(C, new Map([[NIL_UUID, 1]])));
  await runs('item quantities', () => s.itemQuantitiesOf(C, [NIL_UUID]));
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
