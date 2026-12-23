// The real services on a real database, with fake owner views: what test/sync-db.ts and test/sync-memory.ts drive. Each call is one
// service instance (a pod): its own Prisma client, its own timers never started.
import { createHash, randomUUID } from 'crypto';
import type { PrismaClient } from '@prisma/client';
import { FakeReaders, priceLevelRows } from './fakes';
import { FakeTally } from './fake-tally';
import { AlertsService } from '../src/modules/tally/alerts/alerts.service';
import { TallyAlertsWorker } from '../src/modules/tally/alerts/tally-alerts.worker';
import { OutcomesService } from '../src/modules/tally/outcomes/outcomes.service';
import { TallyOutcomesWorker } from '../src/modules/tally/outcomes/outcomes.worker';
import { ConnectorService } from '../src/modules/tally/connector/connector.service';
import { TallyAuditService } from '../src/modules/tally/audit/tally-audit.service';
import { BringInService } from '../src/modules/tally/bring-in/bring-in.service';
import { ConnectionsAdminService } from '../src/modules/tally/connections/connections-admin.service';
import { SetupService } from '../src/modules/tally/connections/setup.service';
import { ConnectionsService } from '../src/modules/tally/connections/connections.service';
import { ConsoleActionsService } from '../src/modules/tally/console/console-actions.service';
import { ConsoleReadService } from '../src/modules/tally/console/console-read.service';
import { DifferencesService } from '../src/modules/tally/console/differences.service';
import { MissingLedgersService } from '../src/modules/tally/console/missing-ledgers.service';
import { NameFixesService } from '../src/modules/tally/console/name-fixes.service';
import { NightlyService } from '../src/modules/tally/console/nightly.service';
import { NumberGapsService } from '../src/modules/tally/console/number-gaps.service';
import { OpeningBillsService } from '../src/modules/tally/console/opening-bills.service';
import { LedgerBalancesService } from '../src/modules/tally/reads/ledger-balances.service';
import { lineAmounts, orderTotals } from '../src/modules/tally/domain/calc';
import { defaultMapping } from '../src/modules/tally/domain/mapping';
import { refOf } from '../src/modules/tally/domain/rules';
import { MappingService } from '../src/modules/tally/mapping/mapping.service';
import { CountersService } from '../src/modules/tally/pull/counters.service';
import { DayTotalsService } from '../src/modules/tally/pull/day-totals.service';
import { EffectsService } from '../src/modules/tally/pull/effects.service';
import { PullService } from '../src/modules/tally/pull/pull.service';
import { PullRequestsService } from '../src/modules/tally/pull/requests.service';
import { QueueService } from '../src/modules/tally/queue/queue.service';
import { ScanService } from '../src/modules/tally/queue/scan.service';
import { WakeService } from '../src/modules/tally/queue/wake.service';
import { ReadsService } from '../src/modules/tally/reads/reads.service';
import { ReconcileService } from '../src/modules/tally/reads/reconcile.service';
import { OwnerReaderService } from '../src/modules/tally/sources/owner-reader.service';
import { GroupWriteBackService } from '../src/modules/tally/writeback/group-write-back.service';
import { CustomerGroupClient } from '../src/infrastructure/clients/customer-group.client';
import { OutboxService } from '../src/infrastructure/messaging/outbox.service';
import { businessDateOf } from '../src/common/utils/date.util';
import type { RequestConnector } from '../src/common/guards/external-auth.guard';
import { seedId } from '../prisma/seed-ids';
import { ensureTemplates } from '../src/modules/tally/pull/read-templates';
/** A test row's id by its readable name (D2-22b: ids are uuid columns): the same name gives the same id. */
const tid = (name: string): string => seedId(`test:${name}`);

export const HOUR = 3_600_000;
export const DAY = 24 * HOUR;
export const ist = (d: Date) => businessDateOf(d);
export const sha = (xml: string) => createHash('sha256').update(xml, 'utf8').digest('hex');
export const ADMIN = { id: tid('usr-arun'), code: 'ARUN', name: 'Arun', email: '', roleId: tid('r'), roleCode: 'ADMIN', roleName: 'Admin', permissions: ['*'], sessionId: 's', companies: ['CTL', 'FS'] } as any;
export const connectorOf = (clientId: string): RequestConnector => ({ clientId, clientType: 'TALLY_CONNECTOR', companies: ['CTL', 'FS'], permissions: ['tally_connector:jobs', 'tally_connector:upload', 'tally_connector:status'], jti: 'j' } as RequestConnector);
export const CLIENT = '0190a6b2-0000-7000-8000-0123456789ab';
/** The connector's process, as its hello and its lease name it (instanceId, X-Connector-Instance: required from 0.2.0 3-2). */
export const INSTANCE = '0190a6b2-0000-7000-8000-00000000a001';

/** Configuration of a pod; never inside office hours unless a case says so, so no case depends on the time it runs at. */
export const configOf = (over: Record<string, string> = {}) => ({ get: (k: string, d?: string) => over[k] ?? (k === 'TALLY_OFFICE_HOURS' ? '00:00-00:00' : d) }) as any;

export type Services = ReturnType<typeof services>;

export function services(prisma: PrismaClient, readers: FakeReaders, config = configOf()) {
  const db = prisma as any;
  const owners = new OwnerReaderService(readers as any);
  const mapping = new MappingService(owners);
  const alerts = new AlertsService(new OutboxService());
  const outcomes = new OutcomesService(new OutboxService());
  const reconcile = new ReconcileService(new EffectsService(), alerts, outcomes);
  const queue = new QueueService(owners, mapping, reconcile, outcomes);
  const connections = new ConnectionsService(db);
  const audit = new TallyAuditService();
  const requests = new PullRequestsService(config, alerts);
  const totals = new DayTotalsService();
  const nightly = new NightlyService(db, connections, audit, reconcile, owners, mapping, requests, totals, queue, alerts, config);
  const pull = new PullService(db, reconcile, requests, nightly);
  const counters = new CountersService(db, requests, nightly, alerts);
  const ledgerBalances = new LedgerBalancesService(db, connections, requests, owners, mapping, audit);
  const reads = new ReadsService(db, connections, reconcile, nightly, queue, mapping, requests, pull, counters, ledgerBalances);
  const wake = new WakeService(db, { getClient: () => undefined } as any);
  const writeBack = new GroupWriteBackService(db, new CustomerGroupClient(config));
  const scan = new ScanService(config, db, owners, queue, nightly, reads, writeBack, alerts);
  const read = new ConsoleReadService(db, connections, mapping, owners, queue, reconcile);
  const actions = new ConsoleActionsService(db, connections, mapping, queue, owners, audit, read, scan);
  const admin = new ConnectionsAdminService(db, connections, mapping, owners, audit, requests, config);
  const setup = new SetupService(db, connections, mapping, owners, requests, audit, config);
  const connector = new ConnectorService(db, queue, mapping, config, reads, writeBack, reconcile, counters, requests, alerts, wake, outcomes);
  const fixes = new NameFixesService(db, connections, queue, audit);
  const missingLedgers = new MissingLedgersService(db, connections, queue, owners, audit);
  const commands = { calls: [] as any[], answer: (async () => ({ refused: false, docId: tid('doc'), docNo: 'NO' })) as any, async send(...args: any[]) { this.calls.push(args); return this.answer(...args); } };
  const bringIns = new BringInService(db, connections, mapping, owners, queue, audit, commands as any);
  const differences = new DifferencesService(db, queue, owners, audit, bringIns, reconcile);
  const alertCheck = new TallyAlertsWorker(config, db, alerts);
  const outcomeCheck = new TallyOutcomesWorker(config, db, outcomes);
  const openingBills = new OpeningBillsService(db, connections, requests, audit);
  const numberGaps = new NumberGapsService(db, connections, audit);
  return { prisma: db, alertCheck, outcomes, outcomeCheck, readers, owners, mapping, queue, connections, audit, alerts, requests, reconcile, totals, nightly, pull, reads, counters, wake, writeBack, scan, read, actions, admin, setup, connector, fixes, bringIns, differences, openingBills, numberGaps, ledgerBalances, missingLedgers };
}

/** A customer row by its readable key: the id is tid(key) (D2-22b), the code the key. */
export function customer(key: string, name: string, at: Date, company = 'CTL', extra: Record<string, unknown> = {}) {
  return { company_id: company, customer_id: tid(key), code: key, name, tally_name: null, tally_group: 'LEKHA', tally_group_pending: null, channel: 'RETAIL', default_price_level: 'CASH_AND_CARRY', sister_company: null, gstin: null, state_code: '32', pincode: '695001', address: 'Trivandrum', credit_days: 15, at, key: 'LEKHA', credit_cycle: null, ...extra };
}

/** An item row by its readable key: the id is tid(key) (D2-22b), the SKU the key. */
export function item(key: string, name: string, uom: string, gst: number, at: Date, company = 'CTL') {
  return { company_id: company, item_id: tid(key), sku: key, name, tally_name: null, wm_tally_name: null, wm_link: null, brand: 'CHOICE', category: null, primary_uom: uom, uom_precision: 3, hsn_code: '1701', gst_rate: gst, at, ready: true, key: '' };
}

/** The owners' views of one company: one customer, one supplier, one item, two banks. */
/** A row of auth's v_tally_external_apps: by default the Tally connector app CLIENT, ACTIVE, both books, one key. */
export const externalAppRow = (over: Record<string, unknown> = {}) => ({ client_id: CLIENT, type: 'TALLY_CONNECTOR', name: 'Tally PC', status: 'ACTIVE', companies: ['CTL', 'FS'], active_keys: 1, ...over });

export function ownerViews(readers: FakeReaders, company: string, now = new Date()) {
  const old = new Date(now.getTime() - 3 * DAY);
  readers.add('v_system_settings', { company_id: company, office_cash_ledger: 'CASH IN HAND - OFFICE', md_cash_ledger: 'CASH TAKEN BY MD', company_state_code: '32' });
  readers.add('v_tally_sales_ledgers', { company_id: company, discount_ledger: 'Trade Discount', freight_ledger: 'CARRIAGE OUTWARDS' });
  readers.add('v_company_master', { company_id: company, tally_name: defaultMapping(company).tallyCompany });
  readers.add('v_tally_godowns', { company_id: company, godown_id: tid('gdn-chk'), code: 'CHK', name: 'Chackai', tally_posting: 'MAIN_LOCATION', is_active: true });
  readers.add('v_tally_banks', { company_id: company, bank_id: tid(`bank-${company}`), name: 'HDFC 50100234561234', tally_name: 'HDFC BANK', active: true });
  readers.add('v_price_levels', ...priceLevelRows(company));
  readers.add('v_tally_customers', customer(`cust-${company}`, 'Hotel Sea Pearl', old, company));
  readers.add('v_tally_items', item(`item-${company}`, 'Sugar 1kg', 'Kg', 5, old, company));
  readers.add('v_tally_customer_balances', { company_id: company, customer_id: tid(`cust-${company}`), current_outstanding: 0, sister_company: null });
  readers.add('v_tally_item_quantities', { company_id: company, item_id: tid(`item-${company}`), godown_id: tid('gdn-chk'), qty_physical: 100 });
  // auth's view of the external app the tests pair with (0.2.0 step 3-4): one row, both books, enrolled
  if (!(readers.views.get('v_tally_external_apps') ?? []).some((r) => r.client_id === CLIENT)) readers.add('v_tally_external_apps', externalAppRow());
  for (const v of ['v_tally_suppliers', 'v_tally_supplier_balances', 'v_tally_sales', 'v_tally_sales_lines', 'v_tally_invoice_documents', 'v_tally_eway_bills', 'v_tally_receipts', 'v_tally_receipt_allocations', 'v_tally_receipt_tenders', 'v_staff_directory', 'v_tally_expense_heads']) if (!readers.views.has(v)) readers.set(v, []);
}

/** A counter sale on account with its invoice, as the owners' views show it. */
export function addSale(readers: FakeReaders, company: string, n: number, opts: { at?: Date; qty?: number; price?: number } = {}) {
  const at = opts.at ?? new Date(Date.now() - HOUR);
  const series = company === 'FS' ? 'FR' : 'CR';
  const docNo = `${series}-${String(n).padStart(5, '0')}/26-27`;
  const id = randomUUID(); // a uuid per sale (D2-22b); its number is in doc_no
  const qty = opts.qty ?? 2;
  const line = lineAmounts(qty, opts.price ?? 52.5, 5, false);
  const t = orderTotals([line]);
  readers.add('v_tally_sales', {
    company_id: company, doc_id: id, order_no: `SO-${n}`, doc_no: docNo, at, invoice_date: ist(at), ready: true, cancelled: false, revoked_at: null, status: 'COMPLETED_COUNTER', released_at: at, channel: 'RETAIL', series_prefix: series,
    price_level: 'CASH_AND_CARRY', customer_id: tid(`cust-${company}`), customer_name: 'Hotel Sea Pearl', customer_gstin: null, sister_company: null, place_of_supply: '32', is_inter_state: false, delivery_required: false, credit_amount: 0,
    subtotal: t.subtotal, cgst_amount: t.cgstAmount, sgst_amount: t.sgstAmount, igst_amount: 0, extra_charges: 0, discount_amount: 0, round_off: t.roundOff, grand_total: t.grandTotal, due_date: null,
  });
  readers.add('v_tally_sales_lines', { company_id: company, doc_id: id, line_id: tid(`${id}-1`), item_id: tid(`item-${company}`), sku: 'item', item_name: 'Sugar 1kg', uom: 'Kg', hsn_code: '1701', godown_id: tid('gdn-chk'), requested_qty: qty, verified_qty: qty, unit_price: opts.price ?? 52.5, gst_rate: 5, taxable_amount: line.taxableAmount, cgst_amount: line.cgstAmount, sgst_amount: line.sgstAmount, igst_amount: 0, line_total: line.lineTotal });
  readers.add('v_tally_invoice_documents', { company_id: company, order_id: id, document_id: tid(`doc-${id}`), doc_no: docNo, series_key: series, fy: '26-27', series_no: n, invoice_date: ist(at), invoiced_at: at, einvoice_status: 'NOT_APPLICABLE', irn: null, ack_no: null, ack_date: null, signed_qr: null, is_sandbox: false, cancelled_at: null, key: '||' });
  return { id, docNo, ref: refOf(company, 'SALES', id), total: t.grandTotal, date: ist(at) };
}

/** A receipt against an opening bill: Tally numbers it, and it is in no series. */
export function addReceipt(readers: FakeReaders, company: string, n: number) {
  const id = tid(`rct-${company}-${n}`);
  readers.add('v_tally_receipts', { company_id: company, doc_id: id, doc_no: `RCT-${n}`, customer_id: tid(`cust-${company}`), order_id: null, context: 'CREDIT', total: 100, at: new Date(Date.now() - HOUR), ready: true, key: '' });
  readers.add('v_tally_receipt_allocations', { doc_id: id, allocation_id: tid(`${id}-1`), ref: 'OLD-1', amount: 100, bill_order_id: null, bill_opening: true });
  readers.add('v_tally_receipt_tenders', { doc_id: id, component_id: tid(`${id}-1`), mode: 'CASH', amount: 100, reference: null, bank_name: null, cheque_date: null });
  return refOf(company, 'RECEIPT', id);
}

/**
 * A bill Tally holds as a voucher read from it shows it (open item 2, step 3): a link with the bill on the party's ledger, as the
 * change pull or a read-back leaves it. A receipt set against an opening bill is sent only when Tally is seen to hold the bill.
 */
export async function billInTally(s: Services, company: string, ledger: string, name: string, masterId: number) {
  const c: any = await connOf(s, company);
  const parsed = { voucherType: 'Sales (R) Retail', number: name, date: '2026-03-31', party: ledger, narration: null, ledgers: [{ ledger, amount: -100, party: true, bills: [{ name, type: 'New Ref', amount: -100 }] }], stock: [] };
  await s.prisma.tallyVoucherLink.create({ data: { companyId: company, mode: c.mode, epoch: c.epoch, masterId: BigInt(masterId), alterId: BigInt(1), guid: `opening-${masterId}`, remoteId: null, ref: null, voucherType: parsed.voucherType, number: name, date: new Date('2026-03-31T00:00:00.000Z'), parsed, lastReadAt: new Date() } });
}

/** A company paired with the connector, its Tally heard once. */
export async function pair(s: Services, company: string, tally: FakeTally, clientId = CLIENT, opts: { syncStart?: Date } = {}) {
  // The read templates with their T0 timings, as the service's start-up writes them (0.2.0 step 5-4): the tests empty every table
  await ensureTemplates(s.prisma as any);
  tally.company = defaultMapping(company).tallyCompany;
  await s.admin.create(company, ADMIN, { clientId, mode: 'SIMULATED', syncStart: ist(opts.syncStart ?? new Date(Date.now() - DAY)) } as any);
  await s.prisma.tallyMapping.update({ where: { companyId: company }, data: { units: [{ name: 'Kg', decimals: 3 }], tenderBanks: { UPI: `bank-${company}`, BANK: `bank-${company}`, CARD: `bank-${company}`, CHEQUE: `bank-${company}` } } });
  // The cases before step 3 send the app's number: their voucher types are Manual in Tally (numberingIs 'Automatic': Tally numbers)
  await numberingIs(s, company, tally, 'Manual');
  await hello(s, company, tally, clientId);
  await s.prisma.tallyReadRequest.deleteMany({ where: { companyId: company } });
  await s.prisma.tallyPullCursor.updateMany({ where: { companyId: company }, data: { state: 'IDLE', runId: null, lastAt: new Date() } });
  await heard(s, company, tally, clientId);
}

/** Every voucher type of the book numbered so in Tally, as its types read saved it, and the fake Tally numbering the same way. */
export async function numberingIs(s: Services, company: string, tally: FakeTally, method: 'Manual' | 'Automatic') {
  for (const name of new Set([...Object.values(defaultMapping(company).voucherTypes as Record<string, string>), 'Receipt', 'Contra'])) {
    const series = [{ name: 'Default', method, preventDuplicates: true }];
    await s.prisma.tallyVoucherType.upsert({
      where: { companyId_nameKey: { companyId: company, nameKey: name.toLowerCase() } },
      create: { companyId: company, nameKey: name.toLowerCase(), name, parent: null, series, unsafe: null, runId: randomUUID(), seenAt: new Date() },
      update: { series, unsafe: null },
    });
    tally.methods.set(name.toLowerCase(), method);
  }
}

export async function hello(s: Services, company: string, tally: FakeTally, clientId = CLIENT, body: Record<string, unknown> = {}) {
  return s.connector.hello(
    { ...connectorOf(clientId), companies: [company] },
    { connectorVersion: '0.2.0', instanceId: INSTANCE, previousInstanceId: null, tally: { product: 'FAKE', reachable: true, backup: false, trouble: null, circuit: { state: 'CLOSED', since: null }, companies: [{ name: tally.company, guid: null, open: true }] }, journal: { inFlight: null, reportFailing: null, pending: 0, oldestPendingAt: null }, ...body } as any,
  );
}

/** A hello of a connector that asks for witnesses, and names every export it has on. */
export const helloWitness = (s: Services, company: string, tally: FakeTally, clientId = CLIENT) =>
  hello(s, company, tally, clientId, {
    tally: {
      product: 'FAKE', reachable: true, backup: false, trouble: null, companies: [{ name: tally.company, guid: null, open: true }],
      // Every kind, as the connector lists them from 0.2.0 3-2 (index reads always on)
      kinds: ['EXPORT_VOUCHER_BY_REMOTEID', 'EXPORT_VOUCHER_BY_MASTERID', 'EXPORT_VOUCHERS_BY_MASTERIDS', 'EXPORT_VOUCHER_BY_NUMBER', 'EXPORT_VOUCHER_BY_LEDGER', 'EXPORT_MASTER_BY_NAME', 'EXPORT_MASTER_BY_GUID', 'EXPORT_MASTERS', 'EXPORT_VOUCHER_TYPES', 'EXPORT_LIST_BY_TYPE', 'EXPORT_ALTERED_WINDOW', 'WITNESS'],
    },
  });

/** A hello of a 0.2.0 5-5 connector: every kind above and the light reads (masters by change number, one name, one ledger's balance). */
export const helloLight = (s: Services, company: string, tally: FakeTally, clientId = CLIENT) =>
  hello(s, company, tally, clientId, {
    tally: {
      product: 'FAKE', reachable: true, backup: false, trouble: null, companies: [{ name: tally.company, guid: null, open: true }],
      kinds: ['EXPORT_VOUCHER_BY_REMOTEID', 'EXPORT_VOUCHER_BY_MASTERID', 'EXPORT_VOUCHERS_BY_MASTERIDS', 'EXPORT_VOUCHER_BY_NUMBER', 'EXPORT_VOUCHER_BY_LEDGER', 'EXPORT_VOUCHER_BY_TYPE', 'EXPORT_MASTER_BY_NAME', 'EXPORT_MASTER_BY_GUID', 'EXPORT_MASTERS', 'EXPORT_MASTERS_ALTERED', 'EXPORT_LEDGER_BALANCE', 'EXPORT_OPEN_BILLS', 'EXPORT_VOUCHER_TYPES', 'EXPORT_LIST_BY_TYPE', 'EXPORT_ALTERED_WINDOW', 'WITNESS'],
    },
  });

export async function heard(s: Services, company: string, tally: FakeTally, clientId = CLIENT, at = new Date()) {
  return s.connector.counters({ ...connectorOf(clientId), companies: [company] }, { at: at.toISOString(), companies: [{ companyId: company, altVchId: tally.alter, altMstId: tally.masterAlter, open: true }], journal: { pending: 0, oldestPendingAt: null }, circuit: { state: 'CLOSED', since: null } } as any);
}

export const connOf = (s: Services, company: string) => s.prisma.tallyConnection.findFirst({ where: { companyId: company, status: 'ACTIVE' } });

/** One job through the connector and Tally, with no crash. Its state, or null when nothing could go. */
export async function step(s: Services, company: string, tally: FakeTally, clientId = CLIENT): Promise<string | null> {
  const connector = connectorOf(clientId);
  const job: any = await s.connector.lease(connector, company, { companies: [company], waitSeconds: 0 }, '0.2.0', INSTANCE);
  if (!job) return null;
  let cur: any = job;
  // The change counter of the list asked straight before each request, as the connector says it and sends by it
  const counter = () => (job.lane === 'MASTER' ? tally.masterAlter : tally.alter);
  for (let i = 0; i < 12; i++) {
    const seen = counter();
    const answer = cur.step === 'IMPORT' && cur.expectCounter != null && cur.expectCounter !== seen ? { outcome: 'MOVED', company: tally.company } : tally.answer(cur.step, cur.request);
    const ans: any = await s.connector.result(connector, company, job.jobId, { attemptId: cur.attemptId, step: cur.step, ...answer, ...(cur.step === 'LOOKUP' ? { counter: seen } : {}) } as any);
    if (!ans.next) return ans.jobState;
    cur = ans.next;
    tally.between?.(cur.step);
  }
  return 'SENDING';
}

export async function drain(s: Services, company: string, tally: FakeTally, clientId = CLIENT, max = 500) {
  for (let i = 0; i < max; i++) if (!(await step(s, company, tally, clientId))) return;
}

/** Every waiting export made and uploaded, `rowsPerPart` vouchers a part, until none is left; the pull worked. */
export async function serveReads(s: Services, company: string, tally: FakeTally, clientId = CLIENT, opts: { rowsPerPart?: number; only?: (r: any) => boolean; rounds?: number } = {}) {
  const connector = connectorOf(clientId);
  for (let round = 0; round < (opts.rounds ?? 200); round++) {
    const { requests } = (await s.connector.readRequests(connector, company, 20)) as { requests: any[] };
    const todo = requests.filter((r) => !opts.only || opts.only(r));
    if (!todo.length) {
      const c = await connOf(s, company);
      if (c) await s.pull.work(c);
      if (!(await s.prisma.tallyReadRequest.count({ where: { companyId: company, state: 'PENDING' } }))) return;
      continue;
    }
    for (const r of todo) await serve(s, company, tally, r, clientId, opts.rowsPerPart);
  }
}

export async function serve(s: Services, company: string, tally: FakeTally, r: any, clientId = CLIENT, rowsPerPart = Number.MAX_SAFE_INTEGER, ms = 5) {
  const parts = tally.partsFor(r.kind, r.params, rowsPerPart);
  for (let i = 0; i < parts.length; i++) {
    const last = i === parts.length - 1;
    await s.connector.upload(connectorOf(clientId), company, { requestId: r.requestId, exportId: r.exportId, part: i + 1, parts: last ? i + 1 : null, last, ms, sha256: sha(parts[i]), xml: parts[i], company: tally.company } as any);
  }
  await s.reads.process(r.requestId);
}
