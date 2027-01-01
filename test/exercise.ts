// tally-sync-service: the demo's a5.test.ts cases for Stage 1 (queue, retries, needs-a-person, never twice, every document
// type, arithmetic, two companies, who sees what, bills across godowns, entries and edits made directly in Tally, the nightly
// check, the findings from the browser test) plus the external app guard (plan 5A) and the customer group write-back.
// A real PostgreSQL (the services' own statements run as they are), fake owner views, fake Redis and a small fake Tally
// (test/fakes.ts). Each case has databases of its own, emptied before it, on the server SYNC_TEST_ADMIN_URL names: a throwaway
// postgres:18-alpine, used for nothing else. Run it with `npm run test:exercise`.
//
// Stage 3 bring-in is at the end: every kind, every refusal, resume after a partial failure, never queued back, and the check
// that a dry run calls nobody's apply (fake owner routes). Not ported here: Scenario 23, the golden checks,
// and the browser findings about the demo's stand-in Tally screens (numbering and labels of the simulator, which the ERP
// does not have).
import * as assert from 'assert';
import { spawnSync } from 'child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'fs';
import { readExport, readImportReply } from '../src/modules/tally/domain/tally-reply';
import { tmpdir } from 'os';
import { join } from 'path';
import { createHash, generateKeyPairSync, randomUUID } from 'crypto';
import * as jwt from 'jsonwebtoken';
import type { PrismaClient } from '@prisma/client';
import { clientOf, dropDatabases, emptyDatabase, makeDatabase, urlOf } from './db';
import { ensureTemplates } from '../src/modules/tally/pull/read-templates';
import { checkTransitions } from './transitions';
import { FakeReaders, FakeRedis, PRICE_LEVELS, priceLevelRows } from './fakes';
import { FakeTally } from './fake-tally';
import { businessDateOf } from '../src/common/utils/date.util';
import { lineAmounts, orderTotals } from '../src/modules/tally/domain/calc';
import { defaultMapping, Names, resolveUnit, SALES_SERIES, spellingByKey, unitsFromTally, UNCHECKED_RENAME } from '../src/modules/tally/domain/mapping';
import { parseRef, parseWait, refOf, TallyProblem, TallyWait, TypeNotRead, waitEntry } from '../src/modules/tally/domain/rules';
import type { Book } from '../src/modules/tally/domain/types';
import * as V from '../src/modules/tally/domain/vouchers';
import { LEDGER_LISTS, filled, kids, num, parseVoucher, parseXml, plainLines, val, voucherBalance, voucherKey } from '../src/modules/tally/domain/xml';
import { OwnerReaderService } from '../src/modules/tally/sources/owner-reader.service';
import { MappingService } from '../src/modules/tally/mapping/mapping.service';
import { openedBills, QueueService, setAgainstText } from '../src/modules/tally/queue/queue.service';
import { numberedMessage, outcomeMessage, outcomeOf, OutcomesService } from '../src/modules/tally/outcomes/outcomes.service';
import { renameWaitMinutes, ScanService } from '../src/modules/tally/queue/scan.service';
import { ConnectionsService } from '../src/modules/tally/connections/connections.service';
import { ConnectionsAdminService } from '../src/modules/tally/connections/connections-admin.service';
import { TallyAuditService } from '../src/modules/tally/audit/tally-audit.service';
import { ConsoleReadService, writeChunk } from '../src/modules/tally/console/console-read.service';
import { EventEmitter } from 'events';
import { ConsoleActionsService } from '../src/modules/tally/console/console-actions.service';
import { NightlyService } from '../src/modules/tally/console/nightly.service';
import { ConnectorService } from '../src/modules/tally/connector/connector.service';
import { DifferencesService } from '../src/modules/tally/console/differences.service';
import { diffView } from '../src/modules/tally/console/presenters';
import { ReconcileService } from '../src/modules/tally/reads/reconcile.service';
import { ReadsService } from '../src/modules/tally/reads/reads.service';
import { LedgerBalancesService } from '../src/modules/tally/reads/ledger-balances.service';
import { GroupWriteBackService } from '../src/modules/tally/writeback/group-write-back.service';
import { CustomerGroupClient } from '../src/infrastructure/clients/customer-group.client';
import type { OwnerAnswer } from '../src/infrastructure/clients/owner-commands.client';
import { BringInService } from '../src/modules/tally/bring-in/bring-in.service';
import type { ParsedVoucher } from '../src/modules/tally/domain/xml';
import { ServiceUnavailableException } from '@nestjs/common';
import { causeKey, CauseTally, nightCheckFrom, readLightRows, readMasterList, readVouchers, readVoucherTypes, sameVoucher, unsafeSeries, numberingOf, numberDiffs, isStatutory } from '../src/modules/tally/domain/reconcile';
import { BringInRefused, kindOf, noDocumentReason, planBringIn } from '../src/modules/tally/domain/bring-in';
import { documentsOf, TallyEventsConsumer } from '../src/modules/tally/queue/events.consumer';
import { AlertsService } from '../src/modules/tally/alerts/alerts.service';
import { CountersService } from '../src/modules/tally/pull/counters.service';
import { DayTotalsService } from '../src/modules/tally/pull/day-totals.service';
import { EffectsService } from '../src/modules/tally/pull/effects.service';
import { PullService } from '../src/modules/tally/pull/pull.service';
import { PullRequestsService } from '../src/modules/tally/pull/requests.service';
import { NameFixesService } from '../src/modules/tally/console/name-fixes.service';
import { WakeService } from '../src/modules/tally/queue/wake.service';
import { OutboxService } from '../src/infrastructure/messaging/outbox.service';
import type { RequestConnector } from '../src/common/guards/external-auth.guard';
import { seedId } from '../prisma/seed-ids';
import { TALLY_NUMBER_EVENTS } from '../src/common/constants/business.constants';
import { auditNumberGaps, fyStart, gapText } from '../src/modules/tally/pull/number-gaps';
import * as Gaps44 from '../src/modules/tally/pull/number-gaps';
import * as Bills44 from '../src/modules/tally/reads/opening-bills';
import { billClosingOf, billDateOf, readLedgerBalance, readOpenBills } from '../src/modules/tally/domain/reconcile';
/** A test row's id by its readable name (D2-22b: ids are uuid columns): the same name gives the same id. */
const TIDS = new Map<string, string>();
const tid = (name: string): string => {
  const id = seedId(`test:${name}`);
  TIDS.set(id, name);
  return id;
};
/** A voucher with every test id back to its readable name: the golden hashes recorded before D2-22b still prove the bytes. */
const readable = (xml: string): string => [...TIDS].reduce((s, [id, name]) => s.split(id).join(name), xml);

// ---------------------------------------------------------------------------
// A tiny runner
// ---------------------------------------------------------------------------

let passed = 0;
const failures: string[] = [];
function expect(cond: unknown, what: string) {
  if (cond) passed++;
  else failures.push(what);
}
async function throws(fn: () => Promise<unknown> | unknown, code: string, what: string) {
  try {
    await fn();
    failures.push(`${what}: did not throw ${code}`);
  } catch (e: any) {
    const got = e?.response?.error ?? e?.code;
    expect(got === code, `${what}: threw ${got ?? e?.message}, expected ${code}`);
  }
}
const cases: [string, () => Promise<void>][] = [];
const it = (name: string, fn: () => Promise<void>) => cases.push([name, fn]);

// ---------------------------------------------------------------------------
// The world: one CTL book, the owners' views, and a fake Tally
// ---------------------------------------------------------------------------

const HOUR = 3_600_000;
const DAY = 24 * HOUR;
/** The business date of an instant (the date module, P9). */
const ist = (d: Date) => businessDateOf(d);
const ADMIN = { id: tid('usr-arun'), code: 'ARUN', name: 'Arun', email: '', roleId: tid('r'), roleCode: 'ADMIN', roleName: 'Admin', permissions: ['*'], sessionId: 's', companies: ['CTL', 'FS'] };
const CONNECTOR: RequestConnector = { clientId: '0190a6b2-0000-7000-8000-0123456789ab', clientType: 'TALLY_CONNECTOR', companies: ['CTL', 'FS'], permissions: ['tally_connector:jobs', 'tally_connector:upload', 'tally_connector:status'], jti: 'j' };
/** The connector's process, as its hello and its lease name it (required from 0.2.0 3-2). */
const INSTANCE = '0190a6b2-0000-7000-8000-00000000a001';
/** Never inside office hours, so no case depends on the time of day it runs at; the budget has its own suite (test:sync-db). */
const config = { get: (k: string, d?: string) => (k === 'TALLY_OFFICE_HOURS' ? '00:00-00:00' : d) } as any;

// One database per world of a case, emptied before it is used
const databases: PrismaClient[] = [];
const names: string[] = [];
let inUse = 0;
async function nextDatabase(): Promise<any> {
  const i = inUse++;
  if (!databases[i]) databases[i] = clientOf((names[i] = await makeDatabase(`ex${i}_${process.pid}`, { probe: true })));
  await emptyDatabase(databases[i]);
  // The read templates with their T0 timings, as the service's start-up writes them (0.2.0 step 5-4)
  await ensureTemplates(databases[i] as any);
  // A case may put its own function over the client's (watchLock): a plain object in front of it keeps that to the case
  const client: any = databases[i];
  const own = new Map<string | symbol, unknown>();
  return new Proxy({}, {
    get: (_t, k) => {
      if (own.has(k)) return own.get(k);
      const v = client[k];
      return typeof v === 'function' ? v.bind(client) : v;
    },
    set: (_t, k, v) => (own.set(k, v), true),
  }) as PrismaClient;
}


interface World {
  prisma: any;
  readers: FakeReaders;
  tally: FakeTally;
  owners: OwnerReaderService;
  queue: QueueService;
  scan: ScanService;
  read: ConsoleReadService;
  actions: ConsoleActionsService;
  admin: ConnectionsAdminService;
  connector: ConnectorService;
  nightly: NightlyService;
  reads: ReadsService;
  differences: DifferencesService;
  bringIns: BringInService;
  ownerCalls: FakeOwnerCommands;
  writeBack: GroupWriteBackService;
  pull: PullService;
  fixes: NameFixesService;
  requests: PullRequestsService;
  now: Date;
}

async function world(company = 'CTL'): Promise<World> {
  const prisma = await nextDatabase();
  const readers = new FakeReaders();
  const now = new Date();
  const old = new Date(now.getTime() - 3 * DAY);
  readers.set('v_system_settings', [{ company_id: company, office_cash_ledger: 'CASH IN HAND - OFFICE', md_cash_ledger: 'CASH TAKEN BY MD', company_state_code: '32' }]);
  readers.set('v_tally_sales_ledgers', [{ company_id: company, discount_ledger: company === 'FS' ? 'DISCOUNT ALLOWED' : 'Trade Discount', freight_ledger: company === 'FS' ? 'PACKING AND FORWARDING' : 'CARRIAGE OUTWARDS' }]);
  readers.set('v_price_levels', priceLevelRows(company));
  // Another name on purpose: a pairing with no name typed takes the one under Names, never the company master's (16 Dec 2026)
  readers.set('v_company_master', [{ company_id: company, tally_name: 'Not the Tally company' }]);
  readers.set('v_tally_godowns', [
    { company_id: company, godown_id: tid('gdn-chk'), code: 'CHK', name: 'Chackai', tally_posting: 'MAIN_LOCATION', is_active: true },
    { company_id: company, godown_id: tid('gdn-wm'), code: 'WM', name: 'World Market', tally_posting: 'WM_ITEMS', is_active: true },
  ]);
  readers.set('v_tally_banks', [
    { company_id: company, bank_id: tid('bank-1'), name: 'HDFC 50100234561234', tally_name: 'HDFC BANK', active: true },
    { company_id: company, bank_id: tid('bank-2'), name: 'SBI 30200011112222', tally_name: 'SBI CURRENT', active: true },
  ]);
  readers.set('v_tally_expense_heads', [{ company_id: company, head_id: tid('head-1'), name: 'Tea and snacks', tally_name: 'STAFF WELFARE', group: 'Indirect Expenses', active: true }]);
  readers.set('v_tally_customers', [customer(tid('cust-1'), 'Hotel Sea Pearl', old, company)]);
  readers.set('v_tally_suppliers', [{ company_id: company, supplier_id: tid('sup-1'), code: 'S1', name: 'Kerala Traders', tally_name: null, gstin: '32AAAAA0000A1Z5', state_code: '32', address: 'Kochi', payment_terms_days: 30, sister_company: null, at: old, key: 'k1' }]);
  readers.set('v_tally_items', [item(tid('item-1'), 'Sugar 1kg', 'Kg', 5, old, company), item(tid('item-2'), 'Mango Juice', 'Nos', 12, old, company)]);
  for (const v of ['v_tally_sales', 'v_tally_sales_lines', 'v_tally_invoice_documents', 'v_tally_eway_bills', 'v_tally_receipts', 'v_tally_receipt_allocations', 'v_tally_receipt_tenders']) readers.set(v, []);
  // The nightly check's app side: a customer with nothing owed, and 10 kg of sugar at Chackai, as Tally holds them too
  readers.set('v_tally_customer_balances', [{ company_id: company, customer_id: tid('cust-1'), current_outstanding: 0, sister_company: null }]);
  readers.set('v_tally_supplier_balances', [{ company_id: company, supplier_id: tid('sup-1'), pending: 0, sister_company: null }]);
  readers.set('v_tally_item_quantities', [{ company_id: company, item_id: tid('item-1'), godown_id: tid('gdn-chk'), qty_physical: 10 }]);
  // auth's staff directory: who did what on the console
  readers.set('v_staff_directory', [{ user_id: tid('usr-arun'), name: 'Arun' }]);
  // auth's view of the external app paired below (0.2.0 step 3-4)
  readers.set('v_tally_external_apps', [{ client_id: CONNECTOR.clientId, type: 'TALLY_CONNECTOR', name: 'Tally PC', status: 'ACTIVE', companies: ['CTL', 'FS'], active_keys: 1 }]);

  const owners = new OwnerReaderService(readers as any);
  const mapping = new MappingService(owners);
  const reconcile = new ReconcileService(new EffectsService());
  const queue = new QueueService(owners, mapping, reconcile, new OutcomesService(new OutboxService()));
  const connections = new ConnectionsService(prisma as any);
  const audit = new TallyAuditService();
  const alerts = new AlertsService(new OutboxService());
  const requests = new PullRequestsService(config, alerts);
  const totals = new DayTotalsService();
  const nightly = new NightlyService(prisma as any, connections, audit, reconcile, owners, mapping, requests, totals, queue, alerts, config);
  const pull = new PullService(prisma as any, reconcile, requests, nightly);
  const counters = new CountersService(prisma as any, requests, nightly, alerts);
  const reads = new ReadsService(prisma as any, connections, reconcile, nightly, queue, mapping, requests, pull, counters, new LedgerBalancesService(prisma as any, connections, requests, owners, mapping, audit));
  const wake = new WakeService(prisma as any, { getClient: () => undefined } as any);
  const writeBack = new GroupWriteBackService(prisma as any, new CustomerGroupClient(config));
  const scan = new ScanService(config, prisma as any, owners, queue, nightly, reads, writeBack, alerts);
  const read = new ConsoleReadService(prisma as any, connections, mapping, owners, queue, reconcile);
  const fixes = new NameFixesService(prisma as any, connections, queue, audit);
  const actions = new ConsoleActionsService(prisma as any, connections, mapping, queue, owners, audit, read, scan);
  const admin = new ConnectionsAdminService(prisma as any, connections, mapping, owners, audit, requests);
  const connector = new ConnectorService(prisma as any, queue, mapping, config, reads, writeBack, reconcile, counters, requests, alerts, wake, new OutcomesService(new OutboxService()));
  const ownerCalls = new FakeOwnerCommands();
  const bringIns = new BringInService(prisma as any, connections, mapping, owners, queue, audit, ownerCalls as any);
  const differences = new DifferencesService(prisma as any, queue, owners, audit, bringIns, reconcile);
  const tally = new FakeTally();
  tally.company = defaultMapping(company).tallyCompany;
  tally.openingStock.set('Sugar 1kg', 10);
  const w: World = { prisma, readers, tally, owners, queue, scan, read, actions, admin, connector, nightly, reads, differences, bringIns, ownerCalls, writeBack, pull, fixes, requests, now };

  // Paired yesterday's start; the connector talks to the fake Tally
  const paired = await admin.create(company, ADMIN as any, { clientId: CONNECTOR.clientId, mode: 'SIMULATED', syncStart: ist(new Date(now.getTime() - DAY)) });
  assert.strictEqual(paired.tallyCompanyName, defaultMapping(company).tallyCompany);
  await prisma.tallyMapping.update({ where: { companyId: company }, data: { units: [{ name: 'Kg', decimals: 3 }, { name: 'Nos', decimals: company === 'FS' ? 2 : 3 }], tenderBanks: { UPI: tid('bank-1'), BANK: tid('bank-1'), CARD: tid('bank-1'), CHEQUE: tid('bank-1') } } });
  // The cases before step 3 send the app's number: their voucher types are Manual in Tally (a type Tally numbers: tallyNumbers)
  await numberingIs(w, company, 'Manual');
  await hello(w, company);
  // The names and voucher types asked for at pairing are answered with nothing in most cases: out of the way, so a case sees its own
  // reads. The counters are heard first at what the fake Tally starts from
  await prisma.tallyReadRequest.deleteMany({ where: { companyId: company } });
  await prisma.tallyPullCursor.updateMany({ where: { companyId: company }, data: { state: 'IDLE', runId: null, lastAt: new Date() } });
  await heard(w, company);
  return w;
}

/** Every voucher type of the book numbered so in Tally, as its types read saved it, and the fake Tally numbering the same way. */
async function numberingIs(w: World, company: string, method: 'Manual' | 'Automatic', only?: string[]) {
  const names = [...new Set([...Object.values(defaultMapping(company).voucherTypes as Record<string, string>), 'Receipt', 'Contra'])].filter((n) => !only || only.includes(n));
  for (const name of names) {
    const series = [{ name: 'Default', method, preventDuplicates: true }];
    await w.prisma.tallyVoucherType.upsert({
      where: { companyId_nameKey: { companyId: company, nameKey: name.toLowerCase() } },
      create: { companyId: company, nameKey: name.toLowerCase(), name, parent: null, series, unsafe: null, runId: randomUUID(), seenAt: new Date() },
      update: { series, unsafe: null },
    });
    w.tally.methods.set(name.toLowerCase(), method);
  }
}

function customer(id: string, name: string, at: Date, company = 'CTL', extra: Record<string, unknown> = {}) {
  return { company_id: company, customer_id: id, code: id, name, tally_name: null, tally_group: 'LEKHA', tally_group_pending: null, channel: 'RETAIL', default_price_level: 'CASH_AND_CARRY', sister_company: null, gstin: null, state_code: '32', pincode: '695001', address: 'Trivandrum', credit_days: 15, at, key: 'LEKHA', credit_cycle: null, ...extra };
}
function item(id: string, name: string, uom: string, gst: number, at: Date, company = 'CTL', extra: Record<string, unknown> = {}) {
  return { company_id: company, item_id: id, sku: id, name, tally_name: null, wm_tally_name: null, wm_link: null, brand: 'CHOICE', category: null, primary_uom: uom, uom_precision: 3, hsn_code: '1701', gst_rate: gst, at, ready: true, key: '', ...extra };
}

/** What the connector says of Tally's counters: the change number the fake Tally has got to. */
async function heard(w: World, company = 'CTL') {
  await w.connector.counters({ ...CONNECTOR, companies: [company] }, { at: new Date().toISOString(), companies: [{ companyId: company, altVchId: w.tally.alter, altMstId: w.tally.masterAlter, open: true }] } as any);
}

async function hello(w: World, company = 'CTL', reachable = true) {
  await w.connector.hello({ ...CONNECTOR, companies: [company] }, { connectorVersion: '0.2.0', instanceId: INSTANCE, previousInstanceId: null, journal: { inFlight: null, reportFailing: null }, tally: { trouble: null, product: 'FAKE', reachable, backup: false, companies: [{ name: defaultMapping(company).tallyCompany, guid: null, open: true }] } } as any);
}

let saleNo = 5;
/** A counter sale with its invoice, compliance document and cash receipt, as the owners' views show them. */
function addSale(w: World, opts: { at?: Date; qty?: number; price?: number; ready?: boolean; no?: number; series?: string; company?: string; receipt?: boolean; mode?: string; customer?: string } = {}) {
  const company = opts.company ?? 'CTL';
  const at = opts.at ?? new Date(w.now.getTime() - HOUR);
  const n = opts.no ?? saleNo++;
  const series = opts.series ?? (company === 'FS' ? 'FR' : 'CR');
  const docNo = `${series}-${String(n).padStart(5, '0')}/26-27`;
  const id = randomUUID();
  const qty = opts.qty ?? 2;
  const price = opts.price ?? 52.5;
  const line = lineAmounts(qty, price, 5, false);
  const t = orderTotals([line]);
  const ready = opts.ready ?? true;
  w.readers.add('v_tally_sales', {
    company_id: company, doc_id: id, order_no: `SO-${n}`, doc_no: ready ? docNo : null, at: ready ? at : null, invoice_date: ready ? ist(at) : null, ready, cancelled: false, revoked_at: null,
    status: 'COMPLETED_COUNTER', released_at: at, channel: 'RETAIL', series_prefix: series, price_level: 'CASH_AND_CARRY', customer_id: opts.customer ?? tid('cust-1'), customer_name: 'Hotel Sea Pearl',
    customer_gstin: null, sister_company: null, place_of_supply: '32', is_inter_state: false, delivery_required: false, credit_amount: 0, subtotal: t.subtotal, cgst_amount: t.cgstAmount,
    sgst_amount: t.sgstAmount, igst_amount: 0, extra_charges: 0, discount_amount: 0, round_off: t.roundOff, grand_total: t.grandTotal, due_date: null,
  });
  w.readers.add('v_tally_sales_lines', { company_id: company, doc_id: id, line_id: tid(`${id}-1`), item_id: tid('item-1'), sku: tid('item-1'), item_name: 'Sugar 1kg', uom: 'Kg', hsn_code: '1701', godown_id: tid('gdn-chk'), requested_qty: qty, verified_qty: qty, unit_price: price, gst_rate: 5, taxable_amount: line.taxableAmount, cgst_amount: line.cgstAmount, sgst_amount: line.sgstAmount, igst_amount: 0, line_total: line.lineTotal });
  if (ready) w.readers.add('v_tally_invoice_documents', { company_id: company, order_id: id, document_id: tid(`doc-${id}`), doc_no: docNo, series_key: series, fy: '26-27', series_no: n, invoice_date: ist(at), invoiced_at: at, einvoice_status: 'NOT_APPLICABLE', irn: null, ack_no: null, ack_date: null, signed_qr: null, is_sandbox: false, cancelled_at: null, key: '||' });
  // What the sale did in the app: the stock left, and without a receipt the customer owes the total
  const stockRow = w.readers.views.get('v_tally_item_quantities')?.find((r) => r.item_id === tid('item-1') && r.godown_id === tid('gdn-chk'));
  if (stockRow) stockRow.qty_physical = Math.round((stockRow.qty_physical - qty) * 1000) / 1000;
  const owed = w.readers.views.get('v_tally_customer_balances')?.find((r) => r.customer_id === (opts.customer ?? tid('cust-1')));
  if (owed && opts.receipt === false) owed.current_outstanding = Math.round((owed.current_outstanding + t.grandTotal) * 100) / 100;
  let receiptId: string | null = null;
  if (opts.receipt !== false) {
    receiptId = randomUUID();
    w.readers.add('v_tally_receipts', { company_id: company, doc_id: receiptId, doc_no: `RCT-${n}`, customer_id: opts.customer ?? tid('cust-1'), order_id: id, context: 'COUNTER', total: t.grandTotal, at: new Date(at.getTime() - 60_000), ready: true, key: '' });
    w.readers.add('v_tally_receipt_tenders', { doc_id: receiptId, component_id: tid(`${receiptId}-1`), mode: opts.mode ?? 'CASH', amount: t.grandTotal, reference: opts.mode && opts.mode !== 'CASH' ? 'UTR1' : null, bank_name: null, cheque_date: null });
  }
  return { id, docNo, receiptId, total: t.grandTotal };
}

const conn = async (w: World, company = 'CTL') => (await w.prisma.tallyConnection.findFirst({ where: { companyId: company, status: 'ACTIVE' } })) as any;
const scanNow = async (w: World, kind: 'SCAN' | 'SWEEP' = 'SCAN', company = 'CTL') => w.scan.round(await conn(w, company), kind, new Date());
/** A download read to the end, as the socket would get it. */
const xmlText = async (d: { chunks: AsyncGenerator<string> }) => {
  let out = '';
  for await (const c of d.chunks) out += c;
  return out;
};
/** The same content whatever the order of its keys: jsonb keeps its own. */
const canonical = (v: any): any => (Array.isArray(v) ? v.map(canonical) : v && typeof v === 'object' ? Object.fromEntries(Object.keys(v).sort().map((k) => [k, canonical(v[k])])) : v);
const sameJson = (a: unknown, b: unknown) => JSON.stringify(canonical(a)) === JSON.stringify(canonical(b));
const jobsOf = (w: World, ref: string) => w.prisma.tallyJob.findMany({ where: { ref }, orderBy: { seq: 'asc' } }) as Promise<any[]>;
const jobOf = async (w: World, ref: string) => (await jobsOf(w, ref)).filter((j) => j.state !== 'SUPERSEDED').pop() ?? (await jobsOf(w, ref)).pop();
/** Due now: the backoff wait is skipped, as the demo's tests skip time. */
const skipBackoff = (w: World) => w.prisma.tallyJob.updateMany({ where: { nextAttemptAt: { not: null } }, data: { nextAttemptAt: new Date(Date.now() - 1000) } });

/** One job all the way through the connector and the fake Tally. The job's final state, or null when nothing could go. */
async function step(w: World, company = 'CTL'): Promise<string | null> {
  const job: any = await w.connector.lease(CONNECTOR, company, { companies: [company], waitSeconds: 0 }, '0.2.0', INSTANCE);
  if (!job) return null;
  let cur = { attemptId: job.attemptId, step: job.step, request: job.request };
  for (let i = 0; i < 6; i++) {
    const res = w.tally.answer(cur.step, cur.request);
    const ans: any = await w.connector.result(CONNECTOR, company, job.jobId, { attemptId: cur.attemptId, step: cur.step, ...res });
    if (!ans.next) return ans.jobState;
    cur = ans.next;
  }
  return 'SENDING';
}
async function drain(w: World, company = 'CTL', max = 50) {
  for (let i = 0; i < max; i++) if (!(await step(w, company))) return;
}

// A book for the pure builder cases
function book(company = 'CTL', extra: Partial<Book> = {}): Book {
  const old = new Date(Date.now() - 3 * DAY);
  return {
    companyId: company, mode: 'SIMULATED', mapping: { ...defaultMapping(company), units: [{ name: 'Kg', decimals: 3 }, { name: 'Nos', decimals: 3 }], tenderBanks: { UPI: tid('bank-1'), BANK: tid('bank-1'), CARD: tid('bank-1'), CHEQUE: tid('bank-1') } },
    settings: { officeCashLedger: 'CASH IN HAND - OFFICE', mdCashLedger: 'CASH TAKEN BY MD', discountLedger: 'Trade Discount', freightLedger: 'CARRIAGE OUTWARDS', companyStateCode: '32' },
    overrides: [],
    customers: new Map([[tid('cust-1'), customer(tid('cust-1'), 'Hotel Sea Pearl', old, company) as any]]),
    suppliers: new Map([[tid('sup-1'), { company_id: company, supplier_id: tid('sup-1'), code: 'S1', name: 'Kerala Traders', tally_name: null, gstin: '32AAAAA0000A1Z5', state_code: '32', address: 'Kochi', payment_terms_days: 30, sister_company: null, at: old, key: 'k' }]]),
    items: new Map([[tid('item-1'), item(tid('item-1'), 'Sugar 1kg', 'Kg', 5, old, company) as any], [tid('item-2'), item(tid('item-2'), 'Mango Juice', 'Nos', 12, old, company) as any]]),
    godowns: new Map([
      [tid('gdn-chk'), { company_id: company, godown_id: tid('gdn-chk'), code: 'CHK', name: 'Chackai', tally_posting: 'MAIN_LOCATION', is_active: true }],
      [tid('gdn-wm'), { company_id: company, godown_id: tid('gdn-wm'), code: 'WM', name: 'World Market', tally_posting: 'WM_ITEMS', is_active: true }],
    ]),
    banks: new Map([[tid('bank-1'), { company_id: company, bank_id: tid('bank-1'), name: 'HDFC 1234', tally_name: 'HDFC BANK', active: true }], [tid('bank-2'), { company_id: company, bank_id: tid('bank-2'), name: 'SBI 2222', tally_name: 'SBI CURRENT', active: true }]]),
    priceLevels: new Map(PRICE_LEVELS),
    heads: new Map([[tid('head-1'), { company_id: company, head_id: tid('head-1'), name: 'Tea and snacks', tally_name: 'STAFF WELFARE', group: null, active: true }]]),
    today: ist(new Date()),
    // The cases before step 3 send the app's number: every type Manual in Tally. Types Tally numbers: { numbering: numberedBy(company, 'TALLY') }
    numbering: numberedBy(company, 'ERP'),
    ...extra,
  };
}
const balanced = (xml: string) => voucherBalance(parseXml(xml)) === 0;
/** Every voucher type of the book read from Tally as numbered by the app (Manual) or by Tally. */
function numberedBy(company: string, by: 'ERP' | 'TALLY'): Map<string, 'ERP' | 'TALLY'> {
  return new Map([...Object.values(defaultMapping(company).voucherTypes as Record<string, string>), 'Receipt', 'Contra'].map((n) => [n.toLowerCase(), by]));
}
const at = new Date(Date.now() - HOUR);

// ---------------------------------------------------------------------------
// Queue
// ---------------------------------------------------------------------------

it('a document after the sync start gets its job; history before it gets none, and its chip says it is not sent', async () => {
  const w = await world();
  const oldSale = addSale(w, { at: new Date(w.now.getTime() - 3 * DAY), receipt: false });
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  expect(!(await jobOf(w, refOf('CTL', 'SALES', oldSale.id))), 'history is not queued');
  const j = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  expect(j && j.state === 'QUEUED' && j.action === 'CREATE' && j.lane === 'VOUCHER', 'new sale queued as a CREATE voucher');
  expect(j?.payloadXml.includes(`REMOTEID="${refOf('CTL', 'SALES', sale.id)}"`) && j.docNo === sale.docNo, 'payload names the ERP reference and the invoice number');
  const chips = await w.read.chips('CTL', `${refOf('CTL', 'SALES', oldSale.id)},${refOf('CTL', 'SALES', sale.id)}`);
  const old = chips[refOf('CTL', 'SALES', oldSale.id)];
  expect(old?.label === 'Not sent to Tally: before the sync start' && old.notSent === true && chips[refOf('CTL', 'SALES', sale.id)]?.label === 'Queued', `the old sale is said not sent, the new one queued (${JSON.stringify(chips)})`);
  for (const c of Object.values(chips)) expect(Object.keys(c).every((k) => ['label', 'tone', 'notSent'].includes(k)), 'a chip carries a word, never a value');
  // Not made ready yet, or an id nobody has: nothing is known to say
  const open = addSale(w, { no: 9, at: new Date(w.now.getTime() - 3 * DAY), receipt: false });
  (w.readers.views.get('v_tally_sales') ?? []).find((r: any) => r.doc_id === open.id)!.ready = false;
  expect(!Object.keys(await w.read.chips('CTL', `${refOf('CTL', 'SALES', open.id)},${refOf('CTL', 'SALES', tid('nobody'))},${refOf('CTL', 'LEDGER_CUSTOMER', tid('cust-1'))}`)).length, 'no chip for a sale not invoiced, an unknown one, or a ledger');
});

it('a counter receipt minted before its invoice waits, held, and is built when the invoice exists', async () => {
  const w = await world();
  const sale = addSale(w, { ready: false });
  await scanNow(w);
  const r = await jobOf(w, refOf('CTL', 'RECEIPT', sale.receiptId!));
  expect(r?.state === 'HELD' && r.payloadXml === '' && /Waits for the invoice/.test(r.heldReason ?? ''), 'receipt held, never an error');
  // The release finishes: the invoice is stamped
  const row = w.readers.views.get('v_tally_sales')!.find((x) => x.doc_id === sale.id)!;
  Object.assign(row, { doc_no: 'CR-00099/26-27', at: new Date(w.now.getTime() - 30 * 60_000), invoice_date: ist(w.now), ready: true });
  w.readers.add('v_tally_invoice_documents', { company_id: 'CTL', order_id: sale.id, document_id: tid('d99'), doc_no: 'CR-00099/26-27', series_key: 'CR', fy: '26-27', series_no: 99, invoice_date: ist(row.at), invoiced_at: row.at, is_sandbox: false, key: '||', irn: null });
  await scanNow(w);
  const s = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  const r2 = await jobOf(w, refOf('CTL', 'RECEIPT', sale.receiptId!));
  expect(s && r2.payloadXml.includes('CR-00099/26-27') && r2.dependsOn.includes(s.id), 'receipt rebuilt with its bill and waits for the sale');
  expect(r2.state === 'HELD' && /Waits for CR-00099/.test(r2.heldReason ?? ''), 'held behind its invoice');
});

it('D-N10: a sale cancelled before its CREATE left is withdrawn: no cancel is made, nothing is leased, and its receipt waits for a person', async () => {
  const w = await world();
  const sale = addSale(w);
  await scanNow(w);
  expect((await jobOf(w, refOf('CTL', 'SALES', sale.id)))?.state === 'QUEUED', 'queued');
  Object.assign(w.readers.views.get('v_tally_sales')!.find((x) => x.doc_id === sale.id)!, { cancelled: true });
  await scanNow(w);
  const jobs = await jobsOf(w, refOf('CTL', 'SALES', sale.id));
  expect(jobs.length === 1 && jobs[0].state === 'WITHDRAWN', `withdrawn, no cancel made (${jobs.map((j) => `${j.action}:${j.state}`).join()})`);
  const r = await jobOf(w, refOf('CTL', 'RECEIPT', sale.receiptId!));
  expect(r?.state === 'HELD' && /cancelled before it reached Tally/.test(r.heldReason ?? ''), `its receipt waits for a person (${r?.heldReason})`);
  await scanNow(w);
  expect((await jobsOf(w, refOf('CTL', 'SALES', sale.id))).length === 1, 'nothing more on the next round');
  const leased: any = await w.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  expect(!leased || leased.kind !== 'SALES', 'the withdrawn sale is never leased');
});

it('D-N10: a CREATE whose reply was lost is looked up first; not in Tally and cancelled meanwhile, it and its cancel are withdrawn', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  const job: any = await w.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  expect(job?.kind === 'SALES' && job.step === 'IMPORT', 'leased to be sent');
  // The connector goes quiet before it reports: the import may or may not have reached Tally (it did not: the fake Tally was never asked)
  await w.queue.expireLeases(w.prisma as any, new Date(Date.now() + 10 * 60_000));
  await skipBackoff(w);
  Object.assign(w.readers.views.get('v_tally_sales')!.find((x) => x.doc_id === sale.id)!, { cancelled: true });
  await scanNow(w);
  const before = await jobsOf(w, refOf('CTL', 'SALES', sale.id));
  expect(before.map((j) => `${j.action}:${j.state}`).join() === 'CREATE:QUEUED,CANCEL:HELD', `not withdrawn blind: a cancel waits behind it (${before.map((j) => `${j.action}:${j.state}`).join()})`);
  expect((await step(w)) === 'WITHDRAWN', 'looked up, not there: withdrawn');
  const after = await jobsOf(w, refOf('CTL', 'SALES', sale.id));
  expect(after.every((j) => j.state === 'WITHDRAWN') && w.tally.vouchers.length === 0, `both withdrawn, nothing in Tally (${after.map((j) => `${j.action}:${j.state}`).join()})`);
});

it('D-N5: an owner event queues its document at once, by the round’s own steps, once; the console measures from the document’s time', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false });
  expect((await w.scan.queueNow('CTL', 'SALES', [sale.id, sale.id])) === 1, 'made from the event, no round');
  expect((await w.scan.queueNow('CTL', 'SALES', [sale.id])) === 0 && (await jobsOf(w, refOf('CTL', 'SALES', sale.id))).length === 1, 'a repeat makes nothing');
  expect((await w.scan.queueNow('FS', 'SALES', [sale.id])) === 0 && (await w.scan.queueNow('CTL', 'SALES', ['no-such'])) === 0, 'another company, or no such document: nothing');
  const calls: [string, string, string[]][] = [];
  const events = new TallyEventsConsumer({ get: (_k: string, d?: string) => d } as any, {} as any, { queueNow: async (c: string, k: string, ids: string[]) => calls.push([c, k, ids]) } as any, w.prisma as any);
  const msg = (eventType: string, value: object) => events.onMessage({ message: { value: Buffer.from(JSON.stringify(value)), headers: { eventType: Buffer.from(eventType) } } as any });
  await msg('choice.customer.receipt_minted', { receiptId: tid('r1'), companyId: 'CTL' });
  await msg('choice.customer.receipt_minted', { receiptId: tid('r1'), companyId: 'CTL' });
  await msg('choice.order.placed', { orderId: tid('x'), companyId: 'CTL' });
  await events.flush();
  expect(calls.length === 1 && calls[0].join('|') === `CTL|RECEIPT|${tid('r1')}`, `gathered once, other events ignored (${JSON.stringify(calls)})`);
  await msg('choice.order.counter_completed', { orderId: tid('so-x') });
  await events.flush();
  expect(calls.length === 2 && calls[1].join('|') === `CTL|SALES|${tid('so-x')}`, 'no company named: each paired company is asked');
  expect((await step(w)) === 'SYNCED', 'sent and read back');
  const job = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  await w.prisma.tallyJob.update({ where: { id: job.id }, data: { syncedAt: new Date(job.docAt.getTime() + 4000) } });
  const t: any = (await w.read.console('CTL')).timeToTally;
  expect(t.of === 1 && t.medianMs === 4000 && t.p95Ms === 4000 && t.withinTenSeconds === 1, `from the document’s own time (${JSON.stringify(t)})`);
});

it('D-N1: a receipt goes with its RCT number and is read back by it; a number Tally already holds is refused as a duplicate, never renumbered', async () => {
  const w = await world();
  const a = addSale(w, { no: 41 });
  await scanNow(w);
  const states = [await step(w), await step(w)];
  const r = await jobOf(w, refOf('CTL', 'RECEIPT', a.receiptId!));
  const inTally = w.tally.vouchers.find((v) => v.remoteId === refOf('CTL', 'RECEIPT', a.receiptId!));
  expect(r.state === 'SYNCED' && r.voucherNo === 'RCT-41' && inTally?.number === 'RCT-41', `in Tally under its own number, read back (${states.join()} ${r.state})`);
  const b = addSale(w, { no: 42 });
  w.tally.direct('Receipt', ist(w.now), 'RCT-42', [['Hotel Sea Pearl', 100, true], ['CASH IN HAND - OFFICE', -100, false]]);
  await scanNow(w);
  await step(w);
  await step(w);
  const r2 = await jobOf(w, refOf('CTL', 'RECEIPT', b.receiptId!));
  expect(r2.state === 'DLQ' && r2.errorCode === 'DUPLICATE_NUMBER' && w.tally.vouchers.filter((v) => v.number === 'RCT-42').length === 1, `refused as a duplicate, nothing doubled (${r2.state} ${r2.errorCode})`);
});

it('a credit note is in the CN series only on this company’s own prefix; a Tally number (TCN-90000) is in none', async () => {
  const own = V.seriesOfDocNo('CREDIT_NOTE', 'CTL/CN-281/26-27', 'CTL');
  expect(own.seriesKey === 'CN' && own.seriesNo === 281 && own.seriesFy === '26-27', 'its own prefix: CN 281');
  expect(V.seriesOfDocNo('CREDIT_NOTE', 'TCN-90000/26-27', 'CTL').seriesKey === null && V.seriesOfDocNo('CREDIT_NOTE', 'FS/CN-5/26-27', 'CTL').seriesKey === null, 'Tally’s own type, or the other company’s prefix: no series');
  const b = book();
  const note = creditNote(b, { qty: 2 });
  const tallys = V.creditNoteVoucher(b, { ...note, h: { ...note.h, doc_no: 'TCN-90000/26-27', series_no: 90000 } });
  expect(tallys.seriesKey === null && tallys.seriesNo === null, 'built: the view’s series_no alone does not put it in the series');
  expect(V.creditNoteVoucher(b, note).seriesKey === 'CN', 'the app’s own note still is');
});

it('D-N5: the owners’ events name their documents; another event, or one naming none, is nothing', async () => {
  expect(sameJson(documentsOf('choice.customer.receipt_minted', { receiptId: tid('r1'), companyId: 'CTL' }), { companyId: 'CTL', docs: [{ kind: 'RECEIPT', id: tid('r1') }] }), 'a receipt');
  const minted = documentsOf('choice.compliance.document_minted', { companyId: 'FS', payload: { orderId: tid('so-9'), creditNoteId: null } });
  expect(minted?.companyId === 'FS' && minted.docs.length === 1 && minted.docs[0].kind === 'SALES' && minted.docs[0].id === tid('so-9'), 'compliance’s envelope: its payload');
  const trip = documentsOf('choice.logistics.trip_released', { tripId: tid('t'), orders: [{ orderId: tid('a') }, { orderId: tid('b') }] });
  expect(trip?.companyId === null && trip.docs.map((d) => d.id).join() === [tid('a'), tid('b')].join(), 'a trip names its invoices, not its company');
  expect(documentsOf('choice.order.placed', { orderId: tid('x') }) === null && documentsOf('choice.customer.receipt_minted', {}) === null, 'nothing else');
});

it('5-6 (D2-57): an entry typed in Tally is brought in only in one of the company’s mapped types, never by its parent; any other type says why, in the same words, before and at Bring in', async () => {
  const m = defaultMapping('CTL');
  expect(kindOf('CTL Receipt', m.voucherTypes) === null, 'a type of Tally’s own under Receipt: not told by its parent any more');
  expect(kindOf('Lulu Kottiyam', m.voucherTypes) === null && kindOf('Z Proforma Invoice', m.voucherTypes) === null, 'the sales types under the renamed institutional type (a proforma among them): never an institutional sale');
  const retail = kindOf(m.voucherTypes.salesRetail, m.voucherTypes);
  expect(retail?.kind === 'SALES' && retail.channel === 'RETAIL', 'the app’s retail type: a retail sale');
  expect(kindOf(m.voucherTypes.receipt.toUpperCase(), m.voucherTypes)?.kind === 'RECEIPT', 'the app’s own type, whatever its case');
  expect(kindOf('Journal', m.voucherTypes) === null && kindOf('Debit Note', m.voucherTypes) === null, 'a type of no kind the app has: nothing');
  const sales = kindOf('Sales', m.voucherTypes);
  expect(sales?.kind === 'SALES' && sales.channel === null && /cannot tell whether the sale is institutional, retail or Lulu/.test(noDocumentReason('Sales', m.voucherTypes) ?? ''), 'Tally’s own Sales by its exact name: a sale with no channel, refused in words');
  const why = noDocumentReason('Credit Note - Purchase', m.voucherTypes);
  expect(!!why && why.includes('"Credit Note - Purchase"') && /only the voucher types in this company's Tally mapping/.test(why) && /stays in Tally only/.test(why), `a purchase return under Credit Note: the plain reason (${why})`);
  expect(noDocumentReason(m.voucherTypes.creditNote, m.voucherTypes) === null && noDocumentReason(m.voucherTypes.salesLulu, m.voucherTypes) === null, 'a mapped type: no reason');
  for (const type of ['Z Proforma Invoice', 'Sales']) {
    const refused = await planBringIn({ voucherType: type, number: 'X-1', party: 'P', ledgers: [], stock: [] } as any, 1, m, {} as any).then(() => null, (e) => e);
    expect(refused instanceof BringInRefused && refused.message === noDocumentReason(type, m.voucherTypes), `Bring in of a ${type} voucher: refused with the same words`);
  }
});

it('the night check leaves a closed year out from 1 January, and never goes before the sync start', async () => {
  const start = '2026-12-16';
  for (const [today, from] of [['2026-12-17', start], ['2027-04-01', start], ['2027-12-31', start], ['2028-01-01', '2027-04-01'], ['2028-12-31', '2027-04-01'], ['2029-01-01', '2028-04-01']]) {
    expect(nightCheckFrom(start, today) === from, `on ${today} it checks from ${from} (${nightCheckFrom(start, today)})`);
  }
});

it('5-6 T0 (9 Dec 2026): every voucher type each company’s mapping sends is in its Tally and active, read as Tally wrote it; the setup check says a missing, inactive or unmapped type, and how a found one numbers', async () => {
  const { setupChecks, wantedNames } = await import('../src/modules/tally/domain/setup-checks');
  const { defaultSeries, retainsNumbers } = await import('../src/modules/tally/domain/reconcile');
  const fx = (f: string) => readFileSync(join(__dirname, 'fixtures', 't0-5-6', f), 'utf8');
  const read = { CTL: readVoucherTypes(fx('voucher-types-ctl.xml')), FS: readVoucherTypes(fx('voucher-types-fs.xml')) };
  const sizes = { CTL: [38, 15], FS: [34, 14] } as const;
  for (const c of ['CTL', 'FS'] as const) {
    const r = read[c];
    expect(!r.problem && r.types.length === sizes[c][0] && r.types.filter((t) => !t.active).length === sizes[c][1], `${c}: ${r.types.length} types, ${r.types.filter((t) => !t.active).length} not active (${r.problem})`);
    const byName = new Map(r.types.map((t) => [t.name.toLowerCase(), t]));
    const m = defaultMapping(c);
    // The completeness walk: every key the mapping has, which is every type any job kind or sales series goes to
    for (const [key, name] of Object.entries(m.voucherTypes)) {
      const t = byName.get(name.toLowerCase());
      expect(!!t && t.active && numberingOf(t) === 'TALLY' && !retainsNumbers(t) && defaultSeries(t)?.subMethod === 'Auto Renumber', `${c} ${key} "${name}": in Tally, active, numbered by Tally with Auto Renumber (${JSON.stringify(t)})`);
    }
    for (const [k, sr] of Object.entries(SALES_SERIES).filter(([, x]) => x.company === c)) { const t = byName.get(V.salesVoucherType({ companyId: c, mapping: m } as any, `${k}-1`, k).toLowerCase()); expect(!!t && t.active, `${c} sales series ${k} (${sr.type}) goes to an active type`); }
    for (const kind of ['RECEIPT', 'CREDIT_NOTE', 'CN_REFUND'] as const) expect(byName.get(V.voucherTypeOf({ mapping: m }, kind)!.toLowerCase())?.active === true, `${c} ${kind}: an active type`);
    // Every type a voucher can be typed in that the mapping does not send: never brought in by the app, with its reason
    const mapped = new Set(Object.values(m.voucherTypes).map((n) => n.toLowerCase()));
    const others = r.types.filter((t) => t.active && !mapped.has(t.name.toLowerCase()));
    expect(others.length === (c === 'CTL' ? 14 : 11) && others.every((t) => !!noDocumentReason(t.name, m.voucherTypes)), `${c}: ${others.length} active types not mapped, each refused in words (${others.map((t) => t.name).join(', ')})`);
    const setup = (types: Map<string, { active: boolean; method: string; retains: boolean }> | null, mapping = m) =>
      setupChecks({ companyId: c, mappingCompany: mapping.tallyCompany, conn: null, app: null, appNamed: false, wanted: wantedNames({ companyId: c, mapping, settings: { officeCashLedger: null, mdCashLedger: null, discountLedger: null, freightLedger: null, companyStateCode: '32' } as any, overrides: [], banks: new Map() }), types, ledgers: null, groups: null }).filter((x) => x.area === 'VOUCHER_TYPE');
    const found = new Map(r.types.map((t) => [t.name.toLowerCase(), { active: t.active, method: defaultSeries(t)?.method ?? '', retains: retainsNumbers(t) }]));
    const ok = setup(found);
    expect(ok.length === 9 && ok.every((x) => x.state === 'OK' && /active; numbering Automatic/.test(x.text) && /Retain/.test(x.text) && /D2-2b/.test(x.text)), `${c}: nine OK, each saying how it numbers and the D2-2b setting (${ok.map((x) => x.text).join(' | ')})`);
    const retailName = m.voucherTypes.salesRetail.toLowerCase();
    const off = setup(new Map([...found, [retailName, { ...found.get(retailName)!, active: false }]]));
    const bad = off.filter((x) => x.state !== 'OK');
    expect(bad.length === 1 && bad[0].key === 'voucherTypes.salesRetail' && bad[0].state === 'MISSING' && /not active in Tally/.test(bad[0].text), `${c}: the retail type made inactive: MISSING, in words (${bad.map((x) => x.text).join()})`);
    const kept = setup(new Map([...found, [retailName, { ...found.get(retailName)!, retains: true }]])).find((x) => x.key === 'voucherTypes.salesRetail')!;
    expect(kept.state === 'OK' && !/Retain/.test(kept.text), 'a type set to Retain: OK, no D2-2b hint');
    const gone = new Map(found); gone.delete(retailName);
    expect(setup(gone).find((x) => x.key === 'voucherTypes.salesRetail')?.state === 'MISSING', `${c}: a mapped type not in Tally: MISSING`);
    const empty = setup(found, { ...m, voucherTypes: { ...m.voucherTypes, contra: '' } }).find((x) => x.key === 'voucherTypes.contra');
    expect(empty?.state === 'MISSING' && empty.name === null && /No voucher type is mapped for contra/.test(empty.text), `${c}: a key left empty: MISSING, never left out (${empty?.text})`);
    expect(setup(null).every((x) => x.state === 'NOT_READ'), 'not read: NOT_READ');
  }
  const fsRetail = read.FS.types.find((t) => t.name === 'Sales (R) Retailers')!;
  expect(fsRetail.active && fsRetail.parent === 'Sales ( I ) Instituitions', 'FS "Sales (R) Retailers": active, under the renamed institutional type');
  const ctlTransfer = read.CTL.types.find((t) => t.name === 'Stock Transfer')!;
  expect(!ctlTransfer.active && ctlTransfer.series[0].method === 'Automatic (Manual Override)' && ctlTransfer.series[0].preventDuplicates, 'an inactive type keeps its series as read');
  const noFlag = readVoucherTypes('<ENVELOPE><HEADER><STATUS>1</STATUS></HEADER><BODY><DATA><COLLECTION><VOUCHERTYPE NAME="Receipt"><PARENT>Receipt</PARENT></VOUCHERTYPE></COLLECTION></DATA></BODY></ENVELOPE>');
  expect(noFlag.types[0]?.active === true && !('subMethod' in noFlag.types[0].series[0]), 'a type with no ISACTIVE is active (as Tally makes one); no sub-method, none kept');
});

it('masters go first, and a voucher waits for its new master', async () => {
  const w = await world();
  // Made after the pairing's baseline: a new ledger (one made in the same millisecond was in the book when it was taken)
  await new Promise((r) => setTimeout(r, 5));
  w.readers.add('v_tally_customers', customer(tid('cust-new'), 'Queue Test Hotel', new Date()));
  const sale = addSale(w, { receipt: false, customer: tid('cust-new') });
  await scanNow(w);
  const m = await jobOf(w, refOf('CTL', 'LEDGER_CUSTOMER', tid('cust-new')));
  expect(m?.lane === 'MASTER' && m.action === 'CREATE', 'new customer queued as a master');
  // The sale is in the invoice lane, which goes ahead of other work (step 3), but never ahead of the master it needs
  expect((await jobOf(w, refOf('CTL', 'SALES', sale.id))).state === 'HELD', 'its sale waits for it');
  const first: any = await w.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  expect(first?.kind === 'LEDGER_CUSTOMER' && first.step === 'LOOKUP' && first.request.kind === 'EXPORT_MASTER_BY_NAME', 'the master is leased first, and looked up before it is made');
  const again: any = await w.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  expect(again?.jobId === first.jobId, 'asking again returns the job already held, never a second one');
});

it('each sales series posts in number order, the rest waiting behind a stuck one', async () => {
  const w = await world();
  const a = addSale(w, { no: 5, receipt: false, at: new Date(w.now.getTime() - 2 * HOUR) });
  const b = addSale(w, { no: 6, receipt: false, at: new Date(w.now.getTime() - HOUR) });
  await scanNow(w);
  const jb = await jobOf(w, refOf('CTL', 'SALES', b.id));
  expect(jb.state === 'HELD' && /number order/.test(jb.heldReason ?? ''), '6 is held behind 5');
  await drain(w);
  const nos = w.tally.vouchers.map((v) => v.number);
  expect(nos.indexOf(a.docNo) >= 0 && nos.indexOf(a.docNo) < nos.indexOf(b.docNo), '5 reached Tally before 6');
  expect((await jobOf(w, refOf('CTL', 'SALES', b.id))).state === 'SYNCED', '6 synced after 5');
});

it('an older queued alteration is superseded by a newer one; a CREATE never is; a taken-back owner change is dropped', async () => {
  const w = await world();
  const c = w.readers.views.get('v_tally_customers')![0];
  Object.assign(c, { tally_group_pending: 'BIJU', key: 'BIJU' });
  await scanNow(w);
  const first = await jobOf(w, refOf('CTL', 'LEDGER_CUSTOMER', tid('cust-1')));
  expect(first?.action === 'ALTER' && first.payloadXml.includes('<PARENT>BIJU</PARENT>'), 'an older ledger is altered with its new group');
  Object.assign(c, { tally_group_pending: 'SAJU', key: 'SAJU' });
  await scanNow(w);
  const all = await jobsOf(w, refOf('CTL', 'LEDGER_CUSTOMER', tid('cust-1')));
  expect(all.map((j) => j.state).sort().join() === 'QUEUED,SUPERSEDED', 'the older alteration is replaced');
  Object.assign(c, { tally_group_pending: null, key: 'LEKHA' });
  await scanNow(w);
  expect((await jobsOf(w, refOf('CTL', 'LEDGER_CUSTOMER', tid('cust-1')))).every((j) => j.state === 'SUPERSEDED'), 'a move taken back before it was sent is dropped');
  // A sale's CREATE stays when an e-Way Bill alteration follows it
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  w.readers.views.get('v_tally_invoice_documents')!.find((d) => d.order_id === sale.id)!.key = '111|KL01A1|';
  w.readers.add('v_tally_eway_bills', { company_id: 'CTL', order_id: sale.id, doc_type: 'INV', status: 'ACTIVE', ewb_no: '111', generated_at: new Date(), vehicle_no: 'KL01A1', distance_km: 5, valid_upto: null });
  await scanNow(w);
  const refs = await jobsOf(w, refOf('CTL', 'SALES', sale.id));
  expect(refs.map((j) => j.action).join() === 'CREATE,ALTER' && refs[0].state !== 'SUPERSEDED' && refs[1].dependsOn.includes(refs[0].id), 'ALTER waits behind its CREATE');
  expect(refs[1].payloadXml.includes('<EWAYBILLDETAILS.LIST>') && refs[1].payloadXml.includes('ACTION="Alter"'), 'the alteration carries the e-Way Bill');
});

it('a group the ERP learns from a customer file queues nothing; a move or a terms change after it does', async () => {
  const w = await world();
  const c = w.readers.views.get('v_tally_customers')![0];
  Object.assign(c, { tally_group: null, key: '|15|' });
  const ref = refOf('CTL', 'LEDGER_CUSTOMER', tid('cust-1'));
  await w.prisma.tallyMasterBaseline.deleteMany({ where: { companyId: 'CTL', ref } });
  await scanNow(w);
  Object.assign(c, { tally_group: 'LEKHA', key: 'LEKHA|15|' });
  await scanNow(w);
  expect((await jobsOf(w, ref)).length === 0, 'Tally holds it there already: no job');
  Object.assign(c, { key: 'LEKHA|30|' });
  await scanNow(w);
  expect((await jobOf(w, ref))?.action === 'ALTER', 'new credit days still go');
  Object.assign(c, { tally_group_pending: 'BIJU', key: 'BIJU|30|' });
  await scanNow(w);
  expect((await jobOf(w, ref)).payloadXml.includes('<PARENT>BIJU</PARENT>'), 'and so does a move');
});

it('S2: a terms change moves the ledger key and queues its ALTER, which stays queued; terms changed back before it is sent are dropped', async () => {
  const w = await world();
  const ref = refOf('CTL', 'LEDGER_CUSTOMER', tid('cust-1'));
  const c = w.readers.views.get('v_tally_customers')![0];
  w.tally.holdMaster('LEDGER', 'Hotel Sea Pearl', { PARENT: 'LEKHA' });
  // customer-receivables' key adds the credit days and the cycle (S2 build contract section 2); its exact form is the owner's
  const cycle = { kind: 'MONTHLY', payDay: 5 };
  const cycleKey = `LEKHA|15|${JSON.stringify(cycle)}`;
  Object.assign(c, { credit_cycle: cycle, key: cycleKey });
  await scanNow(w);
  const alter = await jobOf(w, ref);
  expect(alter?.action === 'ALTER' && alter.state === 'QUEUED' && alter.payloadXml.includes('ACTION="Alter"'), 'a terms change queues the ledger ALTER, still queued after the round (no group move pending)');
  // S2-7: an alteration with no default credit period sends the empty element, so a period set earlier is cleared in Tally
  expect(alter && alter.payloadXml.includes('<BILLCREDITPERIOD></BILLCREDITPERIOD>') && !/BILLCREDITPERIOD>\d/.test(alter.payloadXml) && alter.payloadXml.includes('<PARENT>LEKHA</PARENT>'), 'the cycle customer’s ALTER clears the default credit period (an empty element, no days), in the same group');
  await scanNow(w);
  expect((await jobsOf(w, ref)).length === 1, 'nothing more while the key stays');
  await drain(w);
  expect((await jobOf(w, ref)).state === 'SYNCED', 'the ALTER reaches Tally');
  // Back to Days, 21: a second ALTER, with the days
  Object.assign(c, { credit_cycle: null, credit_days: 21, key: 'LEKHA|21|' });
  await scanNow(w);
  const days = await jobOf(w, ref);
  expect(days.action === 'ALTER' && days.state === 'QUEUED' && days.payloadXml.includes('<BILLCREDITPERIOD>21 Days</BILLCREDITPERIOD>'), 'a Days change queues an ALTER with the new days');
  // Changed again before it was sent: the waiting one goes, and the next round queues the newest
  Object.assign(c, { credit_days: 30, key: 'LEKHA|30|' });
  await scanNow(w);
  await scanNow(w);
  const again = (await jobsOf(w, ref)).map((j) => `${j.state}:${/BILLCREDITPERIOD>(\d+)/.exec(j.payloadXml)?.[1] ?? '-'}`);
  expect(again.join() === 'SYNCED:-,SUPERSEDED:21,QUEUED:30', `changed again before it was sent: the newest terms are queued (${again.join()})`);
  // Changed back to what Tally holds before it was sent: dropped, and no alteration follows
  Object.assign(c, { credit_cycle: cycle, credit_days: 15, key: cycleKey });
  await scanNow(w);
  await scanNow(w);
  expect((await jobsOf(w, ref)).map((j) => j.state).join() === 'SYNCED,SUPERSEDED,SUPERSEDED', 'terms changed back before they were sent: dropped, nothing re-queued');
});

// ---------------------------------------------------------------------------
// Retries and the needs-a-person list
// ---------------------------------------------------------------------------

it('Tally closed: the head job retries with backoff up to 5, then FAILED; the rest wait; recovery drains in order', async () => {
  const w = await world();
  const a = addSale(w, { no: 5, receipt: false, at: new Date(w.now.getTime() - 2 * HOUR) });
  const b = addSale(w, { no: 6, receipt: false });
  await scanNow(w);
  w.tally.closed = true;
  await step(w);
  const head = await jobOf(w, refOf('CTL', 'SALES', a.id));
  expect(head.attempts === 1 && head.state === 'QUEUED' && head.nextAttemptAt > new Date(), 'first retry waits for its backoff');
  expect(!(await step(w)), 'too soon: nothing is leased during the backoff');
  for (let i = 0; i < 6; i++) {
    await skipBackoff(w);
    await step(w);
  }
  const failed = await jobOf(w, refOf('CTL', 'SALES', a.id));
  expect(failed.state === 'FAILED' && failed.attempts === 5, 'FAILED after 5 attempts');
  expect((await w.read.chips('CTL', failed.ref))[failed.ref]?.label === 'Failed: see supervisor', 'chip says to see the supervisor');
  expect((await jobOf(w, refOf('CTL', 'SALES', b.id))).attempts === 0 && w.tally.vouchers.length === 0, 'the rest used no retries');
  w.tally.closed = false;
  await hello(w);
  expect((await w.prisma.tallyJob.count({ where: { state: 'FAILED' } })) === 0, 'Tally back: in line again');
  await drain(w);
  const nos = w.tally.vouchers.map((v) => v.number);
  expect(nos.indexOf(a.docNo) < nos.indexOf(b.docNo) && nos.length === 2, 'drained in order');
});

it('a rejected job goes straight to a person, and a retry after the period opens sends it', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  w.tally.locked = true;
  await step(w);
  const j = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  expect(j.state === 'DLQ' && j.errorCode === 'DATE_LOCKED', 'DATE_LOCKED to a person');
  w.tally.locked = false;
  await w.actions.retry('CTL', ADMIN as any, j.id);
  await drain(w);
  expect((await jobOf(w, refOf('CTL', 'SALES', sale.id))).state === 'SYNCED', 'retried and synced');
  expect((await w.prisma.tallyAuditLog.count({ where: { action: 'TALLY_RETRY' } })) === 1, 'retry audited');
});

it('unknown ledger: once Tally’s names are known, Fix mapping takes only a name Tally holds and frees the others', async () => {
  const w = await world();
  const a = addSale(w, { no: 5, receipt: false, at: new Date(w.now.getTime() - 2 * HOUR) });
  const b = addSale(w, { no: 6, receipt: false });
  await scanNow(w);
  w.tally.unknownLedger = 'Hotel Sea Pearl';
  await step(w);
  const j = await jobOf(w, refOf('CTL', 'SALES', a.id));
  expect(j.state === 'DLQ' && j.errorCode === 'UNKNOWN_LEDGER' && j.problem?.kind === 'RENAMED', 'UNKNOWN_LEDGER with a RENAMED problem');
  // Tally's master list as read, like a real one: the voucher's own ledgers, and the party under the name it was renamed to.
  // Pre-flight checks every name a job uses against a known list, so a list holding the party alone would hold back the rest
  const system = ['GST SALES', 'CGST', 'SGST', 'IGST', 'ROUNDED OFF', 'Trade Discount', 'CARRIAGE OUTWARDS'];
  await w.prisma.tallyMasterName.createMany({ data: [...system, 'Hotel Sea Pearl (RENAMED)'].map((name) => ({ companyId: 'CTL', type: 'LEDGER', name, runId: tid('u'), seenAt: new Date() })) });
  await throws(() => w.actions.fix('CTL', ADMIN as any, j.id, 'Some other name'), 'NOT_IN_TALLY', 'a name Tally does not hold');
  await throws(() => w.actions.fix('CTL', ADMIN as any, j.id, ' '), 'NAME_REQUIRED', 'an empty name');
  const res = await w.actions.fix('CTL', ADMIN as any, j.id, 'Hotel Sea Pearl (RENAMED)');
  expect(res.freed.includes(a.docNo) && res.freed.includes(b.docNo), 'the job and the one frozen with the old name are freed');
  const confirmed = await w.prisma.tallyNameOverride.findFirst({ where: { subjectKind: 'LEDGER_NAME', subjectId: 'Hotel Sea Pearl' } }) as any;
  expect(confirmed?.source === 'RENAMED', 'checked against the list: a confirmed rename');
  w.tally.unknownLedger = null;
  await drain(w);
  const jb = await jobOf(w, refOf('CTL', 'SALES', b.id));
  expect(jb.state === 'SYNCED' && jb.payloadXml.includes('(RENAMED)'), 'both synced under the new name');
  expect((await w.prisma.tallyAuditLog.count({ where: { action: 'TALLY_MAPPING_FIXED' } })) === 1, 'fix audited');
});

it('unknown ledger before Tally’s list is read: the rename is taken at once and checked at the next read', async () => {
  const w = await world();
  const a = addSale(w, { no: 5, receipt: false, at: new Date(w.now.getTime() - 2 * HOUR) });
  await scanNow(w);
  w.tally.unknownLedger = 'Hotel Sea Pearl';
  await step(w);
  const j = await jobOf(w, refOf('CTL', 'SALES', a.id));
  const res = await w.actions.fix('CTL', ADMIN as any, j.id, 'Hotel Sea Pearl Ltd');
  expect(res.freed.includes(a.docNo), 'taken at once: no NOT_YET_AVAILABLE any more');
  const o = await w.prisma.tallyNameOverride.findFirst({ where: { subjectKind: 'LEDGER_NAME', subjectId: 'Hotel Sea Pearl' } }) as any;
  expect(o?.source === UNCHECKED_RENAME && o.tallyName === 'Hotel Sea Pearl Ltd', 'marked to check at the next read');
  const rebuilt = await jobOf(w, refOf('CTL', 'SALES', a.id));
  expect(rebuilt.state === 'QUEUED' && rebuilt.payloadXml.includes('Hotel Sea Pearl Ltd'), 'rebuilt with the new name');
  // The next master list does not hold it: taken back, and the waiting job is checked again before it reaches Tally
  w.tally.masterList = [{ type: 'LEDGER', name: 'Hotel Sea Pearl (RENAMED)', parent: 'Sundry Debtors' }];
  await serveReads(w, 'CTL', { masters: true });
  expect(!(await w.prisma.tallyNameOverride.findFirst({ where: { subjectKind: 'LEDGER_NAME', subjectId: 'Hotel Sea Pearl' } })), 'a rename Tally does not hold is taken back');
  const checked = await jobOf(w, refOf('CTL', 'SALES', a.id));
  expect(checked.state === 'DLQ' && checked.errorCode === 'NO_TALLY_NAME' && checked.payloadXml === '', 'the job goes to a person before it reaches Tally');
  // A rename the list does hold is confirmed as RENAMED
  await w.prisma.tallyNameOverride.create({ data: { companyId: 'CTL', subjectKind: 'LEDGER_NAME', subjectId: 'Old Name', tallyName: 'Hotel Sea Pearl (RENAMED)', source: UNCHECKED_RENAME, createdBy: tid('usr-arun') } });
  await serveReads(w, 'CTL', { masters: true });
  expect((await w.prisma.tallyNameOverride.findFirst({ where: { subjectId: 'Old Name' } }) as any)?.source === 'RENAMED', 'confirmed at the next read');
});

it('a missing name (NO_TALLY_NAME) is taken at once, as the demo does; pre-flight still checks it against a known list', async () => {
  const w = await world();
  w.tally.masterList = ['GST SALES', 'CGST', 'SGST', 'IGST', 'ROUNDED OFF', 'Trade Discount', 'CARRIAGE OUTWARDS', 'Hotel Sea Pearl (RENAMED)'].map((name) => ({ type: 'LEDGER', name }));
  await serveReads(w, 'CTL', { masters: true });
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  const j = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  expect(j.errorCode === 'NO_TALLY_NAME' && j.problem?.kind === 'CUSTOMER', 'pre-flight: the customer’s name is not in Tally');
  await w.actions.fix('CTL', ADMIN as any, j.id, 'A name Tally lacks');
  const again = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  expect(again.state === 'DLQ' && again.errorCode === 'NO_TALLY_NAME' && /A name Tally lacks/.test(again.errorText), 'taken at once; the rebuilt job is refused by pre-flight, not by Fix mapping');
  await w.actions.fix('CTL', ADMIN as any, again.id, 'Hotel Sea Pearl (RENAMED)');
  expect((await jobOf(w, refOf('CTL', 'SALES', sale.id))).state === 'QUEUED', 'a name Tally holds passes pre-flight');
  const o = await w.prisma.tallyNameOverride.findFirst({ where: { subjectKind: 'CUSTOMER', subjectId: tid('cust-1') } }) as any;
  expect(o?.tallyName === 'Hotel Sea Pearl (RENAMED)' && o.source === 'FIXED', 'kept as the customer’s Tally name');
});

it('pre-flight checks nothing until a whole list is stored: names a read-back or a read by change number added alone do not refuse older ledgers (step 7-1)', async () => {
  const w = await world();
  // As on the local Tally on 11 Dec 2026: paired in office hours, the whole list not read yet, one new ledger read back (5-5's nameHeld)
  await w.prisma.tallyMasterName.create({ data: { companyId: 'CTL', type: 'LEDGER', name: 'Hotel Sea Pearl', runId: tid('read-back'), seenAt: new Date() } });
  const first = addSale(w, { receipt: false });
  await scanNow(w);
  const j = await jobOf(w, refOf('CTL', 'SALES', first.id));
  expect(j.state === 'QUEUED' && !j.errorCode, `not refused for the sales, tax and round-off ledgers no whole list has shown yet (${j.state} ${j.errorCode ?? ''})`);
  // A whole list read: from then on a name it does not hold is refused before it reaches Tally
  w.tally.masterList = ['GST SALES', 'CGST', 'SGST', 'IGST', 'ROUNDED OFF', 'Trade Discount', 'CARRIAGE OUTWARDS'].map((name) => ({ type: 'LEDGER', name }));
  await serveReads(w, 'CTL', { masters: true });
  const second = addSale(w, { no: 7, receipt: false });
  await scanNow(w);
  const k = await jobOf(w, refOf('CTL', 'SALES', second.id));
  expect(k.state === 'DLQ' && k.errorCode === 'NO_TALLY_NAME' && k.problem?.kind === 'CUSTOMER', 'once a whole list is stored, a customer it does not hold is refused');
});

it('capitals do not matter: a name goes to Tally as Tally spells it, reads back the same, and a fix keeps Tally’s spelling', async () => {
  const w = await world();
  const system = ['GST Sales', 'CGST', 'SGST', 'IGST', 'ROUNDED OFF', 'Trade Discount', 'CARRIAGE OUTWARDS'];
  w.tally.masterList = [...system, 'HOTEL SEA PEARL', 'Sundry Person'].map((name) => ({ type: 'LEDGER', name }));
  await serveReads(w, 'CTL', { masters: true });
  // As on staging, 15 Dec 2026: the mapping says GST SALES, Tally holds GST Sales
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  const j = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  expect(j.state === 'QUEUED' && !j.errorCode, `not refused (${j.state} ${j.errorText ?? ''})`);
  expect(j.payloadXml.includes('>GST Sales<') && !j.payloadXml.includes('>GST SALES<') && j.payloadXml.includes('>HOTEL SEA PEARL<') && !j.payloadXml.includes('<LEDGERNAME>Hotel Sea Pearl<'), 'the sales ledger and the party as Tally spells them');
  await drain(w);
  expect(['SYNCED', 'VERIFIED'].includes((await jobOf(w, refOf('CTL', 'SALES', sale.id))).state), 'read back the same, no difference raised');
  // The mapping form: any capitals are taken, Tally's spelling is kept; a name Tally lacks is still refused
  await w.actions.editMapping('CTL', ADMIN as any, { ledgers: { sales: 'gst sales' } } as any);
  expect((await w.prisma.tallyMapping.findUnique({ where: { companyId: 'CTL' } }) as any).ledgers.sales === 'GST Sales', 'kept as Tally spells it');
  await throws(() => w.actions.editMapping('CTL', ADMIN as any, { ledgers: { sales: 'GST Sale' } } as any), 'NOT_IN_TALLY', 'another name is refused as before');
  // Sent before the list was read, a name goes as ours and Tally answers with its own capitals: no difference
  const sent = parseVoucher(j.payloadXml);
  const shouted = { ...sent, voucherType: sent.voucherType.toUpperCase(), ledgers: sent.ledgers.map((l) => ({ ...l, ledger: l.ledger.toUpperCase() })), stock: sent.stock.map((x) => ({ ...x, item: x.item.toLowerCase() })) };
  expect(voucherKey(shouted) === voucherKey(sent), 'capitals alone are no difference');
  expect(voucherKey({ ...sent, ledgers: sent.ledgers.map((l, i) => (i ? l : { ...l, ledger: 'Another ledger' })) }) !== voucherKey(sent), 'another ledger is');
  // A rename is followed whatever the capitals of the older name, and ends in Tally's spelling
  const names = new Names({ companyId: 'CTL', mapping: defaultMapping('CTL'), settings: {} as any, overrides: [{ subjectKind: 'LEDGER_NAME', subjectId: 'GST Sales', tallyName: 'gst sales 2026' }], spelling: { ledgers: new Map([['gst sales 2026', 'GST Sales 2026']]), items: new Map() } });
  expect(names.mapped('sales') === 'GST Sales 2026' && names.ledger('Unknown Ledger') === 'Unknown Ledger', 'followed; a name Tally does not hold is left as it is, for pre-flight');
});

it('extra spaces do not matter: a name the import tidied goes to Tally as Tally holds it; two names that differ only so are not guessed', async () => {
  const w = await world();
  const system = ['GST SALES', 'CGST', 'SGST', 'IGST', 'ROUNDED OFF', 'Trade Discount', 'CARRIAGE OUTWARDS'];
  w.tally.masterList = [...system, 'Hotel  Sea   Pearl', 'Two  Names', 'Two   Names'].map((name) => ({ type: 'LEDGER', name }));
  await serveReads(w, 'CTL', { masters: true });
  // As on staging, 16 Dec 2026: Tally's name has two spaces, the ERP's one
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  const j = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  expect(j.state === 'QUEUED' && !j.errorCode && j.payloadXml.includes('>Hotel  Sea   Pearl<') && !j.payloadXml.includes('<LEDGERNAME>Hotel Sea Pearl<'), `goes with Tally's spaces (${j.state} ${j.errorText ?? ''})`);
  await drain(w);
  expect(['SYNCED', 'VERIFIED'].includes((await jobOf(w, refOf('CTL', 'SALES', sale.id))).state), 'read back the same, no difference raised');
  await w.actions.editMapping('CTL', ADMIN as any, { ledgers: { sales: 'gst   sales' } } as any);
  expect((await w.prisma.tallyMapping.findUnique({ where: { companyId: 'CTL' } }) as any).ledgers.sales === 'GST SALES', 'a name set by a person is kept as Tally spells it');
  await throws(() => w.actions.editMapping('CTL', ADMIN as any, { ledgers: { sales: 'Two Names' } } as any), 'NOT_IN_TALLY', 'two of Tally\'s names fit: not guessed');
  const held = spellingByKey(['A  B', 'A B', 'C  D', 'C   D', 'GST Sales']);
  expect(held.get('a  b') === 'A  B' && held.get('a b') === 'A B' && !held.has('c d') && held.get('gst sales') === 'GST Sales', 'the exact name first; a shared key finds neither');
});

it('pre-flight: a receipt with no bank for its way of being paid goes to a person; choosing the bank sends it', async () => {
  const w = await world();
  await w.prisma.tallyMapping.update({ where: { companyId: 'CTL' }, data: { tenderBanks: { UPI: null, BANK: tid('bank-1'), CARD: tid('bank-1'), CHEQUE: tid('bank-1') } } });
  const sale = addSale(w, { mode: 'UPI' });
  await scanNow(w);
  const r = await jobOf(w, refOf('CTL', 'RECEIPT', sale.receiptId!));
  expect(r.state === 'DLQ' && r.errorCode === 'NO_TALLY_NAME' && /UPI/.test(r.errorText) && r.payloadXml === '', 'NO_TALLY_NAME, never sent');
  await throws(() => w.actions.fix('CTL', ADMIN as any, r.id, 'bank-9'), 'NOT_A_BANK', 'a bank not on the list');
  await w.actions.fix('CTL', ADMIN as any, r.id, tid('bank-2'));
  await drain(w);
  const r2 = await jobOf(w, refOf('CTL', 'RECEIPT', sale.receiptId!));
  expect(r2.state === 'SYNCED' && r2.payloadXml.includes('SBI CURRENT') && r2.payloadXml.includes('<TRANSACTIONTYPE>UPI</TRANSACTIONTYPE>'), 'sent to the bank chosen');
});

it('Resolve with a note: goes no further, audited, and its series can go on', async () => {
  const w = await world();
  const a = addSale(w, { no: 5, receipt: false, at: new Date(w.now.getTime() - 2 * HOUR) });
  const b = addSale(w, { no: 6, receipt: false });
  await scanNow(w);
  w.tally.locked = true;
  await step(w);
  w.tally.locked = false;
  const j = await jobOf(w, refOf('CTL', 'SALES', a.id));
  expect((await jobOf(w, refOf('CTL', 'SALES', b.id))).state === 'HELD', '6 waits behind the stuck 5');
  await throws(() => w.actions.resolve('CTL', ADMIN as any, j.id, ''), 'NOTE_REQUIRED', 'a note is required');
  await w.actions.resolve('CTL', ADMIN as any, j.id, 'Accounts entered it by hand');
  expect((await jobOf(w, refOf('CTL', 'SALES', a.id))).state === 'RESOLVED' && (await jobOf(w, refOf('CTL', 'SALES', b.id))).state === 'QUEUED', 'resolved, and 6 can go');
  const log = await w.prisma.tallyAuditLog.findFirst({ where: { action: 'TALLY_JOB_RESOLVED' } });
  expect(log && /by hand/.test(log.detail), 'resolve audited with the note');
});

// ---------------------------------------------------------------------------
// Never posting twice
// ---------------------------------------------------------------------------

it('a lost reply: the next send looks up by ERP reference and does not post again', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  w.tally.loseNext = true;
  await step(w);
  const j = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  expect(j.state === 'QUEUED' && j.outcomeUnknown && w.tally.vouchers.length === 1, 'saved in Tally, outcome unknown');
  await skipBackoff(w);
  const leased: any = await w.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  expect(leased?.step === 'LOOKUP' && leased.request.kind === 'EXPORT_VOUCHER_BY_REMOTEID', 'the next step is a lookup');
  let cur = { attemptId: leased.attemptId, step: leased.step, request: leased.request };
  for (let i = 0; i < 4 && cur; i++) {
    const ans: any = await w.connector.result(CONNECTOR, 'CTL', leased.jobId, { attemptId: cur.attemptId, step: cur.step, ...w.tally.answer(cur.step, cur.request) });
    cur = ans.next;
  }
  const after = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  const history = await w.prisma.tallyAttempt.findMany({ where: { jobId: after.id } });
  expect(after.state === 'SYNCED' && history.some((h: any) => h.outcome === 'FOUND_ALREADY'), 'found already, synced');
  expect(w.tally.vouchers.length === 1, 'never posted twice');
});

it('the same attempt reported twice gets the same answer and changes nothing; an old attempt is refused', async () => {
  const w = await world();
  addSale(w, { receipt: false });
  await scanNow(w);
  const leased: any = await w.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  const body = { attemptId: leased.attemptId, step: leased.step, ...w.tally.answer(leased.step, leased.request) };
  const first: any = await w.connector.result(CONNECTOR, 'CTL', leased.jobId, body);
  const again: any = await w.connector.result(CONNECTOR, 'CTL', leased.jobId, body);
  expect(first.next?.step === 'READ_BACK' && again.jobState === first.jobState && w.tally.vouchers.length === 1, 'idempotent result');
  await throws(() => w.connector.result(CONNECTOR, 'CTL', leased.jobId, { ...body, attemptId: tid('not-this-one') }), 'STALE_ATTEMPT', 'an unknown attempt');
});

it('a duplicate number entered directly in Tally goes to a person', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  w.tally.duplicateNext = true;
  await step(w);
  expect((await jobOf(w, refOf('CTL', 'SALES', sale.id))).errorCode === 'DUPLICATE_NUMBER', 'DUPLICATE_NUMBER to a person');
});

// ---------------------------------------------------------------------------
// Every document type, the arithmetic, roles and signs (pure builders)
// ---------------------------------------------------------------------------

function salesDoc(b: Book, extra: Record<string, any> = {}, lines = [{ qty: 2, price: 52.5, gst: 5, item: tid('item-1'), godown: tid('gdn-chk') }]) {
  const inter = extra.is_inter_state ?? false;
  const la = lines.map((l) => lineAmounts(l.qty, l.price, l.gst, inter));
  const t = orderTotals(la, extra.extra_charges ?? 0, extra.discount_amount ?? 0, inter);
  return {
    h: { company_id: b.companyId, doc_id: tid('so-1'), order_no: 'SO-1', doc_no: 'CR-00005/26-27', at, invoice_date: ist(at), ready: true, cancelled: false, revoked_at: null, status: 'COMPLETED_COUNTER', released_at: at, channel: 'RETAIL', series_prefix: 'CR', price_level: 'CASH_AND_CARRY', customer_id: tid('cust-1'), customer_name: 'Hotel Sea Pearl', customer_gstin: null, sister_company: null, place_of_supply: '32', is_inter_state: false, delivery_required: false, credit_amount: 0, subtotal: t.subtotal, cgst_amount: t.cgstAmount, sgst_amount: t.sgstAmount, igst_amount: t.igstAmount, extra_charges: t.extraCharges, discount_amount: t.discountAmount, round_off: t.roundOff, grand_total: t.grandTotal, due_date: null, ...extra },
    lines: lines.map((l, k) => ({ company_id: b.companyId, doc_id: tid('so-1'), line_id: tid(`l${k}`), item_id: l.item, sku: null, item_name: null, uom: null, hsn_code: null, godown_id: l.godown, requested_qty: l.qty, verified_qty: l.qty, unit_price: l.price, gst_rate: l.gst, taxable_amount: la[k].taxableAmount, cgst_amount: la[k].cgstAmount, sgst_amount: la[k].sgstAmount, igst_amount: la[k].igstAmount, line_total: la[k].lineTotal })),
    document: null, eway: null,
  } as any;
}

function creditNote(b: Book, opts: { qty?: number | null; value?: number; allocations?: any[]; onAccount?: number; inspection?: any; refundCash?: boolean } = {}) {
  const l = opts.qty != null ? lineAmounts(opts.qty, 52.5, 5, false) : (() => { const tx = opts.value ?? 5; const g = Math.round(tx * 2.5) / 100; return { taxableAmount: tx, cgstAmount: g, sgstAmount: g, igstAmount: 0, lineTotal: tx + 2 * g }; })();
  const t = orderTotals([l]);
  return {
    h: { company_id: b.companyId, doc_id: tid('cn-1'), doc_no: 'CTL/CN-281/26-27', series_no: 281, fy: '26-27', kind: 'PRICE_CORRECTION', status: 'ISSUED', customer_id: tid('cust-1'), order_id: tid('so-1'), invoice_no: 'CR-00005/26-27', reason: 'RATE_CORRECTION', note: null, is_inter_state: false, subtotal: t.subtotal, cgst_amount: t.cgstAmount, sgst_amount: t.sgstAmount, igst_amount: 0, discount_amount: 0, round_off: t.roundOff, total: t.grandTotal, on_account: opts.onAccount ?? t.grandTotal, refund_cash: !!opts.refundCash, cash_refunded: 0, has_goods: opts.qty != null, inspection_id: opts.inspection ? tid('ins-1') : null, inspected_at: null, at, ready: true, cancelled: false, key: '' },
    lines: [{ doc_id: tid('cn-1'), line_id: tid('cl1'), line_no: 1, item_id: tid('item-1'), item_name: null, uom: 'Kg', order_item_id: 'l0', qty: opts.qty ?? null, rate: opts.qty != null ? 52.5 : null, gst_rate: 5, taxable_amount: l.taxableAmount, cgst_amount: l.cgstAmount, sgst_amount: l.sgstAmount, igst_amount: 0, line_total: l.lineTotal, godown_id: tid('gdn-chk'), good_qty: null, damaged_qty: null, not_received_qty: null }],
    allocations: opts.allocations ?? [], returns: opts.inspection ? [opts.inspection] : [], document: null, order: null,
  } as any;
}

/** A sale at each seeded level, as it was sent before the levels were data (25 Nov 2026): SHA-256 of the voucher. Its references
 * are the ERP references since step 3 (`choice-erp:CTL:<KIND>:` before the id): without that, every byte is as it was. */
const beforeRefs = (xml: string) => readable(xml.replace(/choice-erp:CTL:[A-Z_]+:/g, ''));
const BEFORE: Record<string, string> = {
  INSTITUTIONAL: '4980fced19c61dc6657c529aa5348007d91003969f66b07ca57519d412903947',
  CASH_AND_CARRY: '15e4cdcd62028c2fa2ee7325fa11401d4469e5f0593b0c3bfe834441444912c3',
  RETAIL: '15e4cdcd62028c2fa2ee7325fa11401d4469e5f0593b0c3bfe834441444912c3',
  LULU: 'b957ab367327fec8842d3c81c85a31a5a302b7f617571293e29725a5021d444c',
  MRP: '15e4cdcd62028c2fa2ee7325fa11401d4469e5f0593b0c3bfe834441444912c3',
  CREDIT_NOTE: '0b8b95b88d69497ad88daa73de272b6440f19d755ef75a9525da8e32f004331b',
  PURCHASE: '315a6dc133279f83b3e337022009870a455ada8da67f1a3c92872e9b768615a7',
};

it('price levels are data: a sale at each seeded level is byte for byte what it was; a new level carries its own text, else its code', async () => {
  const b = book();
  const day = new Date('2026-11-20T06:00:00.000Z');
  const sale = (level: string | null, extra: Record<string, unknown> = {}) => V.salesVoucher(b, salesDoc(b, { price_level: level, at: day, released_at: day, invoice_date: '2026-11-20', ...(level === 'LULU' ? { channel: 'LULU', doc_no: 'CLU-00005/26-27', series_prefix: 'CLU' } : {}), ...extra })).xml;
  for (const [code] of PRICE_LEVELS) expect(createHash('sha256').update(beforeRefs(sale(code))).digest('hex') === BEFORE[code], `${code}: ${createHash('sha256').update(beforeRefs(sale(code))).digest('hex')}`);
  b.priceLevels.set('LEVEL_X', 'Level X & Co').set('LEVEL_Y', null);
  const carries = (xml: string) => /INDEX="6089"><UDF:[^>]*>([^<]*)</.exec(xml)?.[1];
  expect(carries(sale('LEVEL_X')) === 'Level X &amp; Co' && carries(sale('LEVEL_Y')) === 'LEVEL_Y', 'its text, else its code');
  expect(carries(sale('INSTITUTIONAL', { channel: 'LULU' })) === 'INSTITUTIONAL', 'the level decides, not the channel');
  b.customers.get(tid('cust-1'))!.default_price_level = 'LEVEL_X';
  expect(carries(sale(null)) === 'Level X &amp; Co', 'no level on the bill: the level in effect for the customer');
});

it('two-decimal rates on a credit note and a supplier bill go byte for byte as before; the amounts are the document’s own', async () => {
  const b = book();
  const day = new Date('2026-11-20T06:00:00.000Z');
  const sum = (xml: string) => createHash('sha256').update(beforeRefs(xml)).digest('hex');
  const cn = creditNote(b, { qty: 2 });
  Object.assign(cn.h, { at: day });
  const pb = bill(b, [{ qty: 10, rate: 33.33 }], [{ line: 0, godown: tid('gdn-chk'), qty: 4, t: 0 }, { line: 0, godown: tid('gdn-wm'), qty: 6, t: 1000 }]);
  Object.assign(pb.h, { at: day, bill_date: '2026-11-20' });
  // 0.2.0 step 4-3: a supplier bill on a Manual purchase type now carries its own number (VOUCHERNUMBER); everything else is as before
  const purchase = V.purchaseVoucher(b, pb).xml;
  expect(purchase.includes('<VOUCHERNUMBER>PB-1</VOUCHERNUMBER>'), 'the bill carries its number on a Manual type');
  // 16 Dec 2026: the narration says the reason in words; everything else is as before
  const noted = V.creditNoteVoucher(b, cn).xml;
  expect(noted.includes('<NARRATION>Rate billed too high'), 'the reason in words');
  for (const [k, xml] of [['CREDIT_NOTE', noted.replace('<NARRATION>Rate billed too high', '<NARRATION>RATE_CORRECTION')], ['PURCHASE', purchase.replace('<VOUCHERNUMBER>PB-1</VOUCHERNUMBER>', '')]] as const) expect(sum(xml) === BEFORE[k], `${k}: ${sum(xml)}`);
  // 3 x 33.3335 is 100.0005: the document stored 100.01 (its last part of a return took what was left)
  const rest = creditNote(b, { qty: 3 });
  const t = orderTotals([{ taxableAmount: 100.01, cgstAmount: 2.5, sgstAmount: 2.5, igstAmount: 0, lineTotal: 105.01 }]);
  Object.assign(rest.lines[0], { rate: 33.3335, taxable_amount: 100.01, cgst_amount: 2.5, sgst_amount: 2.5, line_total: 105.01 });
  Object.assign(rest.h, { subtotal: t.subtotal, cgst_amount: 2.5, sgst_amount: 2.5, round_off: t.roundOff, total: t.grandTotal, on_account: t.grandTotal });
  const xml = V.creditNoteVoucher(b, rest).xml;
  expect(xml.includes('<RATE>33.3335/Kg</RATE><AMOUNT>-100.01</AMOUNT>') && balanced(xml), 'its own amount, balanced');
  expect(V.purchaseVoucher(b, bill(b, [{ qty: 3, rate: 33.3333 }], [])).xml.includes('<RATE>33.3333/Kg</RATE>'), 'a supplier bill’s rate has four');
  const own = bill(b, [{ qty: 3, rate: 33.33 }], []);
  Object.assign(own.lines[0], { taxable_amount: 100, cgst_amount: 2.5, sgst_amount: 2.5, line_total: 105 });
  Object.assign(own.h, { subtotal: 100, cgst_amount: 2.5, sgst_amount: 2.5, round_off: 0, grand_total: 105 });
  expect(V.purchaseVoucher(b, own).xml.includes('<AMOUNT>-100.00</AMOUNT>'), 'a supplier’s own rounding stops nothing');
});

it('a selling rate has up to four decimals, its amount two; quantity and amount decide whether it is the same, and the rate is shown; bring-in keeps the rate Tally gives', async () => {
  const b = book();
  // 3 x 33.3333 = 99.9999, rounded 100.00
  const xml = V.salesVoucher(b, salesDoc(b, {}, [{ qty: 3, price: 33.3333, gst: 5, item: tid('item-1'), godown: tid('gdn-chk') }])).xml;
  expect(xml.includes('<RATE>33.3333/Kg</RATE><AMOUNT>100.00</AMOUNT>'), 'four decimals, and the amount');
  const note = V.creditNoteVoucher(b, { ...creditNote(b, { qty: 2 }) }).xml;
  expect(note.includes('<RATE>52.50/Kg</RATE>'), 'two decimals stay two');
  const sent = parseVoucher(xml);
  const read = (rate: string, amount?: string) => parseVoucher(xml.replace('33.3333/Kg', rate).split('<AMOUNT>100.00<').join(`<AMOUNT>${amount ?? '100.00'}<`));
  expect(sameVoucher(sent, read('33.33/Kg')) && sameVoucher(sent, read('3.30/Nos')), 'whatever Tally gives back of the rate');
  expect(plainLines(sent).some((l) => /at 33\.3333$/.test(l.detail ?? '')) && plainLines(read('33.33/Kg')).some((l) => /at 33\.33$/.test(l.detail ?? '')), 'both sides show it');
  expect(sameVoucher(sent, read('33.3333/Kg', '99.99')) === false, 'the amount is exact');
  const look: any = { customer: async () => ({ id: tid('cust-1') }), item: async () => ({ itemId: tid('item-1'), godownId: tid('gdn-chk'), name: 'Sugar 1kg' }) };
  const plan = await planBringIn(sent, 1, b.mapping, look);
  expect((plan.steps[0].body as any).lines[0].rate === 33.3333, 'brought in at the rate Tally gives');
});


it('PLACEOFSUPPLY follows the order (0.2.0 D2-52, D8): a Ship to in Karnataka is Karnataka, the party keeps its state; a credit note follows its invoice', async () => {
  const b = book();
  const shipped = V.salesVoucher(b, salesDoc(b, { place_of_supply: '29', is_inter_state: true })).xml;
  expect(shipped.includes('<PLACEOFSUPPLY>Karnataka</PLACEOFSUPPLY>'), 'the order\'s place of supply, not the customer master\'s');
  expect(shipped.includes('<STATENAME>Kerala</STATENAME>'), 'the party\'s own state stays');
  expect(shipped.includes(`<LEDGERNAME>${b.mapping.ledgers.igst}</LEDGERNAME>`), 'and the tax is IGST, as the order split it');
  // No Ship to, or third party delivery: the order's place of supply is the customer's, as before
  expect(V.salesVoucher(b, salesDoc(b)).xml.includes('<PLACEOFSUPPLY>Kerala</PLACEOFSUPPLY>'), 'the customer\'s state');
  const note = creditNote(b, { qty: 2 });
  note.order = salesDoc(b, { place_of_supply: '29', is_inter_state: true }).h;
  expect(V.creditNoteVoucher(b, note).xml.includes('<PLACEOFSUPPLY>Karnataka</PLACEOFSUPPLY>'), 'a note follows its invoice\'s place of supply');
});
it('piece 12a F-b: an alteration clears the IRN and the e-way bill Tally may still hold when the document has none now; a create never sends empty tags', async () => {
  const b = book();
  const CLEARED_IRN = '<IRN></IRN><IRNACKNO></IRNACKNO><IRNACKDATE></IRNACKDATE><IRNQRCODE></IRNQRCODE>';
  const CLEARED_EWAY = '<EWAYBILLDETAILS.LIST></EWAYBILLDETAILS.LIST>';
  const sale = (action: 'CREATE' | 'ALTER', carried?: { irn: boolean | null; eway: boolean | null }, extra: Record<string, any> = {}) => V.salesVoucher(b, { ...salesDoc(b), ...extra }, action, carried).xml;
  expect(!sale('CREATE').includes('<IRN>') && !sale('CREATE').includes('<EWAYBILLDETAILS.LIST>'), 'a create sends no empty tags');
  for (const [what, carried] of [['carried', { irn: true, eway: true }], ['unknown', { irn: null, eway: null }], ['not said', undefined]] as const) {
    const xml = sale('ALTER', carried);
    expect(xml.includes(CLEARED_IRN) && xml.includes(CLEARED_EWAY) && balanced(xml), `${what}: an alteration sends both empty`);
  }
  const none = sale('ALTER', { irn: false, eway: false });
  expect(!none.includes('<IRN>') && !none.includes('<EWAYBILLDETAILS.LIST>'), 'known not carried: nothing to clear');
  const p = parseVoucher(sale('ALTER', { irn: true, eway: true }));
  expect(p.statutory?.irn === null && p.statutory?.ewayNo === null, 'the empty tags read as empty fields, never as a number');
  // A live IRN and e-way bill are sent as they are, never cleared
  const live = sale('ALTER', { irn: true, eway: true }, {
    document: { irn: 'IRN-9', ack_no: '9', ack_date: at, signed_qr: 'QR', is_sandbox: false, series_key: 'CR', fy: '26-27', series_no: 5 },
    eway: { status: 'ACTIVE', ewb_no: 'EWB-9', vehicle_no: 'KL 01 A 1', distance_km: 10, generated_at: at },
  });
  expect(live.includes('<IRN>IRN-9</IRN>') && !live.includes('<IRN></IRN>') && live.includes('<BILLNUMBER>EWB-9</BILLNUMBER>') && !live.includes(CLEARED_EWAY), 'the document’s own are sent');
  // A sandbox IRN never enters a REAL company's books: Tally's is cleared as if there were none
  const sandbox = V.salesVoucher({ ...b, mode: 'REAL' }, { ...salesDoc(b), document: { irn: 'IRN-S', ack_no: '1', ack_date: at, signed_qr: null, is_sandbox: true, series_key: 'CR', fy: '26-27', series_no: 5 } }, 'ALTER', { irn: true, eway: false }).xml;
  expect(sandbox.includes(CLEARED_IRN) && !sandbox.includes('IRN-S'), 'a sandbox IRN in REAL mode: cleared');
  // Nor does a sandbox e-Way Bill number: left out of a new voucher, cleared where Tally may hold one; a real number goes as it is
  const eway = (is_sandbox: boolean) => ({ status: 'EXPIRED', ewb_no: 'EWB-S', vehicle_no: 'KL 01 A 1', distance_km: 10, generated_at: at, is_sandbox });
  const real = (action: 'CREATE' | 'ALTER', sample: boolean, carried?: boolean) =>
    V.salesVoucher({ ...b, mode: 'REAL' }, { ...salesDoc(b), eway: eway(sample) as any }, action, { irn: false, eway: carried ?? null }).xml;
  expect(!real('CREATE', true).includes('<EWAYBILLDETAILS.LIST>'), 'a sandbox e-Way Bill in REAL mode: not sent');
  expect(real('ALTER', true, true).includes(CLEARED_EWAY) && !real('ALTER', true, true).includes('EWB-S'), 'and cleared where Tally carries it');
  expect(!real('ALTER', true, false).includes('<EWAYBILLDETAILS.LIST>'), 'nothing sent where Tally is known to carry none');
  expect(real('ALTER', false).includes('<BILLNUMBER>EWB-S</BILLNUMBER>'), 'a real one is sent');
  // A credit note carries the IRN only; a note without reference has none at all
  const cn = V.creditNoteVoucher(b, creditNote(b, { qty: 1 }), 'ALTER', { irn: null, eway: null }).xml;
  expect(cn.includes(CLEARED_IRN) && !cn.includes('<EWAYBILLDETAILS.LIST>'), 'a credit note: the IRN cleared, no e-way bill');
  // 0.2.0 piece 13a: a note whose IRN was cancelled (compliance's document CANCELLED, its IRN columns kept) carries none, so an
  // alteration clears Tally's where it may hold one, and sends nothing where Tally is known to hold none
  const irnDoc = { credit_note_id: tid('cn-1'), status: 'GENERATED', irn: 'IRN-CN', ack_no: '1', ack_date: at, signed_qr: null, is_sandbox: false };
  const liveCn = V.creditNoteVoucher(b, { ...creditNote(b, { qty: 1 }), document: irnDoc }, 'ALTER', { irn: true, eway: null }).xml;
  const cancelledCn = V.creditNoteVoucher(b, { ...creditNote(b, { qty: 1 }), document: { ...irnDoc, status: 'CANCELLED' } }, 'ALTER', { irn: true, eway: null }).xml;
  const knownNone = V.creditNoteVoucher(b, { ...creditNote(b, { qty: 1 }), document: { ...irnDoc, status: 'CANCELLED' } }, 'ALTER', { irn: false, eway: null }).xml;
  expect(liveCn.includes('<IRN>IRN-CN</IRN>') && cancelledCn.includes(CLEARED_IRN) && !cancelledCn.includes('IRN-CN') && !knownNone.includes('<IRN>'), 'a note’s cancelled IRN: cleared in Tally where it may hold one');
});

it('piece 13a: a credit note’s cancelled IRN moves its key (so the scan alters it); an IRN that only arrives does not', async () => {
  const readers = new FakeReaders();
  const doc = (id: string, status: string) => ({ credit_note_id: tid(id), status, irn: `IRN-${id}`, ack_no: '1', ack_date: at, signed_qr: null, is_sandbox: false });
  readers.set('v_credit_note_documents', [doc('cn-a', 'CANCELLED'), doc('cn-b', 'GENERATED')]);
  const owners = new OwnerReaderService(readers as any);
  const rows = ['cn-a', 'cn-b', 'cn-c'].map((id) => ({ company_id: 'CTL', doc_id: tid(id), doc_no: id, at, ready: true, cancelled: false, key: '2' }));
  const keys = await owners.ownerKeys('CREDIT_NOTE', 'CTL', rows);
  const [a, bb, c] = rows.map((r) => owners.toSource('CREDIT_NOTE', r, keys?.get(r.doc_id)).key);
  expect(a === '2|IRN_CANCELLED' && bb === '2' && c === '2', `cancelled: moved; generated or none: as before (${[a, bb, c].join(', ')})`);
  expect((await owners.ownerKeys('RECEIPT', 'CTL', rows)) === undefined, 'a receipt has no other owner’s key');
});

it('piece 13a: the outcome of a Cancel or Alter (contract 1b): when it is due, and the event it makes', async () => {
  const job = { id: tid('job-1'), companyId: 'CTL', kind: 'SALES', docId: tid('so-1'), docNo: 'CR-1', action: 'CANCEL', lane: 'VOUCHER', state: 'SYNCED', errorCode: null, errorText: null, heldReason: null, remoteId: tid('so-1'), cancelSentAt: at, outcomeState: null } as any;
  expect(outcomeOf(job) === 'CONFIRMED' && outcomeOf({ ...job, state: 'VERIFIED', outcomeState: 'REFUSED' }) === 'CONFIRMED', 'confirmed, after a refusal too');
  expect(outcomeOf({ ...job, outcomeState: 'CONFIRMED' }) === null && outcomeOf({ ...job, action: 'CREATE' }) === null && outcomeOf({ ...job, lane: 'MASTER' }) === null, 'once; never a CREATE or a master');
  expect(outcomeOf({ ...job, state: 'DLQ' }) === 'REFUSED' && outcomeOf({ ...job, action: 'ALTER', state: 'DRIFT' }) === 'REFUSED' && outcomeOf({ ...job, state: 'HELD', errorCode: 'CHANGED_IN_TALLY' }) === 'REFUSED', 'refused: a person’s, an alteration read back different, changed in Tally');
  expect(outcomeOf({ ...job, state: 'DRIFT' }) === null, 'a cancel read back cancelled with something odd: Tally holds it cancelled, never told refused (told confirmed once a person settles it)');
  expect(outcomeOf({ ...job, state: 'DLQ', outcomeState: 'REFUSED' }) === null && outcomeOf({ ...job, state: 'HELD', errorCode: 'TALLY_STOPPED_ON_IT' }) === null && outcomeOf({ ...job, state: 'QUEUED' }) === null, 'a refusal once; waiting says nothing');
  const done = outcomeMessage(job, 'CONFIRMED', at);
  expect(done.topic === 'tally-sync-events' && done.key === `CTL:SALES:${tid('so-1')}` && done.headers?.eventType === 'choice.tally.voucher_cancelled', 'topic, key, header');
  expect(done.value.eventId === `${tid('job-1')}:CONFIRMED` && done.value.action === 'CANCEL' && done.value.jobId === tid('job-1') && done.value.cancelSent === undefined && done.value.code === undefined, 'confirmed: no refusal fields');
  const refusedNow = outcomeMessage({ ...job, state: 'DLQ', errorCode: 'SET_AGAINST', errorText: 'Tally holds Receipt R-1 set against it' }, 'REFUSED', at);
  expect(refusedNow.value.eventType === 'choice.tally.voucher_refused' && refusedNow.value.cancelSent === true && refusedNow.value.code === 'SET_AGAINST' && refusedNow.value.reason === 'Tally holds Receipt R-1 set against it', 'refused: code, reason, cancelSent');
  const drift = outcomeMessage({ ...job, action: 'ALTER', state: 'DRIFT', cancelSentAt: null }, 'REFUSED', at);
  expect(drift.value.code === 'READ_BACK_DIFFERS' && drift.value.cancelSent === undefined && /read-back/.test(String(drift.value.reason)), 'a read-back that differs: its own code; cancelSent only on a cancel');
  expect(outcomeMessage({ ...job, action: 'ALTER' }, 'CONFIRMED', at).value.eventType === 'choice.tally.voucher_altered', 'an alteration confirmed');
  const gone = outcomeMessage({ ...job, action: 'CREATE', state: 'WITHDRAWN', cancelSentAt: null }, 'WITHDRAWN', at);
  expect(gone.value.eventType === 'choice.tally.voucher_cancelled' && gone.value.withdrawn === true && gone.value.action === 'CANCEL' && gone.value.eventId === `${tid('job-1')}:WITHDRAWN`, 'a CREATE withdrawn: cancelled, withdrawn, named by the CREATE');
  // F-d: the bills a voucher opens on its party's ledger, New Ref only
  const opened = openedBills({ voucherType: 'Sales', number: 'CR-1', date: '2026-12-01', party: 'P', narration: null, stock: [], ledgers: [
    { ledger: 'P', amount: -100, party: true, bills: [{ name: 'CR-1', type: 'New Ref', amount: -100 }, { name: 'CR-0', type: 'Agst Ref', amount: 10 }] },
    { ledger: 'GST SALES', amount: 100, party: false, bills: [] },
  ] });
  expect(opened.length === 1 && opened[0].ledger === 'P' && opened[0].name === 'CR-1' && openedBills(null).length === 0, 'its New Ref names');
  expect(setAgainstText({ voucherType: 'Receipt', number: 'R-1' }).startsWith('Tally holds Receipt R-1 set against'), 'the reason names the other voucher’s type and number');
});

it('every document produces balanced XML in its voucher type', async () => {
  const b = book();
  const sale = V.salesVoucher(b, salesDoc(b));
  expect(sale.voucherType === 'Sales (R) Retail' && balanced(sale.xml), 'sales');
  const receipt = V.receiptVoucher(b, { h: { company_id: 'CTL', doc_id: tid('r1'), doc_no: 'RCT-1', customer_id: tid('cust-1'), order_id: tid('so-1'), context: 'COUNTER', total: 110, at, ready: true, key: '' }, allocations: [], tenders: [{ doc_id: tid('r1'), component_id: tid('c'), mode: 'CASH', amount: 60, reference: null, bank_name: null, cheque_date: null }, { doc_id: tid('r1'), component_id: tid('d'), mode: 'CHEQUE', amount: 50, reference: '000123', bank_name: 'Federal Bank', cheque_date: ist(at) }], order: salesDoc(b).h });
  expect(receipt.voucherType === 'Receipt' && balanced(receipt.xml) && receipt.xml.includes('<VOUCHERNUMBER>RCT-1</VOUCHERNUMBER>'), 'receipt, with the app’s RCT number (D-N1)');
  const petty = V.pettyVoucher(b, { company_id: 'CTL', doc_id: tid('p1'), doc_no: 'PCV-1', head_id: tid('head-1'), paid_to: 'Tea stall', amount: 120, status: 'PAID', at, ready: true, cancelled: false, key: '' });
  expect(petty.voucherType === 'Payment' && balanced(petty.xml) && petty.xml.includes('STAFF WELFARE'), 'petty cash');
  const md = V.cashToMdVoucher(b, { company_id: 'CTL', doc_id: tid('m1'), doc_no: 'CMD-1', amount: 500, note: null, debit_ledger: 'CASH TAKEN BY MD', credit_ledger: 'CASH IN HAND - OFFICE', at, ready: true, cancelled: false, key: '' });
  expect(balanced(md.xml) && md.xml.includes('CASH TAKEN BY MD'), 'cash to the MD');
  for (const type of ['DEPOSIT', 'WITHDRAWAL', 'BANK_TO_BANK'] as const) {
    const c = V.contraVoucher(b, { company_id: 'CTL', doc_id: tid(`c-${type}`), doc_no: 'CTR-1', type, from_bank_id: tid('bank-1'), to_bank_id: tid('bank-2'), amount: 300, reference: 'REF', note: null, at, ready: true, cancelled: false, key: '' });
    expect(c.voucherType === 'Contra' && balanced(c.xml), `contra ${type}`);
  }
  for (const [name, d] of [['goods', creditNote(b, { qty: 1 })], ['value', creditNote(b, { value: 5 })]] as const) {
    const n = V.creditNoteVoucher(b, d);
    expect(n.voucherType === 'Credit Note' && balanced(n.xml) && n.seriesKey === 'CN' && n.seriesNo === 281, `credit note ${name}`);
  }
  const adj = V.stockDocVoucher(b, { h: { company_id: 'CTL', doc_id: tid('sd1'), doc_no: 'ADJ-1', kind: 'ADJUSTMENT', source: 'MANUAL', reason: 'SHORT_FOUND', note: null, godown_id: tid('gdn-chk'), at, ready: true, key: '' }, lines: [{ line_id: tid('x'), doc_id: tid('sd1'), item_id: tid('item-1'), qty: -1, tally_stock_item: null }], cost: [{ line_id: tid('x'), doc_id: tid('sd1'), value: -48.75 }] })!;
  expect(adj.voucherType === 'Stock Journal' && balanced(adj.xml) && adj.xml.includes('INVENTORYENTRIESOUT.LIST'), 'adjustment out');
  // A stock count: one journal for the whole document, what was over in and what was short out, each under the name of the godown counted
  const count = (godown: string) => parseVoucher(V.stockDocVoucher(b, { h: { company_id: 'CTL', doc_id: tid(`sc-${godown}`), doc_no: 'ADJ-2', kind: 'ADJUSTMENT', source: 'STOCK_COUNT', reason: 'COUNT_VARIANCE', note: 'SC-1', godown_id: tid(godown), at, ready: true, key: '' }, lines: [-1, 2].map((qty) => ({ line_id: tid(`sc${qty}`), doc_id: tid(`sc-${godown}`), item_id: tid('item-1'), qty, tally_stock_item: null })), cost: [-1, 2].map((qty) => ({ line_id: tid(`sc${qty}`), doc_id: tid(`sc-${godown}`), value: qty * 48.75 })) })!.xml);
  const counted = (godown: string) => count(godown).stock.map((s) => [s.item, s.qty, s.amount].join(' ')).sort().join('; ');
  const sugar = (name: string) => `${name} -1 48.75; ${name} 2 -97.5`;
  expect(counted('gdn-chk') === sugar('Sugar 1kg') && counted('gdn-wm') === sugar('WM-Sugar 1kg'), `a count's journal, per godown (${counted('gdn-chk')} | ${counted('gdn-wm')})`);
  const wo = V.stockDocVoucher(b, { h: { company_id: 'CTL', doc_id: tid('sd2'), doc_no: 'WO-1', kind: 'WRITE_OFF', source: 'MANUAL', reason: 'DAMAGED', note: null, godown_id: tid('gdn-chk'), at, ready: true, key: '' }, lines: [{ line_id: tid('y'), doc_id: tid('sd2'), item_id: tid('item-1'), qty: 1, tally_stock_item: null }], cost: [{ line_id: tid('y'), doc_id: tid('sd2'), value: 48.75 }] })!;
  expect(balanced(wo.xml) && wo.xml.includes('INVENTORYENTRIESOUT.LIST'), 'write-off goes out');
  const refund = V.refundVoucher(b, { company_id: 'CTL', doc_id: tid('cn-1'), cn_no: 'CTL/CN-281/26-27', customer_id: tid('cust-1'), cash_refunded: 20, at, ready: true, cancelled: false, key: '' });
  const rp = parseVoucher(refund.xml);
  expect(rp.voucherType === 'Payment' && rp.ledgers[0].bills[0].type === 'Agst Ref' && balanced(refund.xml) && refund.parents.includes(refOf('CTL', 'CREDIT_NOTE', tid('cn-1'))) && refund.remoteId === refOf('CTL', 'CN_REFUND', tid('cn-1')), 'refund against the note, after it');
});

it('credit notes: New Ref on account, value-only lines carry no quantity, Agst Ref netted per bill', async () => {
  const b = book();
  const onAccount = parseVoucher(V.creditNoteVoucher(b, creditNote(b, { value: 5 })).xml);
  const party = onAccount.ledgers.find((l) => l.party)!;
  expect(party.bills.map((x) => x.type).join() === 'New Ref' && party.bills[0].name === 'CTL/CN-281/26-27', 'New Ref named after the note');
  expect(!V.creditNoteVoucher(b, creditNote(b, { value: 5 })).xml.includes('<ACTUALQTY>'), 'value-only: no quantity tags');
  const d = creditNote(b, { value: 5, onAccount: 0, allocations: [
    { doc_id: tid('cn-1'), allocation_id: tid('a1'), bill_id: tid('bill-1'), ref: 'CR-00005/26-27', amount: 5.26, source: 'ISSUE', created_at: at, bill_order_id: tid('so-1') },
    { doc_id: tid('cn-1'), allocation_id: tid('a2'), bill_id: tid('bill-2'), ref: 'CR-00004/26-27', amount: 3, source: 'SET_OFF', created_at: at, bill_order_id: 'so-0' },
    { doc_id: tid('cn-1'), allocation_id: tid('a3'), bill_id: tid('bill-2'), ref: 'CR-00004/26-27', amount: -3, source: 'REVERSAL', created_at: at, bill_order_id: 'so-0' },
  ] });
  const bills = parseVoucher(V.creditNoteVoucher(b, d).xml).ledgers.find((l) => l.party)!.bills;
  expect(bills.length === 1 && bills[0].type === 'Agst Ref' && bills[0].name === 'CR-00005/26-27', 'a bill netted to zero is left out');
});

it('a credit note without reference (D2-52) is a financial note: party credited against the discount ledger, no GST, no stock, the same CN series', async () => {
  const b = book();
  const base = creditNote(b, { value: 5 });
  const plain = { ...base, h: { ...base.h, kind: 'ON_ACCOUNT', order_id: null, invoice_no: null, reason: 'SCHEME', subtotal: 500.5, cgst_amount: 0, sgst_amount: 0, igst_amount: 0, discount_amount: 0, round_off: 0, total: 500.5, on_account: 500.5, has_goods: false }, lines: [] } as any;
  const v = V.creditNoteVoucher(b, plain);
  const p = parseVoucher(v.xml);
  expect(v.voucherType === 'Credit Note' && balanced(v.xml) && v.seriesKey === 'CN' && v.seriesNo === 281 && v.parents.length === 0, 'the Credit Note type, in the CN series, waiting for no sale');
  expect(v.xml.includes('OBJVIEW="Accounting Voucher View"') && v.xml.includes('<ISINVOICE>No</ISINVOICE>'), 'accounting view, not an invoice');
  expect(p.stock.length === 0 && !v.xml.includes('INVENTORYENTRIES'), 'no stock item');
  expect(!/CGST|SGST|IGST|GST SALES|PARTYGSTIN|PLACEOFSUPPLY|GSTREGISTRATIONTYPE|IRN/.test(v.xml), 'no GST ledger and no GST tag');
  const party = p.ledgers.find((l) => l.party)!;
  const others = p.ledgers.filter((l) => !l.party);
  expect(party.amount === 500.5 && party.bills.map((x) => `${x.type} ${x.name} ${x.amount}`).join() === 'New Ref CTL/CN-281/26-27 500.5', 'party credited, New Ref named after the note');
  expect(others.length === 1 && others[0].ledger === 'Trade Discount' && others[0].amount === -500.5, `the discount ledger debited (${JSON.stringify(others)})`);
  expect(v.xml.includes('Credit note without reference, no GST: Scheme or promotion'), 'the narration says what it is, in words');
  // A ledger of its own in the mapping wins
  b.mapping.ledgers.creditNoteWithoutRef = 'REBATE ALLOWED';
  expect(parseVoucher(V.creditNoteVoucher(b, plain).xml).ledgers.find((l) => !l.party)!.ledger === 'REBATE ALLOWED', 'the mapped ledger');
  delete b.mapping.ledgers.creditNoteWithoutRef;
  // Set against a bill later: Agst Ref for it, New Ref for the rest
  const set = V.creditNoteVoucher(b, { ...plain, h: { ...plain.h, on_account: 200.5 }, allocations: [{ doc_id: tid('cn-1'), allocation_id: tid('a1'), bill_id: tid('bill-1'), ref: 'CR-00005/26-27', amount: 300, source: 'SET_OFF', created_at: at, bill_order_id: tid('so-1') }] }, 'ALTER');
  expect(parseVoucher(set.xml).ledgers.find((l) => l.party)!.bills.map((x) => x.type).join() === 'Agst Ref,New Ref' && set.parents.includes(refOf('CTL', 'SALES', tid('so-1'))), 'set off: Agst Ref, after that bill’s sale');
  // Figures with tax or lines are not this kind of note
  await throws(() => V.creditNoteVoucher(b, { ...plain, h: { ...plain.h, cgst_amount: 1 } }), 'AMOUNT_MISMATCH', 'tax on a note without reference');
  await throws(() => V.creditNoteVoucher(b, { ...plain, lines: base.lines }), 'AMOUNT_MISMATCH', 'lines on a note without reference');
  // A note with reference is byte for byte as before (the SHA-256 in the price-level test) and keeps its GST
  expect(/GST SALES/.test(V.creditNoteVoucher(b, base).xml) && V.creditNoteVoucher(b, base).xml.includes('Invoice Voucher View'), 'with reference: GST and the invoice view');
});

it('returned goods reach Tally at the inspection sign-off: actual 0 at issue, good + damaged after', async () => {
  const b = book();
  const atIssue = parseVoucher(V.creditNoteVoucher(b, creditNote(b, { qty: 3 })).xml);
  expect(atIssue.stock[0].qty === 0 && V.creditNoteVoucher(b, creditNote(b, { qty: 3 })).xml.includes('<BILLEDQTY>3.000 Kg</BILLEDQTY>'), 'billed 3, actual 0 at issue');
  const inspection = { company_id: 'CTL', inspection_id: tid('ins-1'), credit_note_id: tid('cn-1'), status: 'INSPECTED', inspected_at: at, line_id: tid('il'), credit_note_line_id: tid('cl1'), item_id: tid('item-1'), returned_qty: 3, godown_id: tid('gdn-wm'), good_qty: 1, damaged_qty: 1, not_received_qty: 1, tally_stock_item: null };
  const signed = V.creditNoteVoucher(b, creditNote(b, { qty: 3, inspection }), 'ALTER');
  const p = parseVoucher(signed.xml);
  expect(p.stock[0].qty === 2 && p.stock[0].item === 'WM-Sugar 1kg' && signed.xml.includes('ACTION="Alter"'), 'good + damaged into the WM- item it went back to');
  expect(signed.xml.includes('<GODOWNNAME>Main Location</GODOWNNAME>') && signed.xml.includes('<BATCHNAME>Primary Batch</BATCHNAME>'), 'Tally’s godown and batch');
});

it('a release and a transfer Tally cannot see give no voucher; a transfer to World Market posts to the WM- item', async () => {
  const b = book();
  expect(V.stockDocVoucher(b, { h: { company_id: 'CTL', doc_id: tid('r'), doc_no: 'REL-1', kind: 'RELEASE', source: null, reason: null, note: null, godown_id: tid('gdn-chk'), at, ready: true, key: '' }, lines: [], cost: [] }) === null, 'release: no voucher');
  const same = { h: { company_id: 'CTL', doc_id: tid('t0'), doc_no: 'DC-0', from_godown_id: tid('gdn-chk'), to_godown_id: tid('gdn-chk'), status: 'RECEIVED', at, ready: true, key: '' }, lines: [{ doc_id: tid('t0'), line_id: tid('tl'), item_id: tid('item-1'), qty: 1 }], cost: [{ line_id: tid('tl'), doc_id: tid('t0'), value: 10 }] };
  expect(V.transferVoucher(b, same as any) === null, 'same Tally item: no voucher');
  const toWm = V.transferVoucher(b, { ...same, h: { ...same.h, to_godown_id: tid('gdn-wm') } } as any)!;
  const p = parseVoucher(toWm.xml);
  expect(p.stock.find((s) => s.qty < 0)?.item === 'Sugar 1kg' && p.stock.find((s) => s.qty > 0)?.item === 'WM-Sugar 1kg' && toWm.masters.includes(refOf('CTL', 'WM_ITEM', tid('item-1'))), 'main out, WM- in, WM- master needed');
  const wm = V.wmItemMaster(b, b.items.get(tid('item-1'))!);
  expect(wm.xml.includes('<PARENT>WOLRD MARKET</PARENT>') && wm.docNo === 'WM-Sugar 1kg', 'the WM- master in the WM group');
});

it('the arithmetic matches the invoice: discount and freight lines, the half paisa, and a mismatch goes to a person', async () => {
  const b = book();
  const v = V.salesVoucher(b, salesDoc(b, { extra_charges: 150, discount_amount: 40 }));
  const p = parseVoucher(v.xml);
  const led = (n: string) => p.ledgers.find((l) => l.ledger === n);
  expect(led('CARRIAGE OUTWARDS')?.amount === 150 && led('Trade Discount')?.amount === -40 && balanced(v.xml), 'freight credit, discount negative, balanced');
  expect(lineAmounts(1, 175.8, 5, false).cgstAmount === 4.4, '175.80 at 5%: CGST 4.40');
  const d = salesDoc(b);
  d.h.grand_total += 1;
  try {
    V.salesVoucher(b, d);
    expect(false, 'a stored total that differs is refused');
  } catch (e: any) {
    expect(e.code === 'AMOUNT_MISMATCH' && /differs/.test(e.message), 'AMOUNT_MISMATCH');
  }
});

it('0.2.0 D2-52: freight carries 18% GST on the duty ledgers (5% goods, 0% goods, inter-state), worked out by hand to the paisa', async () => {
  const b = book();
  const item = tid('item-1');
  const godown = tid('gdn-chk');
  // 10 x 25.50 and 2 x 420.00 at 5% (1,095.00); 100 x 55.00 at 0% (5,500.00)
  const fivePct = [{ qty: 10, price: 25.5, gst: 5, item, godown }, { qty: 2, price: 420, gst: 5, item, godown }];
  const ledgersOf = (doc: any) => {
    const v = V.salesVoucher(b, doc);
    const p = parseVoucher(v.xml);
    const amount = (n: string) => p.ledgers.find((l) => l.ledger === n)?.amount ?? 0;
    return { cgst: amount('CGST'), sgst: amount('SGST'), igst: amount('IGST'), freight: amount('CARRIAGE OUTWARDS'), roundOff: amount('ROUNDED OFF'), party: p.ledgers.find((l) => l.party)!.amount, balanced: balanced(v.xml) };
  };
  // Goods CGST = SGST 27.38 (6.375 -> 6.38, and 21.00), freight 31.50 + 31.50: 1,095.00 + 54.76 + 350.00 + 63.00 = 1,562.76
  const intra = ledgersOf(salesDoc(b, { extra_charges: 350 }, fivePct));
  expect(intra.cgst === 58.88 && intra.sgst === 58.88 && intra.igst === 0 && intra.freight === 350 && intra.roundOff === 0.24 && intra.party === -1563 && intra.balanced, `5% plus freight: ${JSON.stringify(intra)}`);
  // 0% goods: the freight's 45.00 + 45.00 is the only tax; 5,500.00 + 500.00 + 90.00 = 6,090.00
  const zero = ledgersOf(salesDoc(b, { extra_charges: 500 }, [{ qty: 100, price: 55, gst: 0, item, godown }]));
  expect(zero.cgst === 45 && zero.sgst === 45 && zero.freight === 500 && zero.roundOff === 0 && zero.party === -6090 && zero.balanced, `0% plus freight: ${JSON.stringify(zero)}`);
  // Inter-state: goods IGST 54.75, freight 275.50 x 18% = 49.59; 1,095.00 + 54.75 + 275.50 + 49.59 = 1,474.84
  const inter = ledgersOf(salesDoc(b, { extra_charges: 275.5, is_inter_state: true }, fivePct));
  expect(inter.igst === 104.34 && inter.cgst === 0 && inter.sgst === 0 && inter.freight === 275.5 && inter.roundOff === 0.16 && inter.party === -1475 && inter.balanced, `inter-state plus freight: ${JSON.stringify(inter)}`);
  // The stored grand total without the freight's GST is refused, never posted
  const old = salesDoc(b, { extra_charges: 350 }, fivePct);
  old.h.grand_total = 1500;
  try {
    V.salesVoucher(b, old);
    expect(false, 'a total without the freight GST is refused');
  } catch (e: any) {
    expect(e.code === 'AMOUNT_MISMATCH', 'AMOUNT_MISMATCH');
  }
});

it('every line keeps Tally’s roles and signs; receipts settle by Agst Ref; supplier payments by the supplier’s bill number', async () => {
  const b = book();
  const v = parseXml(V.salesVoucher(b, salesDoc(b)).xml);
  const lines = LEDGER_LISTS.flatMap((x) => filled(v, x));
  const party = lines.find((l) => val(l, 'ISPARTYLEDGER') === 'Yes')!;
  expect(val(party, 'ISDEEMEDPOSITIVE') === 'Yes' && num(val(party, 'AMOUNT')) < 0, 'party debit, deemed positive');
  expect(lines.filter((x) => val(x, 'ISPARTYLEDGER') !== 'Yes').every((l) => val(l, 'ISDEEMEDPOSITIVE') === 'No'), 'every other sale line No');
  expect(kids(kids(v, 'ALLINVENTORYENTRIES.LIST')[0], 'BATCHALLOCATIONS.LIST').length === 1, 'one batch allocation');
  const r = parseVoucher(V.receiptVoucher(b, { h: { company_id: 'CTL', doc_id: tid('r1'), doc_no: 'RCT-1', customer_id: tid('cust-1'), order_id: tid('so-1'), context: 'COUNTER', total: 110, at, ready: true, key: '' }, allocations: [], tenders: [{ doc_id: tid('r1'), component_id: tid('c'), mode: 'CASH', amount: 110, reference: null, bank_name: null, cheque_date: null }], order: salesDoc(b).h }).xml);
  expect(JSON.stringify(r.ledgers.find((l) => l.amount > 0)!.bills) === JSON.stringify([{ name: 'CR-00005/26-27', type: 'Agst Ref', amount: 110 }]), 'receipt Agst Ref the invoice');
  const pay = parseVoucher(V.supplierPaymentVoucher(b, { h: { company_id: 'CTL', doc_id: tid('p1'), doc_no: 'PAY-1', supplier_id: tid('sup-1'), amount: 500, mode: 'BANK', reference: 'NEFT1', bank_name: null, cheque_date: null, from_counter: false, at, ready: true, key: '' }, allocations: [{ doc_id: tid('p1'), bill_id: tid('pb-1'), ref: 'PB-1', amount: 500, supplier_bill_no: 'KT/889', bill_status: 'ACCEPTED' }] }).xml);
  expect(pay.ledgers.find((l) => l.party && l.ledger === 'Kerala Traders')!.bills[0].name === 'KT/889', 'Agst Ref by the supplier’s bill number');
});

it('4 Dec 2026 (TALLY-DATA-CHECK 6c): an Invoice-view voucher as TallyPrime gives it back, LEDGERENTRIES and ALLLEDGERENTRIES, is read with each line once', async () => {
  const line = (list: string, ledger: string, amount: string, party = false, bill = '') =>
    `<${list}><LEDGERNAME>${ledger}</LEDGERNAME><ISDEEMEDPOSITIVE>${amount.startsWith('-') ? 'Yes' : 'No'}</ISDEEMEDPOSITIVE><ISPARTYLEDGER>${party ? 'Yes' : 'No'}</ISPARTYLEDGER><AMOUNT>${amount}</AMOUNT>${bill}</${list}>`;
  const bill = '<BILLALLOCATIONS.LIST><NAME>ZZT-1</NAME><BILLTYPE>New Ref</BILLTYPE><AMOUNT>-105.00</AMOUNT></BILLALLOCATIONS.LIST>';
  // The shape of the 4 Dec reply (test names): the stock line with its allocation, the entered lines, then every ledger again
  const reply =
    '<VOUCHER VCHTYPE="Sales (I) Institutions"><DATE>20261202</DATE><VOUCHERTYPENAME>Sales (I) Institutions</VOUCHERTYPENAME><VOUCHERNUMBER>CW-1/26-27</VOUCHERNUMBER>' +
    '<ALLINVENTORYENTRIES.LIST><STOCKITEMNAME>TEST ITEM</STOCKITEMNAME><ISDEEMEDPOSITIVE>No</ISDEEMEDPOSITIVE><RATE>100.00/Nos</RATE><AMOUNT>100.00</AMOUNT><ACTUALQTY> 1 Nos</ACTUALQTY><BILLEDQTY> 1 Nos</BILLEDQTY>' +
    '<ACCOUNTINGALLOCATIONS.LIST><LEDGERNAME>GST SALES</LEDGERNAME><AMOUNT>100.00</AMOUNT></ACCOUNTINGALLOCATIONS.LIST></ALLINVENTORYENTRIES.LIST>' +
    line('LEDGERENTRIES.LIST', 'TEST PARTY', '-105.00', true, bill) + line('LEDGERENTRIES.LIST', 'CGST', '2.50') + line('LEDGERENTRIES.LIST', 'SGST', '2.50') +
    line('ALLLEDGERENTRIES.LIST', 'TEST PARTY', '-105.00', true, bill) + line('ALLLEDGERENTRIES.LIST', 'CGST', '2.50') + line('ALLLEDGERENTRIES.LIST', 'SGST', '2.50') + line('ALLLEDGERENTRIES.LIST', 'GST SALES', '100.00') +
    '</VOUCHER>';
  const p = parseVoucher(reply);
  expect(JSON.stringify(p.ledgers.map((l) => l.ledger)) === JSON.stringify(['TEST PARTY', 'CGST', 'SGST']), `the entered lines once (${p.ledgers.map((l) => l.ledger)})`);
  expect(p.ledgers.filter((l) => l.party).length === 1 && p.ledgers[0].bills.length === 1 && p.stock.length === 1 && p.stock[0].ledger === 'GST SALES', 'the party and its bill once; the sales ledger on its stock line');
  expect(voucherBalance(parseXml(reply)) === 0, 'and it balances, as every voucher Tally accepts does');
  const accounting = '<VOUCHER VCHTYPE="Receipt"><DATE>20261202</DATE><VOUCHERTYPENAME>Receipt</VOUCHERTYPENAME>' + line('ALLLEDGERENTRIES.LIST', 'TEST PARTY', '1.00', true) + line('ALLLEDGERENTRIES.LIST', 'CASH IN HAND - OFFICE', '-1.00') + '</VOUCHER>';
  expect(parseVoucher(accounting).ledgers.length === 2 && voucherBalance(parseXml(accounting)) === 0, 'an Accounting-view voucher: ALLLEDGERENTRIES alone, read as it is');
});

it('8 Dec 2026 (TALLY-DATA-CHECK 6j): a Stock Journal read back with its lines twice, and an On Account allocation Tally adds, are no change', async () => {
  const b = book();
  // The Stock Journal as tally-sync sends it, and as TallyPrime gave it back: the in list again as ALLINVENTORYENTRIES
  const sj = V.stockDocVoucher(b, { h: { company_id: 'CTL', doc_id: tid('sj-6j'), doc_no: 'ADJ-6J', kind: 'ADJUSTMENT', source: 'MANUAL', reason: 'SHORT_FOUND', note: null, godown_id: tid('gdn-chk'), at, ready: true, key: '' }, lines: [{ line_id: tid('sj-6j-1'), doc_id: tid('sj-6j'), item_id: tid('item-1'), qty: 1, tally_stock_item: null }], cost: [{ line_id: tid('sj-6j-1'), doc_id: tid('sj-6j'), value: 1 }] } as any);
  expect(!!sj && sj.xml.includes('<INVENTORYENTRIESIN.LIST>') && !sj.xml.includes('ALLINVENTORYENTRIES'), `the builder sends the in list only (${sj?.xml.slice(0, 80)})`);
  const inList = /<INVENTORYENTRIESIN\.LIST>.*?<\/INVENTORYENTRIESIN\.LIST>/s.exec(sj!.xml)![0];
  const asRead = sj!.xml.replace(/<\/VOUCHER>/, `${inList.replace(/INVENTORYENTRIESIN\.LIST/g, 'ALLINVENTORYENTRIES.LIST')}</VOUCHER>`);
  const sent = parseVoucher(sj!.xml);
  const read = parseVoucher(asRead);
  expect(read.stock.length === sent.stock.length && sameVoucher(sent, read), `each stock line once: no change (${read.stock.length} lines read, ${sent.stock.length} sent)`);
  expect(voucherBalance(parseXml(asRead)) === voucherBalance(parseXml(sj!.xml)), 'the balance counts each line once too');
  const doubled = parseVoucher(asRead.replace(/<\/VOUCHER>/, `${inList}</VOUCHER>`));
  expect(!sameVoucher(sent, doubled), 'a line Tally really holds twice is still a change');
  const sale = '<VOUCHER VCHTYPE="Sales (I) Institutions"><DATE>20261202</DATE><VOUCHERTYPENAME>Sales (I) Institutions</VOUCHERTYPENAME><ALLINVENTORYENTRIES.LIST><STOCKITEMNAME>TEST ITEM</STOCKITEMNAME><ISDEEMEDPOSITIVE>No</ISDEEMEDPOSITIVE><AMOUNT>1.00</AMOUNT><ACTUALQTY> 1 Nos</ACTUALQTY></ALLINVENTORYENTRIES.LIST></VOUCHER>';
  expect(parseVoucher(sale).stock.length === 1, 'a sale: ALLINVENTORYENTRIES alone, read as it is');
  // The credit note without reference as sent, and as TallyPrime gave it back: On Account on the bill-wise discount ledger line
  const base = creditNote(b, { value: 1 });
  const cn = V.creditNoteVoucher(b, { ...base, h: { ...base.h, kind: 'ON_ACCOUNT', order_id: null, invoice_no: null, reason: 'SCHEME', subtotal: 1, cgst_amount: 0, sgst_amount: 0, igst_amount: 0, discount_amount: 0, round_off: 0, total: 1, on_account: 1, has_goods: false }, lines: [] } as any).xml;
  const discount = parseVoucher(cn).ledgers.find((l) => !l.party)!;
  expect(discount.bills.length === 0, 'the builder sends the discount line with no allocation');
  const onAccount = (amount: string) => `<BILLALLOCATIONS.LIST><NAME></NAME><BILLTYPE>On Account</BILLTYPE><AMOUNT>${amount}</AMOUNT></BILLALLOCATIONS.LIST>`;
  const withOnAccount = cn.replace(new RegExp(`(<LEDGERNAME>${discount.ledger}</LEDGERNAME>.*?<AMOUNT>[^<]*</AMOUNT>)`, 's'), `$1${onAccount(discount.amount.toFixed(2))}`);
  expect(withOnAccount !== cn && parseVoucher(withOnAccount).ledgers.find((l) => !l.party)!.bills.length === 1, 'the read-back carries the On Account line');
  expect(sameVoucher(parseVoucher(cn), parseVoucher(withOnAccount)), 'an On Account allocation is no change');
  const party = parseVoucher(cn).ledgers.find((l) => l.party)!;
  const renamed = cn.replace(`<NAME>${party.bills[0].name}</NAME>`, '<NAME>SOMETHING ELSE</NAME>');
  expect(party.bills.length === 1 && !sameVoucher(parseVoucher(cn), parseVoucher(renamed)), 'a named bill that differs is still a change');
  // 18 Dec 2026 (M-11): a set-off sent as Agst Ref to a bill made after the note; TallyPrime keeps it as a New Ref of that bill's name
  const own = `<NAME>${party.bills[0].name}</NAME><BILLTYPE>New Ref</BILLTYPE>`;
  const setOff = (type: string, name = 'CR-00001/26-27') => cn.replace(own, `<NAME>${name}</NAME><BILLTYPE>${type}</BILLTYPE>`);
  expect(cn.includes(own) && parseVoucher(setOff('Agst Ref')).ledgers.find((l) => l.party)!.bills[0].type === 'Agst Ref', 'the set-off is sent as Agst Ref');
  expect(sameVoucher(parseVoucher(setOff('Agst Ref')), parseVoucher(setOff('New Ref'))), 'Tally’s New Ref of the same bill is no change');
  expect(!sameVoucher(parseVoucher(setOff('Agst Ref')), parseVoucher(setOff('New Ref', 'CR-00002/26-27'))), 'another bill is still a change');
  expect(!sameVoucher(parseVoucher(setOff('Agst Ref')), parseVoucher(setOff('Advance'))), 'another kind of bill is still a change');
});

// S2: the bill's own due date on the sale; no default credit period on a cycle customer's ledger
const creditPeriod = (xml: string) => {
  const v = parseXml(xml);
  const party = LEDGER_LISTS.flatMap((x) => filled(v, x)).find((l) => val(l, 'ISPARTYLEDGER') === 'Yes')!;
  return { bill: val(kids(party, 'BILLALLOCATIONS.LIST')[0], 'BILLCREDITPERIOD') || null, due: val(v, 'BASICDUEDATEOFPYMT') || null };
};

it('S2: a sale’s credit period is its own due date less the invoice date, whatever the customer’s terms are now', async () => {
  // A monthly-cycle customer (pay day 5) still holding 15 credit days: the bill of 22 Nov is due 5 Dec, 13 days
  const monthly = book();
  Object.assign(monthly.customers.get(tid('cust-1'))!, { credit_cycle: { kind: 'MONTHLY', payDay: 5 }, credit_days: 15 });
  const m = V.salesVoucher(monthly, salesDoc(monthly, { invoice_date: '2026-11-22', credit_amount: 110.25, due_date: '2026-12-05' }));
  const mp = creditPeriod(m.xml);
  expect(mp.bill === '13 Days' && mp.due === '13 Days' && balanced(m.xml), `monthly cycle: 13 Days from the due date, not the 15 credit days (${mp.bill}, ${mp.due})`);
  // A 21-day bill of a customer now on 30 days keeps its own 21
  const days = book();
  Object.assign(days.customers.get(tid('cust-1'))!, { credit_days: 30 });
  const d = creditPeriod(V.salesVoucher(days, salesDoc(days, { invoice_date: '2026-11-22', credit_amount: 110.25, due_date: '2026-12-13' })).xml);
  expect(d.bill === '21 Days' && d.due === '21 Days', `21-day bill: 21 Days, the bill’s own (${d.bill}, ${d.due})`);
  const yearEnd = creditPeriod(V.salesVoucher(days, salesDoc(days, { invoice_date: '2026-12-20', credit_amount: 110.25, due_date: '2027-01-05' })).xml);
  expect(yearEnd.bill === '16 Days', 'counted in whole dates across a month and a year end');
  // When a credit period is sent at all is as before: on account or on a delivery
  expect(creditPeriod(V.salesVoucher(days, salesDoc(days, { invoice_date: '2026-11-22', delivery_required: true, due_date: '2026-12-13' })).xml).bill === '21 Days', 'a delivery bill carries it');
  const paid = creditPeriod(V.salesVoucher(days, salesDoc(days, { invoice_date: '2026-11-22', due_date: '2026-12-13' })).xml);
  expect(!paid.bill && !paid.due, 'a counter bill paid in full carries none');
  const noDue = creditPeriod(V.salesVoucher(days, salesDoc(days, { invoice_date: '2026-11-22', credit_amount: 110.25, due_date: null })).xml);
  expect(!noDue.bill && !noDue.due, 'on account with no due date: none, never the customer’s current days');
  const sameDay = creditPeriod(V.salesVoucher(days, salesDoc(days, { invoice_date: '2026-11-22', credit_amount: 110.25, due_date: '2026-11-22' })).xml);
  expect(!sameDay.bill && !sameDay.due, 'due on its own bill date: no credit period');
});

it('S2: a cycle customer’s ledger has no default credit period; a Days customer’s keeps its days', async () => {
  const b = book();
  const cust = b.customers.get(tid('cust-1'))!;
  const daysXml = V.customerMaster(b, cust).xml;
  expect(daysXml.includes('<BILLCREDITPERIOD>15 Days</BILLCREDITPERIOD>') && daysXml.includes('<ISBILLWISEON>Yes</ISBILLWISEON>'), 'Days customer: its 15 days');
  const cycle = { ...cust, credit_cycle: { kind: 'WEEKLY', periodEndDay: 6, payDay: 2 } };
  const created = V.customerMaster(b, cycle, 'CREATE').xml;
  expect(!created.includes('BILLCREDITPERIOD') && created.includes('<ISBILLWISEON>Yes</ISBILLWISEON>') && created.includes('ACTION="Create"'), 'cycle customer CREATE: no credit period, still bill by bill');
  // S2-7: moved to a cycle, the alteration clears the period Tally still holds; switched off, it is left out as before
  const altered = V.customerMaster(b, cycle, 'ALTER').xml;
  expect(altered.includes('<BILLCREDITPERIOD></BILLCREDITPERIOD>') && altered.includes('<ISBILLWISEON>Yes</ISBILLWISEON>') && altered.includes('ACTION="Alter"'), 'cycle customer ALTER: the period cleared');
  expect(!V.customerMaster({ ...b, clearCreditPeriod: false }, cycle, 'ALTER').xml.includes('BILLCREDITPERIOD'), 'TALLY_CLEAR_CREDIT_PERIOD=false: left out');
  expect(V.supplierMaster(b, { ...b.suppliers.get(tid('sup-1'))!, payment_terms_days: null }, 'ALTER').xml.includes('<BILLCREDITPERIOD></BILLCREDITPERIOD>'), 'a supplier whose terms were taken off: cleared too');
});

// ---------------------------------------------------------------------------
// Two companies
// ---------------------------------------------------------------------------

it('each company has its own queue and its own Tally names', async () => {
  expect(defaultMapping('CTL').ledgers.purchaseLocal === 'LOCAL PURCHASE' && defaultMapping('FS').ledgers.purchaseLocal === 'Purchase', 'purchase ledgers per company');
  expect(defaultMapping('FS').voucherTypes.salesInstitutional === 'Sales ( I ) Instituitions' && defaultMapping('FS').tallyCompany === 'FOOD SOLUTIONS', 'FS names, spelled as in Tally');
  const w = await world('FS');
  const sale = addSale(w, { company: 'FS', receipt: false });
  // The FS world's own connection: this world pairs FS only
  await scanNow(w, 'SCAN', 'FS');
  const j = await jobOf(w, refOf('FS', 'SALES', sale.id));
  expect(j?.voucherType === 'Sales (R) Retailers' && j.companyId === 'FS', 'FS retail voucher type');
  const xml = await xmlText(await w.read.xmlDownload('FS', { jobId: j.id }));
  expect(xml.includes('<SVCURRENTCOMPANY>FOOD SOLUTIONS</SVCURRENTCOMPANY>'), 'the envelope names the company');
  expect(V.salesVoucher(book('FS'), salesDoc(book('FS'), { series_prefix: 'FR' })).voucherType === 'Sales (R) Retailers', 'FS builder');
  try {
    V.salesVoucher(book('CTL'), salesDoc(book('CTL'), { series_prefix: 'FR' }));
    expect(false, 'another company’s series is refused');
  } catch (e: any) {
    expect(e.code === 'BUILD_FAILED', 'BUILD_FAILED for a number in no series of this company');
  }
});

// ---------------------------------------------------------------------------
// Who sees what, XML download, audit
// ---------------------------------------------------------------------------

it('Download XML: one job, or a date range; nothing in the range is NOTHING', async () => {
  const w = await world();
  const sale = addSale(w);
  await scanNow(w);
  const j = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  const one = await w.read.xmlDownload('CTL', { jobId: j.id });
  expect(/\.xml$/.test(one.filename) && one.banner === 'Simulated: nothing is sent to a real Tally', 'one job, with the banner');
  const json = await w.read.xmlJob('CTL', j.id);
  expect(json.filename === one.filename && json.count === 1 && json.xml === (await xmlText(one)) && json.xml.includes('<ENVELOPE>'), 'one job as the demo’s JSON { filename, xml, count }');
  const d = j.docDate.toISOString().slice(0, 10);
  const many = await w.read.xmlDownload('CTL', { from: d, to: d });
  expect(many.count >= 1, 'a date range');
  await throws(() => w.read.xmlDownload('CTL', { from: '2001-01-01', to: '2001-01-02' }), 'NOTHING', 'empty range');
  await throws(() => w.read.xmlDownload('CTL', { from: '2001-01-02', to: '2001-01-01' }), 'DATE_RANGE', 'from after to');
  // At most 366 days, both dates counted (test review, 12 Dec 2026: 367 were let through): 366 reach the read (nothing in them here),
  // 367 are refused, a leap year whole is 366
  await throws(() => w.read.xmlDownload('CTL', { from: '2001-01-01', to: '2002-01-01' }), 'NOTHING', '366 days are read');
  await throws(() => w.read.xmlDownload('CTL', { from: '2001-01-01', to: '2002-01-02' }), 'DATE_RANGE', '367 days are refused');
  await throws(() => w.read.xmlDownload('CTL', { from: '2000-01-01', to: '2000-12-31' }), 'NOTHING', 'a leap year whole');
  await throws(() => w.read.xmlDownload('CTL', { from: '2000-01-01', to: '2001-01-01' }), 'DATE_RANGE', 'a leap year and a day');
});

it('the queue adds no audit lines by itself, every person’s step is audited, and no audit line names a cost', async () => {
  const w = await world();
  const before = await w.prisma.tallyAuditLog.count();
  addSale(w);
  w.readers.set('v_tally_stock_docs', [{ company_id: 'CTL', doc_id: tid('sd1'), doc_no: 'ADJ-1', kind: 'ADJUSTMENT', source: 'MANUAL', reason: 'SHORT_FOUND', note: null, godown_id: tid('gdn-chk'), at: new Date(w.now.getTime() - HOUR), ready: true, key: '' }]);
  w.readers.set('v_analytics_stock_doc_lines', [{ line_id: tid('x'), doc_id: tid('sd1'), item_id: tid('item-1'), qty: -1, tally_stock_item: null }]);
  w.readers.set('v_stock_doc_cost', [{ line_id: tid('x'), doc_id: tid('sd1'), value: -123.45 }]);
  await scanNow(w);
  await drain(w);
  expect((await w.prisma.tallyAuditLog.count()) === before, 'scan and sending wrote no audit line');
  const sd = await jobOf(w, refOf('CTL', 'STOCK_DOC', tid('sd1')));
  expect(sd.payloadXml.includes('123.45'), 'the XML holds the cost, for tally:view only');
  await w.actions.pause('CTL', ADMIN as any, true, 'Month end');
  await w.actions.pause('CTL', ADMIN as any, false, 'Month end done');
  const logs = await w.prisma.tallyAuditLog.findMany({});
  expect(logs.filter((l: any) => l.action === 'TALLY_PAUSED').length === 2, 'pause and resume audited');
  // 0.2.0 step 3-5 (D2-56): each says why, kept in the audit; none given is refused before anything changes
  expect(logs.some((l: any) => l.action === 'TALLY_PAUSED' && /paused/.test(l.detail) && l.detail.includes('Month end')) && logs.some((l: any) => /resumed/.test(l.detail) && l.detail.includes('Month end done')), 'with the reason given');
  const noReason = await w.actions.pause('CTL', ADMIN as any, true, '  ').then(() => null, (e: any) => e?.response?.error);
  expect(noReason === 'NOTE_REQUIRED' && (await w.prisma.tallyAuditLog.count({ where: { action: 'TALLY_PAUSED' } })) === 2, `a pause with no reason is refused (${noReason})`);
  expect(logs.every((l: any) => !String(l.detail).includes('123.45')), 'no audit line names a cost');
});

it('5-5 a voucher with no party is read back from its voucher type\'s index; not found there, by its Tally id; an older connector reads it back as before', async () => {
  const w = await world();
  const LIGHT = ['EXPORT_VOUCHER_BY_REMOTEID', 'EXPORT_VOUCHER_BY_MASTERID', 'EXPORT_VOUCHERS_BY_MASTERIDS', 'EXPORT_VOUCHER_BY_LEDGER', 'EXPORT_VOUCHER_BY_TYPE', 'EXPORT_MASTER_BY_NAME', 'EXPORT_MASTERS_ALTERED', 'EXPORT_LEDGER_BALANCE'];
  const docs: any[] = [];
  const lines: any[] = [];
  const costs: any[] = [];
  w.readers.set('v_tally_stock_docs', docs);
  w.readers.set('v_analytics_stock_doc_lines', lines);
  w.readers.set('v_stock_doc_cost', costs);
  // A stock journal: no party, so no ledger's index to read it back from
  const sent = async (n: string, kinds: string[]) => {
    await w.prisma.tallyConnection.updateMany({ where: { companyId: 'CTL' }, data: { connectorKinds: kinds } });
    docs.push({ company_id: 'CTL', doc_id: tid(n), doc_no: `ADJ-${n}`, kind: 'ADJUSTMENT', source: 'MANUAL', reason: 'SHORT_FOUND', note: null, godown_id: tid('gdn-chk'), at: new Date(w.now.getTime() - HOUR), ready: true, key: '' });
    lines.push({ line_id: tid(`${n}-l`), doc_id: tid(n), item_id: tid('item-1'), qty: -1, tally_stock_item: null });
    costs.push({ line_id: tid(`${n}-l`), doc_id: tid(n), value: -12.5 });
    await scanNow(w);
    const at = w.tally.asked.length;
    await drain(w);
    const after = w.tally.asked.slice(at);
    return { job: await jobOf(w, refOf('CTL', 'STOCK_DOC', tid(n))), reads: after.slice(after.indexOf('IMPORT_VOUCHERS') + 1) };
  };
  const typed = await sent('sd55-a', LIGHT);
  expect(typed.job.party === null && ['SYNCED', 'VERIFIED'].includes(typed.job.state), `a stock journal, no party, read back (${typed.job.state})`);
  expect(typed.reads.join() === 'EXPORT_VOUCHER_BY_TYPE', `by its voucher type's index, one read (${typed.reads.join()})`);
  w.tally.byTypeBlind = true;
  const blind = await sent('sd55-b', LIGHT);
  expect(['SYNCED', 'VERIFIED'].includes(blind.job.state) && blind.reads[0] === 'EXPORT_VOUCHER_BY_TYPE' && blind.reads.length === 2 && blind.reads[1] !== 'EXPORT_VOUCHER_BY_TYPE', `not found by its type: read again another way, then synced (${blind.reads.join()})`);
  w.tally.byTypeBlind = false;
  const older = await sent('sd55-c', []);
  expect(['SYNCED', 'VERIFIED'].includes(older.job.state) && !older.reads.includes('EXPORT_VOUCHER_BY_TYPE'), `a connector without the read: as before (${older.reads.join()})`);
});

it('search finds a job by number or ERP reference, with its history', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  await drain(w);
  expect((await w.read.search('CTL', { q: sale.docNo })).items[0]?.docNo === sale.docNo, 'by number');
  expect((await w.read.search('CTL', { q: sale.id })).items[0]?.docNo === sale.docNo, 'by ERP reference');
  const view = await w.read.job('CTL', (await jobOf(w, refOf('CTL', 'SALES', sale.id))).id);
  expect(view.history.length > 0 && view.plain.length > 0 && view.xml.includes('<ENVELOPE>') && /simulation/.test(view.honesty), 'job view');
});

it('a hold never names a document by an id nobody can read', async () => {
  const { waitName } = await import('../src/modules/tally/queue/queue.service');
  expect(waitName('ORD-2026-0003') === 'ORD-2026-0003' && waitName('01a27d2d-1150-7a31-9ea7-2a1e6e30e4e3') === 'an earlier document that has no number yet', 'its number, or words');
});

it('a job says of its XML only what its state proves', async () => {
  const { xmlHonesty } = await import('../src/modules/tally/domain/labels');
  const said = (state: string, notCheckedSince: Date | null = null) => xmlHonesty({ mode: 'REAL', state, notCheckedSince });
  expect(said('SYNCED') === 'Tally accepted this XML.' && said('VERIFIED') === said('SYNCED'), 'in Tally');
  expect(/could not be read again/.test(said('SYNCED', new Date())), 'in Tally, then Tally stopped');
  expect(!/accepted/.test(said('DLQ')) && !/accepted/.test(said('QUEUED')) && !/accepted/.test(xmlHonesty({ mode: 'SIMULATED', state: 'SYNCED', notCheckedSince: null })), 'not claimed for a refused, a waiting or a simulated one');
});

// ---------------------------------------------------------------------------
// Supplier bills across godowns (f9f596d)
// ---------------------------------------------------------------------------

function bill(b: Book, lines: { qty: number; rate: number }[], split: { line: number; godown: string; qty: number; t: number }[]) {
  const la = lines.map((l) => lineAmounts(l.qty, l.rate, 5, false));
  const t = orderTotals(la);
  return {
    h: { company_id: 'CTL', doc_id: tid('pb-1'), doc_no: 'PB-1', supplier_id: tid('sup-1'), supplier_bill_no: 'KT/889', bill_date: ist(at), is_inter_state: false, subtotal: t.subtotal, cgst_amount: t.cgstAmount, sgst_amount: t.sgstAmount, igst_amount: 0, round_off: t.roundOff, grand_total: t.grandTotal, status: 'ACCEPTED', grn_ids: [], first_grn_godown_id: tid('gdn-chk'), at, ready: true, cancelled: false, key: '' },
    lines: lines.map((l, k) => ({ doc_id: tid('pb-1'), line_id: tid(`bl${k}`), po_line_id: `po${k}`, item_id: tid('item-1'), item_name: null, qty: l.qty, rate: l.rate, gst_rate: 5, taxable_amount: la[k].taxableAmount, cgst_amount: la[k].cgstAmount, sgst_amount: la[k].sgstAmount, igst_amount: 0, line_total: la[k].lineTotal })),
    split: split.map((s, k) => ({ doc_id: tid('pb-1'), line_id: tid(`bl${s.line}`), grn_id: tid(`g${k}`), grn_no: `GRN-${k}`, grn_created_at: new Date(at.getTime() + s.t), godown_id: s.godown, accepted_qty: s.qty })),
  } as any;
}

it('one line received at both godowns splits, its rows add up to the paisa; billed less fills the earlier note first', async () => {
  const b = book();
  const p = parseVoucher(V.purchaseVoucher(b, bill(b, [{ qty: 10, rate: 33.33 }], [{ line: 0, godown: tid('gdn-chk'), qty: 4, t: 0 }, { line: 0, godown: tid('gdn-wm'), qty: 6, t: 1000 }])).xml);
  expect(p.stock.map((r) => r.qty).join() === '4,6' && !p.stock[0].item.startsWith('WM-') && p.stock[1].item.startsWith('WM-'), 'main 4, WM- 6');
  expect(Math.round(p.stock.reduce((s, r) => s + Math.abs(r.amount), 0) * 100) / 100 === 333.3, 'rows add up to the paisa');
  const less = parseVoucher(V.purchaseVoucher(b, bill(b, [{ qty: 5, rate: 50 }], [{ line: 0, godown: tid('gdn-chk'), qty: 4, t: 0 }, { line: 0, godown: tid('gdn-wm'), qty: 6, t: 1000 }])).xml);
  expect(less.stock.map((r) => r.qty).join() === '4,1', 'billed less: earlier note first');
  const none = parseVoucher(V.purchaseVoucher(b, bill(b, [{ qty: 3, rate: 10 }], [])).xml);
  expect(none.stock.every((r) => !r.item.startsWith('WM-')) && balanced(V.purchaseVoucher(b, bill(b, [{ qty: 3, rate: 10 }], [])).xml), 'no receiving note: the main item');
});

// ---------------------------------------------------------------------------
// Reading from Tally: the connector's side of read requests and uploads
// ---------------------------------------------------------------------------

const sha = (xml: string) => createHash('sha256').update(xml, 'utf8').digest('hex');

/**
 * The connector collects every waiting read request, exports it from the fake Tally and uploads it; each is then parsed. Like the
 * real connector, every part and every failure names the exportId the request was leased with (connector protocol section 10).
 */
async function serveReads(w: World, company = 'CTL', opts: { masters?: boolean; from?: string; tooLarge?: (r: any) => boolean } = {}) {
  if (opts.masters) await w.requests.askMasters(w.prisma, await conn(w, company), new Date());
  for (let round = 0; round < 30; round++) {
    const { requests } = (await w.connector.readRequests(CONNECTOR, company, 20)) as { requests: any[] };
    if (!requests.length) {
      const c = await conn(w, company);
      if (c) await w.pull.work(c);
      if (!(await w.prisma.tallyReadRequest.count({ where: { companyId: company, state: 'PENDING' } }))) return;
      continue;
    }
    for (const r of requests) {
      const run = { company: (await conn(w, company)).tallyCompanyName, requestId: r.requestId, exportId: r.exportId, part: 1, parts: 1, last: true, ms: 5 };
      if (r.kind === 'EXPORT_MASTERS' && !opts.masters) {
        await w.prisma.tallyReadRequest.deleteMany({ where: { id: r.requestId } });
        continue;
      }
      if (opts.tooLarge?.(r)) {
        // One of a run already given up: the connector is told its lease is lost, and drops it
        await w.connector.upload(CONNECTOR, company, { ...run, error: 'EXPORT_TOO_LARGE: over 5 MB' } as any).catch((e: any) => expect(e?.response?.error === 'LEASE_LOST', 'only a lost lease'));
        continue;
      }
      const xml = w.tally.exportFor(r.kind, r.params, opts.from);
      await w.connector.upload(CONNECTOR, company, { ...run, sha256: sha(xml), xml } as any);
      await w.reads.process(r.requestId);
    }
  }
}

/** What changed in Tally is read now: its counters are heard, and whatever the service asks for is answered. */
async function regularRead(w: World, company = 'CTL', from?: string) {
  await heard(w, company);
  await serveReads(w, company, { from });
}

/** A nightly check from start to finish: the run with its rows. */
async function nightlyRun(w: World, company = 'CTL'): Promise<any> {
  const started = await w.nightly.start(company, ADMIN as any);
  await serveReads(w, company);
  return w.prisma.tallyNightlyRun.findUnique({ where: { id: started.runId } });
}

const difference = (w: World, kind: string, state = 'OPEN') => w.prisma.tallyDifference.findFirst({ where: { kind, state } }) as Promise<any>;
const jobById = (w: World, id: string) => w.prisma.tallyJob.findUnique({ where: { id } }) as Promise<any>;
const masterIdOf = async (w: World, ref: string) => Number((await jobOf(w, ref)).tallyMasterId);

// ---------------------------------------------------------------------------
// Entries and edits made directly in Tally
// ---------------------------------------------------------------------------

it('an edit is found by the regular read, shown side by side, and nothing is overwritten by itself', async () => {
  const w = await world();
  const sale = addSale(w);
  await scanNow(w);
  await drain(w);
  const before = (await w.prisma.tallyAuditLog.count());
  w.tally.edit(await masterIdOf(w, refOf('CTL', 'SALES', sale.id)), `>-${sale.total.toFixed(2)}<`, `>-${(sale.total - 10).toFixed(2)}<`);
  await regularRead(w);
  const d = await difference(w, 'EDITED');
  expect(d && d.foundBy === 'READ' && d.jobRef === refOf('CTL', 'SALES', sale.id), 'an EDITED difference, found by the regular read');
  const job = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  expect(job.state === 'DRIFT', 'the job differs from Tally');
  const view = diffView(d, job);
  expect(view.appLines!.length > 0 && view.tallyLines.length > 0 && view.appTotal === sale.total && view.tallyTotal === Math.round((sale.total - 10) * 100) / 100, 'both sides, line by line');
  expect(w.readers.views.get('v_tally_sales')!.find((r) => r.doc_id === sale.id)!.grand_total === sale.total, 'the invoice is unchanged');
  expect((await w.prisma.tallyAuditLog.count()) === before, 'the automatic read adds no audit line');
  expect(Number((await w.prisma.tallyPullCursor.findFirst({ where: { stream: 'CHANGES' } })).position) === w.tally.alter, 'the position moves to the last change read');
  await regularRead(w);
  expect((await w.prisma.tallyDifference.count({ where: { kind: 'EDITED' } })) === 1, 'reading again opens nothing new');
});

it('Send next marks one job, and asks Tally for nothing by itself', async () => {
  const w = await world();
  addSale(w, { receipt: false });
  await scanNow(w);
  await w.actions.sendNext('CTL');
  await w.actions.sendNext('CTL');
  expect((await w.prisma.tallyReadRequest.count({})) === 0, 'a change in Tally is heard from its counter, not asked after');
  expect((await w.prisma.tallyJob.count({ where: { sendNow: true } })) === 1, 'one job goes next');
});

it('re-sending the app’s version alters the voucher in Tally: no second voucher, and it matches again', async () => {
  const w = await world();
  const sale = addSale(w);
  await scanNow(w);
  await drain(w);
  w.tally.edit(await masterIdOf(w, refOf('CTL', 'SALES', sale.id)), `>-${sale.total.toFixed(2)}<`, `>-${(sale.total - 10).toFixed(2)}<`);
  await regularRead(w);
  const d = await difference(w, 'EDITED');
  const row = await w.differences.resend('CTL', ADMIN as any, d.id);
  expect(row.action === 'ALTER', 'an alteration of the voucher');
  await throws(() => w.differences.resend('CTL', ADMIN as any, d.id), 'ALREADY_SETTLED', 'a settled difference');
  await drain(w);
  const vs = w.tally.vouchers.filter((v) => !v.deleted && v.number === sale.docNo);
  expect(vs.length === 1 && parseVoucher(vs[0].xml).ledgers.find((l) => l.party)!.amount === -sale.total, 'one voucher, back to the invoice');
  const run = await nightlyRun(w);
  expect(run.state === 'DONE' && run.vouchers.length === 0, 'the nightly check agrees');
  expect((await w.prisma.tallyAuditLog.count({ where: { action: 'TALLY_RESEND' } })) === 1, 're-send audited');
});

it('accepting Tally’s version records the note and says what the app would need, without changing the invoice', async () => {
  const w = await world();
  const sale = addSale(w);
  await scanNow(w);
  await drain(w);
  w.tally.edit(await masterIdOf(w, refOf('CTL', 'SALES', sale.id)), `>-${sale.total.toFixed(2)}<`, `>-${(sale.total - 10).toFixed(2)}<`);
  await regularRead(w);
  const d = await difference(w, 'EDITED');
  await throws(() => w.differences.accept('CTL', ADMIN as any, d.id, ''), 'NOTE_REQUIRED', 'a note is required');
  const view = await w.differences.accept('CTL', ADMIN as any, d.id, 'Rate agreed by phone');
  expect(view.state === 'ACCEPTED' && view.note === 'Rate agreed by phone', 'accepted with the note');
  expect(/raise a credit note for ₹10\.00 against/.test(view.appEffect ?? ''), 'says the credit note the app would need');
  expect(w.readers.views.get('v_tally_sales')!.find((r) => r.doc_id === sale.id)!.grand_total === sale.total, 'the invoice is unchanged');
  expect((await w.prisma.tallyAuditLog.count({ where: { action: 'TALLY_DIFFERENCE_ACCEPTED' } })) === 1, 'audited');
  expect((await w.read.chips('CTL', refOf('CTL', 'SALES', sale.id)))[refOf('CTL', 'SALES', sale.id)]?.label === 'In Tally', 'the chip says In Tally');
  const run = await nightlyRun(w);
  expect(run.vouchers[0]?.cause.includes('accepted') && run.clean === true, 'the nightly check names it as accepted, and is clean');
});

it('a voucher deleted in Tally is found at night and can be re-sent, and the look-up keeps it to one', async () => {
  const w = await world();
  const sale = addSale(w);
  await scanNow(w);
  await drain(w);
  w.tally.delete(await masterIdOf(w, refOf('CTL', 'SALES', sale.id)));
  await regularRead(w);
  expect(!(await difference(w, 'DELETED')), 'the regular read cannot see a deletion');
  const run = await nightlyRun(w);
  expect(run.clean === false, 'not clean');
  const d = await difference(w, 'DELETED');
  expect(d && d.foundBy === 'NIGHTLY' && (await jobOf(w, refOf('CTL', 'SALES', sale.id))).state === 'DRIFT', 'missing from Tally, found at night');
  expect(run.vouchers.some((r: any) => /missing from Tally/.test(r.cause)), 'its likely cause');
  const fresh = await w.differences.resend('CTL', ADMIN as any, d.id);
  expect(fresh.action === 'CREATE' && (await jobById(w, fresh.id)).outcomeUnknown === true, 'a fresh post, looked up first');
  await drain(w);
  expect(w.tally.vouchers.filter((v) => !v.deleted && v.number === sale.docNo).length === 1, 'one voucher in Tally');
});

it('an entry made only in Tally is shown, is neither accepted nor re-sent, and resolving leaves it out with a note', async () => {
  const w = await world();
  const today = ist(new Date());
  w.tally.direct('Contra', today, '9', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  w.tally.direct('Contra', ist(new Date(Date.now() - 5 * DAY)), '8', [['HDFC BANK', -20, true], ['CASH IN HAND - OFFICE', 20, true]]);
  await regularRead(w);
  const all = await w.prisma.tallyDifference.findMany({ where: { kind: 'DIRECT' } });
  expect(all.length === 1, 'one entry only in Tally: the one before the sync start was there already');
  const d = all[0] as any;
  await throws(() => w.differences.accept('CTL', ADMIN as any, d.id, 'x'), 'INVALID_STATE', 'an entry only in Tally is not accepted');
  await throws(() => w.differences.resend('CTL', ADMIN as any, d.id), 'INVALID_STATE', 'nor re-sent');
  await w.differences.resolve('CTL', ADMIN as any, d.id, 'Bank charges, not ours');
  const run = await nightlyRun(w);
  expect(run.vouchers[0]?.cause.includes('left out'), 'the nightly check says it was left out');
  expect((await w.prisma.tallyAuditLog.count({ where: { action: 'TALLY_DIFFERENCE_RESOLVED' } })) === 1, 'resolve audited');
});

it('an entry made only in Tally that someone removed there is recorded as removed', async () => {
  const w = await world();
  w.tally.direct('Contra', ist(new Date()), '9', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await regularRead(w);
  const d = await difference(w, 'DIRECT');
  const view = await w.differences.removed('CTL', ADMIN as any, d.id, 'Duplicate of CTR-1');
  expect(view.state === 'RESOLVED' && /^Removed in Tally: /.test(view.note ?? ''), 'resolved as removed');
  expect((await w.prisma.tallyVoucherLink.findUnique({ where: { id: d.voucherLinkId } }) as any).deleted === true, 'the entry is marked gone');
});

it('an export from the wrong company is refused and nothing is read', async () => {
  const w = await world();
  w.tally.direct('Contra', ist(new Date()), '9', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await regularRead(w, 'CTL', 'FOOD SOLUTIONS');
  expect(!(await difference(w, 'DIRECT')), 'no difference');
  const up = await w.prisma.tallyUpload.findFirst({ where: { error: { not: null } } }) as any;
  expect(/came from FOOD SOLUTIONS/.test(up?.error ?? '') && up.body === null, 'the reason is kept, the body cleared');
  expect(Number((await w.prisma.tallyPullCursor.findFirst({ where: { stream: 'CHANGES' } })).position) === 100, 'the position stays');
});

it('the exports are read defensively: bad entries left out', async () => {
  const m = readMasterList('<ENVELOPE><HEADER><STATUS>1</STATUS></HEADER><BODY><DESC><CMPINFO><LEDGER>412</LEDGER><UNIT>3</UNIT></CMPINFO><STATICVARIABLES><SVCURRENTCOMPANY>CHOICE TRADE LINKS</SVCURRENTCOMPANY></STATICVARIABLES></DESC><DATA><LEDGER NAME="X"><PARENT>Sundry Debtors</PARENT><LEDGERENTRIES.LIST/></LEDGER><UNIT NAME="Kg"><DECIMALPLACES> 3</DECIMALPLACES></UNIT><VOUCHERTYPE NAME="Sales"/></DATA></BODY></ENVELOPE>');
  expect(m.problem === null && m.skipped === 0 && m.company === 'CHOICE TRADE LINKS' && m.masters.length === 3 && m.masters.find((x) => x.type === 'UNIT')?.decimals === 3, 'masters, units with decimals, and the company');
  const v = readVouchers('<ENVELOPE><DATA><VOUCHER VCHTYPE="Payment"><DATE>20261107</DATE><MASTERID>7</MASTERID></VOUCHER><VOUCHER><DATE>not a date</DATE></VOUCHER><VOUCHER VCHTYPE="X"><DATE>20261107</DATE>');
  expect(v.vouchers.length === 1 && v.vouchers[0].masterId === 7 && v.skipped >= 1 && v.truncated, 'a broken voucher is counted and left out');
});

it('the master export stores Tally’s names, and Fix mapping checks against them', async () => {
  const w = await world();
  const system = ['GST SALES', 'CGST', 'SGST', 'IGST', 'ROUNDED OFF', 'Trade Discount', 'CARRIAGE OUTWARDS'].map((name) => ({ type: 'LEDGER', name }));
  w.tally.masterList = [{ type: 'LEDGER', name: 'Hotel Sea Pearl (RENAMED)', parent: 'Sundry Debtors' }, ...system, { type: 'UNIT', name: 'Kg', decimals: 3 }, { type: 'VOUCHERTYPE', name: 'Sales (R) Retail' }];
  const listed = w.tally.masterList.length;
  await serveReads(w, 'CTL', { masters: true });
  const names = await w.prisma.tallyMasterName.findMany({ where: { companyId: 'CTL' } }) as any[];
  expect(names.length === listed && names.find((n) => n.type === 'UNIT')?.decimals === 3, 'every name stored, units with decimals');
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  const j = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  expect(j.state === 'DLQ' && j.errorCode === 'NO_TALLY_NAME', 'pre-flight refuses a name Tally does not hold');
  await w.actions.fix('CTL', ADMIN as any, j.id, 'Hotel Sea Pearl (RENAMED)');
  expect((await jobOf(w, refOf('CTL', 'SALES', sale.id))).state === 'QUEUED', 'Fix mapping takes the name; pre-flight finds it in Tally');
  // A master export that names another company never replaces the list
  w.tally.masterList = [{ type: 'LEDGER', name: 'Other' }];
  await serveReads(w, 'CTL', { masters: true, from: 'FOOD SOLUTIONS' });
  expect((await w.prisma.tallyMasterName.count({ where: { companyId: 'CTL' } })) === listed, 'the stored list is kept');
});

// ---------------------------------------------------------------------------
// The nightly check
// ---------------------------------------------------------------------------

it('nightly: clean when everything has arrived, and marks jobs VERIFIED', async () => {
  const w = await world();
  const sale = addSale(w);
  await scanNow(w);
  await drain(w);
  const auditBefore = await w.prisma.tallyAuditLog.count({ where: { action: 'TALLY_NIGHTLY' } });
  const run = await nightlyRun(w);
  expect(run.state === 'DONE' && run.clean === true, 'clean');
  expect(run.verified >= 2 && (await jobOf(w, refOf('CTL', 'SALES', sale.id))).state === 'VERIFIED', 'sale and receipt VERIFIED');
  expect((await w.read.chips('CTL', refOf('CTL', 'SALES', sale.id)))[refOf('CTL', 'SALES', sale.id)]?.label === 'In Tally', 'still In Tally on the chip');
  expect((await w.prisma.tallyAuditLog.count({ where: { action: 'TALLY_NIGHTLY' } })) === auditBefore + 1, 'one audit line when it finishes');
  expect((await w.prisma.tallyUpload.count({ where: { body: { not: null } } })) === 0, 'the uploads’ bodies are cleared');
});

it('nightly: lists differences with their likely cause: still queued, by type, party and item', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  const run = await nightlyRun(w);
  expect(run.clean === false, 'not clean');
  const v = run.vouchers.find((r: any) => r.appCount === 1 && r.tallyCount === 0);
  expect(v && v.cause.includes('on the way') && v.cause.includes(sale.docNo), 'the voucher row names what is on the way');
  const p = run.parties.find((r: any) => r.name === 'Hotel Sea Pearl');
  expect(p && p.app === sale.total && p.tally === 0 && p.cause.includes('on the way'), 'the customer row');
  const i = run.items.find((r: any) => r.stockItem === 'Sugar 1kg');
  expect(i && i.app === 8 && i.tally === 10 && i.cause.includes('on the way'), 'the item row');
});

it('nightly: balances and quantities compare documents with what Tally accepted, so openings and stock in transit are not differences', async () => {
  const w = await world();
  // Opening balances on both sides that differ, stock in transit and stock assigned before its invoice: no document moved them
  w.tally.openingLedgers.set('Hotel Sea Pearl', 100);
  w.tally.openingStock.set('Sugar 1kg', 25);
  w.readers.views.get('v_tally_customer_balances')![0].current_outstanding = 500;
  w.readers.views.get('v_tally_item_quantities')![0].qty_physical = 7;
  const sale = addSale(w);
  await scanNow(w);
  await drain(w);
  const run = await nightlyRun(w);
  expect(run.state === 'DONE' && run.parties.length === 0 && run.items.length === 0, 'no party or item row: the same documents on both sides');
  expect(run.clean === true, 'clean');
  const asked = (await w.prisma.tallyReadRequest.findMany({ where: { runId: run.id } })).map((r: any) => r.kind);
  expect(asked.filter((k: string) => k === 'EXPORT_VOUCHER_TYPES').length === 1 && asked.every((k: string) => k === 'EXPORT_VOUCHER_TYPES' || k === 'EXPORT_LIST_BY_TYPE'), 'the types and a light list of each: no closing balance or stock export');
  // A document Tally does not hold yet still shows, by what it moved
  const unsent = addSale(w, { receipt: false });
  await scanNow(w);
  const run2 = await nightlyRun(w);
  const p = run2.parties.find((r: any) => r.name === 'Hotel Sea Pearl');
  expect(p && p.app === 500 + unsent.total && p.tally === 500 && p.cause.includes('on the way'), 'the customer row is what the unsent invoice moved');
  const i = run2.items.find((r: any) => r.stockItem === 'Sugar 1kg');
  expect(i && i.tally === Math.round((i.app + 2) * 1000) / 1000 && i.cause.includes(unsent.docNo), 'the item row is the 2 kg the unsent invoice moved');
});

it('nightly: World Market stock compares as the WM- item', async () => {
  const w = await world();
  w.readers.add('v_tally_item_quantities', { company_id: 'CTL', item_id: tid('item-2'), godown_id: tid('gdn-wm'), qty_physical: 5 });
  w.tally.openingStock.set('WM-Mango Juice', 8);
  const sale = addSale(w, { receipt: false });
  Object.assign(w.readers.views.get('v_tally_sales_lines')!.find((l) => l.doc_id === sale.id)!, { item_id: tid('item-2'), item_name: 'Mango Juice', uom: 'Nos', godown_id: tid('gdn-wm') });
  await scanNow(w);
  const run = await nightlyRun(w);
  const row = run.items.find((r: any) => r.stockItem === 'WM-Mango Juice');
  expect(row && row.app === 5 && row.tally === 7 && row.name === 'Mango Juice', 'compared as WM-Mango Juice: the 2 the unsent sale moved, not Tally’s opening 8');
});

it('nightly: runs at 02:30 once across pods, waits for every list, and keeps the latest 30 runs', async () => {
  const w = await world();
  const c = await conn(w);
  const first = await w.nightly.startScheduled(c);
  const second = await w.nightly.startScheduled(c);
  expect(first?.requests === 1 && second === null, 'one scheduled run a day: the voucher types are asked first');
  await throws(() => w.nightly.start('CTL', ADMIN as any), 'NIGHTLY_RUNNING', 'a second run while one waits');
  const state = async () => (await w.prisma.tallyNightlyRun.findUnique({ where: { id: first!.runId } }) as any).state;
  const put = (r: any, part: number, xml: string, last: boolean) => w.connector.upload(CONNECTOR, 'CTL', { company: w.tally.company, requestId: r.requestId, exportId: r.exportId, part, parts: last ? part : null, last, sha256: sha(xml), xml } as any);
  const types = ((await w.connector.readRequests(CONNECTOR, 'CTL', 1)) as any).requests[0];
  await put(types, 1, w.tally.exportFor(types.kind, types.params), true);
  await w.reads.process(types.requestId);
  // One list per type, each of them waited for; one arrives in two parts, its total known only with the last (streaming)
  const { requests } = (await w.connector.readRequests(CONNECTOR, 'CTL', 20)) as { requests: any[] };
  expect(requests.length === 2 && requests.every((r) => r.kind === 'EXPORT_LIST_BY_TYPE' && r.priority === 'HEAVY'), 'a light list of each type');
  const none = w.tally.exportFor('EXPORT_LIST_BY_TYPE', { voucherType: 'none' });
  const one: any = await put(requests[0], 1, none, false);
  expect(one.received === 1 && one.parts === null && one.done === false, 'one part stored, the total not known yet');
  const same: any = await put(requests[0], 1, none, false);
  expect(same.received === 1, 'the same part again changes nothing');
  const two: any = await put(requests[0], 2, none, true);
  expect(two.received === 2 && two.parts === 2 && two.done === true, 'the last part gives the total');
  await w.reads.process(requests[0].requestId);
  await w.pull.work(c);
  expect((await state()) === 'WAITING_FOR_TALLY', 'still waiting for the other list');
  await put(requests[1], 1, none, true);
  await w.reads.process(requests[1].requestId);
  expect((await state()) === 'DONE', 'done when the last list is in');
  for (let i = 0; i < 31; i++) await w.prisma.tallyNightlyRun.create({ data: { companyId: 'CTL', mode: 'SIMULATED', state: 'DONE', by: tid('usr-arun'), at: new Date(Date.now() - (i + 2) * DAY), windowFrom: new Date(), compared: {}, vouchers: [], parties: [], items: [] } });
  await nightlyRun(w);
  expect((await w.prisma.tallyNightlyRun.count({ where: { companyId: 'CTL' } })) === 30, 'only the latest 30 are kept');
});

it('nightly: an export the connector could not make is asked for again, and a run left waiting fails after 2 hours', async () => {
  const w = await world();
  await serveReads(w); // the master list asked for at pairing, out of the way
  const started = await w.nightly.start('CTL', ADMIN as any);
  const { requests } = (await w.connector.readRequests(CONNECTOR, 'CTL', 1)) as { requests: any[] };
  await w.connector.upload(CONNECTOR, 'CTL', { company: w.tally.company, requestId: requests[0].requestId, exportId: requests[0].exportId, part: 1, parts: 1, error: 'TALLY_DOWN' } as any);
  expect((await w.prisma.tallyReadRequest.findUnique({ where: { id: requests[0].requestId } }) as any).state === 'PENDING', 'back to the connector');
  await w.nightly.expire(new Date(Date.now() + 3 * HOUR));
  const run = await w.prisma.tallyNightlyRun.findUnique({ where: { id: started.runId } }) as any;
  expect(run.state === 'FAILED' && /2 hours/.test(run.failedReason), 'failed with the reason');
});

// ---------------------------------------------------------------------------
// Findings from the browser test
// ---------------------------------------------------------------------------

it('the nightly check names a job closed with a note, and its figures are what Tally really holds', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  w.tally.locked = true;
  await step(w);
  const job = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  expect(job.state === 'DLQ', 'to a person');
  await w.actions.resolve('CTL', ADMIN as any, job.id, 'Accounts entered it by hand');
  w.tally.locked = false;
  const run = await nightlyRun(w);
  expect(sameJson(run.unsent, [{ docNo: sale.docNo, note: 'Accounts entered it by hand' }]), 'named as not sent, with the note');
  expect(run.clean === true, 'clean: a person decided');
  expect(run.vouchers[0]?.appCount === 1 && run.vouchers[0].appTotal === sale.total && run.vouchers[0].tallyCount === 0 && run.vouchers[0].tallyTotal === 0, 'the app holds it, Tally does not');
  expect(run.vouchers[0].cause.includes(`1 not sent, closed with a note (${sale.docNo})`), 'the cause names it');
  const party = run.parties.find((r: any) => r.name === 'Hotel Sea Pearl');
  expect(party && party.tally === Math.round((party.app - sale.total) * 100) / 100 && party.cause.includes('not sent'), 'the customer row');
  expect((await jobOf(w, refOf('CTL', 'SALES', sale.id))).state === 'RESOLVED' && run.verified === 0, 'never counted as verified');
});

it('a number clash with an entry already left out says what can actually be done', async () => {
  const w = await world();
  const no = saleNo;
  const docNo = `CR-${String(no).padStart(5, '0')}/26-27`;
  const entered = w.tally.direct('Sales (R) Retail', ist(new Date()), docNo, [['Walk-in', -50, true], ['GST SALES', 50, false]]);
  await regularRead(w);
  const d = await difference(w, 'DIRECT');
  const first = addSale(w, { receipt: false, no });
  saleNo = no + 1;
  await scanNow(w);
  await step(w);
  expect((await jobOf(w, refOf('CTL', 'SALES', first.id))).errorCode === 'DUPLICATE_NUMBER', 'still open: settle it under Differences');
  await w.differences.resolve('CTL', ADMIN as any, d.id, 'Typing mistake in Tally');
  await w.actions.retry('CTL', ADMIN as any, (await jobOf(w, refOf('CTL', 'SALES', first.id))).id);
  await step(w);
  const job = await jobOf(w, refOf('CTL', 'SALES', first.id));
  expect(job.state === 'DLQ' && job.errorCode === 'DUPLICATE_LEFT_OUT' && /left out of the app with a note/.test(job.errorText), 'left out: nothing is left to settle');
  // Accounts deletes the entry in Tally, as the advice says
  w.tally.delete(entered.masterId);
  await w.actions.retry('CTL', ADMIN as any, job.id);
  await step(w);
  expect((await jobOf(w, refOf('CTL', 'SALES', first.id))).state === 'SYNCED', 'then it goes');
  expect(w.tally.vouchers.filter((v) => !v.deleted && v.number === first.docNo).length === 1, 'and nothing posts twice');
  const run = await nightlyRun(w);
  expect(run.clean === true && run.vouchers.length === 0, 'the deleted entry is no longer given as a cause');
});

it('a settled difference shows what Tally held when found, in the heading and the lines alike', async () => {
  const w = await world();
  const sale = addSale(w);
  await scanNow(w);
  await drain(w);
  w.tally.edit(await masterIdOf(w, refOf('CTL', 'SALES', sale.id)), `>-${sale.total.toFixed(2)}<`, `>-${(sale.total - 10).toFixed(2)}<`);
  await regularRead(w);
  const d = await difference(w, 'EDITED');
  await w.differences.resend('CTL', ADMIN as any, d.id);
  await drain(w);
  const after = await w.prisma.tallyDifference.findUnique({ where: { id: d.id } }) as any;
  const view = diffView(after, await jobOf(w, refOf('CTL', 'SALES', sale.id)));
  const was = Math.round((sale.total - 10) * 100) / 100;
  expect(view.state === 'RESENT' && view.tallyTotal === was, 'the heading shows what Tally held');
  expect(view.tallyLines.find((r) => r.label === 'Hotel Sea Pearl')?.debit === was, 'and the lines too');
  expect(parseVoucher(w.tally.byNumber(sale.docNo).xml).ledgers.find((l) => l.party)!.amount === -sale.total, 'Tally itself is back to the invoice');
});

it('counts read as plain English', async () => {
  const w = await world();
  for (const n of ['8', '9']) {
    w.tally.direct('Contra', ist(new Date()), n, [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
    await regularRead(w);
    await w.differences.resolve('CTL', ADMIN as any, (await difference(w, 'DIRECT')).id, 'Bank charges');
  }
  expect((await nightlyRun(w)).vouchers[0]?.cause === '2 Tally entries left out with a note', '2 Tally entries left out with a note');
  const key = causeKey.type('Contra', '2026-11-07');
  const tally = new CauseTally([key], (n) => n, (n) => n);
  tally.add('accepted', { voucherType: 'Contra', number: null, date: '2026-11-07', party: null, narration: null, ledgers: [], stock: [] });
  expect(tally.text(key) === '1 difference accepted with a note', 'one, not ones');
});

// ---------------------------------------------------------------------------
// Connector protocol additions: BACKUP_WINDOW, WRONG_COMPANY, a null product, lookup and expect, EXPORT_TOO_LARGE
// ---------------------------------------------------------------------------

/** Leases the next job and reports `outcome` on its first step (or on the read-back with `afterImport`). */
async function report(w: World, outcome: string, opts: { afterImport?: boolean; connectorError?: string } = {}): Promise<{ jobId: string; answer: any }> {
  const job: any = await w.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  let cur = { attemptId: job.attemptId, step: job.step, request: job.request };
  if (opts.afterImport) {
    const ans: any = await w.connector.result(CONNECTOR, 'CTL', job.jobId, { attemptId: cur.attemptId, step: cur.step, ...w.tally.answer(cur.step, cur.request) });
    cur = ans.next;
  }
  const answer = await w.connector.result(CONNECTOR, 'CTL', job.jobId, { company: w.tally.company, attemptId: cur.attemptId, step: cur.step, outcome, connectorError: opts.connectorError ?? null } as any);
  return { jobId: job.jobId, answer };
}

it('BACKUP_WINDOW: back in line with no attempt or backoff used, the health shows the backup, and the queue waits for it', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  const { jobId, answer } = await report(w, 'BACKUP_WINDOW');
  const j = await jobById(w, jobId);
  expect(answer.next === null && j.attempts === 0 && j.nextAttemptAt === null && j.leasedBy === null, 'no attempt counted, no backoff');
  expect(j.state === 'HELD' && /backup/.test(j.heldReason ?? ''), 'held for the backup, as the demo holds it');
  expect((await conn(w)).backup === true && /backup/.test((await w.read.console('CTL')).health.text ?? ''), 'the health strip shows the backup');
  expect(!(await w.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE)), 'nothing is leased during it');
  await hello(w);
  await drain(w);
  expect((await jobOf(w, refOf('CTL', 'SALES', sale.id))).state === 'SYNCED' && w.tally.vouchers.length === 1, 'sent once the backup ends');
});

it('BACKUP_WINDOW on a read-back: the job is looked up before anything is sent again, so it never posts twice', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  const { jobId } = await report(w, 'BACKUP_WINDOW', { afterImport: true });
  expect((await jobById(w, jobId)).outcomeUnknown === true && (await jobById(w, jobId)).attempts === 1, 'the import counted, the backup did not; looked up next');
  await hello(w);
  await drain(w);
  expect((await jobOf(w, refOf('CTL', 'SALES', sale.id))).state === 'SYNCED' && w.tally.vouchers.length === 1, 'one voucher in Tally');
});

it('WRONG_COMPANY: straight to a person with no retries, the health shows it, and only a person’s Retry sends it', async () => {
  const w = await world();
  const a = addSale(w, { receipt: false, no: 5, at: new Date(w.now.getTime() - 2 * HOUR) });
  addSale(w, { receipt: false, no: 6 });
  await scanNow(w);
  const { jobId } = await report(w, 'WRONG_COMPANY', { connectorError: 'FOOD SOLUTIONS is loaded' });
  const j = await jobById(w, jobId);
  expect(j.state === 'DLQ' && j.errorCode === 'WRONG_COMPANY' && /FOOD SOLUTIONS is loaded/.test(j.errorText) && /Open it in Tally/.test(j.howToFix ?? j.errorText), 'to a person, with the reason');
  expect((await conn(w)).wrongCompany === true && /another company loaded/.test((await w.read.console('CTL')).health.text ?? ''), 'the health strip shows it');
  expect(!(await w.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE)), 'nothing else is sent to the wrong company');
  await hello(w);
  expect((await jobById(w, jobId)).state === 'DLQ' && (await conn(w)).wrongCompany === false, 'a hello with the paired company open ends the hold, but never retries by itself');
  await w.actions.retry('CTL', ADMIN as any, jobId);
  await drain(w);
  expect((await jobOf(w, refOf('CTL', 'SALES', a.id))).state === 'SYNCED' && w.tally.vouchers.length === 2, 'Retry from the console sends it');
});

it('hello with no product (Tally down): accepted, and no job is leased until a hello names the product', async () => {
  const w = await world();
  const { plainToInstance } = await import('class-transformer');
  const { validate } = await import('class-validator');
  const { HelloDto } = await import('../src/modules/tally/connector/dto/connector.dto');
  const body = { connectorVersion: '0.2.0', instanceId: INSTANCE, previousInstanceId: null, tally: { product: null, reachable: false, trouble: { code: 'NOT_RUNNING', seconds: null, text: 'Not running: open Tally on the PC' }, circuit: { state: 'OPEN', since: '2026-11-08T05:59:00.000Z' }, companies: [] }, journal: { inFlight: null, reportFailing: null, pending: 0, oldestPendingAt: null } };
  expect((await validate(plainToInstance(HelloDto, body))).length === 0, 'a null product passes validation');
  addSale(w, { receipt: false });
  await scanNow(w);
  await w.connector.hello({ ...CONNECTOR, companies: ['CTL'] }, body as any);
  expect((await conn(w)).connectorProduct === null, 'the product is unknown');
  expect(!(await w.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE)), 'no lease while it is unknown');
  await hello(w);
  await skipBackoff(w);
  expect(!!(await w.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE)), 'leased once a hello names FAKE');
});

it('D2-53: the connector’s own version, first 0.2.0: the retired 1.0.x and 1.1.x refused by name, then MIN_CONNECTOR_VERSION by semver', async () => {
  const { connectorTooOld, minConnectorVersionOf } = await import('../src/modules/tally/connector/connector-version');
  const cfg = (over: Record<string, string>) => ({ get: (k: string) => over[k] }) as any;
  // The rule itself
  for (const v of ['1.0.0', '1.0.9', '1.1.0', '1.1.7', '0.1.9', '0.2.0-rc.1', '0.0.1', '', 'x', undefined]) expect(!!connectorTooOld(v, '0.2.0'), `${v ?? 'no version'} is refused`);
  for (const v of ['0.2.0', '0.2.1', '0.2.1-rc.1', '0.3.0', '0.10.0', '2.0.0', '1.2.0']) expect(connectorTooOld(v, '0.2.0') === null, `${v} is accepted`);
  expect(/retired/.test(connectorTooOld('1.1.0', '0.2.0') ?? ''), 'the retired line is named as such');
  expect(!!connectorTooOld('0.2.1', '0.3.0') && !connectorTooOld('0.3.0', '0.3.0') && !connectorTooOld('2.0.0', '0.3.0'), 'a later floor is compared the same way');
  // The setting: MIN_CONNECTOR_VERSION only, default 0.2.0; the old name is not read; a value that is no version or is retired stops the start
  expect(minConnectorVersionOf(cfg({})) === '0.2.0', 'unset: 0.2.0');
  expect(minConnectorVersionOf(cfg({ MIN_CONNECTOR_PROTOCOL: '1.1.0' })) === '0.2.0', 'MIN_CONNECTOR_PROTOCOL is not read (clean install)');
  expect(minConnectorVersionOf(cfg({ MIN_CONNECTOR_VERSION: '0.3.0' })) === '0.3.0', 'a later floor is taken');
  for (const bad of ['1.1.0', '1.0.0', 'abc', '0.2']) {
    let threw = false;
    try {
      minConnectorVersionOf(cfg({ MIN_CONNECTOR_VERSION: bad }));
    } catch {
      threw = true;
    }
    expect(threw, `MIN_CONNECTOR_VERSION=${bad} stops the start`);
  }
  // Through the lease, as the connector calls it: the same answer as ever, 426 CONNECTOR_TOO_OLD
  const w = await world();
  addSale(w, { receipt: false });
  await scanNow(w);
  const answer: any = await w.connector.hello({ ...CONNECTOR, companies: ['CTL'] }, { connectorVersion: '0.2.0', instanceId: INSTANCE, previousInstanceId: null, journal: { inFlight: null, reportFailing: null }, tally: { trouble: null, product: 'FAKE', reachable: true, backup: false, companies: [{ name: defaultMapping('CTL').tallyCompany, guid: null, open: true }] } } as any);
  expect(answer?.minConnectorVersion === '0.2.0' && !('minConnectorProtocol' in (answer ?? {})), 'the hello tells minConnectorVersion 0.2.0');
  for (const v of ['1.0.0', '1.1.0', '0.1.9']) {
    await throws(() => w.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, v, INSTANCE), 'CONNECTOR_TOO_OLD', `a lease from connector ${v}`);
    const status = await w.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, v, INSTANCE).then(() => 0, (e: any) => e?.getStatus?.());
    expect(status === 426, `connector ${v} gets 426 (${status})`);
  }
  expect(!!(await w.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE)), 'connector 0.2.0 is leased the job');
  const again = await w.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.1', INSTANCE).then(() => 'ok', (e: any) => e?.response?.error ?? e?.message);
  expect(again === 'ok', `connector 0.2.1 is accepted (${again})`);
  const { KNOWN_LATEST_CONNECTOR_VERSION } = await import('../src/modules/tally/connector/connector-version');
  expect(answer?.latestConnectorVersion === KNOWN_LATEST_CONNECTOR_VERSION, `the hello tells the latest connector this release knows of (${answer?.latestConnectorVersion})`);
});

it('step 3-4: "update required / available" from MIN_CONNECTOR_VERSION and the latest this release carries (no call out)', async () => {
  const { connectorUpdateOf, latestConnectorVersion, KNOWN_LATEST_CONNECTOR_VERSION } = await import('../src/modules/tally/connector/connector-version');
  expect(latestConnectorVersion('0.2.0') === KNOWN_LATEST_CONNECTOR_VERSION && latestConnectorVersion('0.9.0') === '0.9.0' && latestConnectorVersion('0.2.0', '0.4.1') === '0.4.1', 'the latest is the greater of the known one and the minimum');
  expect(connectorUpdateOf(null, '0.2.0') === null && connectorUpdateOf('', '0.2.0') === null, 'nothing heard: nothing to say (the setup says it)');
  for (const v of ['0.1.9', '1.1.0', 'x', '0.2.0-rc.1']) expect(connectorUpdateOf(v, '0.2.0')?.state === 'REQUIRED', `${v}: update required`);
  expect(connectorUpdateOf('0.2.0', '0.2.0', '0.2.0')?.state === 'CURRENT' && connectorUpdateOf('0.2.1', '0.2.0', '0.2.0')?.state === 'CURRENT' && connectorUpdateOf('2.0.0', '0.2.0')?.state === 'CURRENT', 'at or above the latest: current');
  const avail = connectorUpdateOf('0.2.0', '0.2.0', '0.2.3');
  expect(avail?.state === 'AVAILABLE' && avail.latest === '0.2.3' && /keeps working/.test(avail.text), 'below the latest, at or above the minimum: available, and it keeps working');
  const req = connectorUpdateOf('0.2.0', '0.9.0');
  expect(req?.state === 'REQUIRED' && req.latest === '0.9.0' && req.minimum === '0.9.0' && /no jobs/.test(req.text), 'a raised minimum: required, and the latest shown is never below it');
});

it('part 5-8c: CONNECTOR_VERSIONS: unique, sorted newest first, well formed; the latest and the default minimum derived from it', async () => {
  const { CONNECTOR_VERSIONS } = await import('../src/modules/tally/connector/connector-versions');
  const { compareVersions, parseVersion, KNOWN_LATEST_CONNECTOR_VERSION, DEFAULT_MIN_CONNECTOR_VERSION } = await import('../src/modules/tally/connector/connector-version');
  const versions = CONNECTOR_VERSIONS.map((r) => r.version);
  expect(versions.length >= 1 && versions.includes('0.2.0'), `the list holds the first version, 0.2.0 (${versions.join(', ')})`);
  expect(new Set(versions).size === versions.length, 'every version once');
  for (const r of CONNECTOR_VERSIONS) {
    const v = parseVersion(r.version);
    expect(!!v && !v.pre && /^\d+\.\d+\.\d+$/.test(r.version), `${r.version}: major.minor.patch, no pre-release`);
    expect(!/^1\.[01]\./.test(r.version), `${r.version}: never the retired 1.0.x or 1.1.x line (D2-53)`);
    expect(r.changes.length >= 2 && r.changes.length <= 5 && r.changes.every((l) => l.trim().length > 0 && l.length <= 200 && !/[\r\n]/.test(l)), `${r.version}: 2 to 5 plain lines of what changed`);
    expect(r.released === null || (/^\d{4}-\d{2}-\d{2}$/.test(r.released) && !Number.isNaN(Date.parse(`${r.released}T00:00:00Z`))), `${r.version}: released is a day (YYYY-MM-DD) or null`);
    expect(!!parseVersion(r.erpVersion) && typeof r.required === 'boolean', `${r.version}: the ERP release it needs, and required or optional`);
  }
  // Newest first, strictly: the order the screen and the connector's CHANGELOG show
  expect(CONNECTOR_VERSIONS.every((r, i) => i === 0 || compareVersions(parseVersion(CONNECTOR_VERSIONS[i - 1].version)!, parseVersion(r.version)!) > 0), 'sorted newest first, no two alike');
  // Only the newest may wait for its release day: an older entry was released before the newer one was written
  expect(CONNECTOR_VERSIONS.slice(1).every((r) => r.released !== null), 'only the newest entry may be not released yet');
  expect(CONNECTOR_VERSIONS.every((r, i) => i === 0 || r.released === null || CONNECTOR_VERSIONS[i - 1].released === null || r.released <= CONNECTOR_VERSIONS[i - 1].released!), 'release days do not go backwards');
  const highest = CONNECTOR_VERSIONS.filter((r) => r.released).map((r) => r.version).sort((a, b) => compareVersions(parseVersion(b)!, parseVersion(a)!))[0];
  expect(KNOWN_LATEST_CONNECTOR_VERSION === highest, `the latest this release knows of is the highest that is out (${KNOWN_LATEST_CONNECTOR_VERSION})`);
  expect(DEFAULT_MIN_CONNECTOR_VERSION === CONNECTOR_VERSIONS.find((r) => r.required)?.version, `the default minimum is the newest required release (${DEFAULT_MIN_CONNECTOR_VERSION})`);
  expect(CONNECTOR_VERSIONS[CONNECTOR_VERSIONS.length - 1].required, 'the first release is required (nothing older works)');
  // .env.example names the same minimum as the code's default
  const envExample = readFileSync(join(__dirname, '..', '.env.example'), 'utf8');
  expect(new RegExp(`^MIN_CONNECTOR_VERSION=${DEFAULT_MIN_CONNECTOR_VERSION.replace(/\./g, '\\.')}\\s*$`, 'm').test(envExample), '.env.example sets MIN_CONNECTOR_VERSION to the default minimum');
});

it('part 5-8c: the version view: yours, latest, required, what changed since yours, newest first', async () => {
  const { connectorVersionsView } = await import('../src/modules/tally/connector/connector-version');
  const releases = [
    { version: '0.2.0', released: '2026-12-20', changes: ['a', 'b'], required: true, erpVersion: '0.2.0' },
    { version: '0.3.1', released: '2027-03-01', changes: ['e', 'f'], required: false, erpVersion: '0.3.0' },
    { version: '0.3.0', released: '2027-02-01', changes: ['c', 'd'], required: true, erpVersion: '0.3.0' },
  ];
  const mine = connectorVersionsView('0.3.0', '0.3.0', {}, releases);
  expect(mine.versions.map((r) => r.version).join() === '0.3.1,0.3.0,0.2.0', 'newest first, whatever order it was given in');
  expect(mine.yours === '0.3.0' && mine.latest === '0.3.1' && mine.minimum === '0.3.0' && mine.update?.state === 'AVAILABLE', `yours, latest, required (${JSON.stringify({ ...mine, versions: undefined })})`);
  expect(mine.newer === 1 && mine.versions.filter((r) => r.newerThanYours).map((r) => r.version).join() === '0.3.1', 'what changed since yours: only the newer release');
  const old = connectorVersionsView('0.2.0', '0.3.0', {}, releases);
  expect(old.update?.state === 'REQUIRED' && old.newer === 2, 'below the minimum: required, two releases newer');
  const current = connectorVersionsView('0.3.1', '0.3.0', {}, releases);
  expect(current.update?.state === 'CURRENT' && current.newer === 0, 'at the latest: current, nothing newer');
  const none = connectorVersionsView(null, '0.2.0', {}, releases);
  expect(none.yours === null && none.update === null && none.newer === 0 && none.versions.length === 3, 'nothing heard: the history, nothing marked newer');
  for (const v of ['1.1.0', 'x']) expect(connectorVersionsView(v, '0.2.0', {}, releases).newer === 3, `${v}: every release is newer`);
  const raised = connectorVersionsView('0.3.1', '0.4.0', {}, releases);
  expect(raised.latest === '0.4.0' && raised.update?.state === 'REQUIRED', 'a minimum above the list: the latest shown is never below it');
  // One not out yet is listed, and never offered: not the latest, not newer than yours
  const soon = connectorVersionsView('0.3.1', '0.2.0', {}, [...releases, { version: '0.4.0', released: null, changes: ['g', 'h'], required: false, erpVersion: '0.4.0' }]);
  expect(soon.versions[0].version === '0.4.0' && soon.latest === '0.3.1' && soon.newer === 0 && soon.update?.state === 'CURRENT', 'a release not out yet is no update');
});

it('0.3.0: the versions are searched, filtered and given a page at a time; what is said of yours does not change with it', async () => {
  const { connectorVersionsView } = await import('../src/modules/tally/connector/connector-version');
  const { ConnectorVersionsQueryDto } = await import('../src/modules/tally/console/dto/console.dto');
  const { plainToInstance } = await import('class-transformer');
  const { validate } = await import('class-validator');
  // 0.1.0 to 0.12.0, so that 0.10.0 must sort above 0.9.0
  const releases = Array.from({ length: 12 }, (_, i) => ({ version: `0.${i + 1}.0`, released: '2027-01-01', changes: [`Change ${i + 1}`, i === 3 ? 'Reads the Ledger list faster' : 'Small fixes'], required: i % 5 === 0, erpVersion: '0.3.0' }));
  const ask = (q: object) => connectorVersionsView('0.9.0', '0.1.0', q, releases);
  const names = (v: { versions: { version: string }[] }) => v.versions.map((r) => r.version).join();
  const one = ask({ limit: 5 });
  const two = ask({ limit: 5, cursor: one.nextCursor! });
  const three = ask({ limit: 5, cursor: two.nextCursor! });
  expect(names(one) === '0.12.0,0.11.0,0.10.0,0.9.0,0.8.0' && names(two) === '0.7.0,0.6.0,0.5.0,0.4.0,0.3.0' && names(three) === '0.2.0,0.1.0' && three.nextCursor === null, `three pages, none twice (${names(one)} | ${names(two)} | ${names(three)})`);
  expect(one.pagination.totalItems === 12 && ask({}).versions.length === 10, 'how many there are; ten a page when not said');
  expect(names(ask({ search: ' ledger LIST' })) === '0.4.0' && names(ask({ search: '0.1' })) === '0.12.0,0.11.0,0.10.0,0.1.0' && ask({ search: 'nothing so' }).versions.length === 0, 'searched by what changed or by the version');
  expect(names(ask({ show: 'NEWER' })) === '0.12.0,0.11.0,0.10.0' && names(ask({ show: 'REQUIRED' })) === '0.11.0,0.6.0,0.1.0', 'only the newer, only the required');
  expect([one, two, ask({ search: 'nothing so' })].every((v) => v.newer === 3 && v.latest === '0.12.0' && v.update?.state === 'AVAILABLE'), 'the top of the panel stays the same');
  await throws(async () => ask({ cursor: 'bm8' }), 'INVALID_CURSOR', 'a cursor this list never gave');
  const fails = async (body: object) => (await validate(plainToInstance(ConnectorVersionsQueryDto, body), { whitelist: true, forbidNonWhitelisted: true })).map((e) => e.property).join();
  expect((await fails({ search: '0.3', show: 'NEWER', limit: '25' })) === '' && (await fails({ show: 'ALL' })) === 'show' && (await fails({ limit: '101' })) === 'limit', 'the query is checked');
});

it('0.3.0 T1: the pairing takes an id of Tally’s own shape, or none; a company’s name in its place is refused', async () => {
  const { CreateConnectionDto } = await import('../src/modules/tally/console/dto/console.dto');
  const { plainToInstance } = await import('class-transformer');
  const { validate } = await import('class-validator');
  const refusedId = async (tallyCompanyGuid: unknown) => (await validate(plainToInstance(CreateConnectionDto, { tallyCompanyGuid }))).some((e) => e.property === 'tallyCompanyGuid');
  for (const ok of [undefined, null, '', 'fdf6aa3e-1111-2222-3333-0d4092966cd1', ' FDF6AA3E-1111-2222-3333-0D4092966CD1 ']) expect(!(await refusedId(ok)), `taken: ${String(ok)}`);
  for (const wrong of ['CHOICE TRADE LINKS', 'fdf6aa3e', 'fdf6aa3e-1111-2222-3333-0d4092966cd1-00000001']) expect(await refusedId(wrong), `refused: ${wrong}`);
});

it('part 5-8c: GET /tally/connector/versions is tally:manage, as the connector screens; a person without it is refused', async () => {
  const { TallyConsoleController } = await import('../src/modules/tally/console/console.controller');
  const { PERMISSIONS_KEY } = await import('../src/common/decorators/permissions.decorator');
  const { PermissionsGuard } = await import('../src/common/guards/permissions.guard');
  const { Reflector } = await import('@nestjs/core');
  const proto = TallyConsoleController.prototype as any;
  const permsOf = (m: string) => Reflect.getMetadata(PERMISSIONS_KEY, proto[m]) as string[] | undefined;
  expect(JSON.stringify(permsOf('connectorVersions')) === '["tally:manage"]', `the route needs tally:manage (${JSON.stringify(permsOf('connectorVersions'))})`);
  expect(JSON.stringify(permsOf('connectorVersions')) === JSON.stringify(permsOf('setupView')) && JSON.stringify(permsOf('connectorVersions')) === JSON.stringify(permsOf('listConnections')), 'the same permission as the setup and the pairings');
  expect(Reflect.getMetadata('path', proto.connectorVersions) === 'connector/versions' && Reflect.getMetadata('method', proto.connectorVersions) === 0, 'GET /tally/connector/versions');
  const guard = new PermissionsGuard(new Reflector());
  const ctx = (permissions: string[]) => ({ getHandler: () => proto.connectorVersions, getClass: () => TallyConsoleController, switchToHttp: () => ({ getRequest: () => ({ user: { permissions } }) }) }) as any;
  const allowed = (permissions: string[]) => {
    try {
      return guard.canActivate(ctx(permissions));
    } catch (e: any) {
      return e?.getStatus?.() ?? 500;
    }
  };
  expect(allowed(['tally:manage']) === true, 'tally:manage passes');
  expect(allowed(['tally:view']) === 403 && allowed([]) === 403, 'tally:view alone, or nothing, is refused (403)');
  // The answer, from the service: this company's pairing heard 0.2.0
  // The world pairs CTL and its connector says hello with 0.2.0; FS is not paired
  const w = await world();
  const setup = new (await import('../src/modules/tally/connections/setup.service')).SetupService(w.prisma as any, new ConnectionsService(w.prisma as any), null as any, null as any, null as any, null as any, config);
  const controller = new (TallyConsoleController as any)(null, null, null, null, null, setup) as InstanceType<typeof TallyConsoleController>;
  const view = await controller.connectorVersions('CTL', {});
  const { KNOWN_LATEST_CONNECTOR_VERSION } = await import('../src/modules/tally/connector/connector-version');
  expect(view.paired && view.yours === '0.2.0' && view.latest === KNOWN_LATEST_CONNECTOR_VERSION && view.minimum === '0.2.0' && view.versions.some((r) => r.version === '0.2.0') && !!view.heardAt, `the paired connector's version and the list (${JSON.stringify({ ...view, versions: view.versions.length })})`);
  const fs = await setup.versions('FS');
  expect(!fs.paired && fs.yours === null && fs.update === null && fs.versions.length === view.versions.length, 'a company with no pairing: no version heard, the same history');
  // Only versions: the answer never names a file, a download, a checksum or a folder (the owner sends the connector's files by a
  // safe route of his own, 9 Dec 2026). The exact keys, and no value that looks like one
  const keysOf = (o: object) => Object.keys(o).sort().join();
  expect(keysOf(view) === 'companyId,heardAt,latest,minimum,newer,nextCursor,pagination,paired,update,versions,yours', `the answer's keys (${keysOf(view)})`);
  expect(view.versions.every((r) => keysOf(r) === 'changes,erpVersion,newerThanYours,released,required,version'), `each version's keys (${view.versions.map(keysOf).join(' | ')})`);
  const fileLike = /https?:|\.tar\b|\.gz\b|\.zip\b|sha-?256|github|ghcr\.io|[a-z]:\\\\|\bdownload/i;
  expect(![view, fs].some((v) => fileLike.test(JSON.stringify(v))), 'no URL, file name, checksum, folder or download in the answer');
});

it('step 3-4: the setup checks: the app, the company, and each voucher type, ledger and group the mapping names, against Tally’s lists', async () => {
  const { setupChecks, setupSummary, wantedNames } = await import('../src/modules/tally/domain/setup-checks');
  const mapping = { ...defaultMapping('CTL'), tenderBanks: { UPI: tid('bank-1'), BANK: null, CARD: null, CHEQUE: null } };
  const book = { companyId: 'CTL', mapping, settings: { officeCashLedger: null, mdCashLedger: null, discountLedger: null, freightLedger: null, companyStateCode: '32' }, overrides: [] as any[], banks: new Map([[tid('bank-1'), { company_id: 'CTL', bank_id: tid('bank-1'), name: 'HDFC 50100234561234', tally_name: null, active: true } as any]]) };
  const wanted = wantedNames(book);
  expect(wanted.types.length === 9 && wanted.types.some((t) => t.key === 'voucherTypes.receipt' && t.name === 'Receipt'), `nine voucher types (${wanted.types.length})`);
  expect(wanted.ledgers.some((l) => l.key === 'ledgers.cgst') && wanted.ledgers.some((l) => l.key === 'settings.OFFICE_CASH' && l.name === 'CASH IN HAND - OFFICE') && wanted.ledgers.some((l) => l.key === 'tenderBanks.UPI' && l.bank), 'tax ledgers, the system ledgers (owners’ defaults) and a chosen tender bank');
  expect(wanted.ledgers.filter((l) => !l.name).map((l) => l.key).join() === 'tenderBanks.BANK,tenderBanks.CARD,tenderBanks.CHEQUE' && !wanted.ledgers.some((l) => l.key === 'ledgers.creditNoteWithoutRef'), 'a way of paying with no bank is kept with no name (16 Dec 2026); an optional ledger not set is not looked for');
  expect(wanted.groups.map((g) => g.key).join() === 'debtorsGroup,creditorsGroup', 'both party groups');
  const fs = wantedNames({ ...book, companyId: 'FS', mapping: defaultMapping('FS') });
  expect(fs.ledgers.filter((l) => l.name === 'Purchase').length === 1, 'one name used twice (FS purchase ledgers) is looked for once');
  const conn = { clientId: CONNECTOR.clientId, tallyCompanyName: mapping.tallyCompany, tallyCompanyGuid: 'g-1', lastHelloAt: new Date(), companyOpen: true, wrongCompany: false, silent: false, tallyReachable: true, tallyTrouble: null };
  const app = { type: 'TALLY_CONNECTOR', status: 'ACTIVE', companies: ['CTL'], activeKeys: 1 };
  // Nothing read yet: NOT_READ, never MISSING
  const before = setupChecks({ companyId: 'CTL', mappingCompany: mapping.tallyCompany, conn, app, appNamed: true, wanted, types: null, ledgers: null, groups: null });
  expect(before.filter((c) => ['VOUCHER_TYPE', 'LEDGER', 'GROUP'].includes(c.area) && c.name !== null).every((c) => c.state === 'NOT_READ'), 'lists not read: not read');
  const noBank = before.filter((c) => c.area === 'LEDGER' && c.name === null);
  expect(noBank.length === 3 && noBank.every((c) => c.state === 'MISSING') && /No bank is chosen for cheques: .*under Names/.test(noBank[2].text), `no bank chosen: missing whatever Tally’s lists say (${noBank.map((c) => c.text).join(' | ')})`);
  expect(wantedNames({ ...book, banks: new Map() }).ledgers.some((l) => l.key === 'tenderBanks.UPI' && !l.name), 'a chosen bank no longer on the list counts as none');
  expect(before.filter((c) => c.area === 'APP' || c.area === 'COMPANY').every((c) => c.state === 'OK'), 'the app and the company: ok');
  // Everything in Tally but one ledger; voucher types matched ignoring case
  const ledgers = new Set(wanted.ledgers.map((l) => l.name).filter((n) => n !== 'CGST'));
  const all = setupChecks({ companyId: 'CTL', mappingCompany: mapping.tallyCompany, conn, app, appNamed: true, wanted, types: new Map(wanted.types.map((t) => [t.name.toLowerCase(), { active: true, method: 'Automatic', retains: true }])), ledgers, groups: new Set(wanted.groups.map((g) => g.name)) });
  const missing = all.filter((c) => c.state === 'MISSING' && c.name !== null);
  expect(missing.length === 1 && missing[0].key === 'ledgers.cgst' && /no ledger named "CGST"/.test(missing[0].text), `one ledger missing (${missing.map((m) => m.key).join()})`);
  expect(setupSummary(all).missing === 4 && setupSummary(all).notRead === 0, 'the summary counts it, and the three ways of paying with no bank');
  const bank = all.find((c) => c.key === 'tenderBanks.UPI')!;
  expect(bank.state === 'OK' && !String(bank.name).includes('50100234561234'), `a bank ledger's account number is masked (${bank.name})`);
  // The app: disabled, not enrolled, another book, unknown, unread
  const appIs = (a: any, named = true) => setupChecks({ companyId: 'CTL', mappingCompany: mapping.tallyCompany, conn, app: a, appNamed: named, wanted, types: null, ledgers: null, groups: null }).filter((c) => c.area === 'APP' && c.state !== 'OK').map((c) => `${c.key}:${c.state}`).join();
  expect(appIs({ ...app, status: 'DISABLED' }) === 'app.active:MISSING', 'disabled');
  expect(appIs({ ...app, status: 'PENDING', activeKeys: 0 }) === 'app.active:MISSING', 'not enrolled');
  expect(appIs({ ...app, companies: ['FS'] }) === 'app.company:MISSING', 'another book only');
  expect(appIs(null) === 'app.found:MISSING' && appIs({ ...app, type: 'OTHER' }) === 'app.found:MISSING', 'unknown, or not a Tally connector');
  expect(appIs('UNREAD') === 'app.found:NOT_READ' && appIs(null, false) === 'app.found:NOT_READ', 'auth unread, or no app named yet');
  // The company: the mapping and the pairing disagree; no hello yet; another company loaded; not open
  const companyIs = (c: any) => setupChecks({ companyId: 'CTL', mappingCompany: mapping.tallyCompany, conn: c, app, appNamed: true, wanted, types: null, ledgers: null, groups: null }).filter((x) => x.area === 'COMPANY' && x.state !== 'OK').map((x) => `${x.key}:${x.state}`).join();
  expect(companyIs({ ...conn, tallyCompanyName: 'OTHER' }) === 'company.mapping:MISSING', 'the pairing names another company than the mapping');
  expect(companyIs({ ...conn, lastHelloAt: null }) === 'company.open:NOT_READ', 'no hello yet: waiting, not missing');
  expect(companyIs({ ...conn, wrongCompany: true }) === 'company.open:MISSING' && companyIs({ ...conn, companyOpen: false }) === 'company.open:MISSING', 'another company loaded, or not open');
  expect(companyIs(null) === 'company.paired:NOT_READ', 'not paired yet');
  // Why the company is not open (15 Dec 2026): Tally closed or stuck, or only this company not loaded; a silent connector is not known
  const openIs = (c: any) => setupChecks({ companyId: 'CTL', mappingCompany: mapping.tallyCompany, conn: { ...conn, ...c }, app, appNamed: true, wanted, types: null, ledgers: null, groups: null }).find((x) => x.key === 'company.open')!;
  const closed = { companyOpen: false, tallyReachable: false, tallyTrouble: 'NOT_RUNNING' };
  expect(openIs(closed).state === 'MISSING' && /^Tally is closed/.test(openIs(closed).text), 'Tally closed');
  expect(/^Tally does not answer/.test(openIs({ ...closed, tallyTrouble: 'NOT_ANSWERING' }).text), 'Tally stuck');
  expect(/^Tally is open on the PC, but/.test(openIs({ companyOpen: false }).text), 'Tally open, the company not loaded');
  expect(openIs({ ...closed, silent: true }).state === 'NOT_READ' && /not reporting\. It last said that Tally was closed/.test(openIs({ ...closed, silent: true }).text), 'a silent connector, with its last word');
  expect(openIs({ silent: true }).state === 'NOT_READ', 'a silent connector that last saw the company open is not OK');
});

it('16 Dec 2026: a receipt with no number of its own is shown by Tally’s number, or as pending, never by its id', async () => {
  const { shownNo, NUMBER_PENDING } = await import('../src/modules/tally/console/presenters');
  const id = '01a27ca5-9819-7781-b702-bafd59e1ca0a';
  expect(shownNo({ docNo: id, voucherNo: null, tallyNumber: null }) === NUMBER_PENDING, 'not in Tally yet');
  expect(shownNo({ docNo: id, voucherNo: null, tallyNumber: '5538' }) === '5538', 'in Tally');
  expect(shownNo({ docNo: 'ORD-2026-0003', voucherNo: null, tallyNumber: 'FW-06112/26-27' }) === 'FW-06112/26-27 (ORD-2026-0003)', 'sent without a number: the one Tally gave, and its order');
  expect(shownNo({ docNo: 'ORD-2026-0003', voucherNo: null, tallyNumber: null }) === 'ORD-2026-0003', 'not numbered yet: its order');
  expect(shownNo({ docNo: 'FW-06112/26-27', voucherNo: 'FW-06112/26-27', tallyNumber: 'FW-07000/26-27' }) === 'FW-06112/26-27', 'sent with its number: that one stays');
});

it('every next step carries lookup and expect, as the lease does', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  const job: any = await w.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  expect(job.lookup.kind === 'EXPORT_VOUCHER_BY_REMOTEID' && job.lookup.params.remoteId === refOf('CTL', 'SALES', sale.id) && job.expect.number === sale.docNo, 'the lease');
  const ans: any = await w.connector.result(CONNECTOR, 'CTL', job.jobId, { attemptId: job.attemptId, step: job.step, ...w.tally.answer(job.step, job.request) });
  const n = ans.next;
  // 3-2: a voucher with a party is read back among its party ledger's vouchers, always; one with none by its Tally id
  const { party } = (await w.prisma.tallyJob.findUnique({ where: { id: job.jobId } }))!;
  const readBy = party ? 'EXPORT_VOUCHER_BY_LEDGER' : 'EXPORT_VOUCHER_BY_MASTERID';
  expect(n.step === 'READ_BACK' && n.request.kind === readBy && (!party || n.request.params.ledger === party), `the read-back (${n.request.kind})`);
  expect(n.lookup.kind === 'EXPORT_VOUCHER_BY_REMOTEID' && n.lookup.params.remoteId === refOf('CTL', 'SALES', sale.id) && Object.keys(n.lookup.params).length === 1, 'lookup on next: by our reference only');
  expect(n.expect.remoteId === refOf('CTL', 'SALES', sale.id) && n.expect.number === sale.docNo && typeof n.expect.masterId === 'number', 'expect on next, with Tally’s id');
});

it('EXPORT_TOO_LARGE: a list is asked for again month by month, and the run finishes', async () => {
  const w = await world();
  const sale = addSale(w);
  await scanNow(w);
  await drain(w);
  const started = await w.nightly.start('CTL', ADMIN as any);
  await serveReads(w, 'CTL', { tooLarge: (r) => r.kind === 'EXPORT_LIST_BY_TYPE' && !r.params.month && r.params.voucherType === 'Sales (R) Retail' });
  const reqs = await w.prisma.tallyReadRequest.findMany({ where: { runId: started.runId, kind: 'EXPORT_LIST_BY_TYPE' } }) as any[];
  const split = reqs.filter((r) => r.state === 'FAILED' && /month by month/.test(r.error));
  const months = reqs.filter((r) => r.params.month);
  expect(split.length === 1 && months.length >= 2 && months.every((r) => r.state === 'DONE' && r.params.voucherType === 'Sales (R) Retail'), 'the large type is listed month by month');
  const run = await w.prisma.tallyNightlyRun.findUnique({ where: { id: started.runId } }) as any;
  expect(run.state === 'DONE' && run.clean === true && (await jobOf(w, refOf('CTL', 'SALES', sale.id))).state === 'VERIFIED', 'the run finishes as usual');
});

it('EXPORT_TOO_LARGE: a month that will not fit fails the nightly run with the reason; a read-back that will not fit goes to a person', async () => {
  const w = await world();
  const started = await w.nightly.start('CTL', ADMIN as any);
  await serveReads(w, 'CTL', { tooLarge: (r) => r.kind === 'EXPORT_LIST_BY_TYPE' });
  const run = await w.prisma.tallyNightlyRun.findUnique({ where: { id: started.runId } }) as any;
  expect(run.state === 'FAILED' && /could not be made/.test(run.failedReason), 'the run shows why it failed');
  expect((await w.prisma.tallyAuditLog.count({ where: { action: 'TALLY_NIGHTLY' } })) === 1, 'audited once');
  expect((await w.prisma.tallyReadRequest.count({ where: { runId: started.runId, state: { in: ['PENDING', 'LEASED'] } } })) === 0, 'nothing more is asked for it');
  // The run's types read listed only what this fake lists (real Tally lists every type): the book's types as they were, so the sale
  // is not held for a type not read (step 3-1)
  await numberingIs(w, 'CTL', 'Manual');
  addSale(w, { receipt: false });
  await scanNow(w);
  await throws(() => report(w, 'EXPORT_TOO_LARGE'), 'VALIDATION_FAILED', 'an import is never too large to export');
  // Handed out again it would be a look-up: put back as it was
  await w.prisma.tallyJob.updateMany({ where: { state: 'SENDING' }, data: { state: 'QUEUED', leasedBy: null, leasedAt: null, leaseExpiresAt: null, attemptId: null, step: null } });
  // The refused report changed nothing: the job is the connector's still
  const { jobId } = await report(w, 'EXPORT_TOO_LARGE', { afterImport: true });
  const j = await jobById(w, jobId);
  expect(j.state === 'DLQ' && j.errorCode === 'EXPORT_TOO_LARGE' && j.outcomeUnknown === true, 'to a person, looked up first on any retry');
});

it('reading starts from the first counters heard, never from 0; our own pushes ask for nothing', async () => {
  const w = await world();
  await w.prisma.tallyPullCursor.deleteMany({});
  await w.prisma.tallyConnection.updateMany({ where: { companyId: 'CTL' }, data: { vchCounter: null, counterAt: null } });
  const asked = () => w.prisma.tallyReadRequest.count({ where: { kind: 'EXPORT_ALTERED_WINDOW' } });
  await w.reads.schedule(await conn(w));
  expect((await asked()) === 0, 'no counter heard: nothing is asked');
  await heard(w);
  expect((await asked()) === 0 && Number((await w.prisma.tallyPullCursor.findFirst({ where: { stream: 'CHANGES' } })).position) === 100, 'the first counters are where reading starts');
  // Our own push moves the counter: every number of the span is accounted for, so the position moves with no request
  addSale(w);
  await scanNow(w);
  await drain(w);
  await heard(w);
  expect((await asked()) === 0 && Number((await w.prisma.tallyPullCursor.findFirst({ where: { stream: 'CHANGES' } })).position) === w.tally.alter, 'all ours: no request');
  // Someone else's change is asked for, from there, whole since it is small
  w.tally.direct('Contra', ist(new Date()), '9', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await heard(w);
  const req = await w.prisma.tallyReadRequest.findFirst({ where: { kind: 'EXPORT_ALTERED_WINDOW' } }) as any;
  expect(req.params.after === w.tally.alter - 1 && req.params.upTo === w.tally.alter && req.params.full === true, 'one window, from where reading stood');
  await serveReads(w);
  expect(!!(await difference(w, 'DIRECT')), 'and the entry is found');
});

// ---------------------------------------------------------------------------
// Never twice, once Tally may hold it: review fixes
// ---------------------------------------------------------------------------

/** The world the case below works in, and a CTL lease in it with no wait. */
let w0: World | null = null;
const leaseCtl = () => w0!.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE) as Promise<any>;

it('a person’s Retry of a job Tally may hold starts with a lookup: refused read-back, unreadable export, export from another company', async () => {
  for (const how of ['REFUSED', 'UNREADABLE', 'OTHER_COMPANY'] as const) {
    const w = (w0 = await world());
    const sale = addSale(w, { receipt: false });
    await scanNow(w);
    const job: any = await leaseCtl();
    const ans: any = await w.connector.result(CONNECTOR, 'CTL', job.jobId, { attemptId: job.attemptId, step: job.step, ...w.tally.answer(job.step, job.request) });
    const rb = ans.next;
    const body: any =
      how === 'REFUSED' ? { outcome: 'REFUSED_BY_CONNECTOR', connectorError: 'BAD_PARAMS: masterId' }
      : how === 'UNREADABLE' ? { outcome: 'EXPORTED', exportXml: '<ENVELOPE><BODY>' }
      : { outcome: 'EXPORTED', exportXml: w.tally.envelope('', 'FOOD SOLUTIONS') };
    // A read-back that was not answered is tried again, five times in all
    if (how === 'UNREADABLE') await w.prisma.tallyJob.updateMany({ where: { id: job.jobId }, data: { readBackTries: 4 } });
    await w.connector.result(CONNECTOR, 'CTL', job.jobId, { company: w.tally.company, attemptId: rb.attemptId, step: 'READ_BACK', ...body });
    const j = await jobById(w, job.jobId);
    expect(j.state === 'DLQ' && j.outcomeUnknown === true, `${how}: to a person, marked for a lookup`);
    await w.actions.retry('CTL', ADMIN as any, job.jobId);
    expect((await jobById(w, job.jobId)).outcomeUnknown === true, `${how}: Retry keeps it`);
    const again: any = await leaseCtl();
    expect(again.jobId === job.jobId && again.step === 'LOOKUP', `${how}: the Retry starts with a lookup, never an import`);
    await drain(w);
    expect((await jobOf(w, refOf('CTL', 'SALES', sale.id))).state === 'SYNCED' && w.tally.vouchers.length === 1, `${how}: one voucher in Tally`);
  }
});

it('an import Tally refused goes to a person without a lookup; one with Tally’s id keeps it', async () => {
  const w = (w0 = await world());
  addSale(w, { receipt: false });
  await scanNow(w);
  w.tally.locked = true;
  await step(w);
  const j = (await w.prisma.tallyJob.findFirst({ where: { state: 'DLQ' } })) as any;
  expect(j.errorCode === 'DATE_LOCKED' && j.outcomeUnknown === false, 'refused by Tally: Retry sends it, no lookup needed');
  await w.prisma.tallyJob.updateMany({ where: { id: j.id }, data: { tallyMasterId: BigInt(90001) } });
  await w.actions.retry('CTL', ADMIN as any, j.id);
  expect((await jobById(w, j.id)).outcomeUnknown === true, 'a job with Tally’s id is looked up first on Retry');
});

it('a read-back gets its five tries whatever the import’s attempts used, then a person, looked up on Retry', async () => {
  const w = (w0 = await world());
  addSale(w, { receipt: false });
  await scanNow(w);
  // Four lost replies before: the import is the fifth attempt
  await w.prisma.tallyJob.updateMany({ where: { lane: 'VOUCHER' }, data: { attempts: 4 } });
  let job: any = await leaseCtl();
  while (job.lane !== 'VOUCHER') {
    await drain(w, 'CTL', 1);
    job = await leaseCtl();
  }
  const ans: any = await w.connector.result(CONNECTOR, 'CTL', job.jobId, { attemptId: job.attemptId, step: job.step, ...w.tally.answer(job.step, job.request) });
  w.tally.delete(Number((await jobById(w, job.jobId)).tallyMasterId));
  let cur: any = ans.next;
  let tries = 0;
  for (let i = 0; i < 8; i++) {
    const res: any = await w.connector.result(CONNECTOR, 'CTL', job.jobId, { attemptId: cur.attemptId, step: cur.step, ...w.tally.answer(cur.step, cur.request) });
    if (cur.request.kind === 'EXPORT_VOUCHER_BY_LEDGER') {
      // 3-2: not among its party ledger's vouchers: read by its Tally id at once, with witnesses, before a try is counted
      expect(res.next?.step === 'READ_BACK' && res.next.request.kind === 'EXPORT_VOUCHER_BY_MASTERID' && (await jobById(w, job.jobId)).readBackTries === tries, `by the ledger, nothing: by its Tally id next, not counted (${res.next?.request?.kind})`);
      cur = res.next;
      continue;
    }
    tries++;
    const now = await jobById(w, job.jobId);
    if (now.state !== 'SENDING') break;
    expect(now.readBackTries === tries && now.attempts === 5 && now.leaseExpiresAt > now.nextAttemptAt, `try ${tries}: counted apart, and the lease outlasts the wait`);
    expect(!(await leaseCtl()), `try ${tries}: not handed out before it is due`);
    await skipBackoff(w);
    cur = await leaseCtl();
    expect(cur?.step === 'READ_BACK' && cur.jobId === job.jobId, `try ${tries}: the read-back again, never an import`);
  }
  const j = await jobById(w, job.jobId);
  expect(tries === 5 && j.state === 'DLQ' && j.errorCode === 'VOUCHER_MISSING' && j.outcomeUnknown === true, 'five read-backs, then a person, looked up on Retry');
  await w.actions.retry('CTL', ADMIN as any, job.jobId);
  const r = await jobById(w, job.jobId);
  expect(r.readBackTries === 0 && r.attempts === 0 && r.outcomeUnknown === true, 'Retry resets both counts and keeps the lookup');
});

it('a lease that runs out is looked up, never handed back as an import; a held job comes back only for its own company', async () => {
  const w = (w0 = await world());
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  const job: any = await leaseCtl();
  expect(job.step === 'IMPORT', 'first an import');
  // The connector sent it, Tally saved it, and the connector went quiet past its lease
  w.tally.answer(job.step, job.request);
  await w.prisma.tallyJob.updateMany({ where: { id: job.jobId }, data: { leaseExpiresAt: new Date(Date.now() - 1000) } });
  expect(!(await leaseCtl()), 'the expired lease is not handed back');
  const j = await jobById(w, job.jobId);
  expect(j.state === 'QUEUED' && j.outcomeUnknown === true && j.errorCode === 'NO_REPLY', 'back in line, to be looked up');
  await skipBackoff(w);
  const again: any = await leaseCtl();
  expect(again.jobId === job.jobId && again.step === 'LOOKUP' && again.attemptId !== job.attemptId, 'a lookup, on a new attempt');
  await drain(w);
  expect((await jobOf(w, refOf('CTL', 'SALES', sale.id))).state === 'SYNCED' && w.tally.vouchers.length === 1, 'one voucher in Tally');

  // An expired read-back is looked up too, not handed back
  const w2 = (w0 = await world());
  addSale(w2, { receipt: false });
  await scanNow(w2);
  const j2: any = await leaseCtl();
  await w2.connector.result(CONNECTOR, 'CTL', j2.jobId, { attemptId: j2.attemptId, step: j2.step, ...w2.tally.answer(j2.step, j2.request) });
  await w2.prisma.tallyJob.updateMany({ where: { id: j2.jobId }, data: { leaseExpiresAt: new Date(Date.now() - 1000) } });
  await leaseCtl();
  expect((await jobById(w2, j2.jobId)).state === 'QUEUED' && (await jobById(w2, j2.jobId)).outcomeUnknown === true, 'an expired read-back goes back to be looked up');

  // Held for FS: a CTL lease gets neither that job nor a second one
  const w3 = (w0 = await world());
  addSale(w3, { receipt: false });
  await scanNow(w3);
  await w3.prisma.tallyJob.create({
    data: {
      companyId: 'FS', mode: 'SIMULATED', ref: 'SALES:fs-1', kind: 'SALES', action: 'CREATE', lane: 'VOUCHER', docId: tid('fs-1'), docNo: 'FR-00001/26-27', docDate: new Date(), docAt: new Date(), key: '',
      state: 'SENDING', step: 'IMPORT', attemptId: tid('a-fs'), leasedBy: CONNECTOR.clientId, leaseExpiresAt: new Date(Date.now() + 60_000),
    },
  });
  expect(!(await leaseCtl()), 'a job held for FS is not handed out on a CTL lease, and no second job either');
});

it('a lease expiry or retry never overwrites a job a result settled meanwhile', async () => {
  const w = (w0 = await world());
  addSale(w, { receipt: false });
  await scanNow(w);
  const job: any = await leaseCtl();
  const stale = await jobById(w, job.jobId);
  await drain(w);
  const settled = await jobById(w, job.jobId);
  expect(settled.state === 'SYNCED', 'settled by its results');
  expect((await w.queue.retryLater(w.prisma as any, stale, 'NO_REPLY', 'late', new Date())) === false, 'a retry of the old attempt changes nothing');
  const orig = w.prisma.tallyJob.findMany.bind(w.prisma.tallyJob);
  (w.prisma.tallyJob as any).findMany = async (args: any) => (args?.where?.leaseExpiresAt ? [{ ...stale, leaseExpiresAt: new Date(0) }] : orig(args));
  await w.queue.expireLeases(w.prisma as any, new Date());
  (w.prisma.tallyJob as any).findMany = orig;
  const after = await jobById(w, job.jobId);
  expect(after.state === 'SYNCED' && after.attempts === settled.attempts && after.outcomeUnknown === false, 'an expiry read before the result changes nothing');
  expect(!(await w.prisma.tallyAttempt.count({ where: { jobId: job.jobId, code: 'NO_REPLY' } })), 'and writes no attempt');
});

it('raises a series\' expected next number only upward, with a note; a series it does not follow is not found (test review, 12 Dec 2026: no test had this route)', async () => {
  const w = (w0 = await world());
  await w.prisma.seriesExpected.create({ data: { companyId: 'CTL', mode: 'SIMULATED', seriesKey: 'CR', fy: '26-27', expectedNext: 41 } });
  const raise = (body: Record<string, unknown>) => w.actions.raiseSeries('CTL', ADMIN as any, { seriesKey: 'CR', fy: '26-27', next: 45, note: 'API test: one up', ...body } as any);
  await throws(() => raise({ next: 41 }), 'SERIES_NOT_HIGHER', 'the number it already expects');
  await throws(() => raise({ next: 40 }), 'SERIES_NOT_HIGHER', 'a lower number');
  await throws(() => raise({ seriesKey: 'ZZ' }), 'SERIES_NOT_FOUND', 'a series it does not follow');
  await throws(() => raise({ fy: '25-26' }), 'SERIES_NOT_FOUND', 'the same series in another year');
  await throws(() => raise({ note: '  ' }), 'NOTE_REQUIRED', 'no reason');
  expect((await w.prisma.seriesExpected.findFirst({ where: { seriesKey: 'CR' } }))!.expectedNext === 41, 'nothing changed by the refusals');
  const res = await raise({});
  expect(res.expectedNext === 45 && res.seriesKey === 'CR' && res.fy === '26-27', 'raised');
  const row = await w.prisma.seriesExpected.findFirst({ where: { seriesKey: 'CR' } });
  expect(row!.expectedNext === 45 && row!.updatedBy === ADMIN.id, 'stored, with who raised it');
  const log = await w.prisma.tallyAuditLog.findFirst({ where: { action: 'TALLY_MAPPING_FIXED' }, orderBy: { createdAt: 'desc' } });
  expect(!!log && /CR 26-27: expected next number raised from 41 to 45: API test: one up/.test(log!.detail), 'audited with the old and new numbers and the reason');
  await throws(() => raise({ next: 45 }), 'SERIES_NOT_HIGHER', 'the new number is now the floor');
});

it('holds read only what each waiting series needs, never its history', async () => {
  const w = (w0 = await world());
  const base = { companyId: 'CTL', mode: 'SIMULATED', kind: 'SALES', action: 'CREATE', lane: 'VOUCHER', docDate: new Date(), docAt: new Date(), key: '', seriesKey: 'CR', seriesFy: '26-27', payloadXml: '<VOUCHER/>' };
  for (let n = 1; n <= 40; n++) await w.prisma.tallyJob.create({ data: { ...base, ref: `SALES:h${n}`, docId: tid(`h${n}`), docNo: `CR-${n}`, seriesNo: n, state: 'SYNCED' } });
  await w.prisma.seriesExpected.create({ data: { companyId: 'CTL', mode: 'SIMULATED', seriesKey: 'CR', fy: '26-27', expectedNext: 41 } });
  const j42 = await w.prisma.tallyJob.create({ data: { ...base, ref: 'SALES:h42', docId: tid('h42'), docNo: 'CR-42', seriesNo: 42, state: 'QUEUED' } });
  // The rows each series read gives back (Q12, 0.2.0 step 2a-1: one statement per kind of series, series-holders and lowest-open),
  // and any findMany of a series' jobs
  const loaded: number[] = [];
  const reads: string[] = [];
  const orig = w.prisma.tallyJob.findMany.bind(w.prisma.tallyJob);
  (w.prisma.tallyJob as any).findMany = async (args: any) => {
    const rows = await orig(args);
    if (args?.where?.seriesKey) loaded.push(rows.length);
    return rows;
  };
  const origRaw = (w.prisma as any).$queryRaw.bind(w.prisma);
  (w.prisma as any).$queryRaw = async (q: any, ...values: any[]) => {
    const rows = await origRaw(q, ...values);
    const tag = /\/\* (series-holders|lowest-open) \*\//.exec(Array.isArray(q) ? q.join('?') : String(q?.sql ?? ''))?.[1];
    if (tag) {
      reads.push(tag);
      loaded.push(rows.length);
    }
    return rows;
  };
  const mapping = { ...defaultMapping('CTL'), backupWindows: [], sendSalesCancel: false } as any;
  await w.queue.refreshHolds(w.prisma as any, await conn(w), mapping, new Date());
  expect(loaded.length > 0 && loaded.every((n) => n <= 1), 'the series check loads no done history');
  expect(reads.length === 1 && reads[0] === 'series-holders', `one statement for the page's series (${reads.join(', ')})`);
  const held = await jobById(w, j42.id);
  expect(held.state === 'HELD' && /number 41/.test(held.heldReason), 'held behind the number not yet done');
  await w.prisma.tallyJob.create({ data: { ...base, ref: 'SALES:h41', docId: tid('h41'), docNo: 'CR-41', seriesNo: 41, state: 'SYNCED' } });
  loaded.length = 0;
  await w.queue.refreshHolds(w.prisma as any, await conn(w), mapping, new Date());
  (w.prisma.tallyJob as any).findMany = orig;
  (w.prisma as any).$queryRaw = origRaw;
  expect((await jobById(w, j42.id)).state === 'QUEUED' && loaded.every((n) => n <= 1), 'goes once the number is done, still without the history');
});

it('upload parts from two runs of one read request never mix', async () => {
  const w = (w0 = await world());
  w.tally.direct('Contra', ist(new Date()), '9', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await heard(w);
  const first = ((await w.connector.readRequests(CONNECTOR, 'CTL', 5)) as any).requests[0];
  expect(!!first?.exportId, 'a lease carries an export id');
  const xml = w.tally.exportFor(first.kind, first.params);
  await w.connector.upload(CONNECTOR, 'CTL', { company: w.tally.company, requestId: first.requestId, exportId: first.exportId, part: 1, parts: 2, sha256: sha(xml), xml } as any);
  // The lease runs out: a read that timed out, so its kind is suspect and nothing of it is handed out (0.2.0 step 5-4) until a person
  // turns it back on; then the request is handed out again
  await w.prisma.tallyReadRequest.updateMany({ where: { id: first.requestId }, data: { leasedAt: new Date(Date.now() - 11 * 60_000) } });
  const none = ((await w.connector.readRequests(CONNECTOR, 'CTL', 5)) as any).requests.find((r: any) => r.requestId === first.requestId);
  const template = await w.prisma.tallyReadTemplate.findUnique({ where: { mode_kind: { mode: 'SIMULATED', kind: first.kind } } });
  expect(!none && template?.suspect === true && template.suspectRequestId === first.requestId, 'the lease ran out: its kind is suspect, not handed out again by itself');
  await w.admin.releaseReadTemplate('CTL', ADMIN as any, first.kind, 'Tally answered again');
  const second = ((await w.connector.readRequests(CONNECTOR, 'CTL', 5)) as any).requests.find((r: any) => r.requestId === first.requestId);
  expect(second && second.exportId !== first.exportId, 'a new export id for the new lease');
  expect((await w.prisma.tallyUpload.count({ where: { requestId: first.requestId } })) === 0, 'the earlier run’s unparsed part is dropped');
  await throws(() => w.connector.upload(CONNECTOR, 'CTL', { company: w.tally.company, requestId: first.requestId, exportId: first.exportId, part: 2, parts: 2, sha256: sha(xml), xml } as any), 'LEASE_LOST', 'a part from the earlier run is refused');
  await throws(() => w.connector.upload(CONNECTOR, 'CTL', { company: w.tally.company, requestId: first.requestId, part: 2, parts: 2, sha256: sha(xml), xml } as any), 'LEASE_LOST', 'a part naming no run is refused');
  const res: any = await w.connector.upload(CONNECTOR, 'CTL', { company: w.tally.company, requestId: first.requestId, exportId: second.exportId, part: 1, parts: 1, sha256: sha(xml), xml } as any);
  const ups = (await w.prisma.tallyUpload.findMany({ where: { requestId: first.requestId } })) as any[];
  expect(res.done === true && ups.length === 1 && ups[0].exportId === second.exportId, 'only the new run’s part is kept');
});

it('hello writes the health without waiting for the company’s lock', async () => {
  const w = (w0 = await world());
  const orig = w.prisma.$queryRaw.bind(w.prisma);
  (w.prisma as any).$queryRaw = async (strings: TemplateStringsArray) => {
    const sql = strings.join('?');
    if (/pg_advisory_xact_lock/.test(sql)) throw new Error('waited for the lock');
    if (/pg_try_advisory_xact_lock/.test(sql)) return [{ locked: false }];
    return orig(strings);
  };
  const before = (await conn(w)).lastHelloAt;
  await new Promise((r) => setTimeout(r, 5));
  await w.connector.hello({ ...CONNECTOR, companies: ['CTL'] }, { connectorVersion: '0.2.1', instanceId: INSTANCE, previousInstanceId: null, journal: { inFlight: null, reportFailing: null }, tally: { trouble: null, product: 'FAKE', reachable: true, backup: true, companies: [{ name: defaultMapping('CTL').tallyCompany, guid: null, open: true }] } } as any);
  (w.prisma as any).$queryRaw = orig;
  const c = await conn(w);
  expect(c.connectorVersion === '0.2.1' && c.backup === true && c.lastHelloAt > before, 'health written while a sweep holds the lock');
});

it('a hello naming a journal entry the service took back marks the job for a lookup and says CLEAR', async () => {
  const w = (w0 = await world());
  addSale(w, { receipt: false });
  await scanNow(w);
  const job: any = await leaseCtl();
  const say = (state: string, attemptId = job.attemptId) =>
    w.connector.hello({ ...CONNECTOR, companies: ['CTL'] }, { connectorVersion: '0.2.0', instanceId: INSTANCE, previousInstanceId: null, tally: { trouble: null, product: 'FAKE', reachable: true, backup: false, companies: [{ name: defaultMapping('CTL').tallyCompany, guid: null, open: true }] }, journal: { inFlight: { jobId: job.jobId, attemptId, step: 'IMPORT', state }, reportFailing: null } } as any) as Promise<any>;
  expect((await say('REPLIED')).inFlight?.action === 'LOOKUP_THEN_REPORT', 'still leased: report it');
  // Taken back without a lookup mark (as a disable before outcomeUnknown existed would have)
  await w.prisma.tallyJob.updateMany({ where: { id: job.jobId }, data: { state: 'QUEUED', step: null, attemptId: null, leasedBy: null, outcomeUnknown: false } });
  const a = await say('REPLIED');
  expect(a.inFlight?.action === 'CLEAR' && a.inFlight.jobId === job.jobId, 'not leased: CLEAR');
  expect((await jobById(w, job.jobId)).outcomeUnknown === true, 'and the job is looked up before any re-send');
});

it('a result after the connection was disabled behind the guard is LEASE_LOST, not a crash', async () => {
  const w = (w0 = await world());
  addSale(w, { receipt: false });
  await scanNow(w);
  const job: any = await leaseCtl();
  await w.prisma.tallyConnection.updateMany({ where: { companyId: 'CTL' }, data: { status: 'DISABLED' } });
  await throws(() => w.connector.result(CONNECTOR, 'CTL', job.jobId, { company: w.tally.company, attemptId: job.attemptId, step: job.step, outcome: 'TALLY_DOWN', connectorError: 'x' } as any), 'LEASE_LOST', 'LEASE_LOST');
});

it('masters are matched without regard to case, as Tally matches them', async () => {
  const w = (w0 = await world());
  // Made after the pairing's baseline: a new ledger
  await new Promise((r) => setTimeout(r, 5));
  w.readers.add('v_tally_customers', customer(tid('cust-2'), 'Hotel Blue Moon', new Date()));
  await scanNow(w);
  const m = await jobOf(w, refOf('CTL', 'LEDGER_CUSTOMER', tid('cust-2')));
  expect(!!m && m.action === 'CREATE', 'a new customer gets its ledger job');
  // Its reply was lost, and Tally holds the ledger in capitals
  await w.prisma.tallyJob.updateMany({ where: { id: m.id }, data: { outcomeUnknown: true } });
  w.tally.holdMaster('LEDGER', 'HOTEL BLUE MOON');
  await drain(w);
  const after = await jobById(w, m.id);
  expect(after.state === 'SYNCED' && w.tally.masters.length === 1, 'found by name in another case: not created again, read back, done');
  expect(!!(await w.prisma.tallyAttempt.findFirst({ where: { jobId: m.id, outcome: 'FOUND_ALREADY' } })), 'recorded as already in Tally');
});

it('Tally reported down by the hello: the head job uses its attempts with nothing sent, then FAILED; the rest wait; recovery requeues it in place', async () => {
  const w = (w0 = await world());
  const a = addSale(w, { no: 5, receipt: false, at: new Date(w.now.getTime() - 2 * HOUR) });
  const b = addSale(w, { no: 6, receipt: false });
  await scanNow(w);
  const down = (backup = false) =>
    w.connector.hello({ ...CONNECTOR, companies: ['CTL'] }, { connectorVersion: '0.2.0', instanceId: INSTANCE, previousInstanceId: null, journal: { inFlight: null, reportFailing: null }, tally: { trouble: null, product: null, reachable: false, backup, companies: [] } } as any);
  // Inside a backup window: a hold, no attempt
  await w.prisma.tallyMapping.update({ where: { companyId: 'CTL' }, data: { backupWindows: [{ from: '00:00', to: '23:59' }] } });
  await down();
  expect(!(await leaseCtl()) && (await jobOf(w, refOf('CTL', 'SALES', a.id))).attempts === 0, 'a backup uses no attempt');
  await w.prisma.tallyMapping.update({ where: { companyId: 'CTL' }, data: { backupWindows: [] } });
  await down();
  expect(!(await leaseCtl()), 'nothing is leased while Tally is down');
  const head = await jobOf(w, refOf('CTL', 'SALES', a.id));
  expect(head.attempts === 1 && head.state === 'QUEUED' && head.errorCode === 'TALLY_DOWN' && head.nextAttemptAt > new Date(), 'one attempt, then its backoff');
  expect(!(await leaseCtl()) && (await jobOf(w, refOf('CTL', 'SALES', a.id))).attempts === 1, 'too soon: no attempt during the backoff');
  for (let i = 0; i < 6; i++) {
    await skipBackoff(w);
    await leaseCtl();
  }
  const failed = await jobOf(w, refOf('CTL', 'SALES', a.id));
  expect(failed.state === 'FAILED' && failed.attempts === 5 && failed.outcomeUnknown === false, 'FAILED after 5, nothing sent so no lookup needed');
  expect((await w.read.chips('CTL', failed.ref))[failed.ref]?.label === 'Failed: see supervisor', 'chip says to see the supervisor');
  expect((await jobOf(w, refOf('CTL', 'SALES', b.id))).attempts === 0 && w.tally.vouchers.length === 0, 'the rest used no attempts and nothing was sent');
  await hello(w);
  const back = await jobOf(w, refOf('CTL', 'SALES', a.id));
  expect(back.state === 'QUEUED' && back.attempts === 0, 'Tally back: in line again, in its old place');
  await drain(w);
  const nos = w.tally.vouchers.map((v) => v.number);
  expect(nos.indexOf(a.docNo) < nos.indexOf(b.docNo) && nos.length === 2, 'drained in order');
});

// ---------------------------------------------------------------------------
// The customer group write-back (contracts 3.1)
// ---------------------------------------------------------------------------

it('a group move that reaches Tally waits to tell customer-receivables while there is no signing key, and never blocks the queue', async () => {
  const w = await world();
  const c = w.readers.views.get('v_tally_customers')![0];
  w.tally.holdMaster('LEDGER', 'Hotel Sea Pearl', { PARENT: 'LEKHA' });
  Object.assign(c, { tally_group_pending: 'BIJU', key: 'BIJU' });
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  await drain(w);
  const m = await jobOf(w, refOf('CTL', 'LEDGER_CUSTOMER', tid('cust-1')));
  expect(m.state === 'SYNCED' && m.writeBack === 'PENDING' && /SERVICE_JWT_PRIVATE_KEY/.test(m.writeBackNote), 'the write-back waits for the key');
  expect((await jobOf(w, refOf('CTL', 'SALES', sale.id))).state === 'SYNCED', 'the queue went on');
  expect((await w.writeBack.flush()) === 0 && (await jobOf(w, refOf('CTL', 'LEDGER_CUSTOMER', tid('cust-1')))).writeBack === 'PENDING', 'still waiting, retried each round');
});

// ---------------------------------------------------------------------------
// The external app guard (plan 5A)
// ---------------------------------------------------------------------------

it('external tokens: own key and audience, active marker, revoke by iat, companies, pairing, fails closed', async () => {
  const ext = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const user = generateKeyPairSync('rsa', { modulusLength: 2048 });
  process.env.EXTERNAL_JWT_PUBLIC_KEY = ext.publicKey.export({ type: 'spki', format: 'pem' }).toString();
  const { keyId } = await import('../src/common/utils/jwt-keys.util');
  const { ExternalAuthGuard } = await import('../src/common/guards/external-auth.guard');
  const kid = keyId(ext.publicKey);
  const now = Math.floor(Date.now() / 1000);
  const sign = (claims: Record<string, unknown>, key = ext.privateKey, k = kid) =>
    jwt.sign({ iss: 'auth-staff-service', aud: 'choice-external', sub: `ext:${CONNECTOR.clientId}`, client_type: 'TALLY_CONNECTOR', companies: ['CTL'], permissions: CONNECTOR.permissions, token_use: 'external', jti: randomUUID(), iat: now, exp: now + 3600, ...claims }, key, { algorithm: 'RS256', keyid: k });
  const redis = new FakeRedis();
  const prisma = await nextDatabase();
  await prisma.tallyConnection.create({ data: { companyId: 'CTL', clientId: CONNECTOR.clientId, tallyCompanyName: 'CHOICE TRADE LINKS', syncStart: new Date(), baselineAt: new Date(), createdBy: 'x' } });
  const guard = new ExternalAuthGuard(redis as any, prisma as any, config);
  const ctx = (token: string, company = 'CTL') => {
    const req: any = { headers: { authorization: `Bearer ${token}`, 'x-company-id': company } };
    return { switchToHttp: () => ({ getRequest: () => req }), req } as any;
  };
  const status = async (token: string, company = 'CTL') => {
    try {
      await guard.canActivate(ctx(token, company));
      return 200;
    } catch (e: any) {
      return e.getStatus?.() ?? 500;
    }
  };
  expect((await status(sign({}))) === 401, 'no active marker: refused');
  redis.store.set(`choice:${process.env.REDIS_KEY_ENV ?? 'prod'}:auth:external_client:${CONNECTOR.clientId}`, String(now - 10));
  expect((await status(sign({}))) === 200, 'a valid token passes');
  redis.store.set(`choice:${process.env.REDIS_KEY_ENV ?? 'prod'}:auth:external_client:${CONNECTOR.clientId}`, String(now + 10));
  expect((await status(sign({}))) === 401, 'tokens issued before tokensValidAfter are revoked');
  redis.store.set(`choice:${process.env.REDIS_KEY_ENV ?? 'prod'}:auth:external_client:${CONNECTOR.clientId}`, String(now - 10));
  expect((await status(sign({ aud: 'choice-erp' }))) === 401, 'wrong audience');
  expect((await status(sign({ token_use: 'access', sub: 'usr-1' }, user.privateKey, keyId(user.publicKey)))) === 401, 'a user token is refused');
  expect((await status(sign({ permissions: ['*'] }))) === 401, 'a wildcard is refused');
  expect((await status(sign({}), 'FS')) === 403, 'a company outside the token');
  expect((await status(sign({ companies: ['CTL', 'FS'] }), 'FS')) === 403, 'a company not paired with this client');
  // 3-2: each 403 names its company in details.companies, so the connector stops asking for it without reading the message
  const refusal = async (token: string, company: string) => guard.canActivate(ctx(token, company)).then(() => null, (e: any) => e.response);
  const outside = await refusal(sign({}), 'FS');
  const unpaired = await refusal(sign({ companies: ['CTL', 'FS'] }), 'FS');
  expect(outside?.error === 'COMPANY_NOT_ALLOWED' && JSON.stringify(outside?.details) === '{"companies":["FS"]}', `outside the token: details.companies (${JSON.stringify(outside)})`);
  expect(unpaired?.error === 'NOT_PAIRED' && JSON.stringify(unpaired?.details) === '{"companies":["FS"]}', `not paired: details.companies (${JSON.stringify(unpaired)})`);
  // The cap: 6000 calls an hour by default, and a 429 says what is left of the hour, not a whole hour again
  const { REDIS_KEYS } = await import('../src/common/constants/redis-keys.constant');
  const rateKey = REDIS_KEYS.connectorRateLimit(CONNECTOR.clientId);
  redis.store.set(rateKey, '5999');
  expect((await status(sign({}))) === 200, 'the 6000th call of the hour passes');
  redis.ttls.set(rateKey, 1234);
  const headers: Record<string, string> = {};
  let limited: any = null;
  try {
    const c = ctx(sign({}));
    await guard.canActivate({ switchToHttp: () => ({ getRequest: () => c.req, getResponse: () => ({ header: (k: string, v: string) => (headers[k] = v) }) }) } as any);
  } catch (e) {
    limited = e;
  }
  expect(limited?.getStatus?.() === 429 && limited.response?.details?.retryAfterSeconds === 1234 && headers['Retry-After'] === '1234', 'the 6001st: 429 with the 1234 seconds left, in the body and Retry-After');
  redis.down = true;
  expect((await status(sign({}))) === 503, 'Redis down: fails closed');
});

// ---------------------------------------------------------------------------
// Audit fixes (9 Nov): units, nightly from documents, bank and head names, Fix mapping, the sync start, masters, reads, names
// ---------------------------------------------------------------------------

it('units: the ERP unit until Tally’s list is read, then the Tally unit of the same name; a person’s entry wins', async () => {
  const none: any[] = [];
  expect(JSON.stringify(resolveUnit(none, 'Kg', 3)) === JSON.stringify({ name: 'Kg', decimals: 3 }), 'no list yet: the ERP unit and its decimals, as the demo does');
  expect(resolveUnit(none, 'Box', null)?.decimals === 3, 'no decimals from the item: 3');
  const fromTally = unitsFromTally([{ name: 'Kilo', erp: 'Kg', decimals: 1 }, { name: 'OLD', decimals: 0, auto: true }], [{ name: 'KG', decimals: 2 }, { name: 'Nos', decimals: null }]);
  expect(fromTally.length === 3 && fromTally[0].name === 'Kilo' && !fromTally.some((u) => u.name === 'OLD'), 'a person’s entry kept, the old auto entries replaced');
  expect(fromTally.find((u) => u.name === 'Nos')?.decimals === 0, 'a unit with no decimals in the export: 0');
  expect(resolveUnit(fromTally, 'Kg', 3)?.name === 'Kilo', 'a person’s entry wins');
  expect(JSON.stringify(resolveUnit(fromTally, 'nos', 3)) === JSON.stringify({ name: 'Nos', decimals: 0 }), 'the Tally unit of the same name, ignoring case');
  expect(resolveUnit(fromTally, 'Ltr', 3) === null, 'Tally’s list is known and lacks it: UNKNOWN_UNIT');
  // The builders use Tally's spelling and decimals, in quantities, rates and an item master's base unit
  const b = book('CTL', { mapping: { ...book().mapping, units: [{ name: 'KG', decimals: 2, auto: true }, { name: 'NOS', decimals: 0, auto: true }] } });
  const it1 = b.items.get(tid('item-1'))!;
  const master = V.itemMaster(b, { ...it1, tally_name: 'Sugar 1kg (new)' } as any);
  expect(master.xml.includes('<BASEUNITS>KG</BASEUNITS>'), 'item master: the Tally unit');
  // Tally refuses a plain "Primary" as a stock group (its root name carries a control character): no brand, or "Primary", sends no PARENT
  const noBrand = V.itemMaster(b, { ...it1, brand: null } as any).xml;
  const primary = V.itemMaster(b, { ...it1, brand: ' primary ' } as any).xml;
  const branded = V.itemMaster(b, { ...it1, brand: 'Choice Foods' } as any).xml;
  expect(!noBrand.includes('<PARENT>') && !primary.includes('<PARENT>') && branded.includes('<PARENT>Choice Foods</PARENT>'), 'item master: no PARENT for no brand or "Primary", the brand otherwise');
  const s = V.salesVoucher(b, salesDoc(b) as any);
  expect(!!s && s.xml.includes('2.00 KG') && s.xml.includes('/KG'), 'quantities and rates in the Tally unit with its decimals');
});

it('units: filled when Tally’s master list is read, and jobs held only for UNKNOWN_UNIT go again', async () => {
  const w = await world();
  await w.prisma.tallyMapping.update({ where: { companyId: 'CTL' }, data: { units: [] } });
  const first = addSale(w, { receipt: false, no: 5, at: new Date(w.now.getTime() - 2 * HOUR) });
  await scanNow(w);
  const j1 = await jobOf(w, refOf('CTL', 'SALES', first.id));
  expect(j1.state !== 'DLQ' && j1.payloadXml.includes('2.000 Kg'), 'no unit list and no Tally list: the ERP unit, never UNKNOWN_UNIT');
  // Tally's list holds Nos only: a Kg voucher now waits for a person
  w.tally.masterList = [{ type: 'UNIT', name: 'NOS', decimals: 0 }];
  await serveReads(w, 'CTL', { masters: true });
  const second = addSale(w, { receipt: false, no: 6 });
  await scanNow(w);
  const j2 = await jobOf(w, refOf('CTL', 'SALES', second.id));
  expect(j2.state === 'DLQ' && j2.errorCode === 'UNKNOWN_UNIT', 'Tally’s units known and no Kg: UNKNOWN_UNIT');
  // The next list holds KG: the unit is filled automatically and the job goes again
  w.tally.masterList = [{ type: 'UNIT', name: 'NOS', decimals: 0 }, { type: 'UNIT', name: 'KG', decimals: 2 }];
  await serveReads(w, 'CTL', { masters: true });
  const units = (await w.prisma.tallyMapping.findUnique({ where: { companyId: 'CTL' } }) as any).units as any[];
  expect(units.some((u) => u.name === 'KG' && u.decimals === 2 && u.auto), 'the mapping holds Tally’s units with their decimals');
  const again = await jobOf(w, refOf('CTL', 'SALES', second.id));
  expect(['QUEUED', 'HELD'].includes(again.state) && again.payloadXml.includes('2.00 KG'), 'requeued and rebuilt with KG and 2 decimals');
  expect((await w.prisma.tallyAttempt.findMany({ where: { jobId: again.id } }) as any[]).some((a) => /units were read/.test(a.text)), 'the history says why');
  // A person's units replace their own earlier ones and keep Tally's
  await w.actions.editMapping('CTL', ADMIN as any, { units: [{ name: 'KG', decimals: 3, erp: 'Kg' }] } as any);
  const after = (await w.prisma.tallyMapping.findUnique({ where: { companyId: 'CTL' } }) as any).units as any[];
  expect(after.some((u) => !u.auto && u.erp === 'Kg' && u.decimals === 3) && after.filter((u) => u.auto).length === 2, 'a person’s entry added, Tally’s kept');
});

it('a bank or expense head with no Tally name goes by its ERP name, as the demo does', async () => {
  const b = book('CTL');
  b.banks.set(tid('bank-3'), { company_id: 'CTL', bank_id: tid('bank-3'), name: 'Federal Bank 4455', tally_name: null, active: true });
  b.heads.set(tid('head-2'), { company_id: 'CTL', head_id: tid('head-2'), name: 'Courier charges', tally_name: null, group: null, active: true });
  const c = V.contraVoucher(b, { company_id: 'CTL', doc_id: tid('c-new'), doc_no: 'CTR-9', type: 'BANK_TO_BANK', from_bank_id: tid('bank-1'), to_bank_id: tid('bank-3'), amount: 300, reference: null, note: null, at, ready: true, cancelled: false, key: '' });
  expect(!!c && c.xml.includes('Federal Bank 4455') && balanced(c.xml), 'the bank’s ERP name as its ledger');
  const p = V.pettyVoucher(b, { company_id: 'CTL', doc_id: tid('p9'), doc_no: 'PCV-9', head_id: tid('head-2'), paid_to: 'Courier', amount: 80, status: 'PAID', at, ready: true, cancelled: false, key: '' });
  expect(!!p && p.xml.includes('Courier charges') && balanced(p.xml), 'the head’s ERP name as its ledger');
  // Once Tally's list is known, pre-flight still tests that name, and masks a bank's account number in the reason
  const problem = V.checkNamesInTally(c!.names, { ledgers: new Set(['HDFC BANK']), items: new Set() }, () => false);
  expect(problem?.code === 'NO_TALLY_NAME' && !problem.message.includes('4455 ') && !/Federal Bank 4455/.test(problem.message), 'pre-flight refuses it, the bank name masked');
});

it('moving the sync start back: a preview, a note and a floor, then a sweep from the new start at once, under the lock (piece 12)', async () => {
  const w = await world();
  const older = addSale(w, { receipt: false, at: new Date(w.now.getTime() - 20 * DAY) });
  await scanNow(w);
  expect(!(await jobOf(w, refOf('CTL', 'SALES', older.id))), 'before the sync start: no job');
  // The floor is the sync start the connection was paired with: one day back here, so the move is refused until it is earlier
  const c0 = await w.prisma.tallyConnection.findFirst({ where: { companyId: 'CTL' } });
  expect(c0.syncStartFloor?.getTime() === c0.syncStart.getTime(), 'the floor is the sync start of the pairing');
  await throws(() => w.actions.setSyncStart('CTL', ADMIN as any, ist(new Date(w.now.getTime() - 30 * DAY)), 'Accounts asked for October'), 'SYNC_START_FLOOR', 'not before the floor');
  // As a pairing with a start 40 days back would have set it
  await w.prisma.tallyConnection.updateMany({ where: { companyId: 'CTL' }, data: { syncStartFloor: new Date(w.now.getTime() - 40 * DAY) } });
  const preview = await w.actions.previewSyncStart('CTL', ist(new Date(w.now.getTime() - 30 * DAY)));
  expect(preview.back && preview.allowed && preview.noteRequired && preview.queued === 1 && !preview.uncounted.length, `the preview counts what it queues: ${JSON.stringify(preview)}`);
  expect(!(await w.actions.previewSyncStart('CTL', ist(new Date(w.now.getTime() - 50 * DAY)))).allowed, 'the preview says a date before the floor is not allowed');
  expect(!(await jobOf(w, refOf('CTL', 'SALES', older.id))), 'a preview queues nothing');
  await throws(() => w.actions.setSyncStart('CTL', ADMIN as any, ist(new Date(w.now.getTime() - 30 * DAY))), 'NOTE_REQUIRED', 'moving back needs a note');
  const res = await w.actions.setSyncStart('CTL', ADMIN as any, ist(new Date(w.now.getTime() - 30 * DAY)), 'Accounts asked for October');
  expect(res.swept === true && res.queuedOlder === 1, 'swept at once, with the count');
  const j = await jobOf(w, refOf('CTL', 'SALES', older.id));
  expect(j && j.action === 'CREATE' && j.payloadXml.includes(older.docNo), 'the older invoice is queued now, not at 02:30');
  expect(j?.numberFirst === true, 'dated before the start it had: looked up by its number first');
  const log = await w.prisma.tallyAuditLog.findMany({ where: { action: 'TALLY_SYNC_START' } });
  expect(log.length === 1 && /Moved back from .*1 documents.*Note: Accounts asked for October/.test(log[0].detail), 'audited with the count and the note');
  // Moving it forward sweeps nothing, and needs no note
  const fwd = await w.actions.setSyncStart('CTL', ADMIN as any, ist(w.now));
  expect(fwd.swept === false && fwd.queuedOlder === 0, 'forward: no sweep');
});

it('a document created before the sync start and made ready after it is queued: the scan reads changed_at (piece 12)', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false, at: new Date(w.now.getTime() - 3 * DAY) });
  const row = w.readers.views.get('v_tally_sales')!.find((r: any) => r.doc_id === sale.id)!;
  // Invoiced three days back (before the sync start), not dispatched yet: not ready
  Object.assign(row, { ready: false, changed_at: new Date(w.now.getTime() - 3 * DAY) });
  await scanNow(w);
  expect(!(await jobOf(w, refOf('CTL', 'SALES', sale.id))), 'not ready: no job');
  // Dispatched now: the owner's trigger moves changed_at, its invoice date stays
  Object.assign(row, { ready: true, changed_at: new Date(w.now.getTime() - 60_000) });
  await scanNow(w);
  const j = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  expect(j?.action === 'CREATE' && j.numberFirst, 'made ready after the sync start: queued, no longer skipped for ever, and looked up by its number first (dated before the start)');
  // One ready before the sync start and untouched since stays out
  const old = addSale(w, { receipt: false, at: new Date(w.now.getTime() - 3 * DAY) });
  await scanNow(w);
  expect(!(await jobOf(w, refOf('CTL', 'SALES', old.id))), 'ready and last changed before the sync start: no job, as before');
});

it('every scan compares every customer, supplier and item master: an older supplier’s edit is altered within a minute', async () => {
  const w = await world();
  await scanNow(w);
  expect(!(await jobOf(w, refOf('CTL', 'LEDGER_SUPPLIER', tid('sup-1')))), 'an unchanged older supplier gets no job');
  const s = w.readers.views.get('v_tally_suppliers')![0];
  Object.assign(s, { address: 'Ernakulam', key: 'k2' });
  await scanNow(w);
  const j = await jobOf(w, refOf('CTL', 'LEDGER_SUPPLIER', tid('sup-1')));
  expect(j?.action === 'ALTER' && j.payloadXml.includes('Ernakulam'), 'the edit is altered on the next minute’s scan, not at night');
  // An item older than the scan's 7 days with no job yet is found too (an item's key is constant: its edits queue nothing, demo)
  const at10 = new Date(w.now.getTime() - 10 * DAY);
  await w.prisma.tallyConnection.updateMany({ where: { companyId: 'CTL' }, data: { baselineAt: new Date(w.now.getTime() - 15 * DAY), syncStart: new Date(w.now.getTime() - 15 * DAY) } });
  w.readers.add('v_tally_items', item(tid('item-9'), 'Cashew 500g', 'Kg', 5, at10, 'CTL'));
  await scanNow(w);
  expect((await jobOf(w, refOf('CTL', 'STOCK_ITEM', tid('item-9'))))?.action === 'CREATE', 'a new item is created though older than 7 days');
  await scanNow(w);
  expect((await jobsOf(w, refOf('CTL', 'STOCK_ITEM', tid('item-9')))).length === 1, 'the same key on the next scan: nothing more');
});

it('what changed in Tally is asked for once, and again only when its counter moves on', async () => {
  const w = await world();
  const asked = (where: any = {}) => w.prisma.tallyReadRequest.count({ where: { kind: 'EXPORT_ALTERED_WINDOW', ...where } });
  await w.reads.schedule(await conn(w));
  expect((await asked()) === 0, 'the counter has not moved: nothing is asked, whatever the time');
  w.tally.direct('Contra', ist(new Date()), '9', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await heard(w);
  await heard(w);
  await w.reads.schedule(await conn(w));
  expect((await asked()) === 1, 'asked once while it waits');
  await serveReads(w);
  await heard(w);
  expect((await asked()) === 1, 'read: nothing more until it moves');
  w.tally.direct('Contra', ist(new Date()), '10', [['HDFC BANK', -60, true], ['CASH IN HAND - OFFICE', 60, true]]);
  await heard(w);
  expect((await asked({ state: 'PENDING' })) === 1 && (await asked()) === 2, 'it moved: the next window');
});

it('who did it: byName and settledByName come from auth’s staff directory', async () => {
  const w = await world();
  const sale = addSale(w);
  await scanNow(w);
  w.tally.locked = true;
  await step(w);
  w.tally.locked = false;
  const j = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  await w.actions.retry('CTL', ADMIN as any, j.id);
  const view = await w.read.job('CTL', j.id);
  const byPerson = view.history.find((h: any) => h.by === tid('usr-arun'));
  expect(byPerson?.byName === 'Arun', 'a person’s step names them');
  expect(view.history.filter((h: any) => !h.by).every((h: any) => h.byName === null), 'the service’s own steps have no name');
  await drain(w);
  w.tally.edit(await masterIdOf(w, refOf('CTL', 'SALES', sale.id)), `>-${sale.total.toFixed(2)}<`, `>-${(sale.total - 10).toFixed(2)}<`);
  await regularRead(w);
  const d = await difference(w, 'EDITED');
  const settled = await w.differences.resolve('CTL', ADMIN as any, d.id, 'Agreed');
  expect(settled.settledByName === 'Arun', 'the settle answer names the person');
  const consoleView = await w.read.console('CTL');
  expect(consoleView.differences.find((x: any) => x.id === d.id)?.settledByName === 'Arun', 'the console names who settled it');
  // The directory down: names are null, the console still answers
  w.readers.down.add('auth');
  const down = await w.read.console('CTL');
  expect(down.differences.find((x: any) => x.id === d.id)?.settledByName === null, 'directory down: no name, no failure');
});

// ---------------------------------------------------------------------------
// Data access: no owner read under the company's lock, bounded reads, streamed XML, paged lists
// ---------------------------------------------------------------------------

/** Counts the owner reads made while a transaction (the company's lock) is open. */
function watchLock(w: World) {
  const seen = { underLock: [] as string[], transactions: 0 };
  let depth = 0;
  const tx = w.prisma.$transaction.bind(w.prisma);
  (w.prisma as any).$transaction = async (fn: any) => {
    depth++;
    seen.transactions++;
    try {
      return await tx(fn);
    } finally {
      depth--;
    }
  };
  const query = w.readers.query.bind(w.readers);
  (w.readers as any).query = async (owner: string, sql: string, params?: unknown[]) => {
    if (depth > 0) seen.underLock.push(/FROM\s+(\w+)/.exec(sql)?.[1] ?? sql);
    return query(owner, sql, params);
  };
  return seen;
}

it('the scan reads every owner view with no lock held, and locks only the pages that create something', async () => {
  const w = await world();
  addSale(w, { receipt: false });
  // Made after the pairing's baseline: a new ledger (one made in the same millisecond was in the book when it was taken)
  await new Promise((r) => setTimeout(r, 5));
  w.readers.add('v_tally_suppliers', { company_id: 'CTL', supplier_id: tid('sup-lock'), code: 'S8', name: 'Lock Test Traders', tally_name: null, gstin: '32AAKFM7706Q1ZE', state_code: '32', address: 'X', payment_terms_days: 15, sister_company: null, at: new Date(), key: 'k8' });
  const seen = watchLock(w);
  expect((await scanNow(w)) === true, 'the round ran');
  expect(seen.underLock.length === 0, `no owner read under the lock (read: ${seen.underLock.join(', ')})`);
  expect(seen.transactions === 3, `one locked page for the supplier, one for the sale, one for the end of the round (${seen.transactions})`);
  expect(!!(await jobOf(w, refOf('CTL', 'LEDGER_SUPPLIER', tid('sup-lock')))) && !!(await jobOf(w, refOf('CTL', 'SALES', (w.readers.views.get('v_tally_sales') ?? [])[0].doc_id))), 'both jobs made');
  seen.transactions = 0;
  await scanNow(w);
  expect(seen.transactions === 1, 'nothing new: only the end of the round takes the lock');
});

it('a job made between the first look and the lock is never made twice', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false });
  // The first pass sees no job; before the lock is taken another round makes it
  const plan = w.scan.plan.bind(w.scan);
  let raced = false;
  (w.scan as any).plan = async (ctx: any, kind: any, rows: any[]) => {
    const p = await plan(ctx, kind, rows);
    if (kind === 'SALES' && p && !raced) {
      raced = true;
      const other = await w.queue.context(w.prisma as any, await conn(w), new Date());
      await w.queue.createFor(w.prisma as any, other, p.sources[0], 'CREATE', p.docs.get(p.sources[0].docId) ?? null);
    }
    return p;
  };
  await scanNow(w);
  expect(raced && (await jobsOf(w, refOf('CTL', 'SALES', sale.id))).length === 1, 'one CREATE: the lock re-reads the latest job and decides again');
});

it('the scan holds a lease on its company: a second round skips, and a sweep that cannot start is left to the next round', async () => {
  const w = await world();
  const c = await conn(w);
  await w.prisma.tallyScanState.create({ data: { companyId: 'CTL', mode: c.mode, leaseToken: 'other-pod', leaseUntil: new Date(Date.now() + 60_000) } });
  const sale = addSale(w, { receipt: false });
  expect((await w.scan.round(c, 'SCAN', new Date())) === false, 'another round holds the company: skipped');
  expect(!(await jobOf(w, refOf('CTL', 'SALES', sale.id))), 'and it made nothing');
  expect((await w.scan.run(c, 'SWEEP', new Date())) === false, 'a sweep asked for now cannot start either');
  expect((await w.prisma.tallyScanState.findFirst({ where: { companyId: 'CTL' } }))?.sweepNow === true, 'it is marked for the next round');
  await w.prisma.tallyScanState.updateMany({ where: { companyId: 'CTL' }, data: { leaseUntil: new Date(Date.now() - 1000) } });
  expect((await w.scan.round(c, 'SWEEP', new Date())) === true, 'once the lease has passed the sweep runs');
  const st = await w.prisma.tallyScanState.findFirst({ where: { companyId: 'CTL' } });
  expect(st?.sweepNow === false && !!st?.sweepDoneAt && st?.leaseToken === null, 'finished, the lease released');
});

it('a sweep that stopped resumes from its saved position instead of starting again', async () => {
  const w = await world();
  const c = await conn(w);
  const sale = addSale(w);
  // As if a sweep from the same start had already done the masters and the sales, and stopped there
  await w.prisma.tallyScanState.create({ data: { companyId: 'CTL', mode: c.mode, sweepDay: 'now', sweepFrom: c.syncStart, sweepKind: 'RECEIPT', sweepAfterAt: null, sweepAfterId: null, sweepNow: true } });
  expect((await w.scan.round(c, 'SWEEP', new Date())) === true, 'the sweep finished');
  expect(!(await jobOf(w, refOf('CTL', 'SALES', sale.id))), 'the views before its position are not read again');
  expect(!!(await jobOf(w, refOf('CTL', 'RECEIPT', sale.receiptId!))), 'it carried on from the receipts');
  const st = await w.prisma.tallyScanState.findFirst({ where: { companyId: 'CTL' } });
  expect(!!st?.sweepDoneAt && st?.sweepKind === null && st?.sweepNow === false, 'and recorded the end');
  await w.scan.round(c, 'SWEEP', new Date());
  expect(!!(await jobOf(w, refOf('CTL', 'SALES', sale.id))), 'the next sweep starts from the top');
});

it('held jobs are rebuilt with their documents read in batches, never one by one', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false });
  // A job held unbuilt (as one waiting for its parent to exist is), its document now readable
  const held = await w.prisma.tallyJob.create({
    data: { companyId: 'CTL', mode: 'SIMULATED', ref: refOf('CTL', 'SALES', sale.id), kind: 'SALES', action: 'CREATE', lane: 'VOUCHER', docId: sale.id, docNo: sale.docNo, docDate: new Date(), docAt: new Date(), key: '||', state: 'HELD', heldReason: 'Waits for its invoice', payloadXml: '' },
  });
  let loadOne = 0;
  const orig = w.owners.loadOne.bind(w.owners);
  (w.owners as any).loadOne = async (...args: any[]) => {
    loadOne++;
    return (orig as any)(...args);
  };
  await scanNow(w);
  (w.owners as any).loadOne = orig;
  expect(loadOne === 0, 'the scan rebuilds held jobs through loadDocs, not loadOne');
  const rebuilt = await jobById(w, held.id);
  expect(rebuilt.payloadXml.includes(sale.docNo) && (await jobsOf(w, refOf('CTL', 'SALES', sale.id))).length === 1, 'rebuilt in place, no second job');
});

it('holds page through the waiting jobs and never read a payload', async () => {
  const w = await world();
  const base = { companyId: 'CTL', mode: 'SIMULATED', kind: 'PETTY_CASH', action: 'CREATE', lane: 'VOUCHER', docDate: new Date(), docAt: new Date(), key: '', payloadXml: '<VOUCHER/>' };
  const rows = Array.from({ length: 1005 }, (_, i) => ({ ...base, id: tid(`hp${i + 1}`), ref: `PETTY_CASH:hp${i + 1}`, docId: tid(`hp${i + 1}`), docNo: `PC-${i + 1}`, state: 'QUEUED' }));
  await w.prisma.tallyJob.createMany({ data: rows });
  const calls: string[] = [];
  const orig = w.prisma.$queryRaw;
  w.prisma.$queryRaw = (strings: TemplateStringsArray, ...values: unknown[]) => {
    const sql = strings.join('?');
    if (sql.includes('/* waiting-page */') && values.includes('QUEUED') && values.includes('VOUCHER')) calls.push(sql);
    return orig(strings, ...values);
  };
  const mapping = { ...defaultMapping('CTL'), backupWindows: [], sendSalesCancel: false } as any;
  await w.queue.refreshHolds(w.prisma as any, { ...(await conn(w)), backup: true }, mapping, new Date());
  w.prisma.$queryRaw = orig;
  expect(calls.length === 2 && calls.every((s) => /LIMIT/.test(s) && !/SELECT[^F]*payloadXml/.test(s)), 'two pages of 1000 by seq, no payload selected');
  expect((await w.prisma.tallyJob.count({ where: { state: 'HELD', heldReason: { contains: 'backup' } } })) >= 1005, 'every page held');
});

it('Download XML streams the envelope, and a range past the cap is refused, never cut', async () => {
  const w = await world();
  const sale = addSale(w);
  await scanNow(w);
  const j = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  const d = j.docDate.toISOString().slice(0, 10);
  const dl = await w.read.xmlDownload('CTL', { from: d, to: d });
  const text = await xmlText(dl);
  expect(text.startsWith('<ENVELOPE>') && text.endsWith('</ENVELOPE>') && text.includes(sale.docNo) && dl.count >= 1, 'a whole envelope with the voucher');
  const base = { companyId: 'CTL', mode: 'SIMULATED', kind: 'PETTY_CASH', action: 'CREATE', lane: 'VOUCHER', docDate: j.docDate, docAt: new Date(), key: '', payloadXml: '<VOUCHER/>', state: 'SYNCED' };
  await w.prisma.tallyJob.createMany({ data: Array.from({ length: 5001 }, (_, i) => ({ ...base, id: tid(`x${i + 1}`), ref: `PETTY_CASH:x${i + 1}`, docId: tid(`x${i + 1}`), docNo: `PC-${i + 1}` })) });
  await throws(() => w.read.xmlDownload('CTL', { from: d, to: d }), 'RANGE_TOO_LARGE', 'more than 5000 vouchers');
});

it('the console shows every open difference before settled ones', async () => {
  const w = await world();
  const diff = (state: string, foundAt: Date, i: number) => ({ id: tid(`d${i}`), companyId: 'CTL', mode: 'SIMULATED', kind: 'DIRECT', state, voucherLinkId: tid(`l${i}`), voucherType: 'Payment', date: new Date(), foundAt, foundBy: 'READ', tally: { voucherType: 'Payment', number: null, date: '2026-11-01', party: null, narration: '', ledgers: [], stock: [] }, jobRef: null, docNo: null, number: null, party: null, settledBy: null, settledAt: null, note: null, appEffect: null, refusedReason: null });
  await w.prisma.tallyDifference.createMany({ data: [diff('OPEN', new Date(Date.now() - 30 * DAY), 0), ...Array.from({ length: 300 }, (_, i) => diff('RESOLVED', new Date(Date.now() - (i + 1) * 1000), i + 1))] });
  const view = await w.read.console('CTL');
  expect(view.differences[0]?.id === tid('d0') && view.differences.length === 100, 'the old open one first, 100 in all');
});

it('GET /tally/jobs and GET /tally/differences page by cursor', async () => {
  const w = await world();
  for (let i = 0; i < 5; i++) addSale(w, { receipt: false });
  await scanNow(w);
  const first = await w.read.listJobs('CTL', { limit: 2, lane: 'VOUCHER' });
  expect(first.items.length === 2 && !!first.nextCursor && first.pagination.totalItems === null, 'a page, a cursor, no count');
  const second = await w.read.listJobs('CTL', { limit: 2, lane: 'VOUCHER', cursor: first.nextCursor! });
  expect(second.items.every((r) => first.items.every((f) => f.id !== r.id)) && second.items[0].seq < first.items[1].seq, 'the next page continues, newest first');
  expect((await w.read.listJobs('CTL', { state: ['SYNCED'] })).items.length === 0, 'filtered by state');
  expect((await w.read.listJobs('CTL', { kind: ['SALES'], limit: 100 })).items.every((r) => r.kind === 'SALES'), 'filtered by kind');
  await throws(() => w.read.listJobs('CTL', { cursor: 'not-a-cursor' }), 'INVALID_CURSOR', 'a bad cursor');
  const diffs = await w.read.listDifferences('CTL', { limit: 10 });
  expect(diffs.items.length === 0 && diffs.nextCursor === null, 'no differences: an empty last page');
});


// ---------------------------------------------------------------------------
// Stage 3: bringing an entry made only in Tally into the app (tally-bring-in-contract.md; demo a5.test.ts bring-in cases)
// ---------------------------------------------------------------------------

/** The owners' check-then-write routes, faked: each call recorded; idempotent per sourceRequestId, as the contract says. */
class FakeOwnerCommands {
  calls: { owner: string; path: string; body: any; auth: { token: string; companyId: string } }[] = [];
  /** Refused at the check and at apply (path → reason), or only at apply. */
  refuse = new Map<string, string>();
  refuseApply = new Map<string, string>();
  /** Owners that cannot be reached; paths that fail only when applied (a reply lost). */
  down = new Set<string>();
  downApply = new Set<string>();
  /** The document an apply of this path answers with, else a made-up one. */
  docFor = new Map<string, { docId: string; docNo: string }>();
  undone: string[] = [];
  /** Runs as an apply arrives (something a person does meanwhile). */
  onApply?: (path: string) => Promise<void>;
  private made = new Map<string, { docId: string; docNo: string }>();
  private next = 1;

  serviceName(owner: string) {
    return owner;
  }

  async post(owner: string, path: string, body: any, auth: { token: string; companyId: string }): Promise<OwnerAnswer> {
    this.calls.push({ owner, path, body, auth });
    if (body.dryRun === false && this.onApply) await this.onApply(path);
    if (this.down.has(owner) || (body.dryRun === false && this.downApply.has(path))) throw new ServiceUnavailableException({ error: 'DOWNSTREAM_UNAVAILABLE', message: `${owner} could not be reached` });
    if (path.endsWith('/undo')) {
      this.undone.push(body.sourceRequestId);
      return { kind: 'ok', data: { ok: true } };
    }
    const reason = this.refuse.get(path) ?? (body.dryRun === false ? this.refuseApply.get(path) : undefined);
    if (reason) return { kind: 'refused', status: 409, code: 'BRING_IN_REFUSED', reason };
    if (body.dryRun) return { kind: 'ok', data: { ok: true } };
    const again = this.made.get(body.sourceRequestId);
    if (again) return { kind: 'ok', data: again };
    const doc = this.docFor.get(path) ?? { docId: tid(`doc-${this.next}`), docNo: body.invoiceNo ?? body.cnNo ?? `DOC-${this.next}` };
    this.next++;
    this.made.set(body.sourceRequestId, doc);
    return { kind: 'ok', data: doc };
  }

  applies() {
    return this.calls.filter((c) => c.body.dryRun === false);
  }
}

let directMaster = 70001;
const L = (ledger: string, amount: number, bills: { name: string; type: string; amount: number }[] = []) => ({ ledger, amount, party: false, bills });
const S = (stockItem: string, qty: number, amount: number) => ({ item: stockItem, qty, unit: 'Kg', amount, ledger: null });
const pv = (voucherType: string, party: string | null, ledgers: ParsedVoucher['ledgers'], stock: ParsedVoucher['stock'] = [], number: string | null = null): ParsedVoucher => ({
  voucherType, number, date: ist(new Date()), party, narration: 'Entered in Tally', ledgers, stock,
});

/** An entry made only in Tally, as the regular read leaves it: its voucher link and an OPEN DIRECT difference. */
async function directEntry(w: World, parsed: ParsedVoucher) {
  const c = await conn(w);
  const masterId = BigInt(directMaster++);
  const date = new Date(`${parsed.date}T00:00:00.000Z`);
  const link: any = await w.prisma.tallyVoucherLink.create({
    data: { companyId: 'CTL', mode: c.mode, masterId, alterId: BigInt(500), guid: `g-${masterId}`, remoteId: null, ref: null, voucherType: parsed.voucherType, number: parsed.number, date, parsed, lastReadAt: new Date() },
  });
  const d: any = await w.prisma.tallyDifference.create({
    data: { companyId: 'CTL', mode: c.mode, kind: 'DIRECT', voucherLinkId: link.id, voucherType: parsed.voucherType, number: parsed.number, date, party: parsed.party, foundBy: 'READ', tally: parsed },
  });
  return { d, link, masterId };
}

const bringIn = (w: World, id: string) => w.bringIns.bringIn('CTL', ADMIN as any, 'supervisor-token', id);
const diffRow = (w: World, id: string) => w.prisma.tallyDifference.findUnique({ where: { id } }) as Promise<any>;
const CASH = 'CASH IN HAND - OFFICE';

/** Every kind the demo brings in, with the owner calls it must make (path and the kind-specific body). */
const KINDS: { name: string; parsed: () => ParsedVoucher; steps: { path: string; body: Record<string, unknown> }[] }[] = [
  {
    name: 'sale (retail type, Tally’s number)',
    parsed: () => pv('Sales (R) Retail', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', -110.25), L('GST SALES', 105), L('CGST', 2.63), L('SGST', 2.62)], [S('Sugar 1kg', -2, 105)], 'CR-00077/26-27'),
    // Tally's own value goes with each line, so order-sales checks it is quantity × a rate the app can hold
    steps: [{ path: '/orders/tally-bring-in', body: { customerId: tid('cust-1'), channel: 'RETAIL', invoiceNo: 'CR-00077/26-27', lines: [{ itemId: tid('item-1'), godownId: tid('gdn-chk'), qty: 2, rate: 52.5, value: 105 }], tallyTotal: 110.25 } }],
  },
  {
    name: 'sale of World Market stock (a WM- item)',
    parsed: () => pv('Sales (I) Institutions', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', -55), L('GST SALES', 52.5)], [S('WM-Sugar 1kg', -1, 52.5)], 'CW-05698/26-27'),
    steps: [{ path: '/orders/tally-bring-in', body: { customerId: tid('cust-1'), channel: 'INSTITUTIONAL', invoiceNo: 'CW-05698/26-27', lines: [{ itemId: tid('item-1'), godownId: tid('gdn-wm'), qty: 1, rate: 52.5, value: 52.5 }], tallyTotal: 55 } }],
  },
  {
    name: 'receipt against a bill, cash and bank',
    parsed: () => pv('Receipt', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', 500, [{ name: 'CR-00005/26-27', type: 'Agst Ref', amount: 500 }]), L(CASH, -300), L('HDFC BANK', -200)]),
    steps: [{ path: '/receivables/tally-bring-in/receipt', body: { customerId: tid('cust-1'), allocations: [{ billRef: 'CR-00005/26-27', amount: 500 }], tenders: [{ mode: 'CASH', amount: 300 }, { mode: 'BANK', bankId: tid('bank-1'), amount: 200 }] } }],
  },
  {
    name: 'supplier payment in cash: the payment, then the office cash line',
    parsed: () => pv('Payment', null, [L('Kerala Traders', -1000, [{ name: 'KT-11', type: 'Agst Ref', amount: -1000 }]), L(CASH, 1000)]),
    steps: [
      { path: '/payables/payments/tally-bring-in', body: { supplierId: tid('sup-1'), allocations: [{ billNo: 'KT-11', amount: 1000 }], mode: 'CASH', amount: 1000 } },
      { path: '/office-cash/tally-bring-in/cash-line', body: { direction: 'OUT', amount: 1000, narration: 'Payment to Kerala Traders entered in Tally' } },
    ],
  },
  {
    name: 'supplier bill: stock first, then the bill',
    parsed: () => pv('Purchase', 'Kerala Traders', [L('Kerala Traders', 1050, [{ name: 'KT-12', type: 'New Ref', amount: 1050 }]), L('LOCAL PURCHASE', -1000), L('CGST', -25), L('SGST', -25)], [S('Sugar 1kg', 20, 1000)]),
    steps: [
      { path: '/inventory/tally-bring-in/stock-in', body: { lines: [{ itemId: tid('item-1'), godownId: tid('gdn-chk'), qty: 20 }] } },
      { path: '/payables/bills/tally-bring-in', body: { supplierId: tid('sup-1'), supplierBillNo: 'KT-12', lines: [{ itemId: tid('item-1'), godownId: tid('gdn-chk'), qty: 20, rate: 50 }], tallyTotal: 1050 } },
    ],
  },
  {
    name: 'credit note against an invoice, Tally’s number',
    parsed: () => pv('Credit Note', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', 55.13, [{ name: 'CR-00005/26-27', type: 'Agst Ref', amount: 55.13 }]), L('GST SALES', -52.5)], [S('Sugar 1kg', 1, -52.5)], 'CN-00009/26-27'),
    steps: [{ path: '/receivables/credit-notes/tally-bring-in', body: { customerId: tid('cust-1'), cnNo: 'CN-00009/26-27', invoiceNo: 'CR-00005/26-27', lines: [{ itemId: tid('item-1'), qty: 1 }], tallyTotal: 55.13 } }],
  },
  {
    name: 'credit note without reference (no invoice): a financial note, Tally’s total, no items and no GST (D2-52)',
    parsed: () => pv('Credit Note', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', 105), L('Trade Discount', -105)], [], 'CN-00010/26-27'),
    steps: [{ path: '/receivables/credit-notes/tally-bring-in', body: { customerId: tid('cust-1'), cnNo: 'CN-00010/26-27', invoiceNo: null, lines: [], tallyTotal: 105 } }],
  },
  {
    name: 'cash to the MD',
    parsed: () => pv('Payment', null, [L('CASH TAKEN BY MD', -2000), L(CASH, 2000)]),
    steps: [{ path: '/office-cash/tally-bring-in/md', body: { amount: 2000 } }],
  },
  {
    name: 'petty cash to an expense head',
    parsed: () => pv('Payment', null, [L('STAFF WELFARE', -150), L(CASH, 150)]),
    steps: [{ path: '/office-cash/tally-bring-in/petty', body: { headId: tid('head-1'), amount: 150 } }],
  },
  {
    name: 'Contra: a deposit',
    parsed: () => pv('Contra', null, [L('HDFC BANK', -5000), L(CASH, 5000)]),
    steps: [{ path: '/office-cash/tally-bring-in/contra', body: { type: 'DEPOSIT', toBankId: tid('bank-1'), amount: 5000 } }],
  },
  {
    name: 'Contra: bank to bank',
    parsed: () => pv('Contra', null, [L('SBI CURRENT', -100), L('HDFC BANK', 100)]),
    steps: [{ path: '/office-cash/tally-bring-in/contra', body: { type: 'BANK_TO_BANK', fromBankId: tid('bank-1'), toBankId: tid('bank-2'), amount: 100 } }],
  },
  {
    name: 'Stock Journal: out and in',
    parsed: () => pv('Stock Journal', null, [], [S('Sugar 1kg', -2, -100), S('Mango Juice', 2, 100)]),
    steps: [{ path: '/stock-docs/tally-bring-in', body: { lines: [{ itemId: tid('item-1'), godownId: tid('gdn-chk'), qty: -2 }, { itemId: tid('item-2'), godownId: tid('gdn-chk'), qty: 2 }] } }],
  },
];

const sameBody = (got: Record<string, unknown>, want: Record<string, unknown>) => Object.entries(want).every(([k, v]) => JSON.stringify(got[k]) === JSON.stringify(v));

for (const k of KINDS) {
  it(`bring-in: ${k.name} is checked at every owner first, then applied in order, and brought in`, async () => {
    const w = await world();
    const { d, masterId } = await directEntry(w, k.parsed());
    const r = await bringIn(w, d.id);
    expect(r.brought === true, `${k.name}: brought in (${JSON.stringify(r)})`);
    const calls = w.ownerCalls.calls;
    const n = k.steps.length;
    expect(calls.length === 2 * n, `${k.name}: one check and one apply per step`);
    expect(calls.slice(0, n).every((c) => c.body.dryRun === true) && calls.slice(n).every((c) => c.body.dryRun === false), `${k.name}: every check before any apply`);
    k.steps.forEach((s, i) => {
      for (const c of [calls[i], calls[n + i]]) {
        expect(c.path === s.path && sameBody(c.body, s.body), `${k.name}: step ${i + 1} goes to ${s.path} with the resolved ids (${JSON.stringify(c.body)})`);
        expect(c.body.sourceRequestId === `tally-bring-in:${d.id}:${c.body.sourceRequestId.split(':').pop()}` && c.body.tallyOrigin.masterId === Number(masterId), `${k.name}: sourceRequestId and the Tally origin`);
        expect(c.auth.token === 'supervisor-token' && c.auth.companyId === 'CTL', `${k.name}: the supervisor’s own token and the company`);
      }
    });
    const fresh = await diffRow(w, d.id);
    expect(fresh.state === 'BROUGHT_IN' && fresh.settledBy === ADMIN.id && fresh.refusedReason === null, `${k.name}: BROUGHT_IN, by the person`);
    expect(r.brought && fresh.docNo === r.docNo, `${k.name}: the document number on the difference`);
    expect((await w.prisma.tallyAuditLog.count({ where: { action: 'TALLY_BROUGHT_IN', actorId: ADMIN.id } })) === 1, `${k.name}: audited with the person`);
  });
}

it('bring-in: a brought-in sale keeps Tally’s number; a supplier payment’s cash line names the payment', async () => {
  const w = await world();
  const sale = await directEntry(w, KINDS[0].parsed());
  const r: any = await bringIn(w, sale.d.id);
  expect(r.brought && r.docNo === 'CR-00077/26-27', 'the sale is known by Tally’s invoice number');
  const pay = await directEntry(w, KINDS[3].parsed());
  w.ownerCalls.docFor.set('/payables/payments/tally-bring-in', { docId: tid('pay-9'), docNo: 'PAY-0009' });
  await bringIn(w, pay.d.id);
  const line = w.ownerCalls.applies().find((c) => c.path.endsWith('/cash-line'))!;
  expect(line?.body.ref === 'PAY-0009', 'the cash line’s ref is the payment’s number');
  expect((await diffRow(w, pay.d.id)).docNo === 'PAY-0009', 'the difference shows the payment, not the cash line');
});

it('bring-in: names with extra spaces in Tally find the ERP\'s tidied customer, product, WM- product and supplier; one that only looks alike is refused', async () => {
  const w = await world();
  const names = (type: string, ...list: string[]) => list.map((name) => ({ type, name }));
  w.tally.masterList = [...names('LEDGER', 'Hotel  Sea   Pearl', 'Kerala  Traders', 'GST SALES', 'CGST', 'SGST', CASH), ...names('STOCKITEM', 'Sugar  1kg', 'WM-Sugar  1kg', 'Two  Names', 'Two   Names')];
  await serveReads(w, 'CTL', { masters: true });
  const lines = [S('Sugar  1kg', -2, 105), S('WM-Sugar  1kg', -1, 52.5)];
  const sale = await directEntry(w, pv('Sales (I) Institutions', 'Hotel  Sea   Pearl', [L('Hotel  Sea   Pearl', -157.5), L('GST SALES', 157.5)], lines, 'CW-00091/26-27'));
  const r: any = await bringIn(w, sale.d.id);
  const body: any = w.ownerCalls.applies().find((c) => c.path === '/orders/tally-bring-in')?.body;
  expect(r.brought === true && body?.customerId === tid('cust-1') && JSON.stringify(body.lines.map((l: any) => [l.itemId, l.godownId])) === JSON.stringify([[tid('item-1'), tid('gdn-chk')], [tid('item-1'), tid('gdn-wm')]]), `the sale found its customer and both products (${r.reason ?? ''})`);
  const buy = await directEntry(w, pv('Purchase', 'Kerala  Traders', [L('Kerala  Traders', 100, [{ name: 'KT-9', type: 'New Ref', amount: 100 }]), L('LOCAL PURCHASE', -100)], [S('Sugar  1kg', 2, -100)]));
  const b: any = await bringIn(w, buy.d.id);
  expect(b.brought === true, `and the purchase its supplier (${b.reason ?? ''})`);
  const two = await directEntry(w, pv('Sales (R) Retail', 'Hotel  Sea   Pearl', [L('Hotel  Sea   Pearl', -55)], [S('Two  Names', -1, 52.5)], 'CR-00092/26-27'));
  expect(/is not a product in the app/.test(((await bringIn(w, two.d.id)) as any).reason ?? ''), 'a name the ERP does not hold is still refused');
});

const REFUSALS: { name: string; parsed: () => ParsedVoucher; words: string }[] = [
  { name: 'unknown party', parsed: () => pv('Sales (R) Retail', 'Hotel X', [L('Hotel X', -55)], [S('Sugar 1kg', -1, 52.5)], 'CR-00078/26-27'), words: '"Hotel X" is not a customer in the app. Add the customer first, or resolve this with a note: nothing was created.' },
  { name: 'unknown item', parsed: () => pv('Sales (R) Retail', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', -55)], [S('Rice 5kg', -1, 52.5)], 'CR-00079/26-27'), words: '"Rice 5kg" is not a product in the app. Add the product first, or resolve this with a note: nothing was created.' },
  { name: 'unknown supplier', parsed: () => pv('Purchase', 'Nobody Ltd', [L('Nobody Ltd', 100)], [S('Sugar 1kg', 2, 100)]), words: '"Nobody Ltd" is not a supplier in the app.' },
  { name: 'a sale with no number', parsed: () => pv('Sales (R) Retail', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', -55)], [S('Sugar 1kg', -1, 52.5)]), words: 'This sale has no voucher number in Tally.' },
  { name: 'a sale line with no quantity', parsed: () => pv('Sales (R) Retail', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', -55)], [S('Sugar 1kg', 0, 52.5)], 'CR-00080/26-27'), words: 'Sugar 1kg: this line of the Tally sale has no quantity.' },
  { name: 'a receipt on account (New Ref)', parsed: () => pv('Receipt', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', 500, [{ name: 'adv', type: 'New Ref', amount: 500 }]), L(CASH, -500)]), words: 'The app has no receipt on account' },
  { name: 'an advance to a supplier (New Ref)', parsed: () => pv('Payment', null, [L('Kerala Traders', -100, [{ name: 'adv', type: 'New Ref', amount: -100 }]), L(CASH, 100)]), words: 'Advance payments to suppliers are not supported yet' },
  { name: 'a purchase with no item lines', parsed: () => pv('Purchase', 'Kerala Traders', [L('Kerala Traders', 100), L('LOCAL PURCHASE', -100)]), words: 'This purchase in Tally has no item lines, so the app has nothing to receive.' },
  { name: 'cash to the MD from a bank', parsed: () => pv('Payment', null, [L('CASH TAKEN BY MD', -100), L('HDFC BANK', 100)]), words: `Cash to the MD comes from ${CASH} in the app; this one in Tally comes from HDFC BANK.` },
  { name: 'a bank-paid expense', parsed: () => pv('Payment', null, [L('STAFF WELFARE', -100), L('HDFC BANK', 100)]), words: 'bank-paid expenses are not supported yet' },
  { name: 'a Payment with no app document', parsed: () => pv('Payment', 'X', [L('SALARY', -100), L(CASH, 100)]), words: 'The app has no document for a Payment to "SALARY": it is not a supplier, an expense head or the MD\'s ledger. Resolve this with a note.' },
  { name: 'a Contra with a ledger that is not a bank', parsed: () => pv('Contra', null, [L('AXIS OLD', -100), L(CASH, 100)]), words: '"AXIS OLD" is not a bank on this company\'s list. Add it first, or resolve this with a note.' },
  { name: 'a Stock Journal with no stock lines', parsed: () => pv('Stock Journal', null, []), words: 'This Stock Journal in Tally has no stock lines.' },
  // Empty lists never reach an owner (its validation would answer 400, which is not a refusal): refused here in words
  { name: 'a sale with no item lines', parsed: () => pv('Sales (R) Retail', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', -55)], [], 'CR-00081/26-27'), words: 'This sale in Tally has no item lines, so the app has nothing to invoice.' },
  { name: 'a receipt set against no bill', parsed: () => pv('Receipt', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', 500), L(CASH, -500)]), words: 'The app has no receipt on account: this one in Tally is set against no bill.' },
  { name: 'a receipt with no cash or bank line', parsed: () => pv('Receipt', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', 500, [{ name: 'CR-00005/26-27', type: 'Agst Ref', amount: 500 }])]), words: 'This Receipt in Tally has no cash or bank line' },
  { name: 'a supplier payment set against no bill', parsed: () => pv('Payment', null, [L('Kerala Traders', -100), L(CASH, 100)]), words: 'Advance payments to suppliers are not supported yet: this one in Tally is set against no bill.' },
  { name: 'a credit note against an invoice with no item lines', parsed: () => pv('Credit Note', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', 105, [{ name: 'CR-00005/26-27', type: 'Agst Ref', amount: 105 }])], [], 'CN-00011/26-27'), words: 'This credit note in Tally has no item lines.' },
  // 0.2.0 D2-52: goods and GST go back only against their invoice; with no invoice a note is a financial note
  { name: 'a credit note with item lines and no invoice', parsed: () => pv('Credit Note', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', 105)], [S('Sugar 1kg', 2, -105)], 'CN-00012/26-27'), words: 'This credit note in Tally has item lines but is set against no invoice.' },
  { name: 'a voucher type the app has no document for', parsed: () => pv('Journal', null, [L('SALARY', -100), L('OUTSTANDING', 100)]), words: noDocumentReason('Journal', defaultMapping('CTL').voucherTypes)! },
];

it('bring-in: every refusal of the demo, before any owner is called; the reason kept and audited, the entry still open', async () => {
  const w = await world();
  for (const k of REFUSALS) {
    const before = w.ownerCalls.calls.length;
    const { d } = await directEntry(w, k.parsed());
    const r = await bringIn(w, d.id);
    expect(r.brought === false && r.reason.includes(k.words), `${k.name}: refused in the demo’s words (${JSON.stringify(r)})`);
    expect(w.ownerCalls.calls.length === before, `${k.name}: no owner was called`);
    const fresh = await diffRow(w, d.id);
    expect(fresh.state === 'OPEN' && fresh.refusedReason?.includes(k.words) && fresh.bringIn === null, `${k.name}: still OPEN, the reason kept`);
  }
  expect((await w.prisma.tallyAuditLog.count({ where: { action: 'TALLY_BRING_IN_REFUSED', actorId: ADMIN.id } })) === REFUSALS.length, 'each refusal audited with the person');
});

it('bring-in: an owner’s refusal at the check stops it: nothing applied anywhere, the owner’s words kept', async () => {
  const w = await world();
  const words = 'Sugar 1kg: Tally has 2 Kg, but only 1 Kg is available at Chackai. Sort the stock out first (receive it, or count it), then bring this in.';
  w.ownerCalls.refuse.set('/orders/tally-bring-in', words);
  const { d } = await directEntry(w, KINDS[0].parsed());
  const r = await bringIn(w, d.id);
  expect(r.brought === false && r.reason === words && r.state === 'OPEN', 'refused with the owner’s reason');
  expect(w.ownerCalls.applies().length === 0, 'no apply was sent');
  expect((await diffRow(w, d.id)).refusedReason === words, 'the reason is on the difference');
});

it('bring-in: the dry run calls nobody’s apply; a later step refused at its check stops the earlier one too', async () => {
  const w = await world();
  w.ownerCalls.refuse.set('/office-cash/tally-bring-in/cash-line', 'Office cash has ₹200.00, and this payment to Kerala Traders needs ₹1,000.00.');
  const { d } = await directEntry(w, KINDS[3].parsed());
  const r = await bringIn(w, d.id);
  expect(r.brought === false && /Office cash has/.test(r.reason), 'office cash short: refused');
  expect(w.ownerCalls.calls.length === 2 && w.ownerCalls.calls.every((c) => c.body.dryRun === true), 'both steps checked, neither applied');
  expect(w.ownerCalls.applies().length === 0, 'the payment was not applied either');
  expect((await diffRow(w, d.id)).state === 'OPEN', 'still open');
});

it('bring-in: a step refused after the earlier one applied stays BRINGING_IN; a second click resumes from the failed step', async () => {
  const w = await world();
  w.ownerCalls.refuseApply.set('/payables/bills/tally-bring-in', 'Kerala Traders’s bill KT-12 is already entered as PB-0007.');
  const { d } = await directEntry(w, KINDS[4].parsed());
  const first = await bringIn(w, d.id);
  expect(first.brought === false && first.state === 'BRINGING_IN' && JSON.stringify(first.stepsDone) === '["stock-in"]', 'half done: the stock is in, the bill is not');
  const half = await diffRow(w, d.id);
  expect(half.state === 'BRINGING_IN' && half.bringIn.done.length === 1 && half.bringIn.failedStep === 'bill' && /already entered/.test(half.refusedReason), 'the completed step and the reason kept');
  expect((await w.read.notYet('CTL')).differences === 1, 'still counted as open');
  w.ownerCalls.refuseApply.clear();
  w.ownerCalls.calls = [];
  const second = await bringIn(w, d.id);
  expect(second.brought === true, 'brought in on the second click');
  expect(w.ownerCalls.calls.every((c) => c.path === '/payables/bills/tally-bring-in'), 'only the failed step is checked and applied again; the stock is not taken in twice');
  const done = await diffRow(w, d.id);
  expect(done.state === 'BROUGHT_IN' && done.bringIn.done.map((x: any) => x.step).join() === 'stock-in,bill', 'BROUGHT_IN with both steps kept');
});

it('bring-in: an owner down while applying answers 503; nothing more is done, and the next click repeats that step', async () => {
  const w = await world();
  w.ownerCalls.downApply.add('/payables/bills/tally-bring-in');
  const { d } = await directEntry(w, KINDS[4].parsed());
  await throws(() => bringIn(w, d.id), 'DOWNSTREAM_UNAVAILABLE', 'a down owner is 503');
  const half = await diffRow(w, d.id);
  expect(half.state === 'BRINGING_IN' && half.bringIn.done.length === 1 && half.bringInUntil === null, 'the stock step kept, the lease let go');
  w.ownerCalls.down.add('procurement');
  w.ownerCalls.downApply.clear();
  const before = w.ownerCalls.calls.length;
  await throws(() => bringIn(w, d.id), 'DOWNSTREAM_UNAVAILABLE', 'down at the check: 503');
  expect(w.ownerCalls.calls.length === before + 1 && (await diffRow(w, d.id)).bringIn.done.length === 1, 'nothing changed');
  w.ownerCalls.down.clear();
  expect((await bringIn(w, d.id)).brought === true, 'brought in once the owner is back');
  const bills = w.ownerCalls.applies().filter((c) => c.path === '/payables/bills/tally-bring-in');
  expect(bills.length === 2 && bills[0].body.sourceRequestId === bills[1].body.sourceRequestId, 'the repeated apply carries the same sourceRequestId');
});

it('bring-in: a half-done one resolved with a note takes the stock back through the owner’s undo', async () => {
  const w = await world();
  w.ownerCalls.refuseApply.set('/payables/bills/tally-bring-in', 'Kerala Traders’s bill KT-12 is already entered as PB-0007.');
  const { d } = await directEntry(w, KINDS[4].parsed());
  await bringIn(w, d.id);
  w.ownerCalls.down.add('inventory');
  await throws(() => w.differences.resolve('CTL', ADMIN as any, d.id, 'Entered twice in Tally', 'supervisor-token'), 'DOWNSTREAM_UNAVAILABLE', 'inventory down: 503');
  expect((await diffRow(w, d.id)).state === 'BRINGING_IN', 'nothing changed');
  w.ownerCalls.down.clear();
  const view = await w.differences.resolve('CTL', ADMIN as any, d.id, 'Entered twice in Tally', 'supervisor-token');
  expect(view.state === 'RESOLVED' && view.bringIn?.undone.includes('stock-in'), 'resolved, the stock step undone');
  const undo = w.ownerCalls.calls.filter((c) => c.path === '/inventory/tally-bring-in/stock-in/undo');
  expect(undo.length === 2 && undo[1].body.sourceRequestId === `tally-bring-in:${d.id}:stock-in`, 'the undo carries the stock step’s sourceRequestId');
  expect(undo[1].body.tallyOrigin?.masterId === Number((await w.prisma.tallyVoucherLink.findUnique({ where: { id: d.voucherLinkId } }) as any).masterId), 'and the voucher, for the tombstone inventory leaves when it holds nothing');
  const audit: any = await w.prisma.tallyAuditLog.findFirst({ where: { action: 'TALLY_DIFFERENCE_RESOLVED' } });
  expect(/taken back/.test(audit?.detail ?? ''), 'the audit line says the stock was taken back');
});

it('bring-in: only an open entry made only in Tally, still in Tally', async () => {
  const w = await world();
  const { d, link } = await directEntry(w, KINDS[8].parsed());
  await w.prisma.tallyDifference.update({ where: { id: d.id }, data: { kind: 'EDITED' } });
  await throws(() => bringIn(w, d.id), 'INVALID_STATE', 'an edited voucher is not brought in');
  await w.prisma.tallyDifference.update({ where: { id: d.id }, data: { kind: 'DIRECT' } });
  await w.prisma.tallyVoucherLink.update({ where: { id: link.id }, data: { deleted: true } });
  await throws(() => bringIn(w, d.id), 'NO_VOUCHER', 'an entry no longer in Tally');
  await w.prisma.tallyVoucherLink.update({ where: { id: link.id }, data: { deleted: false } });
  await w.prisma.tallyDifference.update({ where: { id: d.id }, data: { bringInUntil: new Date(Date.now() + 60_000) } });
  await throws(() => bringIn(w, d.id), 'INVALID_STATE', 'two clicks at once: the second waits');
  await w.prisma.tallyDifference.update({ where: { id: d.id }, data: { bringInUntil: null } });
  expect((await bringIn(w, d.id)).brought === true, 'brought in');
  await throws(() => bringIn(w, d.id), 'ALREADY_SETTLED', 'not twice');
  expect(w.ownerCalls.applies().length === 1, 'one apply in all');
});

it('bring-in: never queued back: the scan links the new document to the Tally voucher as SYNCED, and nothing is sent', async () => {
  const w = await world();
  const parsed = KINDS[0].parsed();
  const { d, link, masterId } = await directEntry(w, parsed);
  // The owner's view does not show the order yet when bring-in finishes: the scan links it on its round
  w.ownerCalls.docFor.set('/orders/tally-bring-in', { docId: tid('so-brought'), docNo: 'CR-00077/26-27' });
  expect((await bringIn(w, d.id)).brought === true, 'brought in');
  expect(!(await jobOf(w, refOf('CTL', 'SALES', tid('so-brought')))), 'no job yet: the view does not show it');
  const sale = addSale(w, { receipt: false, no: 77, series: 'CR', at: new Date(w.now.getTime() - 10 * 60_000) });
  const row = w.readers.views.get('v_tally_sales')!.find((r) => r.doc_id === sale.id)!;
  row.tally_master_id = Number(masterId);
  row.tally_brought_in_by = ADMIN.id;
  await scanNow(w);
  const job = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  expect(job?.state === 'SYNCED' && job.origin === 'BROUGHT_IN' && Number(job.tallyMasterId) === Number(masterId), 'its job is SYNCED, linked to the voucher');
  expect(job?.dependsOn.length === 0 && sameJson(job?.compareTo, parsed), 'judged by Tally’s version, waiting for nothing');
  const history: any[] = await w.prisma.tallyAttempt.findMany({ where: { jobId: job.id } });
  expect(history.length === 1 && history[0].outcome === 'BROUGHT_IN' && history[0].by === ADMIN.id, 'its history: brought in, by the person');
  expect((await w.prisma.tallyVoucherLink.findUnique({ where: { id: link.id } }) as any).ref === refOf('CTL', 'SALES', sale.id), 'the voucher link names the job');
  await scanNow(w);
  expect((await jobsOf(w, refOf('CTL', 'SALES', sale.id))).length === 1, 'a second round adds nothing');
  expect((await step(w)) === null && w.tally.vouchers.length === 0, 'nothing is handed to the connector, nothing reaches Tally');
});

it('bring-in: never queued back: linked at once when the owner’s view already shows the document', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false, no: 78, series: 'CR', at: new Date(w.now.getTime() - 10 * 60_000) });
  const { d, masterId } = await directEntry(w, pv('Sales (R) Retail', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', -110.25)], [S('Sugar 1kg', -2, 105)], sale.docNo));
  w.ownerCalls.docFor.set('/orders/tally-bring-in', { docId: sale.id, docNo: sale.docNo });
  // Even before the owner's view shows tally_master_id, the Tally id this bring-in knows is used
  expect((await bringIn(w, d.id)).brought === true, 'brought in');
  const job = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  expect(job?.state === 'SYNCED' && job.origin === 'BROUGHT_IN' && Number(job.tallyMasterId) === Number(masterId), 'SYNCED right away');
  // The view has no tally_brought_in_by yet: the person this bring-in knows is used, and the job shows who brought it in
  const detail: any = await w.read.job('CTL', job.id);
  expect(detail.broughtIn?.by === ADMIN.id && detail.broughtIn?.byName === 'Arun', 'the linked job names who brought it in');
  await scanNow(w);
  expect((await jobsOf(w, refOf('CTL', 'SALES', sale.id))).length === 1 && (await step(w)) === null, 'the scan adds nothing and nothing is sent');
});

it('bring-in: once a resolve took the stock back (its settle then failed), bringing it in again is refused and no bill is made', async () => {
  const w = await world();
  w.ownerCalls.refuseApply.set('/payables/bills/tally-bring-in', 'Kerala Traders’s bill KT-12 is already entered as PB-0007.');
  const { d } = await directEntry(w, KINDS[4].parsed());
  await bringIn(w, d.id);
  // What a resolve leaves when the undo ran and the queue lock was busy: still BRINGING_IN, the stock step undone
  const half = await diffRow(w, d.id);
  await w.prisma.tallyDifference.update({ where: { id: d.id }, data: { bringIn: { ...half.bringIn, undone: ['stock-in'] } } });
  w.ownerCalls.refuseApply.clear();
  w.ownerCalls.calls = [];
  await throws(() => bringIn(w, d.id), 'INVALID_STATE', 'a second click after the stock was taken back');
  expect(w.ownerCalls.calls.length === 0, 'no owner is called: the bill is not made for goods no longer there');
  const still = await diffRow(w, d.id);
  expect(still.state === 'BRINGING_IN' && still.bringInUntil === null, 'still half done, the lease let go');
  const view = await w.differences.resolve('CTL', ADMIN as any, d.id, 'Entered twice in Tally', 'supervisor-token');
  expect(view.state === 'RESOLVED', 'resolving it again finishes it');
  expect(!w.ownerCalls.calls.some((c) => c.path.endsWith('/undo')), 'the stock is not taken back twice');
  const audit: any = await w.prisma.tallyAuditLog.findFirst({ where: { action: 'TALLY_DIFFERENCE_RESOLVED' } });
  expect(/taken back/.test(audit?.detail ?? ''), 'the audit line still says the stock was taken back');
});

it('bring-in: while a bring-in holds the lease, resolve and removed are refused; a settle in between is never overwritten', async () => {
  const w = await world();
  const { d } = await directEntry(w, KINDS[8].parsed());
  await w.prisma.tallyDifference.update({ where: { id: d.id }, data: { bringInUntil: new Date(Date.now() + 60_000) } });
  await throws(() => w.differences.resolve('CTL', ADMIN as any, d.id, 'Not ours', 'supervisor-token'), 'INVALID_STATE', 'resolve while it is being brought in');
  await throws(() => w.differences.removed('CTL', ADMIN as any, d.id, 'Removed in Tally'), 'INVALID_STATE', 'removed while it is being brought in');
  expect((await diffRow(w, d.id)).state === 'OPEN', 'nothing settled');

  // A person settles it while a bring-in runs on a lease that ran out: the bring-in stops before its next step
  const bill = await directEntry(w, KINDS[4].parsed());
  w.ownerCalls.onApply = async (path) => {
    if (path === '/inventory/tally-bring-in/stock-in') await w.prisma.tallyDifference.update({ where: { id: bill.d.id }, data: { state: 'RESOLVED', bringInUntil: null } });
  };
  await throws(() => bringIn(w, bill.d.id), 'ALREADY_SETTLED', 'settled meanwhile');
  w.ownerCalls.onApply = undefined;
  expect(!w.ownerCalls.applies().some((c) => c.path === '/payables/bills/tally-bring-in'), 'the bill is never applied');
  const fresh = await diffRow(w, bill.d.id);
  expect(fresh.state === 'RESOLVED' && fresh.bringInUntil === null, 'the person’s settle stands, and the lease is let go');
});

it('bring-in: an inactive bank or expense head is still found, as the demo finds it', async () => {
  const w = await world();
  w.readers.views.get('v_tally_banks')!.forEach((b) => (b.active = false));
  w.readers.views.get('v_tally_expense_heads')!.forEach((h) => (h.active = false));
  const contra = await directEntry(w, KINDS[9].parsed());
  expect((await bringIn(w, contra.d.id)).brought === true, 'a deposit to a retired bank is brought in');
  expect(w.ownerCalls.applies().some((c) => c.path === '/office-cash/tally-bring-in/contra' && c.body.toBankId === tid('bank-1')), 'to that bank');
  const petty = await directEntry(w, KINDS[8].parsed());
  expect((await bringIn(w, petty.d.id)).brought === true, 'petty cash to a retired head is brought in');
  expect(w.ownerCalls.applies().some((c) => c.path === '/office-cash/tally-bring-in/petty' && c.body.headId === tid('head-1')), 'to that head');
});

it('bring-in: a brought-in job whose voucher cannot be built still takes its place in its series, read from its number', async () => {
  expect(JSON.stringify(V.seriesOfDocNo('SALES', 'CR-00077/26-27', 'CTL')) === JSON.stringify({ seriesKey: 'CR', seriesFy: '26-27', seriesNo: 77 }), 'a sale: its prefix, year and number');
  expect(V.seriesOfDocNo('SALES', 'FR-00077/26-27', 'CTL').seriesKey === null, 'another company’s series is none of this one');
  expect(JSON.stringify(V.seriesOfDocNo('CREDIT_NOTE', 'CTL/CN-281/26-27', 'CTL')) === JSON.stringify({ seriesKey: 'CN', seriesFy: '26-27', seriesNo: 281 }), 'a credit note: CN and its number');
  expect(V.seriesOfDocNo('RECEIPT', 'RCT-0001', 'CTL').seriesKey === null && V.seriesOfDocNo('SALES', 'Tally 4521', 'CTL').seriesNo === null, 'no series for other kinds or shapes');
  const w = await world();
  const c = await conn(w);
  const ctx = await w.queue.context(w.prisma as any, c, w.now);
  const job: any = await w.queue.createFor(w.prisma as any, ctx, { kind: 'SALES', docId: tid('so-unbuilt'), docNo: 'CR-00090/26-27', at: w.now, key: '||', ready: true, cancelled: false, tallyMasterId: BigInt(80001) } as any, 'CREATE', null);
  expect(job?.state === 'SYNCED' && job.origin === 'BROUGHT_IN' && job.seriesKey === 'CR' && job.seriesFy === '26-27' && job.seriesNo === 90, 'SYNCED, and in series CR as number 90');
});

it('the XML download never waits for ever on a client that stopped reading', async () => {
  const socket = () => Object.assign(new EventEmitter(), {
    destroyed: false,
    write: () => false,
    destroy(this: any) {
      this.destroyed = true;
      this.emit('close');
    },
  }) as any;
  const stuck = socket();
  expect((await writeChunk(stuck, '<VOUCHER/>', () => false, 20)) === false && stuck.destroyed, 'no drain within the wait: cut, and the download stops');
  const slow = socket();
  const waiting = writeChunk(slow, '<VOUCHER/>', () => false, 1000);
  slow.emit('drain');
  expect((await waiting) === true && !slow.destroyed, 'a drain in time: the next batch follows');
  expect((await writeChunk(socket(), '<VOUCHER/>', () => true, 20)) === false, 'a client already gone: nothing written');
});

// Every GST rate the business uses (the owner, 18 Nov 2026; 3% added 2 Dec 2026, D2-52): the stock item Tally gets carries half the rate as CGST and
// SGST and the whole as IGST, and 0% is Nil Rated
it('every GST rate, 0, 3, 5, 12, 18, 28 and 40%: the Tally stock item carries CGST, SGST and IGST at that rate', async () => {
  const b = book('CTL');
  const it1 = b.items.get(tid('item-1'))!;
  const halves: Record<number, string> = { 0: '0', 3: '1.50', 5: '2.50', 12: '6', 18: '9', 28: '14', 40: '20' };
  for (const rate of [0, 3, 5, 12, 18, 28, 40]) {
    const xml = V.itemMaster(b, { ...it1, gst_rate: rate } as any).xml;
    const rateOf = (head: string) => new RegExp(`<GSTRATEDUTYHEAD>${head}</GSTRATEDUTYHEAD><GSTRATEVALUATIONTYPE>Based on Value</GSTRATEVALUATIONTYPE><GSTRATE>([^<]*)</GSTRATE>`).exec(xml)?.[1];
    expect(rateOf('CGST') === halves[rate] && rateOf('SGST/UTGST') === halves[rate], `${rate}%: CGST and SGST ${halves[rate]} (got ${rateOf('CGST')}, ${rateOf('SGST/UTGST')})`);
    expect(rateOf('IGST') === String(rate), `${rate}%: IGST ${rate} (got ${rateOf('IGST')})`);
    expect(xml.includes(`<TAXABILITY>${rate ? 'Taxable' : 'Nil Rated'}</TAXABILITY>`), `${rate}%: taxability`);
  }
});
// ---------------------------------------------------------------------------

  it('issue 3: the reader password script changes nothing when the role already signs in, and never prints the password', async () => {
    // pg and dotenv replaced in the child process: the reader signs in only with the expected password, as the server would.
    // STUB_ASKS=0 is a server that trusts the address (the local postgres image and localhost): no password is asked
    const stubDir = mkdtempSync(join(tmpdir(), 'reader-password-'));
    const stub = join(stubDir, 'pg-stub.js');
    writeFileSync(
      stub,
      `const Module = require('module');
const { EventEmitter } = require('events');
const load = Module._load;
class Client {
  constructor(config) {
    const u = new URL(config.connectionString);
    this.user = decodeURIComponent(u.username);
    this.password = decodeURIComponent(u.password);
    this.queryUser = u.searchParams.get('user');
    this.connection = new EventEmitter();
  }
  async connect() {
    if (this.user.endsWith('_reader')) {
      if (process.env.STUB_ASKS !== '0') this.connection.emit('authenticationSASL', { mechanisms: ['SCRAM-SHA-256'] });
      if (process.env.STUB_SIGNS_IN !== '1') throw Object.assign(new Error('password authentication failed'), { code: '28P01' });
      if (this.password !== process.env.STUB_EXPECT || this.queryUser) throw Object.assign(new Error('mismatch'), { code: 'STUB_MISMATCH' });
    }
    process.stderr.write('STUB connect ' + (this.user || '(none)') + '\\n');
  }
  async query(sql) {
    process.stderr.write('STUB query ' + sql.split(' ').slice(0, 2).join(' ') + '\\n');
    return { rows: [] };
  }
  on() { return this; }
  async end() {}
  escapeIdentifier(s) { return '"' + s + '"'; }
  escapeLiteral(s) { return "'" + s.replace(/'/g, "''") + "'"; }
}
Module._load = function (request, ...rest) {
  if (request === 'pg') return { Client };
  if (request === 'dotenv') return { config: () => ({}) };
  return load.call(this, request, ...rest);
};
`,
    );
    const password = 'Reader%41:pass@/#-2026-xyz';
    const run = (env: Record<string, string>, args: string[] = []) => {
      const out = spawnSync(process.execPath, ['-r', stub, join(process.cwd(), 'scripts', 'set-reader-password.js'), ...args], {
        cwd: process.cwd(),
        encoding: 'utf8',
        env: { PATH: process.env.PATH ?? '', TALLY_DATABASE_URL: 'postgresql://owner:owner-pw@db.internal:5432/choice_tally_db?schema=public&user=owner', READER_ROLE_PASSWORD: password, STUB_EXPECT: password, ...env },
      });
      return { status: out.status, stdout: out.stdout, stderr: out.stderr, all: out.stdout + out.stderr };
    };
    // The stub goes when the check ends, passed or not
    const cleanUp = () => rmSync(stubDir, { recursive: true, force: true });
    process.once('exit', cleanUp);

    const same = run({ STUB_SIGNS_IN: '1' });
    assert.strictEqual(same.status, 0, same.all);
    assert.strictEqual(same.stdout.trim(), 'choice_tally_reader already signs in with this password: nothing to change.');
    assert.match(same.stderr, /STUB connect choice_tally_reader\nSTUB query SELECT 1\n/);
    assert.doesNotMatch(same.all, /ALTER ROLE|STUB connect owner/, 'no owner connection, no ALTER');

    const changed = run({ STUB_SIGNS_IN: '0' });
    assert.strictEqual(changed.status, 0, changed.all);
    assert.deepStrictEqual(changed.stdout.trim().split(/\r?\n/), [
      'Could not confirm that choice_tally_reader signs in with this password (28P01): setting it.',
      'Password set for choice_tally_reader.',
    ]);
    assert.match(changed.stderr, /STUB connect owner\nSTUB query ALTER ROLE\n/);

    // Let in without being asked for a password (trust): that proves nothing, so the password is set as before
    const trusted = run({ STUB_SIGNS_IN: '1', STUB_ASKS: '0' });
    assert.strictEqual(trusted.status, 0, trusted.all);
    assert.deepStrictEqual(trusted.stdout.trim().split(/\r?\n/), [
      'Could not confirm that choice_tally_reader signs in with this password (NO_PASSWORD_ASKED): setting it.',
      'Password set for choice_tally_reader.',
    ]);
    assert.doesNotMatch(trusted.stderr, /STUB query SELECT 1/, 'nothing is run on a sign-in that proved nothing');
    assert.match(trusted.stderr, /STUB connect owner\nSTUB query ALTER ROLE\n/);
    for (const r of [same, changed, trusted]) {
      assert.ok(!r.all.includes(password) && !r.all.includes(encodeURIComponent(password)), 'the password is never printed');
    }

    // No host in the owner URL (a socket in the query): never tries as someone else, sets the password as before
    const socket = run({ STUB_SIGNS_IN: '1', TALLY_DATABASE_URL: 'postgresql:///choice_tally_db?host=/var/run/postgresql' });
    assert.match(socket.stdout, /\(NO_HOST\): setting it\.\nPassword set for choice_tally_reader\./);

    // --local still works on this machine's database with the sample password, and is still refused anywhere else
    const local = run({ STUB_SIGNS_IN: '1', READER_ROLE_PASSWORD: '', STUB_EXPECT: 'change-me-tally-reader', TALLY_DATABASE_URL: 'postgresql://owner:pw@localhost:5432/choice_tally_db' }, ['--local']);
    assert.strictEqual(local.stdout.trim(), 'choice_tally_reader already signs in with this password: nothing to change.', local.all);
    const remote = run({ READER_ROLE_PASSWORD: '' }, ['--local']);
    assert.strictEqual(remote.status, 1);
    assert.match(remote.stderr, /Refusing --local on db\.internal/);
    const weak = run({ READER_ROLE_PASSWORD: 'short' });
    assert.strictEqual(weak.status, 1);
    assert.match(weak.stderr, /READER_ROLE_PASSWORD must be set/);
    process.removeListener('exit', cleanUp);
    cleanUp();
  expect(true, 'the reader password script ran its cases');
  });

// ---------------------------------------------------------------------------
// 0.2.0 step 3, part 3-1: Tally gives the number and the ids (TALLY-NUMBERS-AND-IDS)
// ---------------------------------------------------------------------------

it('step 3: the ERP reference is choice-erp:<company>:<KIND>:<id>; another company, another source or an unknown kind is no reference of ours', async () => {
  const ref = refOf('CTL', 'SALES', tid('so-1'));
  expect(ref === `choice-erp:CTL:SALES:${tid('so-1')}`, 'the owners\' erp_ref formula');
  const p = parseRef(ref, 'CTL');
  expect(p?.companyId === 'CTL' && p.kind === 'SALES' && p.docId === tid('so-1'), 'read back into its parts');
  expect(parseRef(ref, 'FS') === null, 'another company\'s reference is refused (D2-2)');
  expect(parseRef(`SALES:${tid('so-1')}`, 'CTL') === null && parseRef(`tally-own-90001`, 'CTL') === null && parseRef('choice-erp:CTL:NOPE:x', 'CTL') === null && parseRef('choice-erp:CTL:SALES:', 'CTL') === null, 'no prefix, Tally\'s own id, an unknown kind or no id: none');
  const wait = parseWait(waitEntry(ref, 'the invoice of SO-5'), 'CTL');
  expect(wait?.ref === ref && wait.label === 'the invoice of SO-5', 'a wait entry keeps the reference and its label');
  expect(parseWait(waitEntry(ref, 'x'), 'FS') === null, 'and is no wait of another company');
});

it('step 3: how a type is numbered is read from Tally per company and type; only Manual or None keeps the app\'s number, and only Manual without Prevent Duplicates, or None, is unsafe', async () => {
  const t = (method: string, preventDuplicates = true, name = 'Default') => ({ name: 'Receipt', parent: null, series: [{ name, method, preventDuplicates }] });
  expect(numberingOf(t('Automatic')) === 'TALLY' && numberingOf(t('Automatic (Manual Override)')) === 'TALLY' && numberingOf(t('Multi-user Auto')) === 'TALLY', 'Automatic of any kind: Tally gives the number');
  expect(numberingOf(t('Manual')) === 'ERP' && numberingOf(t(' manual ')) === 'ERP', 'Manual: the app\'s number goes');
  expect(numberingOf({ series: [{ name: 'Other', method: 'Manual', preventDuplicates: true }, { name: 'Default', method: 'Automatic', preventDuplicates: true }] }) === 'TALLY', 'the Default series decides');
  expect(unsafeSeries(t('Automatic', false)) === null && unsafeSeries(t('Manual', true)) === null, 'Tally numbering, or Manual with Prevent Duplicates: safe');
  expect(/Prevent Duplicates is off/.test(unsafeSeries(t('Manual', false)) ?? ''), 'Manual with Prevent Duplicates off: unsafe, in words');
  expect(numberingOf(t('None')) === 'ERP' && /numbering is None, so Tally gives no number/.test(unsafeSeries(t('None')) ?? ''), 'None (Tally gives no number): the app’s number goes, and it is warned');
});

it('step 3: a type Tally numbers gets no VOUCHERNUMBER; an unnumbered sale, receipt or credit note is built; a refund waits for its note\'s number; a Manual type needs the number', async () => {
  const b = book('CTL', { numbering: numberedBy('CTL', 'TALLY') });
  const numbered = V.salesVoucher(b, salesDoc(b));
  // One rule (D2-51): a type not in the types read from Tally is not known, and its voucher waits; it is never sent on a guess
  let unknown: unknown = null;
  try { V.salesVoucher(book('CTL', { numbering: new Map() }), salesDoc(b)); } catch (e) { unknown = e; }
  expect(unknown instanceof TypeNotRead && unknown instanceof TallyWait && unknown.voucherType === 'Sales (R) Retail' && /a Manual type would otherwise land with no number/.test(unknown.message), `a type not read: the voucher waits for the types (TypeNotRead), never sent on a guess (${(unknown as Error)?.message})`);

  expect(!numbered.xml.includes('<VOUCHERNUMBER>') && numbered.xml.includes('<REFERENCE>CR-00005/26-27</REFERENCE>') && numbered.remoteId === refOf('CTL', 'SALES', tid('so-1')) && numbered.xml.includes(`REMOTEID="${refOf('CTL', 'SALES', tid('so-1'))}"`), 'a numbered sale: no number tag, its own number as the reference, the ERP reference as REMOTEID');
  const bare = salesDoc(b);
  bare.h.doc_no = null;
  const unnumbered = V.salesVoucher(b, bare);
  const party = parseVoucher(unnumbered.xml).ledgers.find((l) => l.party)!;
  expect(balanced(unnumbered.xml) && !unnumbered.xml.includes('<VOUCHERNUMBER>') && unnumbered.docNo === bare.h.order_no && unnumbered.seriesNo === null && party.bills[0].name === tid('so-1'), 'an unnumbered sale: built, named by its order, its bill by its id until the number comes');
  const receipt = V.receiptVoucher(b, { h: { company_id: 'CTL', doc_id: tid('r1'), doc_no: null, customer_id: tid('cust-1'), order_id: tid('so-1'), context: 'COUNTER', total: 110, at, ready: true, key: '' }, allocations: [], tenders: [{ doc_id: tid('r1'), component_id: tid('c'), mode: 'CASH', amount: 110, reference: null, bank_name: null, cheque_date: null }], order: salesDoc(b).h });
  expect(balanced(receipt.xml) && !receipt.xml.includes('<VOUCHERNUMBER>') && receipt.remoteId === refOf('CTL', 'RECEIPT', tid('r1')) && receipt.agstBills?.length === 1, 'an unnumbered receipt goes unnumbered, its bill checked');
  const note = creditNote(b, { qty: 2 });
  note.h.doc_no = null;
  const cn = V.creditNoteVoucher(b, note);
  expect(balanced(cn.xml) && !cn.xml.includes('<VOUCHERNUMBER>') && cn.docNo === tid('cn-1'), 'an unnumbered credit note goes unnumbered');
  let waited: unknown = null;
  try { V.refundVoucher(b, { company_id: 'CTL', doc_id: tid('cn-1'), cn_no: null, customer_id: tid('cust-1'), cash_refunded: 20, at, ready: true, cancelled: false, key: '' }); } catch (e) { waited = e; }
  expect(waited instanceof TallyWait, 'a refund waits for its note\'s number: its Agst Ref names it');
  const manual = book('CTL');
  let refused: unknown = null;
  try { V.salesVoucher(manual, bare); } catch (e) { refused = e; }
  expect(refused instanceof TallyProblem && refused.code === 'BUILD_FAILED' && /Manual/.test(refused.message), 'a Manual type with no number: a person\'s, never sent unnumbered');
  expect(V.salesVoucher(manual, salesDoc(manual)).xml.includes('<VOUCHERNUMBER>CR-00005/26-27</VOUCHERNUMBER>'), 'a Manual type keeps the app\'s number');
});

it('4-1: a sale or note Tally numbers goes with its bill named by its id; its change carries Tally\'s number unchanged and renames the bill to it; one not read back yet waits', async () => {
  const b = book('CTL', { numbering: numberedBy('CTL', 'TALLY') });
  const saleRef = refOf('CTL', 'SALES', tid('so-1'));
  const bare = salesDoc(b);
  bare.h.doc_no = null;
  const created = V.salesVoucher(b, bare);
  const billOf = (xml: string) => parseVoucher(xml).ledgers.find((l) => l.party)!.bills[0]?.name;
  expect(!created.xml.includes('<VOUCHERNUMBER>') && created.billName === tid('so-1') && billOf(created.xml) === tid('so-1'), `the create: no number, the bill named by the document id (${created.billName})`);
  // The follow-up alteration once Tally's number is read back (Book.held, queue.service.ts heldNumbers)
  const held = { ...b, held: new Map([[saleRef, { number: '7', pending: false }]]) };
  const renamed = V.salesVoucher(held, bare, 'ALTER');
  expect(renamed.xml.includes('<VOUCHERNUMBER>7</VOUCHERNUMBER>') && billOf(renamed.xml) === '7' && renamed.billName === '7' && renamed.xml.includes('<REFERENCE>7</REFERENCE>'), 'the alteration: Tally\'s number sent unchanged, the bill renamed to it, the reference too');
  const numbered = salesDoc(b, { doc_no: '7' });
  const later = V.salesVoucher(held, numbered, 'ALTER');
  expect(later.xml.includes('<VOUCHERNUMBER>7</VOUCHERNUMBER>') && billOf(later.xml) === '7', 'compliance took the number: the same bill name, the same number');
  const before = V.salesVoucher(held, salesDoc(b), 'ALTER');
  expect(before.xml.includes('<VOUCHERNUMBER>7</VOUCHERNUMBER>') && billOf(before.xml) === 'CR-00005/26-27', 'a document the ERP numbered before (its bill already named by its number): its bill keeps that name, never renamed under receipts set against it');
  let waited: unknown = null;
  try { V.salesVoucher({ ...b, held: new Map([[saleRef, { number: null, pending: true }]]) }, bare, 'ALTER'); } catch (e) { waited = e; }
  expect(waited instanceof TallyWait && /Waits for Tally's number/.test((waited as Error).message), 'its create not read back yet: the alteration waits for the number');
  expect(!V.salesVoucher(b, bare, 'ALTER').xml.includes('<VOUCHERNUMBER>'), 'no number known at all: none sent, Tally keeps its own (T0 3)');
  // A credit note: its New Ref named by its id at the create, by Tally's number at the alteration
  const noteRef = refOf('CTL', 'CREDIT_NOTE', tid('cn-1'));
  const note = creditNote(b, { qty: 2 });
  note.h.doc_no = null;
  const cn = V.creditNoteVoucher(b, note);
  const newRef = (xml: string) => parseVoucher(xml).ledgers.find((l) => l.party)!.bills.find((x) => x.type === 'New Ref')?.name;
  expect(newRef(cn.xml) === tid('cn-1') && cn.billName === tid('cn-1'), 'the note\'s create opens its New Ref by its id');
  const cnAlter = V.creditNoteVoucher({ ...b, held: new Map([[noteRef, { number: '3', pending: false }]]) }, note, 'ALTER');
  expect(cnAlter.xml.includes('<VOUCHERNUMBER>3</VOUCHERNUMBER>') && newRef(cnAlter.xml) === '3' && cnAlter.billName === '3', 'its alteration: Tally\'s number, the New Ref renamed to it');
  // An empty bill name is never sent (T0 2: CREATED 0, EXCEPTIONS 1, a hidden voucher)
  let empty: unknown = null;
  try { V.billNameOf('  ', 'Agst Ref'); } catch (e) { empty = e; }
  expect(empty instanceof TallyProblem && empty.code === 'BUILD_FAILED', 'an empty bill name: BUILD_FAILED, never sent');
});

it('5-1: a bill created by its id takes Tally\'s number only when it carries the document\'s own year; a plain number keeps the id, the number still sent unchanged', async () => {
  const b = book('CTL', { numbering: numberedBy('CTL', 'TALLY') });
  const saleRef = refOf('CTL', 'SALES', tid('so-1'));
  const bare = salesDoc(b);
  bare.h.doc_no = null;
  const date = V.salesVoucher(b, bare).docDate;
  const y = Number(date.slice(0, 4));
  const fy = Number(date.slice(5, 7)) >= 4 ? y : y - 1;
  const year = `/${String(fy % 100).padStart(2, '0')}-${String((fy + 1) % 100).padStart(2, '0')}`;
  const billOf = (xml: string) => parseVoucher(xml).ledgers.find((l) => l.party)!.bills[0]?.name;
  const heldAs = (ref: string, number: string) => ({ ...b, held: new Map([[ref, { number, pending: false, billById: true }]]) });
  const plain = V.salesVoucher(heldAs(saleRef, '7'), bare, 'ALTER');
  expect(plain.xml.includes('<VOUCHERNUMBER>7</VOUCHERNUMBER>') && billOf(plain.xml) === tid('so-1') && plain.billName === tid('so-1'), `a plain number: sent unchanged, the bill keeps the document id (${plain.billName})`);
  const took = V.salesVoucher(heldAs(saleRef, '7'), salesDoc(b, { doc_no: '7' }), 'ALTER');
  expect(billOf(took.xml) === tid('so-1'), 'compliance took the plain number: the bill still keeps the document id');
  const suffixed = V.salesVoucher(heldAs(saleRef, `7${year}`), bare, 'ALTER');
  expect(billOf(suffixed.xml) === `7${year}` && suffixed.billName === `7${year}`, `its own year as the suffix: the bill renamed to it (${suffixed.billName})`);
  const stale = `/${String((fy - 1) % 100).padStart(2, '0')}-${String(fy % 100).padStart(2, '0')}`;
  expect(V.salesVoucher(heldAs(saleRef, `7${stale}`), bare, 'ALTER').billName === tid('so-1'), 'last year\'s suffix: the document id');
  const noteRef = refOf('CTL', 'CREDIT_NOTE', tid('cn-1'));
  const note = creditNote(b, { qty: 2 });
  note.h.doc_no = null;
  const newRef = (xml: string) => parseVoucher(xml).ledgers.find((l) => l.party)!.bills.find((x) => x.type === 'New Ref')?.name;
  const noteDate = V.creditNoteVoucher(b, note).docDate;
  const ny = Number(noteDate.slice(0, 4));
  const nfy = Number(noteDate.slice(5, 7)) >= 4 ? ny : ny - 1;
  const noteYear = `/${String(nfy % 100).padStart(2, '0')}-${String((nfy + 1) % 100).padStart(2, '0')}`;
  const cnPlain = V.creditNoteVoucher(heldAs(noteRef, '3'), note, 'ALTER');
  expect(cnPlain.xml.includes('<VOUCHERNUMBER>3</VOUCHERNUMBER>') && newRef(cnPlain.xml) === tid('cn-1') && cnPlain.billName === tid('cn-1'), 'a note with a plain number: its New Ref keeps the id');
  const cnYear = V.creditNoteVoucher(heldAs(noteRef, `3${noteYear}`), note, 'ALTER');
  expect(newRef(cnYear.xml) === `3${noteYear}` && cnYear.billName === `3${noteYear}`, 'a note with its year: its New Ref renamed');
});

it('4-1: a receipt, a credit note or a refund set against a bill goes only once the bill took Tally\'s number; the bill named as Tally holds it', async () => {
  const b = book('CTL', { numbering: numberedBy('CTL', 'TALLY') });
  const saleRef = refOf('CTL', 'SALES', tid('so-1'));
  const tenders = [{ doc_id: tid('r1'), component_id: tid('c'), mode: 'CASH', amount: 110, reference: null, bank_name: null, cheque_date: null }];
  const receipt = (allocations: any[]) => ({ h: { company_id: 'CTL', doc_id: tid('r1'), doc_no: null, customer_id: tid('cust-1'), order_id: null, context: 'CREDIT', total: 110, at, ready: true, key: '' }, allocations, tenders, order: null }) as any;
  const against = receipt([{ doc_id: tid('r1'), allocation_id: tid('a1'), ref: tid('so-1'), amount: 110, bill_order_id: tid('so-1'), bill_opening: false }]);
  expect([...V.billParents('CTL', { kind: 'RECEIPT', doc: against } as any).keys()].join() === saleRef, 'the receipt\'s parent bill: its sale');
  expect(V.billParents('CTL', { kind: 'RECEIPT', doc: receipt([{ doc_id: tid('r1'), allocation_id: tid('a1'), ref: 'OLD-1', amount: 110, bill_order_id: null, bill_opening: true }]) } as any).size === 0, 'an opening bill has no parent');
  expect([...V.billParents('CTL', { kind: 'CN_REFUND', doc: { doc_id: tid('cn-1'), cn_no: null } } as any).keys()].join() === refOf('CTL', 'CREDIT_NOTE', tid('cn-1')), 'a refund\'s parent bill: its note');
  let waited: unknown = null;
  try { V.receiptVoucher({ ...b, bills: new Map([[saleRef, { name: null, label: 'its invoice' }]]) }, against); } catch (e) { waited = e; }
  expect(waited instanceof TallyWait && /to take its number from Tally/.test((waited as Error).message), 'the sale\'s bill not renamed yet: the receipt waits (T0 1: set against before the rename, it would be left on a loose bill)');
  const named = V.receiptVoucher({ ...b, bills: new Map([[saleRef, { name: '7', label: 'its invoice' }]]) }, against);
  expect(parseVoucher(named.xml).ledgers.find((l) => l.party)!.bills[0].name === '7' && named.agstBills?.[0].name === '7', 'renamed: set against Tally\'s number');
  let noName: unknown = null;
  try { V.receiptVoucher(b, receipt([{ doc_id: tid('r1'), allocation_id: tid('a1'), ref: '', amount: 110, bill_order_id: null, bill_opening: false }])); } catch (e) { noName = e; }
  expect(noName instanceof TallyProblem && noName.code === 'BUILD_FAILED', 'a bill with no name and no parent: BUILD_FAILED, never an empty name');
  const note = creditNote(b, { qty: 2, onAccount: 0, allocations: [] });
  note.allocations = [{ doc_id: tid('cn-1'), allocation_id: tid('ca1'), bill_id: tid('b1'), ref: '', bill_order_id: tid('so-1'), amount: note.h.total }];
  let noteWaited: unknown = null;
  try { V.creditNoteVoucher({ ...b, bills: new Map([[saleRef, { name: null, label: 'its invoice', why: 'Waits for its invoice' }]]) }, note); } catch (e) { noteWaited = e; }
  expect(noteWaited instanceof TallyWait && (noteWaited as Error).message === 'Waits for its invoice', 'a credit note against that bill waits too');
  const cn = V.creditNoteVoucher({ ...b, bills: new Map([[saleRef, { name: '7', label: 'its invoice' }]]) }, note);
  expect(parseVoucher(cn.xml).ledgers.find((l) => l.party)!.bills.some((x) => x.type === 'Agst Ref' && x.name === '7'), 'then set against Tally\'s number');
  const refund = { company_id: 'CTL', doc_id: tid('cn-1'), cn_no: null, customer_id: tid('cust-1'), cash_refunded: 20, at, ready: true, cancelled: false, key: '' };
  const r = V.refundVoucher({ ...b, bills: new Map([[refOf('CTL', 'CREDIT_NOTE', tid('cn-1')), { name: '3', label: 'its credit note' }]]) }, refund as any);
  expect(parseVoucher(r.xml).ledgers.find((l) => l.party)!.bills[0].name === '3' && r.docNo === '3 refund', 'a refund: set against the note\'s bill as Tally holds it');
  expect(V.voucherTypeOf(b, 'RECEIPT') === b.mapping.voucherTypes.receipt && V.voucherTypeOf(b, 'CN_REFUND') === b.mapping.voucherTypes.payment && V.voucherTypeOf(b, 'SALES') === null, 'a waiting receipt, note or refund keeps its voucher type (date order)');
});

it('4-1: the rename waits for compliance (renameWait) but never a cancel; TALLY_RENAME_WAIT_MINUTES; a number changed in Tally is statutory', async () => {
  const decide = (src: any, prev: any) => (QueueService.prototype as any).decide.call({}, src, prev);
  const prev = { id: 'x', key: '||', action: 'CREATE', state: 'SYNCED', cancelSentAt: null };
  const src = { kind: 'SALES', docId: tid('so-1'), docNo: 'SO-1', at, key: '||', ready: true, cancelled: false };
  expect(decide({ ...src, key: '||' + '|N:7' }, prev) === 'ALTER' && decide({ ...src, key: '||' + '|N:7', renameWait: true }, prev) === null, 'the rename is an alteration, held while compliance settles');
  expect(decide({ ...src, cancelled: true, renameWait: true }, prev) === 'CANCEL', 'a cancel never waits for it');
  const cfg = (v?: string) => ({ get: () => v }) as any;
  expect(renameWaitMinutes(cfg()) === 10 && renameWaitMinutes(cfg('5')) === 5 && renameWaitMinutes(cfg('0')) === 10 && renameWaitMinutes(cfg('x')) === 10 && renameWaitMinutes(cfg('1441')) === 10, 'TALLY_RENAME_WAIT_MINUTES: 1 to 1440, else 10');
  const d = numberDiffs('7', '9');
  expect(d.length === 1 && d[0].field === 'voucherNumber' && d[0].app === '7' && d[0].tally === '9' && d[0].carried && isStatutory(d), 'Tally\'s number changed: one statutory difference');
  expect(!numberDiffs('7', '7').length && !numberDiffs(null, '9').length, 'unchanged, or no number Tally gave: none');
});

it('4-3: a supplier bill, a supplier payment, the three office cash vouchers and the stock journals carry the app\'s number only on a Manual type; unnumbered they go where Tally numbers, and a Manual type refuses them', async () => {
  const manual = book('CTL');
  const auto = book('CTL', { numbering: numberedBy('CTL', 'TALLY') });
  const num = (xml: string) => /<VOUCHERNUMBER>([^<]*)<\/VOUCHERNUMBER>/.exec(xml)?.[1] ?? null;
  const pay = (doc_no: string | null) => ({ h: { company_id: 'CTL', doc_id: tid('p1'), doc_no, supplier_id: tid('sup-1'), amount: 500, mode: 'BANK' as const, reference: 'NEFT1', bank_name: null, cheque_date: null, from_counter: false, at, ready: true, key: '' }, allocations: [{ doc_id: tid('p1'), bill_id: tid('pb-1'), ref: 'PB-1', amount: 500, supplier_bill_no: 'KT/889', bill_status: 'ACCEPTED' }] });
  const md = (doc_no: string | null) => ({ company_id: 'CTL', doc_id: tid('m1'), doc_no, amount: 500, note: null, debit_ledger: 'CASH TAKEN BY MD', credit_ledger: 'CASH IN HAND - OFFICE', at, ready: true, cancelled: false, key: '' });
  const petty = (doc_no: string | null) => ({ company_id: 'CTL', doc_id: tid('pc1'), doc_no, head_id: tid('head-1'), paid_to: 'Tea stall', amount: 120, status: 'PAID', at, ready: true, cancelled: false, key: '' });
  const contra = (doc_no: string | null) => ({ company_id: 'CTL', doc_id: tid('c1'), doc_no, type: 'DEPOSIT' as const, from_bank_id: null, to_bank_id: tid('bank-2'), amount: 300, reference: 'REF', note: null, at, ready: true, cancelled: false, key: '' });
  const adj = (doc_no: string | null) => ({ h: { company_id: 'CTL', doc_id: tid('sd1'), doc_no, kind: 'ADJUSTMENT', source: 'MANUAL', reason: 'SHORT_FOUND', note: null, godown_id: tid('gdn-chk'), at, ready: true, key: '' }, lines: [{ line_id: tid('x'), doc_id: tid('sd1'), item_id: tid('item-1'), qty: -1, tally_stock_item: null }], cost: [{ line_id: tid('x'), doc_id: tid('sd1'), value: -48.75 }] });
  const pb = (b: Book, doc_no: string | null) => { const d = bill(b, [{ qty: 3, rate: 10 }], []); d.h.doc_no = doc_no; return d; };
  const kinds: [string, (b: Book, no: string | null) => { xml: string; docNo: string } | null, string][] = [
    ['PURCHASE', (b, no) => V.purchaseVoucher(b, pb(b, no)), 'PB-00001/26-27'],
    ['SUPPLIER_PAYMENT', (b, no) => V.supplierPaymentVoucher(b, pay(no)), 'PAY-1'],
    ['CASH_TO_MD', (b, no) => V.cashToMdVoucher(b, md(no)), 'CMD-1'],
    ['PETTY_CASH', (b, no) => V.pettyVoucher(b, petty(no)), 'PCV-1'],
    ['CONTRA', (b, no) => V.contraVoucher(b, contra(no)), 'CTR-1'],
    ['STOCK_DOC', (b, no) => V.stockDocVoucher(b, adj(no)), 'ADJ-1'],
  ];
  for (const [kind, build, no] of kinds) {
    const sent = build(manual, no)!;
    expect(num(sent.xml) === no && balanced(sent.xml) && sent.docNo === no, `${kind} on a Manual type: the app's number as VOUCHERNUMBER (${num(sent.xml)})`);
    const tallys = build(auto, no)!;
    expect(num(tallys.xml) === null, `${kind} on a type Tally numbers: no VOUCHERNUMBER`);
    const bare = build(auto, null)!;
    expect(num(bare.xml) === null && balanced(bare.xml) && !!bare.docNo && !bare.xml.includes('null'), `${kind} unnumbered where Tally numbers: built, named by its id or reference (${bare.docNo})`);
    let refused: unknown = null;
    try { build(manual, null); } catch (e) { refused = e; }
    expect(refused instanceof TallyProblem && refused.code === 'BUILD_FAILED' && /Manual/.test(refused.message), `${kind} unnumbered on a Manual type: a person's, never sent unnumbered`);
    let unknown: unknown = null;
    try { build(book('CTL', { numbering: new Map() }), no); } catch (e) { unknown = e; }
    expect(unknown instanceof TypeNotRead, `${kind} on a type not read: waits for the types (D2-51)`);
  }
  // A transfer: the challan number (the ERP's, D2-4) goes as the number only on a Manual Stock Journal type
  const transfer = { h: { company_id: 'CTL', doc_id: tid('t1'), doc_no: 'DC-1', from_godown_id: tid('gdn-chk'), to_godown_id: tid('gdn-wm'), status: 'RECEIVED', at, ready: true, key: '' }, lines: [{ doc_id: tid('t1'), line_id: tid('tl'), item_id: tid('item-1'), qty: 1 }], cost: [{ line_id: tid('tl'), doc_id: tid('t1'), value: 10 }] };
  expect(num(V.transferVoucher(manual, transfer as any)!.xml) === 'DC-1' && num(V.transferVoucher(auto, transfer as any)!.xml) === null, 'a transfer: its challan number on a Manual type, none where Tally numbers');
  // A refund keeps no number of its own: none on any type (it has no ERP series)
  expect(num(V.refundVoucher(manual, { company_id: 'CTL', doc_id: tid('cn-1'), cn_no: 'CN-1', customer_id: tid('cust-1'), cash_refunded: 20, at, ready: true, cancelled: false, key: '' }).xml) === null, 'a refund: no number of its own');
});

it('step 3: sent with no number, Tally\'s number and ids are read back, stored on the job and announced once as voucher.numbered', async () => {
  const w = await world();
  await numberingIs(w, 'CTL', 'Automatic');
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  const sent = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  expect(sent.state === 'QUEUED' && !sent.payloadXml.includes('<VOUCHERNUMBER>'), 'queued without a number');
  await drain(w);
  const job: any = await jobOf(w, refOf('CTL', 'SALES', sale.id));
  const inTally = w.tally.vouchers.find((v) => v.remoteId === refOf('CTL', 'SALES', sale.id))!;
  expect(job.state === 'SYNCED' && !!inTally?.number && job.tallyNumber === inTally.number && !!job.numberedAt && job.tallyMasterId != null, `synced, Tally's number ${inTally?.number} kept (${job.state} ${job.tallyNumber})`);
  const events = async () => ((await w.prisma.outboxEvent.findMany({ where: { topic: 'tally-sync-events' } })) as any[]).filter((e) => e.headers?.eventType === TALLY_NUMBER_EVENTS.VOUCHER_NUMBERED);
  const [e] = await events();
  expect(!!e && e.key === `CTL:SALES:${sale.id}` && e.value.erpRef === refOf('CTL', 'SALES', sale.id) && e.value.number === inTally.number && e.value.masterId === String(inTally.masterId) && e.value.guid === `tally-own-${inTally.masterId}`, `announced with the reference, the number and the ids (${JSON.stringify(e?.value)})`);
  const bare = numberedMessage({ ...job, docNo: job.docId }, { number: '7', voucherType: 'Receipt', date: '2026-12-02', masterId: 1, alterId: 1, guid: 'g', epoch: 0 }, new Date()).value as any;
  expect(e.value.docNo === job.docNo && bare.docNo === null && bare.number === '7', 'the ERP’s own number, or null for an unnumbered document (its job shows the id)');
  const again = await new OutcomesService(new OutboxService()).numbered(w.prisma, job, { number: '99', voucherType: inTally.type, date: '2026-12-02', masterId: inTally.masterId, alterId: 1, guid: 'x', epoch: 0 });
  expect(again === false && (await events()).length === 1 && (await jobById(w, job.id)).tallyNumber === inTally.number, 'once: a second read-back announces nothing and changes nothing');
});

it('step 3 T0 (6 Dec 2026, the local Tally): sent without a number, Tally numbered each in its series; the reply, the read-back and a ledger by name read as tally-sync reads them', async () => {
  const fx = (f: string) => readFileSync(join(__dirname, 'fixtures', 't0-3-1', f), 'utf8');
  const reply = readImportReply(fx('import-created.xml'));
  expect(reply.ok && reply.outcome === 'CREATED' && reply.ids.masterId === 291423, `the create's reply: CREATED 1, LASTVCHID its MasterID (${JSON.stringify(reply)})`);
  const back = readExport(fx('readback-five.xml')).vouchers;
  const byType = Object.fromEntries(back.map((v) => [v.parsed.voucherType, v]));
  expect(back.length === 5 && byType['Sales (I) Institutions']?.parsed.number === 'CW-10171/26-27' && byType['Credit Note']?.parsed.number === 'CTL/CN-281/26-27' && byType['Receipt']?.parsed.number === '3759' && byType['Purchase']?.parsed.number === '1315' && byType['Payment']?.parsed.number === '3015', `Tally's numbers, prefix and suffix as its series has them (${back.map((v) => v.parsed.number).join(', ')})`);
  const kinds: Record<string, string> = { 'Sales (I) Institutions': 'SALES', 'Credit Note': 'CREDIT_NOTE', Receipt: 'RECEIPT', Purchase: 'PURCHASE', Payment: 'SUPPLIER_PAYMENT' };
  expect(back.every((v) => parseRef(v.remoteId ?? '', 'CTL')?.kind === kinds[v.parsed.voucherType] && parseRef(v.remoteId ?? '', 'FS') === null), 'our reference read back whole as REMOTEGUID, the longest (SUPPLIER_PAYMENT) too, and only the company’s');
  expect(back.every((v) => !!v.guid && v.guid.endsWith(`-${v.masterId!.toString(16).padStart(8, '0')}`) && v.alterId! > 0), 'the GUID is the company’s with the MasterID in hex; an AlterID each');
  const note = byType['Credit Note'];
  expect(note.parsed.ledgers.some((l) => l.party && l.bills.some((b) => b.type === 'New Ref' && b.name === parseRef(note.remoteId!, 'CTL')?.docId)), 'an unnumbered note’s bill is named by its document id (renamed in step 4)');
  const [ledger] = readExport(fx('ledger-by-name.xml')).masters;
  expect(ledger?.type === 'LEDGER' && !!ledger.guid && ledger.masterId === null && ledger.parent === 'Sundry Debtors', `a ledger read by name carries its GUID, no MasterID: masters link by GUID (${JSON.stringify(ledger)})`);
});

it('step 5-5 T0 (9 Dec 2026, the local Tally, masked): masters by change number, a group by its name, units and one ledger\'s balance read as tally-sync reads them', async () => {
  const fx = (f: string) => readFileSync(join(__dirname, 'fixtures', 't0-5-5', f), 'utf8');
  const ledgers = readMasterList(fx('masters-altered-ledger.xml'));
  expect(!ledgers.problem && ledgers.skipped === 0 && ledgers.masters.length === 2 && ledgers.masters.every((m) => m.type === 'LEDGER' && /^fdf6aa3e-.*-0000a00\d$/.test(m.guid ?? '')), `two ledgers, each with its Tally id (${JSON.stringify(ledgers.masters)})`);
  expect(ledgers.masters[1].name === 'Masked Supplier & Co' && ledgers.masters[1].parent === 'Sundry Creditors', 'the NAME attribute, unescaped, and its group');
  const units = readMasterList(fx('units-altered.xml')).masters;
  expect(units.map((u) => `${u.name}:${u.decimals}`).join() === 'Nos:0,Kg:3' && units.every((u) => u.parent === null), `units with their decimals, a space before the number (${units.map((u) => `${u.name}:${u.decimals}`).join()})`);
  const [group] = readMasterList(fx('group-by-name.xml')).masters;
  expect(group?.type === 'GROUP' && group.name === 'Sundry Debtors' && group.parent === 'Current Assets' && !!group.guid, 'a group by its name');
  const none = readMasterList(fx('by-name-unknown.xml'));
  expect(!none.problem && none.masters.length === 0, 'an unknown name: an empty collection, no error');
  const [bal] = readLedgerBalance(fx('ledger-balance.xml')).ledgers;
  expect(bal?.name === 'Masked Party One' && bal.opening === -1250 && bal.closing === -3417.5 && bal.parent === 'Sundry Debtors' && !!bal.guid, `one ledger's balance in Tally's sign, a debit negative (${JSON.stringify(bal)})`);
  const [nil] = readLedgerBalance(fx('ledger-balance-nil.xml')).ledgers;
  expect(nil?.opening === 0 && nil.closing === 1000, 'an empty opening is nil');
});

it('step 3: the invoice lane goes ahead of other work that is ready', async () => {
  const w = await world();
  const a = addSale(w, { at: new Date(w.now.getTime() - 2 * HOUR) });
  await scanNow(w);
  expect((await step(w)) === 'SYNCED', 'the first sale');
  const receipt = await jobOf(w, refOf('CTL', 'RECEIPT', a.receiptId!));
  const b = addSale(w, { receipt: false });
  await scanNow(w);
  const receiptNow = await jobOf(w, refOf('CTL', 'RECEIPT', a.receiptId!));
  const next: any = await w.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  expect(receiptNow.state === 'QUEUED' && next?.kind === 'SALES' && next.ref === refOf('CTL', 'SALES', b.id), `the newer sale before the older receipt (${receipt.state}>${receiptNow.state}, leased ${next?.kind})`);
});

it('step 3: a master of the same name that is not ours is never taken over: a person checks it, Retry links it by its GUID', async () => {
  const w = await world();
  await new Promise((r) => setTimeout(r, 5));
  w.readers.add('v_tally_customers', customer(tid('cust-3'), 'Hotel Green Leaf', new Date()));
  w.tally.holdMaster('LEDGER', 'Hotel Green Leaf');
  await scanNow(w);
  await drain(w);
  const m: any = await jobOf(w, refOf('CTL', 'LEDGER_CUSTOMER', tid('cust-3')));
  const guid = `tally-master-${w.tally.masters[0].masterId}`;
  expect(m.state === 'DLQ' && m.errorCode === 'MASTER_NAME_TAKEN' && m.masterCheck?.seenGuid === guid && w.tally.masters.length === 1, `held for a person, nothing made or changed (${m.state} ${m.errorCode})`);
  await w.actions.retry('CTL', ADMIN as any, m.id);
  await drain(w);
  const after: any = await jobById(w, m.id);
  const link: any = await w.prisma.tallyMasterLink.findFirst({ where: { companyId: 'CTL', ref: refOf('CTL', 'LEDGER_CUSTOMER', tid('cust-3')) } });
  expect(after.state === 'SYNCED' && link?.guid === guid && link.linkedBy === ADMIN.id && w.tally.masters.length === 1, `linked by the person's word to that GUID (${after.state} ${link?.guid})`);
});

it('step 3: a master the app made is linked by its GUID at its read-back', async () => {
  const w = await world();
  await new Promise((r) => setTimeout(r, 5));
  w.readers.add('v_tally_customers', customer(tid('cust-4'), 'Hotel Silver Sand', new Date()));
  await scanNow(w);
  await drain(w);
  const link: any = await w.prisma.tallyMasterLink.findFirst({ where: { companyId: 'CTL', ref: refOf('CTL', 'LEDGER_CUSTOMER', tid('cust-4')) } });
  const made = w.tally.masters.find((x) => x.name === 'Hotel Silver Sand');
  expect(!!made && link?.guid === `tally-master-${made.masterId}` && link.linkedBy === 'system', 'its GUID kept, by the system');
});

it('step 3 (open item 2): set against a bill Tally may lack, the receipt waits for a person; one Tally shows goes; Retry sends it as it is', async () => {
  const w = await world();
  const c = await conn(w);
  const receipt = (id: string, ref: string) => {
    w.readers.add('v_tally_receipts', { company_id: 'CTL', doc_id: id, doc_no: `RCT-${ref}`, customer_id: tid('cust-1'), order_id: null, context: 'COLLECTION', total: 100, at: new Date(w.now.getTime() - HOUR), ready: true, key: '' });
    w.readers.add('v_tally_receipt_allocations', { doc_id: id, allocation_id: tid(`${id}-a`), bill_id: tid(`${id}-b`), ref, amount: 100, bill_order_id: null, bill_opening: true });
    w.readers.add('v_tally_receipt_tenders', { doc_id: id, component_id: tid(`${id}-t`), mode: 'CASH', amount: 100, reference: null, bank_name: null, cheque_date: null });
  };
  receipt(tid('rc-1'), 'OB-0001');
  await scanNow(w);
  const held: any = await jobOf(w, refOf('CTL', 'RECEIPT', tid('rc-1')));
  expect(held.state === 'DLQ' && held.errorCode === 'BILL_NOT_IN_TALLY' && /OB-0001/.test(held.errorText) && !!held.payloadXml, `an opening bill no voucher shows: a person's, the payload kept (${held.state} ${held.errorCode} ${held.errorText})`);
  await w.prisma.tallyVoucherLink.create({ data: { companyId: 'CTL', mode: c.mode, epoch: c.epoch, masterId: BigInt(777001), alterId: BigInt(500), guid: 'g-777001', remoteId: null, ref: null, voucherType: 'Sales (R) Retail', number: 'OB-0002', date: new Date('2026-03-31T00:00:00.000Z'), parsed: { voucherType: 'Sales (R) Retail', number: 'OB-0002', ledgers: [{ ledger: 'Hotel Sea Pearl', amount: -100, party: true, bills: [{ name: 'OB-0002', type: 'New Ref', amount: -100 }] }], stock: [] }, lastReadAt: new Date() } });
  receipt(tid('rc-2'), 'OB-0002');
  await scanNow(w);
  expect((await jobOf(w, refOf('CTL', 'RECEIPT', tid('rc-2')))).state === 'QUEUED', 'a bill a Tally voucher shows: sent');
  await w.actions.retry('CTL', ADMIN as any, held.id);
  await drain(w);
  expect((await jobById(w, held.id)).state === 'SYNCED', 'Retry: sent as it is, once a person checked the bill');
});

it('step 3: the number-gap audit, with no Tally read: a hole the pull has covered is recorded and alerted once; one it has not reached, or behind a lost reply, waits', async () => {
  expect(fyStart('2026-12-02') === '2026-04-01' && fyStart('2027-03-31') === '2026-04-01' && fyStart('2027-04-01') === '2027-04-01', 'a series restarts on 1 April');
  const w = await world();
  await numberingIs(w, 'CTL', 'Automatic');
  const sales = [addSale(w, { receipt: false }), addSale(w, { receipt: false }), addSale(w, { receipt: false }), addSale(w, { receipt: false })];
  await scanNow(w);
  await drain(w);
  const c = await conn(w);
  const type = w.tally.vouchers[0].type;
  const numbers = w.tally.vouchers.map((v) => v.number).join();
  // Tally's 2 is deleted there: the night list no longer shows it
  const two = await w.prisma.tallyVoucherLink.findFirst({ where: { companyId: 'CTL', number: '2' } });
  await w.prisma.tallyVoucherLink.update({ where: { id: two!.id }, data: { deleted: true } });
  const audit = () => w.prisma.$transaction((db: any) => auditNumberGaps(db, c, [type], ist(w.now), null, new Date()));
  await w.prisma.tallyPullCursor.updateMany({ where: { companyId: 'CTL', stream: 'CHANGES' }, data: { position: BigInt(w.tally.alter - 3) } });
  expect((await audit()).length === 0, `the pull has not read that far: nothing audited (${numbers})`);
  await w.prisma.tallyPullCursor.updateMany({ where: { companyId: 'CTL', stream: 'CHANGES' }, data: { position: BigInt(w.tally.alter) } });
  const job = await jobOf(w, refOf('CTL', 'SALES', sales[3].id));
  await w.prisma.tallyJob.update({ where: { id: job.id }, data: { outcomeUnknown: true } });
  expect((await audit()).length === 0, 'one of ours of that type lost its reply: its number may be the hole, so the type waits');
  await w.prisma.tallyJob.update({ where: { id: job.id }, data: { outcomeUnknown: false } });
  const found = await audit();
  expect(found.length === 1 && found[0].fromNo === BigInt(2) && found[0].toNo === BigInt(2) && gapText(found[0]) === `${type} 2`, `the hole: ${found.map(gapText).join()}`);
  expect((await audit()).length === 0 && (await w.prisma.tallyNumberGap.count()) === 1, 'recorded once, never again');
});

it('3-2 one connector version: the hello, a result and an upload carry every key the protocol names; nothing optional for an older connector', async () => {
  const { plainToInstance } = await import('class-transformer');
  const { validate } = await import('class-validator');
  const D = await import('../src/modules/tally/connector/dto/connector.dto');
  // As the global pipe checks a body (main.ts): unknown keys refused
  const fails = async (cls: any, body: any) => (await validate(plainToInstance(cls, body), { whitelist: true, forbidNonWhitelisted: true })).map((e) => e.property);
  const hello: any = { connectorVersion: '0.2.0', instanceId: INSTANCE, previousInstanceId: null, tally: { product: 'FAKE', version: '7.0', trouble: null, circuit: { state: 'CLOSED', since: null }, reachable: true, companies: [] }, journal: { inFlight: null, reportFailing: null, pending: 0, oldestPendingAt: null } };
  expect((await fails(D.HelloDto, hello)).length === 0, 'the full hello passes');
  for (const key of ['instanceId', 'previousInstanceId', 'journal'] as const) {
    const { [key]: _gone, ...rest } = hello;
    expect((await fails(D.HelloDto, rest)).includes(key), `a hello without ${key} is refused`);
  }
  expect((await fails(D.HelloDto, { ...hello, instanceId: 'not-a-uuid' })).includes('instanceId'), 'instanceId must be a UUID');
  expect((await fails(D.HelloDto, { ...hello, previousInstanceId: INSTANCE })).length === 0, 'previousInstanceId: a UUID, or null');
  const tally = (t: any) => ({ ...hello, tally: { ...hello.tally, ...t } });
  const { trouble: _t, ...noTrouble } = hello.tally;
  expect((await fails(D.HelloDto, { ...hello, tally: noTrouble })).includes('tally'), 'tally.trouble is a required key');
  expect((await fails(D.HelloDto, tally({ version: undefined }))).length === 0 && (await fails(D.HelloDto, tally({ version: null }))).length === 0, 'tally.version may be absent or null');
  const trouble = (t: any) => tally({ reachable: false, trouble: t });
  expect((await fails(D.HelloDto, trouble({ code: 'SLOW', seconds: 12, text: 'Slow: 12 s for a list' }))).length === 0, 'SLOW with whole seconds');
  for (const [t, what] of [
    [{ code: 'SLOW', seconds: null, text: 'x' }, 'SLOW without seconds'],
    [{ code: 'SLOW', seconds: 0, text: 'x' }, 'SLOW of 0 s'],
    [{ code: 'SLOW', seconds: 1.5, text: 'x' }, 'SLOW of a part second'],
    [{ code: 'SLOW', seconds: 86_401, text: 'x' }, 'SLOW of over a day'],
    [{ code: 'NOT_RUNNING', seconds: 5, text: 'x' }, 'seconds with NOT_RUNNING'],
    [{ code: 'NOT_ANSWERING', seconds: null, text: '' }, 'an empty text'],
    [{ code: 'NOT_ANSWERING', seconds: null, text: 'x'.repeat(101) }, 'a text over 100'],
    [{ code: 'STOPPED', seconds: null, text: 'x' }, 'a code not listed'],
  ] as const)
    expect((await fails(D.HelloDto, trouble(t))).includes('tally'), `${what} is refused`);
  const failing = { jobId: INSTANCE, step: 'IMPORT', tries: 10, since: '2026-12-06T10:00:00.000Z', status: 503, code: 'SERVICE_UNAVAILABLE' };
  const journal = (r: any) => ({ ...hello, journal: { ...hello.journal, reportFailing: r } });
  expect((await fails(D.HelloDto, journal(failing))).length === 0 && (await fails(D.HelloDto, journal({ ...failing, status: null, code: null }))).length === 0, 'reportFailing: the job, the step, the tries, since, and the last answer or none');
  const { reportFailing: _r, ...noFailing } = hello.journal;
  expect((await fails(D.HelloDto, { ...hello, journal: noFailing })).includes('journal'), 'journal.reportFailing is a required key');
  for (const [r, what] of [
    [{ ...failing, jobId: 'job-1' }, 'a job id that is not a UUID'],
    [{ ...failing, step: 'SEND' }, 'a step not listed'],
    [{ ...failing, tries: 0 }, 'no tries'],
    [{ ...failing, since: 'yesterday' }, 'since that is no instant'],
    [{ ...failing, status: 42 }, 'a status that is no HTTP status'],
    [{ ...failing, code: 'C'.repeat(61) }, 'a code over 60'],
    [(({ status: _s, ...x }) => x)(failing), 'no status key'],
  ] as const)
    expect((await fails(D.HelloDto, journal(r))).includes('journal'), `${what} is refused`);
  const result = { attemptId: 'a-1', step: 'IMPORT', outcome: 'NO_REPLY', company: 'CHOICE TRADING' };
  expect((await fails(D.ResultDto, result)).length === 0, 'a result naming its company passes');
  expect((await fails(D.ResultDto, { ...result, company: undefined })).includes('company') && (await fails(D.ResultDto, { ...result, company: 'x'.repeat(201) })).includes('company'), 'a result without its company, or one over 200, is refused');
  // 3-3: the connector's circuit and its journal's pending step, in the hello and in every counters report; required keys
  const { circuit: _c, ...noCircuit } = hello.tally;
  expect((await fails(D.HelloDto, { ...hello, tally: noCircuit })).includes('tally'), 'tally.circuit is a required key');
  expect((await fails(D.HelloDto, tally({ circuit: { state: 'OPEN', since: '2026-12-06T10:00:00.000Z' } }))).length === 0 && (await fails(D.HelloDto, tally({ circuit: { state: 'HALF_OPEN', since: '2026-12-06T10:00:00.000Z' } }))).length === 0, 'OPEN and HALF_OPEN with their since');
  for (const [c, what] of [
    [{ state: 'BROKEN', since: null }, 'a circuit state not listed'],
    [{ state: 'OPEN', since: 'now' }, 'since that is no instant'],
    [{ state: 'OPEN' }, 'no since key'],
  ] as const)
    expect((await fails(D.HelloDto, tally({ circuit: c }))).includes('tally'), `${what} is refused`);
  const pendingOf = (p: any) => ({ ...hello, journal: { ...hello.journal, ...p } });
  expect((await fails(D.HelloDto, pendingOf({ pending: 1, oldestPendingAt: '2026-12-06T10:00:00.000Z' }))).length === 0, 'one step pending since an instant');
  for (const [p, what] of [
    [{ pending: -1 }, 'a pending below 0'],
    [{ pending: 1.5 }, 'a part pending'],
    [{ pending: 1001 }, 'a pending over 1,000'],
    [{ pending: undefined }, 'no pending'],
    [{ oldestPendingAt: 'today' }, 'an oldest that is no instant'],
    [{ oldestPendingAt: undefined }, 'no oldestPendingAt key'],
  ] as const)
    expect((await fails(D.HelloDto, pendingOf(p))).includes('journal'), `${what} is refused`);
  const counters = { at: '2026-12-06T10:00:00.000Z', companies: [{ companyId: 'CTL', altVchId: 5, altMstId: 2, open: true }], journal: { pending: 0, oldestPendingAt: null }, circuit: { state: 'CLOSED', since: null } };
  expect((await fails(D.CountersDto, counters)).length === 0, 'counters with the journal and the circuit pass');
  for (const key of ['journal', 'circuit'] as const) {
    const { [key]: _gone, ...rest } = counters;
    expect((await fails(D.CountersDto, rest)).includes(key), `counters without ${key} are refused`);
  }
  const upload = { requestId: 'r-1', part: 1, company: 'CHOICE TRADING' };
  expect((await fails(D.UploadDto, upload)).length === 0 && (await fails(D.UploadDto, { ...upload, company: undefined })).includes('company'), 'an upload names its company too');
  // The lease names the connector's process: a missing or bad header is VALIDATION_FAILED, a too-old connector still 426 first
  const w = await world();
  addSale(w, { receipt: false });
  await scanNow(w);
  for (const bad of [undefined, '', 'not-a-uuid']) {
    const e: any = await w.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', bad).then(() => null, (x: any) => x);
    expect(e?.getStatus?.() === 400 && e?.response?.error === 'VALIDATION_FAILED' && /X-Connector-Instance/.test(e?.response?.message ?? ''), `a lease with instance ${JSON.stringify(bad)}: 400 VALIDATION_FAILED (${e?.getStatus?.()} ${e?.response?.error})`);
  }
  const old: any = await w.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.1.0', undefined).then(() => null, (x: any) => x);
  expect(old?.getStatus?.() === 426 && old?.response?.error === 'CONNECTOR_TOO_OLD', `an old connector with no instance: 426 CONNECTOR_TOO_OLD, told to update (${old?.getStatus?.()})`);
  expect(!!(await w.connector.lease(CONNECTOR, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE)), 'with it: leased');
});

it('3-2 EXCEPTIONS apart from ERRORS: a data exception is never success and never a plain refusal', async () => {
  const exc = readImportReply("<RESPONSE><CREATED>0</CREATED><ALTERED>0</ALTERED><ERRORS>0</ERRORS><EXCEPTIONS>1</EXCEPTIONS><LINEERROR>Voucher date is missing for: 'Receipt' voucher</LINEERROR></RESPONSE>") as any;
  expect(!exc.ok && exc.code === 'TALLY_EXCEPTION' && exc.exceptions === 1 && /data exception/.test(exc.text), `EXCEPTIONS 1 with a line: TALLY_EXCEPTION (${JSON.stringify(exc)})`);
  const silent = readImportReply('<RESPONSE><EXCEPTIONS>1</EXCEPTIONS></RESPONSE>') as any;
  expect(!silent.ok && silent.code === 'TALLY_EXCEPTION' && silent.exceptions === 1, 'EXCEPTIONS 1 alone (F3): TALLY_EXCEPTION');
  const both = readImportReply('<RESPONSE><CREATED>1</CREATED><ERRORS>0</ERRORS><EXCEPTIONS>1</EXCEPTIONS><LASTVCHID>9</LASTVCHID></RESPONSE>') as any;
  expect(!both.ok && both.code === 'TALLY_EXCEPTION', 'CREATED 1 with EXCEPTIONS 1: not success');
  const err = readImportReply('<RESPONSE><CREATED>0</CREATED><ERRORS>1</ERRORS><EXCEPTIONS>0</EXCEPTIONS><LINEERROR>Ledger X does not exist</LINEERROR></RESPONSE>') as any;
  expect(!err.ok && err.code !== 'TALLY_EXCEPTION' && err.exceptions === 0, `ERRORS 1: a refusal as before (${err.code})`);
  const ok = readImportReply('<RESPONSE><CREATED>1</CREATED><ERRORS>0</ERRORS><EXCEPTIONS>0</EXCEPTIONS><LASTVCHID>9</LASTVCHID></RESPONSE>') as any;
  expect(ok.ok && ok.exceptions === 0, 'CREATED 1, EXCEPTIONS 0: success, no exceptions');
});

it('4-4 a voucher typed in Tally: the direct-entry form is built, Alter and Cancel with the fields (proved by T0), Delete without', async () => {
  const built = '<VOUCHER REMOTEID="choice-erp:CTL:SALES:x" VCHTYPE="Sales (R) Retail" ACTION="Alter"><DATE>20261206</DATE><NARRATION>n</NARRATION></VOUCHER>';
  const alter = V.directEntryFor('ALTER', built, 'Sales (R) Retail', 'T/9', '2026-12-06');
  expect(alter.action === 'Alter' && alter.xml === '<VOUCHER DATE="6-Dec-2026" TAGNAME="Voucher Number" TAGVALUE="T/9" VCHTYPE="Sales (R) Retail" ACTION="Alter"><DATE>20261206</DATE><NARRATION>n</NARRATION></VOUCHER>', `an Alter: named by type, number and date, the built fields inside (${alter.xml})`);
  expect(!alter.xml.includes('REMOTEID'), 'never our reference: Tally would take it for a new voucher');
  const cancel = V.directEntryFor('CANCEL', built, 'Sales (R) Retail', 'T/9', '2026-12-06');
  expect(cancel.action === 'Cancel' && cancel.xml === '<VOUCHER DATE="6-Dec-2026" TAGNAME="Voucher Number" TAGVALUE="T/9" VCHTYPE="Sales (R) Retail" ACTION="Cancel"><DATE>20261206</DATE><NARRATION>n</NARRATION></VOUCHER>', `a Cancel: the fields too, as T0 proved (an empty one is refused) (${cancel.xml})`);
  expect(V.PROVED_DIRECT_ACTIONS.join() === 'Alter,Cancel,Delete' && alter.proved && cancel.proved, 'Alter, Cancel and Delete are proved');
  expect(V.isDirectEntry(alter.xml) && V.isDirectEntry(cancel.xml) && !V.isDirectEntry(built) && !V.isDirectEntry('') && !V.isDirectEntry(null), 'isDirectEntry tells the form from ours');
  const throws = (f: () => unknown) => { try { f(); return false; } catch { return true; } };
  expect(throws(() => V.directEntryVoucher('Cancel', 'Receipt', '7', '2026-12-02')) && throws(() => V.directEntryVoucher('Alter', 'Receipt', '7', '2026-12-02', ' ')), 'an Alter or Cancel with no fields is never written');
  expect(V.directEntryVoucher('Delete', 'Receipt', '7', '2026-12-02') === '<VOUCHER DATE="2-Dec-2026" TAGNAME="Voucher Number" TAGVALUE="7" VCHTYPE="Receipt" ACTION="Delete"></VOUCHER>' && throws(() => V.directEntryVoucher('Delete', 'Receipt', '7', '2026-12-02', '<X/>')), 'a Delete: no fields');
  expect(throws(() => V.directEntryVoucher('Alter', 'Receipt', '', '2026-12-02', '<X/>')) && throws(() => V.directEntryVoucher('Alter', 'Receipt', '7', '2-Dec-2026', '<X/>')), 'named by its number and a YYYY-MM-DD date');
});

it('4-4 the opening-bills answer read: name, party ledger, date and what is left; a bill with no party or no amount left out; dates and signs as Tally writes them', async () => {
  // A masked, made-up answer in the shape the local TallyPrime gave (7 Dec 2026): no real names
  const xml =
    '<ENVELOPE><HEADER><VERSION>1</VERSION><STATUS>1</STATUS></HEADER><BODY><DESC><STATICVARIABLES><SVCURRENTCOMPANY>MASKED COMPANY</SVCURRENTCOMPANY></STATICVARIABLES></DESC><DATA><COLLECTION>' +
    '<BILL NAME="OB/0001"><NAME>OB/0001</NAME><PARENT>Masked Party A</PARENT><BILLDATE>20250331</BILLDATE><CLOSINGBALANCE>-1500.50</CLOSINGBALANCE></BILL>' +
    '<BILL NAME="SB-77"><NAME>SB-77</NAME><PARENT>Masked Supplier &amp; Sons</PARENT><BILLDATE>1-Apr-25</BILLDATE><CLOSINGBALANCE>2,000.00</CLOSINGBALANCE></BILL>' +
    '<BILL NAME="OB/0002"><NAME>OB/0002</NAME><PARENT>Masked Party A</PARENT><BILLDATE></BILLDATE><CLOSINGBALANCE>300.00 Dr</CLOSINGBALANCE></BILL>' +
    '<BILL NAME="NO-PARTY"><NAME>NO-PARTY</NAME><BILLDATE>20250331</BILLDATE><CLOSINGBALANCE>-1.00</CLOSINGBALANCE></BILL>' +
    '<BILL NAME="NO-AMOUNT"><NAME>NO-AMOUNT</NAME><PARENT>Masked Party A</PARENT><CLOSINGBALANCE></CLOSINGBALANCE></BILL>' +
    '</COLLECTION></DATA></BODY></ENVELOPE>';
  const read = readOpenBills(xml);
  expect(read.problem === null && read.company === 'MASKED COMPANY' && read.skipped === 2 && read.bills.length === 3, `three bills, two left out (${read.bills.length} ${read.skipped} ${read.problem})`);
  const [a, s, b] = read.bills;
  expect(a.name === 'OB/0001' && a.ledger === 'Masked Party A' && a.billDate === '2025-03-31' && a.closing === -1500.5, `a customer's bill, debit negative (${JSON.stringify(a)})`);
  expect(s.ledger === 'Masked Supplier & Sons' && s.billDate === '2025-04-01' && s.closing === 2000, `a supplier's bill, its date in words, a comma in the amount (${JSON.stringify(s)})`);
  expect(b.billDate === null && b.closing === -300, `no date: none guessed; "Dr" after it is a debit (${JSON.stringify(b)})`);
  expect(billDateOf('20250230') === null && billDateOf('31-Mar-2025') === '2025-03-31' && billDateOf('5-Apr-25') === '2025-04-05' && billDateOf('x') === null, 'dates: no impossible day, both years');
  expect(billClosingOf('1,000.00 Cr') === 1000 && billClosingOf('-12.50') === -12.5 && billClosingOf('') === null && billClosingOf('Dr') === null, 'amounts: Cr positive, two decimals, none when no figure');
  expect(readOpenBills('<ENVELOPE><BODY><DATA><LINEERROR>Could not find Company</LINEERROR></DATA></BODY></ENVELOPE>').problem !== null, "Tally's error is a problem, never an empty list");
  // One part's bills, each (ledger, name) once (the last wins); the Agst Ref bills of a held payload
  const twice = Bills44.uniqueBills([{ ledger: 'L', name: 'N', billDate: null, closing: 1 }, { ledger: 'L', name: 'N', billDate: null, closing: 2 }, { ledger: 'M', name: 'N', billDate: null, closing: 3 }]);
  expect(twice.length === 2 && twice.find((x) => x.ledger === 'L')!.closing === 2, 'a bill twice in a part is written once');
  const payload =
    '<VOUCHER VCHTYPE="Receipt"><LEDGERENTRIES.LIST><LEDGERNAME>Masked Party A</LEDGERNAME><ISDEEMEDPOSITIVE>No</ISDEEMEDPOSITIVE><AMOUNT>100.00</AMOUNT>' +
    '<BILLALLOCATIONS.LIST><NAME>OB/0001</NAME><BILLTYPE>Agst Ref</BILLTYPE><AMOUNT>60.00</AMOUNT></BILLALLOCATIONS.LIST><BILLALLOCATIONS.LIST><NAME>ADV-1</NAME><BILLTYPE>Advance</BILLTYPE><AMOUNT>40.00</AMOUNT></BILLALLOCATIONS.LIST></LEDGERENTRIES.LIST>' +
    '<LEDGERENTRIES.LIST><LEDGERNAME>Cash</LEDGERNAME><ISDEEMEDPOSITIVE>Yes</ISDEEMEDPOSITIVE><AMOUNT>-100.00</AMOUNT></LEDGERENTRIES.LIST></VOUCHER>';
  const agst = Bills44.agstBillsOfPayload(payload);
  expect(agst.length === 1 && agst[0].ledger === 'Masked Party A' && agst[0].name === 'OB/0001', `only Agst Ref bills, with their ledger (${JSON.stringify(agst)})`);
  expect(Bills44.agstBillsOfPayload('').length === 0 && Bills44.agstBillsOfPayload('<not xml').length === 0, 'no payload: none');
});

it('4-4 look again, the pure parts: a hole\'s numbers as Tally writes them (zero-filled, at most 1000), what a look found, in words', async () => {
  const g = { voucherType: 'Sales (R) Retail', fy: 2026, pattern: 'CW-#/26-27', fromNo: BigInt(5), toNo: BigInt(7), padTo: 5 };
  expect(Gaps44.holeNumbers(g).join() === 'CW-00005/26-27,CW-00006/26-27,CW-00007/26-27', `zero-filled (${Gaps44.holeNumbers(g).join()})`);
  expect(Gaps44.holeNumbers({ ...g, pattern: 'RCT-#', padTo: null }).join() === 'RCT-5,RCT-6,RCT-7', 'not filled');
  expect(Gaps44.holeNumbers({ ...g, fromNo: BigInt(1), toNo: BigInt(5000) }).length === Gaps44.LOOK_AT_MOST, 'a wide hole: the first 1000 numbers');
  expect(Gaps44.lookAgainResultOf(g, 3) === 'FILLED' && Gaps44.lookAgainResultOf(g, 1) === 'PARTLY_FILLED' && Gaps44.lookAgainResultOf(g, 0) === 'STILL_MISSING', 'all, some, none');
  expect(Gaps44.lookAgainResultOf({ fromNo: BigInt(1), toNo: BigInt(5000) }, 1000) === 'PARTLY_FILLED', 'a hole wider than what is looked at is never called filled');
  expect(gapText(g) === 'Sales (R) Retail CW-00005/26-27 to CW-00007/26-27' && gapText({ ...g, padTo: null, fromNo: BigInt(9), toNo: BigInt(9) }) === 'Sales (R) Retail CW-9/26-27', 'in words, as the series writes it');
  expect(/found in Tally now, the gap is closed/.test(Gaps44.lookAgainText(g, 'FILLED', 3)) && /2 of the numbers found/.test(Gaps44.lookAgainText(g, 'PARTLY_FILLED', 2)) && /still not found/.test(Gaps44.lookAgainText(g, 'STILL_MISSING', 0)), 'each result in words');
  expect(Gaps44.LOOK_AGAIN_CHUNK === 100, 'a move re-audits at most one 100-row chunk');
});

// ---------------------------------------------------------------------------
// One invoice per godown: an order with goods from several godowns has an invoice for each, each its own sale here
// ---------------------------------------------------------------------------

/** One part of an order as order-sales and compliance show it: its own lines' totals, freight, discount and the round-off it was given. */
interface Part { godown: string; qty: number; freight: number; discount: number; roundOff: number }
/** 7 x 52.50 from Chackai, 3 from World Market: 461.48 and 197.48, so 658.96, 659 to pay: 461 and 198. World Market's goes up by 0.52. */
const PARTS: Part[] = [{ godown: 'gdn-chk', qty: 7, freight: 70, discount: 7, roundOff: -0.48 }, { godown: 'gdn-wm', qty: 3, freight: 30, discount: 3.3, roundOff: 0.52 }];
/** The sale rows, lines and compliance documents of one order with an invoice per godown; the first invoice's id is the order's. */
function partRows(company: string, no: number, when: Date, parts = PARTS) {
  const order = tid(`order-${no}`);
  return parts.map((p, k) => {
    const l = lineAmounts(p.qty, 52.5, 5, false);
    const t = orderTotals([l], p.freight, p.discount);
    const id = k ? tid(`order-${no}-${k + 1}`) : order;
    const docNo = `CR-${String(no + k).padStart(5, '0')}/26-27`;
    return {
      id, docNo, total: Math.round((t.grandTotal - t.roundOff + p.roundOff) * 100) / 100, ref: refOf(company, 'SALES', id),
      head: {
        company_id: company, doc_id: id, order_no: `SO-${no}`, doc_no: docNo, at: when, invoice_date: ist(when), ready: true, cancelled: false, revoked_at: null, status: 'COMPLETED_COUNTER', released_at: when, channel: 'RETAIL',
        series_prefix: 'CR', price_level: 'CASH_AND_CARRY', customer_id: tid('cust-1'), customer_name: 'Hotel Sea Pearl', customer_gstin: null, sister_company: null, place_of_supply: '32', is_inter_state: false, delivery_required: false,
        credit_amount: 0, subtotal: t.subtotal, cgst_amount: t.cgstAmount, sgst_amount: t.sgstAmount, igst_amount: 0, extra_charges: p.freight, discount_amount: p.discount, round_off: p.roundOff,
        grand_total: Math.round((t.grandTotal - t.roundOff + p.roundOff) * 100) / 100, due_date: null, order_id: order, part_no: k + 1, part_count: parts.length, godown_id: tid(p.godown),
      } as any,
      line: { company_id: company, doc_id: id, order_id: order, line_id: tid(`${id}-1`), item_id: tid('item-1'), sku: null, item_name: 'Sugar 1kg', uom: 'Kg', hsn_code: '1701', godown_id: tid(p.godown), requested_qty: p.qty, verified_qty: p.qty, unit_price: 52.5, gst_rate: 5, taxable_amount: l.taxableAmount, cgst_amount: l.cgstAmount, sgst_amount: l.sgstAmount, igst_amount: 0, line_total: l.lineTotal } as any,
      document: { company_id: company, order_id: order, doc_id: id, part_no: k + 1, document_id: tid(`doc-${id}`), doc_no: docNo, series_key: 'CR', fy: '26-27', series_no: no + k, invoice_date: ist(when), invoiced_at: when, einvoice_status: 'NOT_APPLICABLE', irn: null, ack_no: null, ack_date: null, signed_qr: null, is_sandbox: false, cancelled_at: null, key: '||' } as any,
    };
  });
}
/** That order in the owners' views, with a counter receipt for the whole of it, as order-sales takes it: one, naming the order. */
function addParts(w: World, no: number, parts = PARTS) {
  const when = new Date(w.now.getTime() - HOUR);
  const rows = partRows('CTL', no, when, parts);
  // Every row of the order goes in last first: nothing may lean on the order the owner's rows come in
  for (const r of [...rows].reverse()) {
    w.readers.add('v_tally_sales', r.head);
    w.readers.add('v_tally_sales_lines', r.line);
    w.readers.add('v_tally_invoice_documents', r.document);
  }
  const receiptId = tid(`rct-order-${no}`);
  const total = rows.reduce((s, r) => s + r.total, 0);
  w.readers.add('v_tally_receipts', { company_id: 'CTL', doc_id: receiptId, doc_no: `RCT-${no}`, customer_id: tid('cust-1'), order_id: rows[0].id, context: 'COUNTER', total, at: when, ready: true, key: '' });
  w.readers.add('v_tally_receipt_tenders', { doc_id: receiptId, component_id: tid(`${receiptId}-1`), mode: 'CASH', amount: total, reference: null, bank_name: null, cheque_date: null });
  return { rows, orderId: rows[0].id, receiptRef: refOf('CTL', 'RECEIPT', receiptId), receiptId, total };
}
const partyBills = (xml: string) => parseVoucher(xml).ledgers.find((l) => l.party)!.bills.map((x) => `${x.type} ${x.name} ${x.amount}`).join();

it('one invoice per godown: two vouchers, each with its own lines, freight, discount, round-off (beyond 0.50 too) and bill; the receipt set against both, after both; an IRN and e-Way Bill land on their own', async () => {
  const w = await world();
  const { rows: [chk, wm], receiptRef, total } = addParts(w, 71);
  expect(chk.total === 461 && wm.total === 198 && total === 659, `the example adds up (${chk.total} + ${wm.total})`);
  await scanNow(w);
  const [a, b] = [await jobOf(w, chk.ref), await jobOf(w, wm.ref)];
  expect(!!a && !!b && a.id !== b.id && a.docNo === chk.docNo && b.docNo === wm.docNo, 'a sale voucher for each invoice, with its own number');
  const read = (xml: string) => {
    const p = parseVoucher(xml);
    const led = (n: string) => p.ledgers.find((l) => l.ledger === n)?.amount ?? 0;
    return [p.number, p.stock.map((x) => `${x.item} ${x.qty} ${x.amount}`).join(), led('CGST'), led('SGST'), led('CARRIAGE OUTWARDS'), led('Trade Discount'), led('ROUNDED OFF'), partyBills(xml), balanced(xml)].join(' | ');
  };
  // Goods 367.50 + 9.19 + 9.19 = 385.88, freight 70 + 6.30 + 6.30, less 7: 461.48. Goods 157.50 + 3.94 + 3.94 = 165.38, freight 30 + 2.70 + 2.70, less 3.30: 197.48
  expect(read(a.payloadXml) === `${chk.docNo} | Sugar 1kg -7 367.5 | 15.49 | 15.49 | 70 | -7 | -0.48 | New Ref ${chk.docNo} -461 | true`, `Chackai's: ${read(a.payloadXml)}`);
  expect(read(b.payloadXml) === `${wm.docNo} | WM-Sugar 1kg -3 157.5 | 6.64 | 6.64 | 30 | -3.3 | 0.52 | New Ref ${wm.docNo} -198 | true`, `World Market's: ${read(b.payloadXml)}`);
  expect(a.payloadXml.includes(`REMOTEID="${chk.ref}"`) && b.payloadXml.includes(`REMOTEID="${wm.ref}"`), 'each under its own ERP reference');
  let r = await jobOf(w, receiptRef);
  expect(partyBills(r.payloadXml) === `Agst Ref ${chk.docNo} 461,Agst Ref ${wm.docNo} 198` && balanced(r.payloadXml), `one receipt, set against each bill (${partyBills(r.payloadXml)})`);
  expect(r.state === 'HELD' && r.dependsOn.includes(a.id) && r.dependsOn.includes(b.id), 'held behind both sales');
  // One of the two in Tally is not enough
  for (let i = 0; i < 20 && (await jobOf(w, chk.ref)).state !== 'SYNCED'; i++) await step(w);
  await scanNow(w);
  r = await jobOf(w, receiptRef);
  expect((await jobOf(w, chk.ref)).state === 'SYNCED' && (await jobOf(w, wm.ref)).state !== 'SYNCED' && r.state === 'HELD' && r.heldReason?.includes(wm.docNo), `the first in Tally: the receipt still waits for the second (${r.heldReason})`);
  await drain(w);
  expect((await jobOf(w, wm.ref)).state === 'SYNCED' && (await jobOf(w, receiptRef)).state === 'SYNCED', 'then the receipt goes');
  // The second invoice's IRN and e-Way Bill come: its voucher is altered, the first one's is not touched
  Object.assign(w.readers.views.get('v_tally_invoice_documents')!.find((d) => d.doc_id === wm.id)!, { einvoice_status: 'GENERATED', irn: 'IRN-WM', ack_no: '112010000000002', key: '222|KL01W2|IRN-WM' });
  w.readers.add('v_tally_eway_bills', { company_id: 'CTL', order_id: chk.id, doc_id: wm.id, part_no: 2, doc_type: 'INV', status: 'ACTIVE', ewb_no: '222', generated_at: new Date(), vehicle_no: 'KL01W2', distance_km: 5, valid_upto: null, is_sandbox: false });
  await scanNow(w);
  const alter = await jobOf(w, wm.ref);
  expect(alter.action === 'ALTER' && alter.payloadXml.includes('<IRN>IRN-WM</IRN>') && alter.payloadXml.includes('<BILLNUMBER>222</BILLNUMBER>') && partyBills(alter.payloadXml) === `New Ref ${wm.docNo} -198`, 'the second: one alteration with its IRN and e-Way Bill, its amounts as before');
  expect((await jobsOf(w, chk.ref)).length === 1, 'the first: nothing');
  await scanNow(w);
  expect((await jobsOf(w, wm.ref)).length === 2 && (await jobsOf(w, receiptRef)).length === 1, 'scanned again: nothing new');
});

it('one invoice per godown: an event names the order and every invoice of it is queued, or cancelled, at once; an order with one invoice asks its owner nothing more', async () => {
  const w = await world();
  const { rows, orderId } = addParts(w, 81);
  const one = addSale(w, { no: 90, receipt: false });
  const asked: string[] = [];
  const query = w.readers.query.bind(w.readers);
  w.readers.query = (owner: string, sql: string, params?: unknown[]) => (asked.push(sql), query(owner, sql, params));
  expect((await w.scan.queueNow('CTL', 'SALES', [one.id])) === 1 && !asked.some((q) => /v_tally_sales WHERE company_id = \$1 AND order_id/.test(q)), 'one invoice: the statements it always asked');
  expect((await w.scan.queueNow('CTL', 'SALES', [orderId])) >= 2, 'the event of the order');
  const jobs = await Promise.all(rows.map((r) => jobOf(w, r.ref)));
  expect(jobs.every((j) => j?.action === 'CREATE') && jobs[0].seq < jobs[1].seq, 'both invoices queued, the first one first');
  for (const r of w.readers.views.get('v_tally_sales')!) if (r.order_id === orderId) r.cancelled = true;
  await w.scan.queueNow('CTL', 'SALES', [orderId]);
  const after = await Promise.all(rows.map((r) => jobOf(w, r.ref)));
  expect(after.every((j) => j.state === 'WITHDRAWN'), `the order cancelled: both withdrawn (${after.map((j) => j.state).join()})`);
});

it('one invoice per godown: the round-off is the invoice\'s own within a rupee, everything else is still checked; an only invoice is checked, and written, as before', async () => {
  const b = book();
  const [, wm] = partRows('CTL', 71, at);
  const doc = (h: Record<string, unknown> = {}) => ({ h: { ...wm.head, ...h }, lines: [wm.line], document: wm.document, eway: null }) as any;
  expect(balanced(V.salesVoucher(b, doc()).xml), 'as given: built');
  await throws(() => V.salesVoucher(b, doc({ part_no: 1, part_count: 1 })), 'AMOUNT_MISMATCH', 'the same figures on an only invoice: a round-off past 0.50 is refused as before');
  await throws(() => V.salesVoucher(b, doc({ grand_total: 199 })), 'AMOUNT_MISMATCH', 'a total that is not its lines, freight, discount and round-off');
  await throws(() => V.salesVoucher(b, doc({ round_off: 1.52, grand_total: 199 })), 'AMOUNT_MISMATCH', 'a round-off of more than a rupee, though it adds up');
  await throws(() => V.salesVoucher(b, doc({ round_off: 0.12, grand_total: 197.6 })), 'AMOUNT_MISMATCH', 'a total that is not whole rupees');
  await throws(() => V.salesVoucher(b, doc({ subtotal: wm.head.subtotal + 1 })), 'AMOUNT_MISMATCH', 'a subtotal that is not its lines');
  await throws(() => V.salesVoucher(b, { ...doc(), lines: [] }), 'AMOUNT_MISMATCH', 'its lines missing');
  // The new columns on an order with one invoice change no byte
  const plain = salesDoc(b, { extra_charges: 150, discount_amount: 40 });
  const said = { ...plain, h: { ...plain.h, order_id: plain.h.doc_id, part_no: 1, part_count: 1, godown_id: null } };
  expect(JSON.stringify(V.salesVoucher(b, said)) === JSON.stringify(V.salesVoucher(b, plain)), 'one invoice: the same voucher with the new columns and without');
  // Not numbered yet: told apart by which invoice of the order each is
  expect(V.saleName({ ...wm.head, doc_no: null }) === 'SO-71, invoice 2 of 2' && V.saleName({ ...plain.h, doc_no: null }) === 'SO-1' && V.saleName(wm.head) === wm.docNo, 'its name until it has a number');
});

it('one invoice per godown: a receipt fills the invoices in part order, the last takes the rest; allocations name their own invoice; it waits while one is missing', async () => {
  const b = book();
  const [chk, wm] = partRows('CTL', 71, at);
  const receipt = (total: number, extra: Record<string, unknown> = {}) => ({
    h: { company_id: 'CTL', doc_id: tid('r1'), doc_no: 'RCT-1', customer_id: tid('cust-1'), order_id: chk.id, context: 'COUNTER', total, at, ready: true, key: '' },
    allocations: [], tenders: [{ doc_id: tid('r1'), component_id: tid('c'), mode: 'CASH', amount: total, reference: null, bank_name: null, cheque_date: null }], order: chk.head, parts: [chk.head, wm.head], ...extra,
  }) as any;
  for (const [total, bills] of [
    [659, `Agst Ref ${chk.docNo} 461,Agst Ref ${wm.docNo} 198`],
    [500.5, `Agst Ref ${chk.docNo} 461,Agst Ref ${wm.docNo} 39.5`],
    [461, `Agst Ref ${chk.docNo} 461`],
    [100, `Agst Ref ${chk.docNo} 100`],
    [700, `Agst Ref ${chk.docNo} 461,Agst Ref ${wm.docNo} 239`],
  ] as const) {
    const v = V.receiptVoucher(b, receipt(total));
    expect(partyBills(v.xml) === bills && balanced(v.xml) && v.parents.join() === [chk.ref, wm.ref].join(), `₹${total}: ${partyBills(v.xml)}`);
    expect(v.agstBills?.map((x) => `${x.name} ${x.parent} ${x.opening}`).join() === bills.split(',').map((x) => (x.includes(chk.docNo) ? `${chk.docNo} ${chk.ref} false` : `${wm.docNo} ${wm.ref} false`)).join(), `₹${total}: each bill with the sale that makes it`);
  }
  const both = V.billParents('CTL', { kind: 'RECEIPT', doc: receipt(659) });
  expect([...both].join('|') === `${chk.ref},invoice 1 of 2 of SO-71|${wm.ref},invoice 2 of 2 of SO-71`, `both bills are looked up (${[...both].join('|')})`);
  // Named as Tally holds each; one not renamed yet and the whole receipt waits
  const named = V.receiptVoucher({ ...b, bills: new Map([[chk.ref, { name: '7/26-27', label: 'x' }], [wm.ref, { name: '8/26-27', label: 'y' }]]) }, receipt(659));
  expect(partyBills(named.xml) === 'Agst Ref 7/26-27 461,Agst Ref 8/26-27 198', 'each by the name Tally holds');
  const waits = (d: any, bk = b) => { try { V.receiptVoucher(bk, d); return 'built'; } catch (e) { return e instanceof TallyWait ? e.message : `${e}`; } };
  expect(waits(receipt(659), { ...b, bills: new Map([[chk.ref, { name: '7/26-27', label: 'x' }], [wm.ref, { name: null, label: 'invoice 2 of 2 of SO-71' }]]) }).includes('invoice 2 of 2 of SO-71'), 'the second bill not renamed yet: it waits');
  expect(waits(receipt(659, { parts: undefined })) === 'Waits for the invoice of SO-71' && waits(receipt(659, { parts: [chk.head, { ...wm.head, ready: false }] })) === 'Waits for the invoice of SO-71', 'an invoice not there, or not ready: it waits, never all against the first');
  // Allocations: each bill's own sale, by bill_doc_id; from an owner that does not say it, the order's first
  const alloc = (id: string, ref: string, amount: number, bill_doc_id?: string | null) => ({ doc_id: tid('r1'), allocation_id: tid(id), bill_id: tid(`b-${id}`), ref, amount, bill_order_id: chk.id, bill_opening: false, bill_doc_id });
  const allocated = receipt(300, { allocations: [alloc('a1', wm.docNo, 198, wm.id), alloc('a2', chk.docNo, 102, chk.id)] });
  const v = V.receiptVoucher(b, allocated);
  expect(partyBills(v.xml) === `Agst Ref ${wm.docNo} 198,Agst Ref ${chk.docNo} 102` && v.agstBills?.map((x) => x.parent).join() === [wm.ref, chk.ref].join(), `as allocated (${partyBills(v.xml)})`);
  expect([...V.billParents('CTL', { kind: 'RECEIPT', doc: allocated }).keys()].join() === [wm.ref, chk.ref].join() && [...v.parents].sort().join() === [chk.ref, wm.ref].sort().join(), 'after both sales');
  // A later collection names no order, only the second invoice's bill
  const later = receipt(198, { order: null, parts: undefined, allocations: [alloc('a1', wm.docNo, 198, wm.id)] });
  later.h.order_id = null;
  expect(V.receiptVoucher(b, later).parents.join() === wm.ref, 'a collection on the second invoice: after that sale only');
  expect(V.receiptVoucher(b, { ...later, allocations: [alloc('a1', chk.docNo, 198)] }).parents.join() === chk.ref, 'no bill_doc_id: the order\'s id, as before');
});

it('one invoice per godown: a credit note against the second invoice follows that sale, its bill and its date; one that does not say which is against the first', async () => {
  const w = await world();
  const { rows: [chk, wm] } = addParts(w, 71);
  const base = creditNote(book(), { qty: 1, onAccount: 0 });
  const add = (id: string, extra: Record<string, unknown>, bill: { ref: string; bill_doc_id?: string }) => {
    w.readers.add('v_tally_credit_notes', { ...base.h, doc_id: tid(id), doc_no: null, series_no: null, fy: null, order_id: chk.id, ...extra });
    w.readers.add('v_tally_credit_note_lines', { ...base.lines[0], doc_id: tid(id), line_id: tid(`${id}-1`), godown_id: tid('gdn-wm') });
    w.readers.add('v_tally_credit_note_allocations', { doc_id: tid(id), allocation_id: tid(`${id}-a`), bill_id: tid(`bill-${bill.ref}`), amount: base.h.total, source: 'ISSUE', created_at: at, bill_order_id: chk.id, ...bill });
  };
  // A day later, so a date taken from the wrong invoice is seen
  Object.assign(w.readers.views.get('v_tally_sales')!.find((r) => r.doc_id === wm.id)!, { invoice_date: '2026-12-02' });
  Object.assign(w.readers.views.get('v_tally_sales')!.find((r) => r.doc_id === chk.id)!, { invoice_date: '2026-12-01' });
  add('cn-wm', { invoice_doc_id: wm.id, invoice_no: wm.docNo }, { ref: wm.docNo, bill_doc_id: wm.id });
  add('cn-old', { invoice_no: chk.docNo }, { ref: chk.docNo });
  const ids = [tid('cn-wm'), tid('cn-old')];
  const b = book('CTL', { numbering: numberedBy('CTL', 'TALLY') });
  const docs = await w.owners.loadDocs(b, 'CREDIT_NOTE', await w.owners.headersByIds('CREDIT_NOTE', 'CTL', ids));
  const [second, first] = ids.map((id) => ({ d: docs.get(id)!, v: V.creditNoteVoucher(b, docs.get(id)!.doc as any) }));
  expect((second.d.doc as any).order?.doc_id === wm.id && second.v.parents.join() === wm.ref && second.v.parentLabels[wm.ref] === wm.docNo, 'after the second invoice\'s sale, and only that');
  expect(partyBills(second.v.xml) === `Agst Ref ${wm.docNo} ${base.h.total}` && second.v.xml.includes(`<REFERENCE>${wm.docNo}</REFERENCE><REFERENCEDATE>20261202</REFERENCEDATE>`), `its bill, number and date (${partyBills(second.v.xml)})`);
  expect([...V.billParents('CTL', second.d).keys()].join() === wm.ref, 'its bill is looked up by that sale');
  expect((first.d.doc as any).order?.doc_id === chk.id && first.v.parents.join() === chk.ref && first.v.xml.includes('<REFERENCEDATE>20261201</REFERENCEDATE>'), 'no invoice named: the order\'s first');
  // In the queue: held behind the second sale, never the first
  Object.assign(w.readers.views.get('v_tally_credit_notes')!.find((n) => n.doc_id === tid('cn-wm'))!, { doc_no: 'CTL/CN-282/26-27', series_no: 282, fy: '26-27' });
  w.readers.set('v_tally_credit_notes', w.readers.views.get('v_tally_credit_notes')!.filter((n) => n.doc_id === tid('cn-wm')));
  await scanNow(w);
  const [note, chkJob, wmJob] = await Promise.all([jobOf(w, refOf('CTL', 'CREDIT_NOTE', tid('cn-wm'))), jobOf(w, chk.ref), jobOf(w, wm.ref)]);
  expect(note?.state === 'HELD' && note.dependsOn.includes(wmJob.id) && !note.dependsOn.includes(chkJob.id), `the note waits for its own invoice (${note?.state} ${note?.heldReason})`);
});

it('one invoice per godown: the credit note that finishes one of several invoices takes what is left of it, a round-off within a rupee; against an only invoice it is refused as before', async () => {
  const b = book();
  const [, wm] = partRows('CTL', 71, at);
  // 124.38 of goods at 5%: 124.38 + 3.11 + 3.11 = 130.60, invoiced at 130. The nearest rupee is 131, a rupee more than the invoice
  const l = lineAmounts(1, 124.38, 5, false);
  const note = (order: any, h: Record<string, unknown> = {}) => {
    const n = creditNote(b, { qty: 1, onAccount: 0 });
    Object.assign(n.lines[0], { rate: 124.38, taxable_amount: l.taxableAmount, cgst_amount: l.cgstAmount, sgst_amount: l.sgstAmount, line_total: l.lineTotal });
    Object.assign(n.h, { order_id: wm.head.order_id, invoice_doc_id: wm.id, invoice_no: wm.docNo, subtotal: l.taxableAmount, cgst_amount: l.cgstAmount, sgst_amount: l.sgstAmount, round_off: -0.6, total: 130 }, h);
    n.allocations = [{ doc_id: tid('cn-1'), allocation_id: tid('ca1'), bill_id: tid('b1'), ref: wm.docNo, bill_order_id: wm.head.order_id, bill_doc_id: wm.id, amount: n.h.total }];
    return { ...n, order };
  };
  expect(l.lineTotal === 130.6 && orderTotals([l]).grandTotal === 131, `the example: ${l.lineTotal}`);
  const v = V.creditNoteVoucher(b, note(wm.head));
  const p = parseVoucher(v.xml);
  const led = (n: string) => p.ledgers.find((x) => x.ledger === n)?.amount;
  expect(balanced(v.xml) && p.ledgers.find((x) => x.party)!.amount === 130 && led('CGST') === -3.11 && led('SGST') === -3.11 && led('ROUNDED OFF') === 0.6 && p.stock[0].amount === -124.38, `130 with 0.60 rounded off (${JSON.stringify(p.ledgers.map((x) => [x.ledger, x.amount]))})`);
  expect(partyBills(v.xml) === `Agst Ref ${wm.docNo} 130` && v.parents.join() === wm.ref, 'the whole of what was left of that invoice\'s bill');
  expect(balanced(V.creditNoteVoucher(b, note(wm.head, { round_off: 0.4, total: 131 })).xml), 'one that does not finish it: the nearest rupee, as ever');
  // Everything else is still checked
  await throws(() => V.creditNoteVoucher(b, note(wm.head, { total: 129 })), 'AMOUNT_MISMATCH', 'a total that is not its lines and round-off');
  await throws(() => V.creditNoteVoucher(b, note(wm.head, { round_off: -1.6, total: 129 })), 'AMOUNT_MISMATCH', 'more than a rupee, though it adds up');
  await throws(() => V.creditNoteVoucher(b, note(wm.head, { round_off: -0.1, total: 130.5 })), 'AMOUNT_MISMATCH', 'not whole rupees');
  // An only invoice, an owner that does not say, and an invoice that is not shown: the nearest rupee, or refused with the words it always had
  for (const [what, order] of [['an only invoice', { ...wm.head, part_no: 1, part_count: 1 }], ['an older view\'s row', { ...wm.head, part_no: undefined, part_count: undefined }], ['no invoice shown', null]] as const) {
    let said = '';
    try { V.creditNoteVoucher(b, note(order)); } catch (e: any) { said = `${e.code} ${e.message}`; }
    expect(said === 'AMOUNT_MISMATCH CTL/CN-281/26-27: the total does not match the app\'s arithmetic.', `${what}: refused as before (${said})`);
    expect(balanced(V.creditNoteVoucher(b, note(order, { round_off: 0.4, total: 131 })).xml), `${what}: the nearest rupee goes`);
  }
});

it('one invoice per godown: each number of a series is looked up by its own sale', async () => {
  const w = await world();
  const { rows: [chk, wm] } = addParts(w, 71);
  const numbers = async () => (await w.owners.issuedBetween('CTL', 'CR', '26-27', 70, 80)).map((i) => i.series_no).join();
  expect((await numbers()) === '71,72', `both numbers (${await numbers()})`);
  w.readers.views.get('v_tally_sales')!.find((r) => r.doc_id === wm.id)!.cancelled = true;
  expect((await numbers()) === '71', 'the second one\'s sale cancelled: its number is not waited for, the first\'s is');
  const keys = await w.owners.ownerKeys('SALES', 'CTL', [{ ...wm.head }, { ...chk.head }]);
  Object.assign(w.readers.views.get('v_tally_invoice_documents')!.find((d) => d.doc_id === chk.id)!, { key: '|K|', einvoice_status: 'PENDING_RETRY' });
  const settling = new Set<string>();
  const now = await w.owners.ownerKeys('SALES', 'CTL', [{ ...wm.head }, { ...chk.head }], settling);
  expect(keys?.get(chk.id) === '||' && now?.get(chk.id) === '|K|' && now?.get(wm.id) === '||' && [...settling].join() === chk.id, 'a sale\'s key, and what compliance still works on, are its own document\'s');
});

(async () => {
  // The streaming code's drain timers are unref'd (a stuck client must not hold the server open). A case that waits on one
  // has nothing else holding the event loop, and Node would exit quietly, with code 0, before the timer fires: every later
  // case unrun and no summary. This handle holds the loop until the summary is written
  const keepAlive = setInterval(() => undefined, 1_000);
  const only = process.env.ONLY;
  for (const [name, fn] of cases) {
    if (only && !only.toLowerCase().split('|').some((o) => name.toLowerCase().includes(o))) continue;
    const before = failures.length;
    inUse = 0;
    try {
      await fn();
    } catch (e: any) {
      failures.push(`${name}: threw ${e?.response?.error ?? ''} ${e?.message ?? e}`);
    }
    console.log(`${failures.length === before ? 'PASS' : 'FAIL'}  ${name}`);
  }
  clearInterval(keepAlive);
  for (const d of databases) await d.$disconnect();
  await checkTransitions(names.map(urlOf), expect, ['NEW > SENDING']); // one case makes a leased job by hand
  await dropDatabases();
  console.log(`\n${passed} checks passed, ${failures.length} failed`);
  for (const f of failures) console.log(`  FAIL ${f}`);
  process.exit(failures.length ? 1 : 0);
})();
