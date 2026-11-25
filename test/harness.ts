// The real services on a real database, with fake owner views: what test/sync-db.ts and test/sync-memory.ts drive. Each call is one
// service instance (a pod): its own Prisma client, its own timers never started.
import { createHash, randomUUID } from 'crypto';
import type { PrismaClient } from '@prisma/client';
import { FakeReaders, priceLevelRows } from './fakes';
import { FakeTally } from './fake-tally';
import { AlertsService } from '../src/modules/tally/alerts/alerts.service';
import { AgentService } from '../src/modules/tally/agent/agent.service';
import { TallyAuditService } from '../src/modules/tally/audit/tally-audit.service';
import { BringInService } from '../src/modules/tally/bring-in/bring-in.service';
import { ConnectionsAdminService } from '../src/modules/tally/connections/connections-admin.service';
import { ConnectionsService } from '../src/modules/tally/connections/connections.service';
import { ConsoleActionsService } from '../src/modules/tally/console/console-actions.service';
import { ConsoleReadService } from '../src/modules/tally/console/console-read.service';
import { DifferencesService } from '../src/modules/tally/console/differences.service';
import { NameFixesService } from '../src/modules/tally/console/name-fixes.service';
import { NightlyService } from '../src/modules/tally/console/nightly.service';
import { lineAmounts, orderTotals } from '../src/modules/tally/domain/calc';
import { defaultMapping } from '../src/modules/tally/domain/mapping';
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
import type { RequestAgent } from '../src/common/guards/external-auth.guard';

export const HOUR = 3_600_000;
export const DAY = 24 * HOUR;
export const ist = (d: Date) => businessDateOf(d);
export const sha = (xml: string) => createHash('sha256').update(xml, 'utf8').digest('hex');
export const ADMIN = { id: 'usr-arun', code: 'ARUN', name: 'Arun', email: '', roleId: 'r', roleCode: 'ADMIN', roleName: 'Admin', permissions: ['*'], sessionId: 's', companies: ['CTL', 'FS'] } as any;
export const agentOf = (clientId: string): RequestAgent => ({ clientId, clientType: 'TALLY_CONNECTOR', companies: ['CTL', 'FS'], permissions: ['tally_agent:jobs', 'tally_agent:upload', 'tally_agent:status'], jti: 'j' } as RequestAgent);
export const CLIENT = 'ext_0123456789abcdef';

/** Configuration of a pod; never inside office hours unless a case says so, so no case depends on the time it runs at. */
export const configOf = (over: Record<string, string> = {}) => ({ get: (k: string, d?: string) => over[k] ?? (k === 'TALLY_OFFICE_HOURS' ? '00:00-00:00' : d) }) as any;

export type Services = ReturnType<typeof services>;

export function services(prisma: PrismaClient, readers: FakeReaders, config = configOf()) {
  const db = prisma as any;
  const owners = new OwnerReaderService(readers as any);
  const mapping = new MappingService(owners);
  const reconcile = new ReconcileService(new EffectsService());
  const queue = new QueueService(owners, mapping, reconcile);
  const connections = new ConnectionsService(db);
  const audit = new TallyAuditService();
  const alerts = new AlertsService(new OutboxService());
  const requests = new PullRequestsService(config, alerts);
  const totals = new DayTotalsService();
  const nightly = new NightlyService(db, connections, audit, reconcile, owners, mapping, requests, totals, queue, alerts, config);
  const pull = new PullService(db, reconcile, requests, nightly);
  const counters = new CountersService(db, requests, nightly, alerts);
  const reads = new ReadsService(db, connections, reconcile, nightly, queue, mapping, requests, pull, counters);
  const wake = new WakeService(db, { getClient: () => undefined } as any);
  const writeBack = new GroupWriteBackService(db, new CustomerGroupClient(config));
  const scan = new ScanService(config, db, owners, queue, nightly, reads, writeBack, alerts);
  const read = new ConsoleReadService(db, connections, mapping, owners, queue);
  const actions = new ConsoleActionsService(db, connections, mapping, queue, owners, audit, read, scan);
  const admin = new ConnectionsAdminService(db, connections, mapping, owners, audit, requests);
  const agent = new AgentService(db, queue, mapping, config, reads, writeBack, reconcile, counters, requests, alerts, wake);
  const fixes = new NameFixesService(db, connections, queue, audit);
  const commands = { calls: [] as any[], answer: (async () => ({ refused: false, docId: 'doc', docNo: 'NO' })) as any, async send(...args: any[]) { this.calls.push(args); return this.answer(...args); } };
  const bringIns = new BringInService(db, connections, mapping, owners, queue, audit, commands as any);
  const differences = new DifferencesService(db, queue, owners, audit, bringIns, reconcile);
  return { prisma: db, readers, owners, mapping, queue, connections, audit, alerts, requests, reconcile, totals, nightly, pull, reads, counters, wake, writeBack, scan, read, actions, admin, agent, fixes, bringIns, differences };
}

export function customer(id: string, name: string, at: Date, company = 'CTL', extra: Record<string, unknown> = {}) {
  return { company_id: company, customer_id: id, code: id, name, tally_name: null, tally_group: 'LEKHA', tally_group_pending: null, channel: 'RETAIL', default_price_level: 'CASH_AND_CARRY', sister_company: null, gstin: null, state_code: '32', pincode: '695001', address: 'Trivandrum', credit_days: 15, at, key: 'LEKHA', credit_cycle: null, ...extra };
}

export function item(id: string, name: string, uom: string, gst: number, at: Date, company = 'CTL') {
  return { company_id: company, item_id: id, sku: id, name, tally_name: null, wm_tally_name: null, wm_link: null, brand: 'CHOICE', category: null, primary_uom: uom, uom_precision: 3, hsn_code: '1701', gst_rate: gst, at, ready: true, key: '' };
}

/** The owners' views of one company: one customer, one supplier, one item, two banks. */
export function ownerViews(readers: FakeReaders, company: string, now = new Date()) {
  const old = new Date(now.getTime() - 3 * DAY);
  readers.add('v_system_settings', { company_id: company, office_cash_ledger: 'CASH IN HAND - OFFICE', md_cash_ledger: 'CASH TAKEN BY MD', company_state_code: '32' });
  readers.add('v_tally_sales_ledgers', { company_id: company, discount_ledger: 'Trade Discount', freight_ledger: 'CARRIAGE OUTWARDS' });
  readers.add('v_company_master', { company_id: company, tally_name: defaultMapping(company).tallyCompany });
  readers.add('v_tally_godowns', { company_id: company, godown_id: 'gdn-chk', code: 'CHK', name: 'Chackai', tally_posting: 'MAIN_LOCATION', is_active: true });
  readers.add('v_tally_banks', { company_id: company, bank_id: `bank-${company}`, name: 'HDFC 50100234561234', tally_name: 'HDFC BANK', active: true });
  readers.add('v_price_levels', ...priceLevelRows(company));
  readers.add('v_tally_customers', customer(`cust-${company}`, 'Hotel Sea Pearl', old, company));
  readers.add('v_tally_items', item(`item-${company}`, 'Sugar 1kg', 'Kg', 5, old, company));
  readers.add('v_tally_customer_balances', { company_id: company, customer_id: `cust-${company}`, current_outstanding: 0, sister_company: null });
  readers.add('v_tally_item_quantities', { company_id: company, item_id: `item-${company}`, godown_id: 'gdn-chk', qty_physical: 100 });
  for (const v of ['v_tally_suppliers', 'v_tally_supplier_balances', 'v_tally_sales', 'v_tally_sales_lines', 'v_tally_invoice_documents', 'v_tally_eway_bills', 'v_tally_receipts', 'v_tally_receipt_allocations', 'v_tally_receipt_tenders', 'v_staff_directory', 'v_tally_expense_heads']) if (!readers.views.has(v)) readers.set(v, []);
}

/** A counter sale on account with its invoice, as the owners' views show it. */
export function addSale(readers: FakeReaders, company: string, n: number, opts: { at?: Date; qty?: number; price?: number } = {}) {
  const at = opts.at ?? new Date(Date.now() - HOUR);
  const series = company === 'FS' ? 'FR' : 'CR';
  const docNo = `${series}-${String(n).padStart(5, '0')}/26-27`;
  const id = `so-${company}-${n}-${randomUUID().slice(0, 8)}`;
  const qty = opts.qty ?? 2;
  const line = lineAmounts(qty, opts.price ?? 52.5, 5, false);
  const t = orderTotals([line]);
  readers.add('v_tally_sales', {
    company_id: company, doc_id: id, order_no: `SO-${n}`, doc_no: docNo, at, invoice_date: ist(at), ready: true, cancelled: false, revoked_at: null, status: 'COMPLETED_COUNTER', released_at: at, channel: 'RETAIL', series_prefix: series,
    price_level: 'CASH_AND_CARRY', customer_id: `cust-${company}`, customer_name: 'Hotel Sea Pearl', customer_gstin: null, sister_company: null, place_of_supply: '32', is_inter_state: false, delivery_required: false, credit_amount: 0,
    subtotal: t.subtotal, cgst_amount: t.cgstAmount, sgst_amount: t.sgstAmount, igst_amount: 0, extra_charges: 0, discount_amount: 0, round_off: t.roundOff, grand_total: t.grandTotal, due_date: null,
  });
  readers.add('v_tally_sales_lines', { company_id: company, doc_id: id, line_id: `${id}-1`, item_id: `item-${company}`, sku: 'item', item_name: 'Sugar 1kg', uom: 'Kg', hsn_code: '1701', godown_id: 'gdn-chk', requested_qty: qty, verified_qty: qty, unit_price: opts.price ?? 52.5, gst_rate: 5, taxable_amount: line.taxableAmount, cgst_amount: line.cgstAmount, sgst_amount: line.sgstAmount, igst_amount: 0, line_total: line.lineTotal });
  readers.add('v_tally_invoice_documents', { company_id: company, order_id: id, document_id: `doc-${id}`, doc_no: docNo, series_key: series, fy: '26-27', series_no: n, invoice_date: ist(at), invoiced_at: at, einvoice_status: 'NOT_APPLICABLE', irn: null, ack_no: null, ack_date: null, signed_qr: null, is_sandbox: false, cancelled_at: null, key: '||' });
  return { id, docNo, ref: `SALES:${id}`, total: t.grandTotal, date: ist(at) };
}

/** A receipt against an opening bill: Tally numbers it, and it is in no series. */
export function addReceipt(readers: FakeReaders, company: string, n: number) {
  const id = `rct-${company}-${n}`;
  readers.add('v_tally_receipts', { company_id: company, doc_id: id, doc_no: `RCT-${n}`, customer_id: `cust-${company}`, order_id: null, context: 'CREDIT', total: 100, at: new Date(Date.now() - HOUR), ready: true, key: '' });
  readers.add('v_tally_receipt_allocations', { doc_id: id, allocation_id: `${id}-1`, ref: 'OLD-1', amount: 100, bill_order_id: null, bill_opening: true });
  readers.add('v_tally_receipt_tenders', { doc_id: id, component_id: `${id}-1`, mode: 'CASH', amount: 100, reference: null, bank_name: null, cheque_date: null });
  return `RECEIPT:${id}`;
}

/** A company paired with the agent, its Tally heard once. */
export async function pair(s: Services, company: string, tally: FakeTally, clientId = CLIENT, opts: { syncStart?: Date } = {}) {
  tally.company = defaultMapping(company).tallyCompany;
  await s.admin.create(company, ADMIN, { clientId, mode: 'SIMULATED', syncStart: ist(opts.syncStart ?? new Date(Date.now() - DAY)) } as any);
  await s.prisma.tallyMapping.update({ where: { companyId: company }, data: { units: [{ name: 'Kg', decimals: 3 }], tenderBanks: { UPI: `bank-${company}`, BANK: `bank-${company}`, CARD: `bank-${company}`, CHEQUE: `bank-${company}` } } });
  await hello(s, company, tally, clientId);
  await s.prisma.tallyReadRequest.deleteMany({ where: { companyId: company } });
  await s.prisma.tallyPullCursor.updateMany({ where: { companyId: company }, data: { state: 'IDLE', runId: null, lastAt: new Date() } });
  await heard(s, company, tally, clientId);
}

export async function hello(s: Services, company: string, tally: FakeTally, clientId = CLIENT, body: Record<string, unknown> = {}) {
  return s.agent.hello({ ...agentOf(clientId), companies: [company] }, { agentVersion: '1.1.0', tally: { product: 'FAKE', reachable: true, backup: false, companies: [{ name: tally.company, guid: null, open: true }] }, ...body } as any);
}

/** A hello of an agent that asks for witnesses, and names every export it has on. */
export const helloWitness = (s: Services, company: string, tally: FakeTally, clientId = CLIENT) =>
  hello(s, company, tally, clientId, {
    tally: {
      product: 'FAKE', reachable: true, backup: false, companies: [{ name: tally.company, guid: null, open: true }],
      kinds: ['EXPORT_VOUCHER_BY_REMOTEID', 'EXPORT_VOUCHER_BY_MASTERID', 'EXPORT_VOUCHERS_BY_MASTERIDS', 'EXPORT_VOUCHER_BY_NUMBER', 'EXPORT_MASTER_BY_NAME', 'EXPORT_MASTERS', 'EXPORT_VOUCHER_TYPES', 'EXPORT_LIST_BY_TYPE', 'EXPORT_ALTERED_WINDOW', 'WITNESS'],
    },
  });

export async function heard(s: Services, company: string, tally: FakeTally, clientId = CLIENT, at = new Date()) {
  return s.agent.counters({ ...agentOf(clientId), companies: [company] }, { at: at.toISOString(), companies: [{ companyId: company, altVchId: tally.alter, altMstId: tally.masterAlter, open: true }] } as any);
}

export const connOf = (s: Services, company: string) => s.prisma.tallyConnection.findFirst({ where: { companyId: company, status: 'ACTIVE' } });

/** One job through the agent and Tally, with no crash. Its state, or null when nothing could go. */
export async function step(s: Services, company: string, tally: FakeTally, clientId = CLIENT): Promise<string | null> {
  const agent = agentOf(clientId);
  const job: any = await s.agent.lease(agent, company, { companies: [company], waitSeconds: 0 }, '1.1.0');
  if (!job) return null;
  let cur: any = job;
  // The change counter of the list asked straight before each request, as the agent says it and sends by it
  const counter = () => (job.lane === 'MASTER' ? tally.masterAlter : tally.alter);
  for (let i = 0; i < 12; i++) {
    const seen = counter();
    const answer = cur.step === 'IMPORT' && cur.expectCounter != null && cur.expectCounter !== seen ? { outcome: 'MOVED' } : tally.answer(cur.step, cur.request);
    const ans: any = await s.agent.result(agent, company, job.jobId, { attemptId: cur.attemptId, step: cur.step, ...answer, ...(cur.step === 'LOOKUP' ? { counter: seen } : {}) } as any);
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
  const agent = agentOf(clientId);
  for (let round = 0; round < (opts.rounds ?? 200); round++) {
    const { requests } = (await s.agent.readRequests(agent, company, 20)) as { requests: any[] };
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
    await s.agent.upload(agentOf(clientId), company, { requestId: r.requestId, exportId: r.exportId, part: i + 1, parts: last ? i + 1 : null, last, ms, sha256: sha(parts[i]), xml: parts[i] } as any);
  }
  await s.reads.process(r.requestId);
}
