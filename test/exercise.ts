// tally-sync-service: the demo's a5.test.ts cases for Stage 1 (queue, retries, needs-a-person, never twice, every document
// type, arithmetic, two companies, who sees what, bills across godowns, entries and edits made directly in Tally, the nightly
// check, the findings from the browser test) plus the external app guard (plan 5A) and the customer group write-back.
// Fake Prisma, fake owner views, fake Redis and a small fake Tally (test/fakes.ts): nothing connects anywhere.
// Run on staging or CI only: `npm run test:exercise`. Not run on the development machine (no local test runs).
//
// Stage 3 bring-in is at the end: every kind, every refusal, resume after a partial failure, never queued back, and the check
// that a dry run calls nobody's apply (fake owner routes). Not ported here: Scenario 23, the golden checks,
// and the browser findings about the demo's stand-in Tally screens (numbering and labels of the simulator, which the ERP
// does not have).
import * as assert from 'assert';
import { spawnSync } from 'child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';
import { createHash, generateKeyPairSync, randomUUID } from 'crypto';
import * as jwt from 'jsonwebtoken';
import { FakePrisma, FakeReaders, FakeRedis } from './fakes';
import { lineAmounts, orderTotals } from '../src/modules/tally/domain/calc';
import { defaultMapping, resolveUnit, unitsFromTally, UNCHECKED_RENAME } from '../src/modules/tally/domain/mapping';
import { refOf } from '../src/modules/tally/domain/rules';
import type { Book } from '../src/modules/tally/domain/types';
import * as V from '../src/modules/tally/domain/vouchers';
import { LEDGER_LISTS, filled, kids, num, parseVoucher, parseXml, val, voucherBalance } from '../src/modules/tally/domain/xml';
import { OwnerReaderService } from '../src/modules/tally/sources/owner-reader.service';
import { MappingService } from '../src/modules/tally/mapping/mapping.service';
import { QueueService } from '../src/modules/tally/queue/queue.service';
import { ScanService } from '../src/modules/tally/queue/scan.service';
import { ConnectionsService } from '../src/modules/tally/connections/connections.service';
import { ConnectionsAdminService } from '../src/modules/tally/connections/connections-admin.service';
import { TallyAuditService } from '../src/modules/tally/audit/tally-audit.service';
import { ConsoleReadService, writeChunk } from '../src/modules/tally/console/console-read.service';
import { EventEmitter } from 'events';
import { ConsoleActionsService } from '../src/modules/tally/console/console-actions.service';
import { NightlyService } from '../src/modules/tally/console/nightly.service';
import { AgentService } from '../src/modules/tally/agent/agent.service';
import { DifferencesService } from '../src/modules/tally/console/differences.service';
import { diffView } from '../src/modules/tally/console/presenters';
import { ReconcileService } from '../src/modules/tally/reads/reconcile.service';
import { ReadsService } from '../src/modules/tally/reads/reads.service';
import { GroupWriteBackService } from '../src/modules/tally/writeback/group-write-back.service';
import { CustomerGroupClient } from '../src/infrastructure/clients/customer-group.client';
import type { OwnerAnswer } from '../src/infrastructure/clients/owner-commands.client';
import { BringInService } from '../src/modules/tally/bring-in/bring-in.service';
import type { ParsedVoucher } from '../src/modules/tally/domain/xml';
import { ServiceUnavailableException } from '@nestjs/common';
import { causeFor, readMasterList, readVouchers } from '../src/modules/tally/domain/reconcile';
import type { RequestAgent } from '../src/common/guards/external-auth.guard';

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
const ist = (d: Date) => new Date(d.getTime() + 330 * 60_000).toISOString().slice(0, 10);
const ADMIN = { id: 'usr-arun', code: 'ARUN', name: 'Arun', email: '', roleId: 'r', roleCode: 'ADMIN', roleName: 'Admin', permissions: ['*'], sessionId: 's', companies: ['CTL', 'FS'] };
const AGENT: RequestAgent = { clientId: 'ext_0123456789abcdef', clientType: 'TALLY_CONNECTOR', companies: ['CTL', 'FS'], permissions: ['tally_agent:jobs', 'tally_agent:upload', 'tally_agent:status'], jti: 'j' };
const config = { get: (_k: string, d?: string) => d } as any;

interface FakeVoucher { masterId: number; alterId: number; remoteId: string | null; xml: string; cancelled: boolean; deleted: boolean; number: string | null; type: string }

class FakeTally {
  vouchers: FakeVoucher[] = [];
  masters: { type: string; name: string }[] = [];
  /** What the master export lists (EXPORT_MASTERS). */
  masterList: { type: string; name: string; parent?: string; decimals?: number }[] = [];
  /** Opening balances (debit positive) and opening stock, as Tally held them before the sync start. */
  openingLedgers = new Map<string, number>();
  openingStock = new Map<string, number>();
  company = 'CHOICE TRADE LINKS';
  next = 90001;
  /** Alteration ids start above the watermark the test world pairs with (see world()). */
  alter = 100;
  closed = false;
  loseNext = false;
  locked = false;
  unknownLedger: string | null = null;
  duplicateNext = false;

  answer(step: string, request: any): any {
    if (this.closed) return { outcome: 'TALLY_DOWN', agentError: 'Port 9000 refused' };
    if (request.kind === 'IMPORT_VOUCHERS' || request.kind === 'IMPORT_MASTERS') return this.import(request.xml);
    return { outcome: 'EXPORTED', exportXml: this.export(request) };
  }

  private import(envelope: string): any {
    const msg = parseXml(envelope).children.find((c) => c.tag === 'BODY')!.children.find((c) => c.tag === 'DATA')!.children[0];
    const node = msg.children[0];
    const inner = envelope.slice(envelope.indexOf('<TALLYMESSAGE'), envelope.lastIndexOf('</TALLYMESSAGE>')).replace(/^<TALLYMESSAGE[^>]*>/, '');
    if (node.tag !== 'VOUCHER') {
      this.masters.push({ type: node.tag, name: node.attrs.NAME });
      return { outcome: 'REPLIED', tallyReply: `<RESPONSE><CREATED>1</CREATED><ERRORS>0</ERRORS><LASTMID>${this.next++}</LASTMID></RESPONSE>` };
    }
    const p = parseVoucher(inner);
    const err = (text: string) => ({ outcome: 'REPLIED', tallyReply: `<RESPONSE><CREATED>0</CREATED><ERRORS>1</ERRORS><LINEERROR>${text}</LINEERROR></RESPONSE>` });
    if (this.unknownLedger && p.ledgers.some((l) => l.ledger === this.unknownLedger)) return err(`Ledger '${this.unknownLedger}' does not exist!`);
    if (this.locked) return err('Voucher date is locked for this period');
    const action = node.attrs.ACTION;
    const live = this.vouchers.filter((x) => !x.deleted);
    if (action === 'Create') {
      if (this.duplicateNext || (p.number && live.some((x) => x.type === p.voucherType && x.number === p.number))) {
        this.duplicateNext = false;
        return err(`Voucher Number '${p.number}' already exists!`);
      }
      const masterId = this.next++;
      this.vouchers.push({ masterId, alterId: ++this.alter, remoteId: node.attrs.REMOTEID, xml: inner, cancelled: false, deleted: false, number: p.number, type: p.voucherType });
      if (this.loseNext) {
        this.loseNext = false;
        return { outcome: 'NO_REPLY', agentError: 'No answer within 60 seconds' };
      }
      return { outcome: 'REPLIED', tallyReply: `<RESPONSE><CREATED>1</CREATED><ALTERED>0</ALTERED><ERRORS>0</ERRORS><LASTVCHID>${masterId}</LASTVCHID></RESPONSE>` };
    }
    const v = live.find((x) => x.remoteId === node.attrs.REMOTEID);
    if (!v) return err('Voucher does not exist');
    if (action === 'Cancel') v.cancelled = true;
    else v.xml = inner;
    v.alterId = ++this.alter;
    return { outcome: 'REPLIED', tallyReply: `<RESPONSE><CREATED>0</CREATED><ALTERED>${action === 'Alter' ? 1 : 0}</ALTERED><CANCELLED>${action === 'Cancel' ? 1 : 0}</CANCELLED><ERRORS>0</ERRORS><LASTVCHID>${v.masterId}</LASTVCHID></RESPONSE>` };
  }

  private withIds(v: FakeVoucher) {
    return v.xml.replace(/^(<VOUCHER[^>]*>)/, `$1<MASTERID>${v.masterId}</MASTERID><ALTERID>${v.alterId}</ALTERID>${v.cancelled ? '<ISCANCELLED>Yes</ISCANCELLED>' : ''}`);
  }

  private envelope(body: string, company = this.company) {
    return `<ENVELOPE><HEADER><VERSION>1</VERSION><STATUS>1</STATUS></HEADER><BODY><DESC><STATICVARIABLES><SVCURRENTCOMPANY>${company}</SVCURRENTCOMPANY></STATICVARIABLES></DESC><DATA><COLLECTION>${body}</COLLECTION></DATA></BODY></ENVELOPE>`;
  }

  private export(request: any): string {
    if (request.kind === 'EXPORT_MASTER_BY_NAME') {
      const m = this.masters.find((x) => x.name.toLowerCase() === String(request.params.name).toLowerCase());
      return m ? `<ENVELOPE><${m.type} NAME="${m.name.replace(/&/g, '&amp;').replace(/"/g, '&quot;')}"/></ENVELOPE>` : '<ENVELOPE></ENVELOPE>';
    }
    const live = this.vouchers.filter((x) => !x.deleted);
    const v = request.kind === 'EXPORT_VOUCHER_BY_MASTERID' ? live.find((x) => x.masterId === request.params.masterId) : live.find((x) => x.remoteId === request.params.remoteId);
    if (!v) return '<ENVELOPE></ENVELOPE>';
    return `<ENVELOPE><BODY><DATA><TALLYMESSAGE>${this.withIds(v)}</TALLYMESSAGE></DATA></BODY></ENVELOPE>`;
  }

  /** What the agent would upload for a read request, as Tally exports it. */
  exportFor(kind: string, params: any, company = this.company): string {
    const live = this.vouchers.filter((x) => !x.deleted);
    const dateOf = (v: FakeVoucher) => parseVoucher(v.xml).date;
    switch (kind) {
      case 'EXPORT_ALTERED_SINCE':
        return this.envelope(live.filter((v) => v.alterId > Number(params.alterIdAfter ?? 0)).map((v) => this.withIds(v)).join(''), company);
      case 'EXPORT_DAY': {
        const from = params.from ?? params.date;
        const to = params.to ?? params.date;
        return this.envelope(live.filter((v) => dateOf(v) >= from && dateOf(v) <= to).map((v) => this.withIds(v)).join(''), company);
      }
      case 'EXPORT_LEDGER_BALANCES': {
        const { ledgers } = this.books();
        return this.envelope([...ledgers].map(([n, d]) => `<LEDGER NAME="${n}"><CLOSINGBALANCE>${(-d).toFixed(2)}</CLOSINGBALANCE></LEDGER>`).join(''), company);
      }
      case 'EXPORT_STOCK_SUMMARY': {
        const { stock } = this.books();
        return this.envelope([...stock].map(([n, q]) => `<STOCKITEM NAME="${n}"><CLOSINGBALANCE>${q.toFixed(3)} Nos</CLOSINGBALANCE></STOCKITEM>`).join(''), company);
      }
      case 'EXPORT_MASTERS':
        return this.envelope(this.masterList.map((m) => `<${m.type} NAME="${m.name}">${m.parent ? `<PARENT>${m.parent}</PARENT>` : ''}${m.decimals != null ? `<DECIMALPLACES> ${m.decimals}</DECIMALPLACES>` : ''}</${m.type}>`).join(''), company);
      default:
        return this.envelope('', company);
    }
  }

  /** Closing balances (debit positive) and quantities: the opening plus every live voucher. */
  books() {
    const ledgers = new Map(this.openingLedgers);
    const stock = new Map(this.openingStock);
    for (const v of this.vouchers.filter((x) => !x.deleted && !x.cancelled)) {
      const p = parseVoucher(v.xml);
      for (const l of p.ledgers) ledgers.set(l.ledger, Math.round(((ledgers.get(l.ledger) ?? 0) - l.amount) * 100) / 100);
      for (const s of p.stock) stock.set(s.item, Math.round(((stock.get(s.item) ?? 0) + s.qty) * 1000) / 1000);
    }
    return { ledgers, stock };
  }

  /** Someone edits a voucher directly in Tally: every `from` in it becomes `to`. */
  edit(masterId: number, from: string, to: string) {
    const v = this.vouchers.find((x) => x.masterId === masterId)!;
    v.xml = v.xml.split(from).join(to);
    v.alterId = ++this.alter;
    return v;
  }

  /** Someone deletes a voucher directly in Tally. */
  delete(masterId: number) {
    this.vouchers.find((x) => x.masterId === masterId)!.deleted = true;
  }

  /** An entry made only in Tally: no ERP reference. Ledgers only. */
  direct(type: string, date: string, number: string | null, lines: [string, number, boolean][]) {
    const ledgers = lines.map(([n, a, party]) => `<ALLLEDGERENTRIES.LIST><LEDGERNAME>${n}</LEDGERNAME><ISDEEMEDPOSITIVE>${a < 0 ? 'Yes' : 'No'}</ISDEEMEDPOSITIVE><ISPARTYLEDGER>${party ? 'Yes' : 'No'}</ISPARTYLEDGER><AMOUNT>${a.toFixed(2)}</AMOUNT></ALLLEDGERENTRIES.LIST>`).join('');
    const xml = `<VOUCHER VCHTYPE="${type}" ACTION="Create"><DATE>${date.replace(/-/g, '')}</DATE><VOUCHERTYPENAME>${type}</VOUCHERTYPENAME>${number ? `<VOUCHERNUMBER>${number}</VOUCHERNUMBER>` : ''}<NARRATION>Entered in Tally</NARRATION>${ledgers}</VOUCHER>`;
    const v: FakeVoucher = { masterId: this.next++, alterId: ++this.alter, remoteId: null, xml, cancelled: false, deleted: false, number, type };
    this.vouchers.push(v);
    return v;
  }

  byNumber(number: string) {
    return this.vouchers.find((x) => !x.deleted && x.number === number)!;
  }
}

interface World {
  prisma: FakePrisma;
  readers: FakeReaders;
  tally: FakeTally;
  owners: OwnerReaderService;
  queue: QueueService;
  scan: ScanService;
  read: ConsoleReadService;
  actions: ConsoleActionsService;
  admin: ConnectionsAdminService;
  agent: AgentService;
  nightly: NightlyService;
  reads: ReadsService;
  differences: DifferencesService;
  bringIns: BringInService;
  ownerCalls: FakeOwnerCommands;
  writeBack: GroupWriteBackService;
  now: Date;
}

async function world(company = 'CTL'): Promise<World> {
  const prisma = new FakePrisma();
  const readers = new FakeReaders();
  const now = new Date();
  const old = new Date(now.getTime() - 3 * DAY);
  readers.set('v_system_settings', [{ company_id: company, office_cash_ledger: 'CASH IN HAND - OFFICE', md_cash_ledger: 'CASH TAKEN BY MD', company_state_code: '32' }]);
  readers.set('v_tally_sales_ledgers', [{ company_id: company, discount_ledger: company === 'FS' ? 'DISCOUNT ALLOWED' : 'Trade Discount', freight_ledger: company === 'FS' ? 'PACKING AND FORWARDING' : 'CARRIAGE OUTWARDS' }]);
  readers.set('v_company_master', [{ company_id: company, tally_name: defaultMapping(company).tallyCompany }]);
  readers.set('v_tally_godowns', [
    { company_id: company, godown_id: 'gdn-chk', code: 'CHK', name: 'Chackai', tally_posting: 'MAIN_LOCATION', is_active: true },
    { company_id: company, godown_id: 'gdn-wm', code: 'WM', name: 'World Market', tally_posting: 'WM_ITEMS', is_active: true },
  ]);
  readers.set('v_tally_banks', [
    { company_id: company, bank_id: 'bank-1', name: 'HDFC 50100234561234', tally_name: 'HDFC BANK', active: true },
    { company_id: company, bank_id: 'bank-2', name: 'SBI 30200011112222', tally_name: 'SBI CURRENT', active: true },
  ]);
  readers.set('v_tally_expense_heads', [{ company_id: company, head_id: 'head-1', name: 'Tea and snacks', tally_name: 'STAFF WELFARE', group: 'Indirect Expenses', active: true }]);
  readers.set('v_tally_customers', [customer('cust-1', 'Hotel Sea Pearl', old, company)]);
  readers.set('v_tally_suppliers', [{ company_id: company, supplier_id: 'sup-1', code: 'S1', name: 'Kerala Traders', tally_name: null, gstin: '32AAAAA0000A1Z5', state_code: '32', address: 'Kochi', payment_terms_days: 30, sister_company: null, at: old, key: 'k1' }]);
  readers.set('v_tally_items', [item('item-1', 'Sugar 1kg', 'Kg', 5, old, company), item('item-2', 'Mango Juice', 'Nos', 12, old, company)]);
  for (const v of ['v_tally_sales', 'v_tally_sales_lines', 'v_tally_invoice_documents', 'v_tally_eway_bills', 'v_tally_receipts', 'v_tally_receipt_allocations', 'v_tally_receipt_tenders']) readers.set(v, []);
  // The nightly check's app side: a customer with nothing owed, and 10 kg of sugar at Chackai, as Tally holds them too
  readers.set('v_tally_customer_balances', [{ company_id: company, customer_id: 'cust-1', current_outstanding: 0, sister_company: null }]);
  readers.set('v_tally_supplier_balances', [{ company_id: company, supplier_id: 'sup-1', pending: 0, sister_company: null }]);
  readers.set('v_tally_item_quantities', [{ company_id: company, item_id: 'item-1', godown_id: 'gdn-chk', qty_physical: 10 }]);
  // auth's staff directory: who did what on the console
  readers.set('v_staff_directory', [{ user_id: 'usr-arun', name: 'Arun' }]);

  const owners = new OwnerReaderService(readers as any);
  const mapping = new MappingService(owners);
  const queue = new QueueService(owners, mapping);
  const connections = new ConnectionsService(prisma as any);
  const audit = new TallyAuditService();
  const reconcile = new ReconcileService();
  const nightly = new NightlyService(prisma as any, connections, audit, reconcile, owners, mapping);
  const reads = new ReadsService(prisma as any, connections, reconcile, nightly, queue, mapping);
  const writeBack = new GroupWriteBackService(prisma as any, new CustomerGroupClient(config));
  const scan = new ScanService(config, prisma as any, owners, queue, nightly, reads, writeBack);
  const read = new ConsoleReadService(prisma as any, connections, mapping, owners);
  const actions = new ConsoleActionsService(prisma as any, connections, mapping, queue, owners, audit, read, reads, scan);
  const admin = new ConnectionsAdminService(prisma as any, connections, mapping, owners, audit);
  const agent = new AgentService(prisma as any, queue, mapping, config, reads, writeBack);
  const ownerCalls = new FakeOwnerCommands();
  const bringIns = new BringInService(prisma as any, connections, mapping, owners, queue, audit, ownerCalls as any);
  const differences = new DifferencesService(prisma as any, queue, owners, audit, bringIns);
  const tally = new FakeTally();
  tally.company = defaultMapping(company).tallyCompany;
  tally.openingStock.set('Sugar 1kg', 10);
  const w: World = { prisma, readers, tally, owners, queue, scan, read, actions, admin, agent, nightly, reads, differences, bringIns, ownerCalls, writeBack, now };

  // Paired yesterday's start; the agent talks to the fake Tally
  await admin.create(company, ADMIN as any, { clientId: AGENT.clientId, mode: 'SIMULATED', syncStart: ist(new Date(now.getTime() - DAY)) });
  await prisma.tallyMapping.update({ where: { companyId: company }, data: { units: [{ name: 'Kg', decimals: 3 }, { name: 'Nos', decimals: company === 'FS' ? 2 : 3 }], tenderBanks: { UPI: 'bank-1', BANK: 'bank-1', CARD: 'bank-1', CHEQUE: 'bank-1' } } });
  // As if a first nightly check had already set the watermark: the regular read never starts from 0 (one case below does)
  await prisma.tallyConnection.updateMany({ where: { companyId: company }, data: { readWatermark: BigInt(100) } });
  await hello(w, company);
  return w;
}

function customer(id: string, name: string, at: Date, company = 'CTL', extra: Record<string, unknown> = {}) {
  return { company_id: company, customer_id: id, code: id, name, tally_name: null, tally_group: 'LEKHA', tally_group_pending: null, channel: 'RETAIL', default_price_level: 'CASH_AND_CARRY', sister_company: null, gstin: null, state_code: '32', pincode: '695001', address: 'Trivandrum', credit_days: 15, at, key: 'LEKHA', ...extra };
}
function item(id: string, name: string, uom: string, gst: number, at: Date, company = 'CTL', extra: Record<string, unknown> = {}) {
  return { company_id: company, item_id: id, sku: id, name, tally_name: null, wm_tally_name: null, wm_link: null, brand: 'CHOICE', category: null, primary_uom: uom, uom_precision: 3, hsn_code: '1701', gst_rate: gst, at, ready: true, key: '', ...extra };
}

async function hello(w: World, company = 'CTL', reachable = true) {
  await w.agent.hello({ ...AGENT, companies: [company] }, { agentVersion: '1.0.0', tally: { product: 'FAKE', reachable, backup: false, companies: [{ name: defaultMapping(company).tallyCompany, guid: null, open: true }] } } as any);
}

let saleNo = 5;
/** A counter sale with its invoice, compliance document and cash receipt, as the owners' views show them. */
function addSale(w: World, opts: { at?: Date; qty?: number; price?: number; ready?: boolean; no?: number; series?: string; company?: string; receipt?: boolean; mode?: string; customer?: string } = {}) {
  const company = opts.company ?? 'CTL';
  const at = opts.at ?? new Date(w.now.getTime() - HOUR);
  const n = opts.no ?? saleNo++;
  const series = opts.series ?? (company === 'FS' ? 'FR' : 'CR');
  const docNo = `${series}-${String(n).padStart(5, '0')}/26-27`;
  const id = `so-${randomUUID().slice(0, 8)}`;
  const qty = opts.qty ?? 2;
  const price = opts.price ?? 52.5;
  const line = lineAmounts(qty, price, 5, false);
  const t = orderTotals([line]);
  const ready = opts.ready ?? true;
  w.readers.add('v_tally_sales', {
    company_id: company, doc_id: id, order_no: `SO-${n}`, doc_no: ready ? docNo : null, at: ready ? at : null, invoice_date: ready ? ist(at) : null, ready, cancelled: false, revoked_at: null,
    status: 'COMPLETED_COUNTER', released_at: at, channel: 'RETAIL', series_prefix: series, price_level: 'CASH_AND_CARRY', customer_id: opts.customer ?? 'cust-1', customer_name: 'Hotel Sea Pearl',
    customer_gstin: null, sister_company: null, place_of_supply: '32', is_inter_state: false, delivery_required: false, credit_amount: 0, subtotal: t.subtotal, cgst_amount: t.cgstAmount,
    sgst_amount: t.sgstAmount, igst_amount: 0, extra_charges: 0, discount_amount: 0, round_off: t.roundOff, grand_total: t.grandTotal,
  });
  w.readers.add('v_tally_sales_lines', { company_id: company, doc_id: id, line_id: `${id}-1`, item_id: 'item-1', sku: 'item-1', item_name: 'Sugar 1kg', uom: 'Kg', hsn_code: '1701', godown_id: 'gdn-chk', requested_qty: qty, verified_qty: qty, unit_price: price, gst_rate: 5, taxable_amount: line.taxableAmount, cgst_amount: line.cgstAmount, sgst_amount: line.sgstAmount, igst_amount: 0, line_total: line.lineTotal });
  if (ready) w.readers.add('v_tally_invoice_documents', { company_id: company, order_id: id, document_id: `doc-${id}`, doc_no: docNo, series_key: series, fy: '26-27', series_no: n, invoice_date: at, einvoice_status: 'NOT_APPLICABLE', irn: null, ack_no: null, ack_date: null, signed_qr: null, is_sandbox: false, cancelled_at: null, key: '||' });
  // What the sale did in the app: the stock left, and without a receipt the customer owes the total
  const stockRow = w.readers.views.get('v_tally_item_quantities')?.find((r) => r.item_id === 'item-1' && r.godown_id === 'gdn-chk');
  if (stockRow) stockRow.qty_physical = Math.round((stockRow.qty_physical - qty) * 1000) / 1000;
  const owed = w.readers.views.get('v_tally_customer_balances')?.find((r) => r.customer_id === (opts.customer ?? 'cust-1'));
  if (owed && opts.receipt === false) owed.current_outstanding = Math.round((owed.current_outstanding + t.grandTotal) * 100) / 100;
  let receiptId: string | null = null;
  if (opts.receipt !== false) {
    receiptId = `rct-${randomUUID().slice(0, 8)}`;
    w.readers.add('v_tally_receipts', { company_id: company, doc_id: receiptId, doc_no: `RCT-${n}`, customer_id: opts.customer ?? 'cust-1', order_id: id, context: 'COUNTER', total: t.grandTotal, at: new Date(at.getTime() - 60_000), ready: true, key: '' });
    w.readers.add('v_tally_receipt_tenders', { doc_id: receiptId, component_id: `${receiptId}-1`, mode: opts.mode ?? 'CASH', amount: t.grandTotal, reference: opts.mode && opts.mode !== 'CASH' ? 'UTR1' : null, bank_name: null, cheque_date: null });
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
const jobsOf = (w: World, ref: string) => w.prisma.tallyJob.findMany({ where: { ref }, orderBy: { seq: 'asc' } }) as Promise<any[]>;
const jobOf = async (w: World, ref: string) => (await jobsOf(w, ref)).filter((j) => j.state !== 'SUPERSEDED').pop() ?? (await jobsOf(w, ref)).pop();
/** Due now: the backoff wait is skipped, as the demo's tests skip time. */
const skipBackoff = (w: World) => w.prisma.tallyJob.updateMany({ where: { nextAttemptAt: { not: null } }, data: { nextAttemptAt: new Date(Date.now() - 1000) } });

/** One job all the way through the agent and the fake Tally. The job's final state, or null when nothing could go. */
async function step(w: World, company = 'CTL'): Promise<string | null> {
  const job: any = await w.agent.lease(AGENT, company, { companies: [company], waitSeconds: 0 }, '1.0.0');
  if (!job) return null;
  let cur = { attemptId: job.attemptId, step: job.step, request: job.request };
  for (let i = 0; i < 6; i++) {
    const res = w.tally.answer(cur.step, cur.request);
    const ans: any = await w.agent.result(AGENT, company, job.jobId, { attemptId: cur.attemptId, step: cur.step, ...res });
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
    companyId: company, mode: 'SIMULATED', mapping: { ...defaultMapping(company), units: [{ name: 'Kg', decimals: 3 }, { name: 'Nos', decimals: 3 }], tenderBanks: { UPI: 'bank-1', BANK: 'bank-1', CARD: 'bank-1', CHEQUE: 'bank-1' } },
    settings: { officeCashLedger: 'CASH IN HAND - OFFICE', mdCashLedger: 'CASH TAKEN BY MD', discountLedger: 'Trade Discount', freightLedger: 'CARRIAGE OUTWARDS', companyStateCode: '32' },
    overrides: [],
    customers: new Map([['cust-1', customer('cust-1', 'Hotel Sea Pearl', old, company) as any]]),
    suppliers: new Map([['sup-1', { company_id: company, supplier_id: 'sup-1', code: 'S1', name: 'Kerala Traders', tally_name: null, gstin: '32AAAAA0000A1Z5', state_code: '32', address: 'Kochi', payment_terms_days: 30, sister_company: null, at: old, key: 'k' }]]),
    items: new Map([['item-1', item('item-1', 'Sugar 1kg', 'Kg', 5, old, company) as any], ['item-2', item('item-2', 'Mango Juice', 'Nos', 12, old, company) as any]]),
    godowns: new Map([
      ['gdn-chk', { company_id: company, godown_id: 'gdn-chk', code: 'CHK', name: 'Chackai', tally_posting: 'MAIN_LOCATION', is_active: true }],
      ['gdn-wm', { company_id: company, godown_id: 'gdn-wm', code: 'WM', name: 'World Market', tally_posting: 'WM_ITEMS', is_active: true }],
    ]),
    banks: new Map([['bank-1', { company_id: company, bank_id: 'bank-1', name: 'HDFC 1234', tally_name: 'HDFC BANK', active: true }], ['bank-2', { company_id: company, bank_id: 'bank-2', name: 'SBI 2222', tally_name: 'SBI CURRENT', active: true }]]),
    heads: new Map([['head-1', { company_id: company, head_id: 'head-1', name: 'Tea and snacks', tally_name: 'STAFF WELFARE', group: null, active: true }]]),
    today: ist(new Date()),
    ...extra,
  };
}
const balanced = (xml: string) => voucherBalance(parseXml(xml)) === 0;
const at = new Date(Date.now() - HOUR);

// ---------------------------------------------------------------------------
// Queue
// ---------------------------------------------------------------------------

it('a document after the sync start gets its job; history before it gets none and no chip', async () => {
  const w = await world();
  const oldSale = addSale(w, { at: new Date(w.now.getTime() - 3 * DAY), receipt: false });
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  expect(!(await jobOf(w, refOf('SALES', oldSale.id))), 'history is not queued');
  const j = await jobOf(w, refOf('SALES', sale.id));
  expect(j && j.state === 'QUEUED' && j.action === 'CREATE' && j.lane === 'VOUCHER', 'new sale queued as a CREATE voucher');
  expect(j?.payloadXml.includes(`REMOTEID="${sale.id}"`) && j.docNo === sale.docNo, 'payload names the ERP reference and the invoice number');
  const chips = await w.read.chips('CTL', `${refOf('SALES', oldSale.id)},${refOf('SALES', sale.id)}`);
  expect(!chips[refOf('SALES', oldSale.id)] && chips[refOf('SALES', sale.id)]?.label === 'Queued', 'chip only for the queued sale');
  for (const c of Object.values(chips)) expect(Object.keys(c).sort().join() === 'label,tone', 'a chip carries a word, never a value');
});

it('a counter receipt minted before its invoice waits, held, and is built when the invoice exists', async () => {
  const w = await world();
  const sale = addSale(w, { ready: false });
  await scanNow(w);
  const r = await jobOf(w, refOf('RECEIPT', sale.receiptId!));
  expect(r?.state === 'HELD' && r.payloadXml === '' && /Waits for the invoice/.test(r.heldReason ?? ''), 'receipt held, never an error');
  // The release finishes: the invoice is stamped
  const row = w.readers.views.get('v_tally_sales')!.find((x) => x.doc_id === sale.id)!;
  Object.assign(row, { doc_no: 'CR-00099/26-27', at: new Date(w.now.getTime() - 30 * 60_000), invoice_date: ist(w.now), ready: true });
  w.readers.add('v_tally_invoice_documents', { company_id: 'CTL', order_id: sale.id, document_id: 'd99', doc_no: 'CR-00099/26-27', series_key: 'CR', fy: '26-27', series_no: 99, invoice_date: row.at, is_sandbox: false, key: '||', irn: null });
  await scanNow(w);
  const s = await jobOf(w, refOf('SALES', sale.id));
  const r2 = await jobOf(w, refOf('RECEIPT', sale.receiptId!));
  expect(s && r2.payloadXml.includes('CR-00099/26-27') && r2.dependsOn.includes(s.id), 'receipt rebuilt with its bill and waits for the sale');
  expect(r2.state === 'HELD' && /Waits for CR-00099/.test(r2.heldReason ?? ''), 'held behind its invoice');
});

it('masters go first, and a voucher waits for its new master', async () => {
  const w = await world();
  // Made after the pairing's baseline: a new ledger (one made in the same millisecond was in the book when it was taken)
  await new Promise((r) => setTimeout(r, 5));
  w.readers.add('v_tally_suppliers', { company_id: 'CTL', supplier_id: 'sup-new', code: 'S9', name: 'Queue Test Traders', tally_name: null, gstin: '29AAKFM7706Q1ZE', state_code: '29', address: 'X', payment_terms_days: 15, sister_company: null, at: new Date(), key: 'k9' });
  addSale(w, { receipt: false });
  await scanNow(w);
  const m = await jobOf(w, refOf('LEDGER_SUPPLIER', 'sup-new'));
  expect(m?.lane === 'MASTER' && m.action === 'CREATE', 'new supplier queued as a master');
  const first: any = await w.agent.lease(AGENT, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.0.0');
  expect(first?.kind === 'LEDGER_SUPPLIER' && first.request.kind === 'IMPORT_MASTERS', 'the master is leased first');
  const again: any = await w.agent.lease(AGENT, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.0.0');
  expect(again?.jobId === first.jobId, 'asking again returns the job already held, never a second one');
});

it('each sales series posts in number order, the rest waiting behind a stuck one', async () => {
  const w = await world();
  const a = addSale(w, { no: 5, receipt: false, at: new Date(w.now.getTime() - 2 * HOUR) });
  const b = addSale(w, { no: 6, receipt: false, at: new Date(w.now.getTime() - HOUR) });
  await scanNow(w);
  const jb = await jobOf(w, refOf('SALES', b.id));
  expect(jb.state === 'HELD' && /number order/.test(jb.heldReason ?? ''), '6 is held behind 5');
  await drain(w);
  const nos = w.tally.vouchers.map((v) => v.number);
  expect(nos.indexOf(a.docNo) >= 0 && nos.indexOf(a.docNo) < nos.indexOf(b.docNo), '5 reached Tally before 6');
  expect((await jobOf(w, refOf('SALES', b.id))).state === 'SYNCED', '6 synced after 5');
});

it('an older queued alteration is superseded by a newer one; a CREATE never is; a taken-back owner change is dropped', async () => {
  const w = await world();
  const c = w.readers.views.get('v_tally_customers')![0];
  Object.assign(c, { tally_group_pending: 'BIJU', key: 'BIJU' });
  await scanNow(w);
  const first = await jobOf(w, refOf('LEDGER_CUSTOMER', 'cust-1'));
  expect(first?.action === 'ALTER' && first.payloadXml.includes('<PARENT>BIJU</PARENT>'), 'an older ledger is altered with its new group');
  Object.assign(c, { tally_group_pending: 'SAJU', key: 'SAJU' });
  await scanNow(w);
  const all = await jobsOf(w, refOf('LEDGER_CUSTOMER', 'cust-1'));
  expect(all.map((j) => j.state).sort().join() === 'QUEUED,SUPERSEDED', 'the older alteration is replaced');
  Object.assign(c, { tally_group_pending: null, key: 'LEKHA' });
  await scanNow(w);
  expect((await jobsOf(w, refOf('LEDGER_CUSTOMER', 'cust-1'))).every((j) => j.state === 'SUPERSEDED'), 'a move taken back before it was sent is dropped');
  // A sale's CREATE stays when an e-Way Bill alteration follows it
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  w.readers.views.get('v_tally_invoice_documents')!.find((d) => d.order_id === sale.id)!.key = '111|KL01A1|';
  w.readers.add('v_tally_eway_bills', { company_id: 'CTL', order_id: sale.id, doc_type: 'INV', status: 'ACTIVE', ewb_no: '111', generated_at: new Date(), vehicle_no: 'KL01A1', distance_km: 5, valid_upto: null });
  await scanNow(w);
  const refs = await jobsOf(w, refOf('SALES', sale.id));
  expect(refs.map((j) => j.action).join() === 'CREATE,ALTER' && refs[0].state !== 'SUPERSEDED' && refs[1].dependsOn.includes(refs[0].id), 'ALTER waits behind its CREATE');
  expect(refs[1].payloadXml.includes('<EWAYBILLDETAILS.LIST>') && refs[1].payloadXml.includes('ACTION="Alter"'), 'the alteration carries the e-Way Bill');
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
  const head = await jobOf(w, refOf('SALES', a.id));
  expect(head.attempts === 1 && head.state === 'QUEUED' && head.nextAttemptAt > new Date(), 'first retry waits for its backoff');
  expect(!(await step(w)), 'too soon: nothing is leased during the backoff');
  for (let i = 0; i < 6; i++) {
    await skipBackoff(w);
    await step(w);
  }
  const failed = await jobOf(w, refOf('SALES', a.id));
  expect(failed.state === 'FAILED' && failed.attempts === 5, 'FAILED after 5 attempts');
  expect((await w.read.chips('CTL', failed.ref))[failed.ref]?.label === 'Failed: see supervisor', 'chip says to see the supervisor');
  expect((await jobOf(w, refOf('SALES', b.id))).attempts === 0 && w.tally.vouchers.length === 0, 'the rest used no retries');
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
  const j = await jobOf(w, refOf('SALES', sale.id));
  expect(j.state === 'DLQ' && j.errorCode === 'DATE_LOCKED', 'DATE_LOCKED to a person');
  w.tally.locked = false;
  await w.actions.retry('CTL', ADMIN as any, j.id);
  await drain(w);
  expect((await jobOf(w, refOf('SALES', sale.id))).state === 'SYNCED', 'retried and synced');
  expect((await w.prisma.tallyAuditLog.count({ where: { action: 'TALLY_RETRY' } })) === 1, 'retry audited');
});

it('unknown ledger: once Tally’s names are known, Fix mapping takes only a name Tally holds and frees the others', async () => {
  const w = await world();
  const a = addSale(w, { no: 5, receipt: false, at: new Date(w.now.getTime() - 2 * HOUR) });
  const b = addSale(w, { no: 6, receipt: false });
  await scanNow(w);
  w.tally.unknownLedger = 'Hotel Sea Pearl';
  await step(w);
  const j = await jobOf(w, refOf('SALES', a.id));
  expect(j.state === 'DLQ' && j.errorCode === 'UNKNOWN_LEDGER' && j.problem?.kind === 'RENAMED', 'UNKNOWN_LEDGER with a RENAMED problem');
  // Tally's master list as read, like a real one: the voucher's own ledgers, and the party under the name it was renamed to.
  // Pre-flight checks every name a job uses against a known list, so a list holding the party alone would hold back the rest
  const system = ['GST SALES', 'CGST', 'SGST', 'IGST', 'ROUNDED OFF', 'Trade Discount', 'CARRIAGE OUTWARDS'];
  await w.prisma.tallyMasterName.createMany({ data: [...system, 'Hotel Sea Pearl (RENAMED)'].map((name) => ({ companyId: 'CTL', type: 'LEDGER', name, uploadId: 'u', seenAt: new Date() })) });
  await throws(() => w.actions.fix('CTL', ADMIN as any, j.id, 'Some other name'), 'NOT_IN_TALLY', 'a name Tally does not hold');
  await throws(() => w.actions.fix('CTL', ADMIN as any, j.id, ' '), 'NAME_REQUIRED', 'an empty name');
  const res = await w.actions.fix('CTL', ADMIN as any, j.id, 'Hotel Sea Pearl (RENAMED)');
  expect(res.freed.includes(a.docNo) && res.freed.includes(b.docNo), 'the job and the one frozen with the old name are freed');
  const confirmed = await w.prisma.tallyNameOverride.findFirst({ where: { subjectKind: 'LEDGER_NAME', subjectId: 'Hotel Sea Pearl' } }) as any;
  expect(confirmed?.source === 'RENAMED', 'checked against the list: a confirmed rename');
  w.tally.unknownLedger = null;
  await drain(w);
  const jb = await jobOf(w, refOf('SALES', b.id));
  expect(jb.state === 'SYNCED' && jb.payloadXml.includes('(RENAMED)'), 'both synced under the new name');
  expect((await w.prisma.tallyAuditLog.count({ where: { action: 'TALLY_MAPPING_FIXED' } })) === 1, 'fix audited');
});

it('unknown ledger before Tally’s list is read: the rename is taken at once and checked at the next read', async () => {
  const w = await world();
  const a = addSale(w, { no: 5, receipt: false, at: new Date(w.now.getTime() - 2 * HOUR) });
  await scanNow(w);
  w.tally.unknownLedger = 'Hotel Sea Pearl';
  await step(w);
  const j = await jobOf(w, refOf('SALES', a.id));
  const res = await w.actions.fix('CTL', ADMIN as any, j.id, 'Hotel Sea Pearl Ltd');
  expect(res.freed.includes(a.docNo), 'taken at once: no NOT_YET_AVAILABLE any more');
  const o = await w.prisma.tallyNameOverride.findFirst({ where: { subjectKind: 'LEDGER_NAME', subjectId: 'Hotel Sea Pearl' } }) as any;
  expect(o?.source === UNCHECKED_RENAME && o.tallyName === 'Hotel Sea Pearl Ltd', 'marked to check at the next read');
  const rebuilt = await jobOf(w, refOf('SALES', a.id));
  expect(rebuilt.state === 'QUEUED' && rebuilt.payloadXml.includes('Hotel Sea Pearl Ltd'), 'rebuilt with the new name');
  // The next master list does not hold it: taken back, and the waiting job is checked again before it reaches Tally
  w.tally.masterList = [{ type: 'LEDGER', name: 'Hotel Sea Pearl (RENAMED)', parent: 'Sundry Debtors' }];
  await serveReads(w, 'CTL', { masters: true });
  expect(!(await w.prisma.tallyNameOverride.findFirst({ where: { subjectKind: 'LEDGER_NAME', subjectId: 'Hotel Sea Pearl' } })), 'a rename Tally does not hold is taken back');
  const checked = await jobOf(w, refOf('SALES', a.id));
  expect(checked.state === 'DLQ' && checked.errorCode === 'NO_TALLY_NAME' && checked.payloadXml === '', 'the job goes to a person before it reaches Tally');
  // A rename the list does hold is confirmed as RENAMED
  await w.prisma.tallyNameOverride.create({ data: { companyId: 'CTL', subjectKind: 'LEDGER_NAME', subjectId: 'Old Name', tallyName: 'Hotel Sea Pearl (RENAMED)', source: UNCHECKED_RENAME, createdBy: 'usr-arun' } });
  await w.reads.requestMasters(w.prisma as any, 'CTL');
  await serveReads(w, 'CTL', { masters: true });
  expect((await w.prisma.tallyNameOverride.findFirst({ where: { subjectId: 'Old Name' } }) as any)?.source === 'RENAMED', 'confirmed at the next read');
});

it('a missing name (NO_TALLY_NAME) is taken at once, as the demo does; pre-flight still checks it against a known list', async () => {
  const w = await world();
  w.tally.masterList = ['GST SALES', 'CGST', 'SGST', 'IGST', 'ROUNDED OFF', 'Trade Discount', 'CARRIAGE OUTWARDS', 'Hotel Sea Pearl (RENAMED)'].map((name) => ({ type: 'LEDGER', name }));
  await serveReads(w, 'CTL', { masters: true });
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  const j = await jobOf(w, refOf('SALES', sale.id));
  expect(j.errorCode === 'NO_TALLY_NAME' && j.problem?.kind === 'CUSTOMER', 'pre-flight: the customer’s name is not in Tally');
  await w.actions.fix('CTL', ADMIN as any, j.id, 'A name Tally lacks');
  const again = await jobOf(w, refOf('SALES', sale.id));
  expect(again.state === 'DLQ' && again.errorCode === 'NO_TALLY_NAME' && /A name Tally lacks/.test(again.errorText), 'taken at once; the rebuilt job is refused by pre-flight, not by Fix mapping');
  await w.actions.fix('CTL', ADMIN as any, again.id, 'Hotel Sea Pearl (RENAMED)');
  expect((await jobOf(w, refOf('SALES', sale.id))).state === 'QUEUED', 'a name Tally holds passes pre-flight');
  const o = await w.prisma.tallyNameOverride.findFirst({ where: { subjectKind: 'CUSTOMER', subjectId: 'cust-1' } }) as any;
  expect(o?.tallyName === 'Hotel Sea Pearl (RENAMED)' && o.source === 'FIXED', 'kept as the customer’s Tally name');
});

it('pre-flight: a receipt with no bank for its way of being paid goes to a person; choosing the bank sends it', async () => {
  const w = await world();
  await w.prisma.tallyMapping.update({ where: { companyId: 'CTL' }, data: { tenderBanks: { UPI: null, BANK: 'bank-1', CARD: 'bank-1', CHEQUE: 'bank-1' } } });
  const sale = addSale(w, { mode: 'UPI' });
  await scanNow(w);
  const r = await jobOf(w, refOf('RECEIPT', sale.receiptId!));
  expect(r.state === 'DLQ' && r.errorCode === 'NO_TALLY_NAME' && /UPI/.test(r.errorText) && r.payloadXml === '', 'NO_TALLY_NAME, never sent');
  await throws(() => w.actions.fix('CTL', ADMIN as any, r.id, 'bank-9'), 'NOT_A_BANK', 'a bank not on the list');
  await w.actions.fix('CTL', ADMIN as any, r.id, 'bank-2');
  await drain(w);
  const r2 = await jobOf(w, refOf('RECEIPT', sale.receiptId!));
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
  const j = await jobOf(w, refOf('SALES', a.id));
  expect((await jobOf(w, refOf('SALES', b.id))).state === 'HELD', '6 waits behind the stuck 5');
  await throws(() => w.actions.resolve('CTL', ADMIN as any, j.id, ''), 'NOTE_REQUIRED', 'a note is required');
  await w.actions.resolve('CTL', ADMIN as any, j.id, 'Accounts entered it by hand');
  expect((await jobOf(w, refOf('SALES', a.id))).state === 'RESOLVED' && (await jobOf(w, refOf('SALES', b.id))).state === 'QUEUED', 'resolved, and 6 can go');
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
  const j = await jobOf(w, refOf('SALES', sale.id));
  expect(j.state === 'QUEUED' && j.outcomeUnknown && w.tally.vouchers.length === 1, 'saved in Tally, outcome unknown');
  await skipBackoff(w);
  const leased: any = await w.agent.lease(AGENT, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.0.0');
  expect(leased?.step === 'LOOKUP' && leased.request.kind === 'EXPORT_VOUCHER_BY_REMOTEID', 'the next step is a lookup');
  let cur = { attemptId: leased.attemptId, step: leased.step, request: leased.request };
  for (let i = 0; i < 4 && cur; i++) {
    const ans: any = await w.agent.result(AGENT, 'CTL', leased.jobId, { attemptId: cur.attemptId, step: cur.step, ...w.tally.answer(cur.step, cur.request) });
    cur = ans.next;
  }
  const after = await jobOf(w, refOf('SALES', sale.id));
  const history = await w.prisma.tallyAttempt.findMany({ where: { jobId: after.id } });
  expect(after.state === 'SYNCED' && history.some((h: any) => h.outcome === 'FOUND_ALREADY'), 'found already, synced');
  expect(w.tally.vouchers.length === 1, 'never posted twice');
});

it('the same attempt reported twice gets the same answer and changes nothing; an old attempt is refused', async () => {
  const w = await world();
  addSale(w, { receipt: false });
  await scanNow(w);
  const leased: any = await w.agent.lease(AGENT, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.0.0');
  const body = { attemptId: leased.attemptId, step: leased.step, ...w.tally.answer(leased.step, leased.request) };
  const first: any = await w.agent.result(AGENT, 'CTL', leased.jobId, body);
  const again: any = await w.agent.result(AGENT, 'CTL', leased.jobId, body);
  expect(first.next?.step === 'READ_BACK' && again.jobState === first.jobState && w.tally.vouchers.length === 1, 'idempotent result');
  await throws(() => w.agent.result(AGENT, 'CTL', leased.jobId, { ...body, attemptId: 'not-this-one' }), 'STALE_ATTEMPT', 'an unknown attempt');
});

it('a duplicate number entered directly in Tally goes to a person', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  w.tally.duplicateNext = true;
  await step(w);
  expect((await jobOf(w, refOf('SALES', sale.id))).errorCode === 'DUPLICATE_NUMBER', 'DUPLICATE_NUMBER to a person');
});

// ---------------------------------------------------------------------------
// Every document type, the arithmetic, roles and signs (pure builders)
// ---------------------------------------------------------------------------

function salesDoc(b: Book, extra: Record<string, any> = {}, lines = [{ qty: 2, price: 52.5, gst: 5, item: 'item-1', godown: 'gdn-chk' }]) {
  const la = lines.map((l) => lineAmounts(l.qty, l.price, l.gst, false));
  const t = orderTotals(la, extra.extra_charges ?? 0, extra.discount_amount ?? 0);
  return {
    h: { company_id: b.companyId, doc_id: 'so-1', order_no: 'SO-1', doc_no: 'CR-00005/26-27', at, invoice_date: ist(at), ready: true, cancelled: false, revoked_at: null, status: 'COMPLETED_COUNTER', released_at: at, channel: 'RETAIL', series_prefix: 'CR', price_level: 'CASH_AND_CARRY', customer_id: 'cust-1', customer_name: 'Hotel Sea Pearl', customer_gstin: null, sister_company: null, place_of_supply: '32', is_inter_state: false, delivery_required: false, credit_amount: 0, subtotal: t.subtotal, cgst_amount: t.cgstAmount, sgst_amount: t.sgstAmount, igst_amount: 0, extra_charges: t.extraCharges, discount_amount: t.discountAmount, round_off: t.roundOff, grand_total: t.grandTotal, ...extra },
    lines: lines.map((l, k) => ({ company_id: b.companyId, doc_id: 'so-1', line_id: `l${k}`, item_id: l.item, sku: null, item_name: null, uom: null, hsn_code: null, godown_id: l.godown, requested_qty: l.qty, verified_qty: l.qty, unit_price: l.price, gst_rate: l.gst, taxable_amount: la[k].taxableAmount, cgst_amount: la[k].cgstAmount, sgst_amount: la[k].sgstAmount, igst_amount: 0, line_total: la[k].lineTotal })),
    document: null, eway: null,
  } as any;
}

function creditNote(b: Book, opts: { qty?: number | null; value?: number; allocations?: any[]; onAccount?: number; inspection?: any; refundCash?: boolean } = {}) {
  const l = opts.qty != null ? lineAmounts(opts.qty, 52.5, 5, false) : (() => { const tx = opts.value ?? 5; const g = Math.round(tx * 2.5) / 100; return { taxableAmount: tx, cgstAmount: g, sgstAmount: g, igstAmount: 0, lineTotal: tx + 2 * g }; })();
  const t = orderTotals([l]);
  return {
    h: { company_id: b.companyId, doc_id: 'cn-1', doc_no: 'CTL/CN-281/26-27', series_no: 281, fy: '26-27', kind: 'PRICE_CORRECTION', status: 'ISSUED', customer_id: 'cust-1', order_id: 'so-1', invoice_no: 'CR-00005/26-27', reason: 'RATE_CORRECTION', note: null, is_inter_state: false, subtotal: t.subtotal, cgst_amount: t.cgstAmount, sgst_amount: t.sgstAmount, igst_amount: 0, discount_amount: 0, round_off: t.roundOff, total: t.grandTotal, on_account: opts.onAccount ?? t.grandTotal, refund_cash: !!opts.refundCash, cash_refunded: 0, has_goods: opts.qty != null, inspection_id: opts.inspection ? 'ins-1' : null, inspected_at: null, at, ready: true, cancelled: false, key: '' },
    lines: [{ doc_id: 'cn-1', line_id: 'cl1', line_no: 1, item_id: 'item-1', item_name: null, uom: 'Kg', order_item_id: 'l0', qty: opts.qty ?? null, rate: opts.qty != null ? 52.5 : null, gst_rate: 5, taxable_amount: l.taxableAmount, cgst_amount: l.cgstAmount, sgst_amount: l.sgstAmount, igst_amount: 0, line_total: l.lineTotal, godown_id: 'gdn-chk', good_qty: null, damaged_qty: null, not_received_qty: null }],
    allocations: opts.allocations ?? [], returns: opts.inspection ? [opts.inspection] : [], document: null, order: null,
  } as any;
}

it('every document produces balanced XML in its voucher type', async () => {
  const b = book();
  const sale = V.salesVoucher(b, salesDoc(b));
  expect(sale.voucherType === 'Sales (R) Retail' && balanced(sale.xml), 'sales');
  const receipt = V.receiptVoucher(b, { h: { company_id: 'CTL', doc_id: 'r1', doc_no: 'RCT-1', customer_id: 'cust-1', order_id: 'so-1', context: 'COUNTER', total: 110, at, ready: true, key: '' }, allocations: [], tenders: [{ doc_id: 'r1', component_id: 'c', mode: 'CASH', amount: 60, reference: null, bank_name: null, cheque_date: null }, { doc_id: 'r1', component_id: 'd', mode: 'CHEQUE', amount: 50, reference: '000123', bank_name: 'Federal Bank', cheque_date: at }], order: salesDoc(b).h });
  expect(receipt.voucherType === 'Receipt' && balanced(receipt.xml) && !receipt.xml.includes('<VOUCHERNUMBER>'), 'receipt, numbered by Tally');
  const petty = V.pettyVoucher(b, { company_id: 'CTL', doc_id: 'p1', doc_no: 'PCV-1', head_id: 'head-1', paid_to: 'Tea stall', amount: 120, status: 'PAID', at, ready: true, cancelled: false, key: '' });
  expect(petty.voucherType === 'Payment' && balanced(petty.xml) && petty.xml.includes('STAFF WELFARE'), 'petty cash');
  const md = V.cashToMdVoucher(b, { company_id: 'CTL', doc_id: 'm1', doc_no: 'CMD-1', amount: 500, note: null, debit_ledger: 'CASH TAKEN BY MD', credit_ledger: 'CASH IN HAND - OFFICE', at, ready: true, cancelled: false, key: '' });
  expect(balanced(md.xml) && md.xml.includes('CASH TAKEN BY MD'), 'cash to the MD');
  for (const type of ['DEPOSIT', 'WITHDRAWAL', 'BANK_TO_BANK'] as const) {
    const c = V.contraVoucher(b, { company_id: 'CTL', doc_id: `c-${type}`, doc_no: 'CTR-1', type, from_bank_id: 'bank-1', to_bank_id: 'bank-2', amount: 300, reference: 'REF', note: null, at, ready: true, cancelled: false, key: '' });
    expect(c.voucherType === 'Contra' && balanced(c.xml), `contra ${type}`);
  }
  for (const [name, d] of [['goods', creditNote(b, { qty: 1 })], ['value', creditNote(b, { value: 5 })]] as const) {
    const n = V.creditNoteVoucher(b, d);
    expect(n.voucherType === 'Credit Note' && balanced(n.xml) && n.seriesKey === 'CN' && n.seriesNo === 281, `credit note ${name}`);
  }
  const adj = V.stockDocVoucher(b, { h: { company_id: 'CTL', doc_id: 'sd1', doc_no: 'ADJ-1', kind: 'ADJUSTMENT', source: 'MANUAL', reason: 'SHORT_FOUND', note: null, godown_id: 'gdn-chk', at, ready: true, key: '' }, lines: [{ line_id: 'x', doc_id: 'sd1', item_id: 'item-1', qty: -1, tally_stock_item: null }], cost: [{ line_id: 'x', doc_id: 'sd1', value: -48.75 }] })!;
  expect(adj.voucherType === 'Stock Journal' && balanced(adj.xml) && adj.xml.includes('INVENTORYENTRIESOUT.LIST'), 'adjustment out');
  const wo = V.stockDocVoucher(b, { h: { company_id: 'CTL', doc_id: 'sd2', doc_no: 'WO-1', kind: 'WRITE_OFF', source: 'MANUAL', reason: 'DAMAGED', note: null, godown_id: 'gdn-chk', at, ready: true, key: '' }, lines: [{ line_id: 'y', doc_id: 'sd2', item_id: 'item-1', qty: 1, tally_stock_item: null }], cost: [{ line_id: 'y', doc_id: 'sd2', value: 48.75 }] })!;
  expect(balanced(wo.xml) && wo.xml.includes('INVENTORYENTRIESOUT.LIST'), 'write-off goes out');
  const refund = V.refundVoucher(b, { company_id: 'CTL', doc_id: 'cn-1', cn_no: 'CTL/CN-281/26-27', customer_id: 'cust-1', cash_refunded: 20, at, ready: true, cancelled: false, key: '' });
  const rp = parseVoucher(refund.xml);
  expect(rp.voucherType === 'Payment' && rp.ledgers[0].bills[0].type === 'Agst Ref' && balanced(refund.xml) && refund.parents.includes('CREDIT_NOTE:cn-1') && refund.remoteId === 'cn-1-R', 'refund against the note, after it');
});

it('credit notes: New Ref on account, value-only lines carry no quantity, Agst Ref netted per bill', async () => {
  const b = book();
  const onAccount = parseVoucher(V.creditNoteVoucher(b, creditNote(b, { value: 5 })).xml);
  const party = onAccount.ledgers.find((l) => l.party)!;
  expect(party.bills.map((x) => x.type).join() === 'New Ref' && party.bills[0].name === 'CTL/CN-281/26-27', 'New Ref named after the note');
  expect(!V.creditNoteVoucher(b, creditNote(b, { value: 5 })).xml.includes('<ACTUALQTY>'), 'value-only: no quantity tags');
  const d = creditNote(b, { value: 5, onAccount: 0, allocations: [
    { doc_id: 'cn-1', allocation_id: 'a1', bill_id: 'bill-1', ref: 'CR-00005/26-27', amount: 5.26, source: 'ISSUE', created_at: at, bill_order_id: 'so-1' },
    { doc_id: 'cn-1', allocation_id: 'a2', bill_id: 'bill-2', ref: 'CR-00004/26-27', amount: 3, source: 'SET_OFF', created_at: at, bill_order_id: 'so-0' },
    { doc_id: 'cn-1', allocation_id: 'a3', bill_id: 'bill-2', ref: 'CR-00004/26-27', amount: -3, source: 'REVERSAL', created_at: at, bill_order_id: 'so-0' },
  ] });
  const bills = parseVoucher(V.creditNoteVoucher(b, d).xml).ledgers.find((l) => l.party)!.bills;
  expect(bills.length === 1 && bills[0].type === 'Agst Ref' && bills[0].name === 'CR-00005/26-27', 'a bill netted to zero is left out');
});

it('returned goods reach Tally at the inspection sign-off: actual 0 at issue, good + damaged after', async () => {
  const b = book();
  const atIssue = parseVoucher(V.creditNoteVoucher(b, creditNote(b, { qty: 3 })).xml);
  expect(atIssue.stock[0].qty === 0 && V.creditNoteVoucher(b, creditNote(b, { qty: 3 })).xml.includes('<BILLEDQTY>3.000 Kg</BILLEDQTY>'), 'billed 3, actual 0 at issue');
  const inspection = { company_id: 'CTL', inspection_id: 'ins-1', credit_note_id: 'cn-1', status: 'INSPECTED', inspected_at: at, line_id: 'il', credit_note_line_id: 'cl1', item_id: 'item-1', returned_qty: 3, godown_id: 'gdn-wm', good_qty: 1, damaged_qty: 1, not_received_qty: 1, tally_stock_item: null };
  const signed = V.creditNoteVoucher(b, creditNote(b, { qty: 3, inspection }), 'ALTER');
  const p = parseVoucher(signed.xml);
  expect(p.stock[0].qty === 2 && p.stock[0].item === 'WM-Sugar 1kg' && signed.xml.includes('ACTION="Alter"'), 'good + damaged into the WM- item it went back to');
  expect(signed.xml.includes('<GODOWNNAME>Main Location</GODOWNNAME>') && signed.xml.includes('<BATCHNAME>Primary Batch</BATCHNAME>'), 'Tally’s godown and batch');
});

it('a release and a transfer Tally cannot see give no voucher; a transfer to World Market posts to the WM- item', async () => {
  const b = book();
  expect(V.stockDocVoucher(b, { h: { company_id: 'CTL', doc_id: 'r', doc_no: 'REL-1', kind: 'RELEASE', source: null, reason: null, note: null, godown_id: 'gdn-chk', at, ready: true, key: '' }, lines: [], cost: [] }) === null, 'release: no voucher');
  const same = { h: { company_id: 'CTL', doc_id: 't0', doc_no: 'DC-0', from_godown_id: 'gdn-chk', to_godown_id: 'gdn-chk', status: 'RECEIVED', at, ready: true, key: '' }, lines: [{ doc_id: 't0', line_id: 'tl', item_id: 'item-1', qty: 1 }], cost: [{ line_id: 'tl', doc_id: 't0', value: 10 }] };
  expect(V.transferVoucher(b, same as any) === null, 'same Tally item: no voucher');
  const toWm = V.transferVoucher(b, { ...same, h: { ...same.h, to_godown_id: 'gdn-wm' } } as any)!;
  const p = parseVoucher(toWm.xml);
  expect(p.stock.find((s) => s.qty < 0)?.item === 'Sugar 1kg' && p.stock.find((s) => s.qty > 0)?.item === 'WM-Sugar 1kg' && toWm.masters.includes('WM_ITEM:item-1'), 'main out, WM- in, WM- master needed');
  const wm = V.wmItemMaster(b, b.items.get('item-1')!);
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

it('every line keeps Tally’s roles and signs; receipts settle by Agst Ref; supplier payments by the supplier’s bill number', async () => {
  const b = book();
  const v = parseXml(V.salesVoucher(b, salesDoc(b)).xml);
  const lines = LEDGER_LISTS.flatMap((x) => filled(v, x));
  const party = lines.find((l) => val(l, 'ISPARTYLEDGER') === 'Yes')!;
  expect(val(party, 'ISDEEMEDPOSITIVE') === 'Yes' && num(val(party, 'AMOUNT')) < 0, 'party debit, deemed positive');
  expect(lines.filter((x) => val(x, 'ISPARTYLEDGER') !== 'Yes').every((l) => val(l, 'ISDEEMEDPOSITIVE') === 'No'), 'every other sale line No');
  expect(kids(kids(v, 'ALLINVENTORYENTRIES.LIST')[0], 'BATCHALLOCATIONS.LIST').length === 1, 'one batch allocation');
  const r = parseVoucher(V.receiptVoucher(b, { h: { company_id: 'CTL', doc_id: 'r1', doc_no: 'RCT-1', customer_id: 'cust-1', order_id: 'so-1', context: 'COUNTER', total: 110, at, ready: true, key: '' }, allocations: [], tenders: [{ doc_id: 'r1', component_id: 'c', mode: 'CASH', amount: 110, reference: null, bank_name: null, cheque_date: null }], order: salesDoc(b).h }).xml);
  expect(JSON.stringify(r.ledgers.find((l) => l.amount > 0)!.bills) === JSON.stringify([{ name: 'CR-00005/26-27', type: 'Agst Ref', amount: 110 }]), 'receipt Agst Ref the invoice');
  const pay = parseVoucher(V.supplierPaymentVoucher(b, { h: { company_id: 'CTL', doc_id: 'p1', doc_no: 'PAY-1', supplier_id: 'sup-1', amount: 500, mode: 'BANK', reference: 'NEFT1', bank_name: null, cheque_date: null, from_counter: false, at, ready: true, key: '' }, allocations: [{ doc_id: 'p1', bill_id: 'pb-1', ref: 'PB-1', amount: 500, supplier_bill_no: 'KT/889', bill_status: 'ACCEPTED' }] }).xml);
  expect(pay.ledgers.find((l) => l.party && l.ledger === 'Kerala Traders')!.bills[0].name === 'KT/889', 'Agst Ref by the supplier’s bill number');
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
  const j = await jobOf(w, refOf('SALES', sale.id));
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
  const j = await jobOf(w, refOf('SALES', sale.id));
  const one = await w.read.xmlDownload('CTL', { jobId: j.id });
  expect(/\.xml$/.test(one.filename) && one.banner === 'Simulated: nothing is sent to a real Tally', 'one job, with the banner');
  const json = await w.read.xmlJob('CTL', j.id);
  expect(json.filename === one.filename && json.count === 1 && json.xml === (await xmlText(one)) && json.xml.includes('<ENVELOPE>'), 'one job as the demo’s JSON { filename, xml, count }');
  const d = j.docDate.toISOString().slice(0, 10);
  const many = await w.read.xmlDownload('CTL', { from: d, to: d });
  expect(many.count >= 1, 'a date range');
  await throws(() => w.read.xmlDownload('CTL', { from: '2001-01-01', to: '2001-01-02' }), 'NOTHING', 'empty range');
  await throws(() => w.read.xmlDownload('CTL', { from: '2001-01-02', to: '2001-01-01' }), 'DATE_RANGE', 'from after to');
});

it('the queue adds no audit lines by itself, every person’s step is audited, and no audit line names a cost', async () => {
  const w = await world();
  const before = await w.prisma.tallyAuditLog.count();
  addSale(w);
  w.readers.set('v_tally_stock_docs', [{ company_id: 'CTL', doc_id: 'sd1', doc_no: 'ADJ-1', kind: 'ADJUSTMENT', source: 'MANUAL', reason: 'SHORT_FOUND', note: null, godown_id: 'gdn-chk', at: new Date(w.now.getTime() - HOUR), ready: true, key: '' }]);
  w.readers.set('v_analytics_stock_doc_lines', [{ line_id: 'x', doc_id: 'sd1', item_id: 'item-1', qty: -1, tally_stock_item: null }]);
  w.readers.set('v_stock_doc_cost', [{ line_id: 'x', doc_id: 'sd1', value: -123.45 }]);
  await scanNow(w);
  await drain(w);
  expect((await w.prisma.tallyAuditLog.count()) === before, 'scan and sending wrote no audit line');
  const sd = await jobOf(w, refOf('STOCK_DOC', 'sd1'));
  expect(sd.payloadXml.includes('123.45'), 'the XML holds the cost, for tally:view only');
  await w.actions.pause('CTL', ADMIN as any, true);
  await w.actions.pause('CTL', ADMIN as any, false);
  const logs = await w.prisma.tallyAuditLog.findMany({});
  expect(logs.filter((l: any) => l.action === 'TALLY_PAUSED').length === 2, 'pause and resume audited');
  expect(logs.every((l: any) => !String(l.detail).includes('123.45')), 'no audit line names a cost');
});

it('search finds a job by number or ERP reference, with its history', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  await drain(w);
  expect((await w.read.search('CTL', sale.docNo))[0]?.docNo === sale.docNo, 'by number');
  expect((await w.read.search('CTL', sale.id))[0]?.docNo === sale.docNo, 'by ERP reference');
  const view = await w.read.job('CTL', (await jobOf(w, refOf('SALES', sale.id))).id);
  expect(view.history.length > 0 && view.plain.length > 0 && view.xml.includes('<ENVELOPE>') && /unproven/.test(view.honesty), 'job view');
});

// ---------------------------------------------------------------------------
// Supplier bills across godowns (f9f596d)
// ---------------------------------------------------------------------------

function bill(b: Book, lines: { qty: number; rate: number }[], split: { line: number; godown: string; qty: number; t: number }[]) {
  const la = lines.map((l) => lineAmounts(l.qty, l.rate, 5, false));
  const t = orderTotals(la);
  return {
    h: { company_id: 'CTL', doc_id: 'pb-1', doc_no: 'PB-1', supplier_id: 'sup-1', supplier_bill_no: 'KT/889', bill_date: ist(at), is_inter_state: false, subtotal: t.subtotal, cgst_amount: t.cgstAmount, sgst_amount: t.sgstAmount, igst_amount: 0, round_off: t.roundOff, grand_total: t.grandTotal, status: 'ACCEPTED', grn_ids: [], first_grn_godown_id: 'gdn-chk', at, ready: true, cancelled: false, key: '' },
    lines: lines.map((l, k) => ({ doc_id: 'pb-1', line_id: `bl${k}`, po_line_id: `po${k}`, item_id: 'item-1', item_name: null, qty: l.qty, rate: l.rate, gst_rate: 5, taxable_amount: la[k].taxableAmount, cgst_amount: la[k].cgstAmount, sgst_amount: la[k].sgstAmount, igst_amount: 0, line_total: la[k].lineTotal })),
    split: split.map((s, k) => ({ doc_id: 'pb-1', line_id: `bl${s.line}`, grn_id: `g${k}`, grn_no: `GRN-${k}`, grn_created_at: new Date(at.getTime() + s.t), godown_id: s.godown, accepted_qty: s.qty })),
  } as any;
}

it('one line received at both godowns splits, its rows add up to the paisa; billed less fills the earlier note first', async () => {
  const b = book();
  const p = parseVoucher(V.purchaseVoucher(b, bill(b, [{ qty: 10, rate: 33.33 }], [{ line: 0, godown: 'gdn-chk', qty: 4, t: 0 }, { line: 0, godown: 'gdn-wm', qty: 6, t: 1000 }])).xml);
  expect(p.stock.map((r) => r.qty).join() === '4,6' && !p.stock[0].item.startsWith('WM-') && p.stock[1].item.startsWith('WM-'), 'main 4, WM- 6');
  expect(Math.round(p.stock.reduce((s, r) => s + Math.abs(r.amount), 0) * 100) / 100 === 333.3, 'rows add up to the paisa');
  const less = parseVoucher(V.purchaseVoucher(b, bill(b, [{ qty: 5, rate: 50 }], [{ line: 0, godown: 'gdn-chk', qty: 4, t: 0 }, { line: 0, godown: 'gdn-wm', qty: 6, t: 1000 }])).xml);
  expect(less.stock.map((r) => r.qty).join() === '4,1', 'billed less: earlier note first');
  const none = parseVoucher(V.purchaseVoucher(b, bill(b, [{ qty: 3, rate: 10 }], [])).xml);
  expect(none.stock.every((r) => !r.item.startsWith('WM-')) && balanced(V.purchaseVoucher(b, bill(b, [{ qty: 3, rate: 10 }], [])).xml), 'no receiving note: the main item');
});

// ---------------------------------------------------------------------------
// Reading from Tally: the agent's side of read requests and uploads
// ---------------------------------------------------------------------------

const sha = (xml: string) => createHash('sha256').update(xml, 'utf8').digest('hex');

/**
 * The agent collects every waiting read request, exports it from the fake Tally and uploads it; each is then parsed. Like the
 * real agent, every part and every failure names the exportId the request was leased with (agent protocol section 10).
 */
async function serveReads(w: World, company = 'CTL', opts: { masters?: boolean; from?: string; tooLarge?: (r: any) => boolean } = {}) {
  for (let round = 0; round < 10; round++) {
    const { requests } = (await w.agent.readRequests(AGENT, company, 20)) as { requests: any[] };
    if (!requests.length) return;
    for (const r of requests) {
      const run = { requestId: r.requestId, exportId: r.exportId, part: 1, parts: 1 };
      if (r.kind === 'EXPORT_MASTERS' && !opts.masters) {
        await w.agent.upload(AGENT, company, { ...run, error: 'not in this case' } as any);
        continue;
      }
      if (opts.tooLarge?.(r)) {
        await w.agent.upload(AGENT, company, { ...run, error: 'EXPORT_TOO_LARGE: over 5 MB' } as any);
        continue;
      }
      const xml = w.tally.exportFor(r.kind, r.params, opts.from);
      await w.agent.upload(AGENT, company, { ...run, sha256: sha(xml), xml } as any);
      await w.reads.process(r.requestId);
    }
  }
}

/** A regular read now, as after Send next. */
async function regularRead(w: World, company = 'CTL', from?: string) {
  await w.reads.requestRegularRead(w.prisma as any, await conn(w, company));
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
  w.tally.edit(await masterIdOf(w, refOf('SALES', sale.id)), `>-${sale.total.toFixed(2)}<`, `>-${(sale.total - 10).toFixed(2)}<`);
  await regularRead(w);
  const d = await difference(w, 'EDITED');
  expect(d && d.foundBy === 'READ' && d.jobRef === refOf('SALES', sale.id), 'an EDITED difference, found by the regular read');
  const job = await jobOf(w, refOf('SALES', sale.id));
  expect(job.state === 'DRIFT', 'the job differs from Tally');
  const view = diffView(d, job);
  expect(view.appLines!.length > 0 && view.tallyLines.length > 0 && view.appTotal === sale.total && view.tallyTotal === Math.round((sale.total - 10) * 100) / 100, 'both sides, line by line');
  expect(w.readers.views.get('v_tally_sales')!.find((r) => r.doc_id === sale.id)!.grand_total === sale.total, 'the invoice is unchanged');
  expect((await w.prisma.tallyAuditLog.count()) === before, 'the automatic read adds no audit line');
  const c = await conn(w);
  expect(Number(c.readWatermark) === w.tally.alter, 'the watermark moves to the highest alteration read');
  await regularRead(w);
  expect((await w.prisma.tallyDifference.count({ where: { kind: 'EDITED' } })) === 1, 'reading again opens nothing new');
});

it('Send next asks for a regular read', async () => {
  const w = await world();
  addSale(w, { receipt: false });
  await scanNow(w);
  await w.actions.sendNext('CTL');
  expect((await w.prisma.tallyReadRequest.count({ where: { kind: 'EXPORT_ALTERED_SINCE', state: 'PENDING' } })) === 1, 'one read waits for the agent');
  await w.actions.sendNext('CTL');
  expect((await w.prisma.tallyReadRequest.count({ where: { kind: 'EXPORT_ALTERED_SINCE' } })) === 1, 'never two at once');
});

it('re-sending the app’s version alters the voucher in Tally: no second voucher, and it matches again', async () => {
  const w = await world();
  const sale = addSale(w);
  await scanNow(w);
  await drain(w);
  w.tally.edit(await masterIdOf(w, refOf('SALES', sale.id)), `>-${sale.total.toFixed(2)}<`, `>-${(sale.total - 10).toFixed(2)}<`);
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
  w.tally.edit(await masterIdOf(w, refOf('SALES', sale.id)), `>-${sale.total.toFixed(2)}<`, `>-${(sale.total - 10).toFixed(2)}<`);
  await regularRead(w);
  const d = await difference(w, 'EDITED');
  await throws(() => w.differences.accept('CTL', ADMIN as any, d.id, ''), 'NOTE_REQUIRED', 'a note is required');
  const view = await w.differences.accept('CTL', ADMIN as any, d.id, 'Rate agreed by phone');
  expect(view.state === 'ACCEPTED' && view.note === 'Rate agreed by phone', 'accepted with the note');
  expect(/raise a credit note for ₹10\.00 against/.test(view.appEffect ?? ''), 'says the credit note the app would need');
  expect(w.readers.views.get('v_tally_sales')!.find((r) => r.doc_id === sale.id)!.grand_total === sale.total, 'the invoice is unchanged');
  expect((await w.prisma.tallyAuditLog.count({ where: { action: 'TALLY_DIFFERENCE_ACCEPTED' } })) === 1, 'audited');
  expect((await w.read.chips('CTL', refOf('SALES', sale.id)))[refOf('SALES', sale.id)]?.label === 'In Tally', 'the chip says In Tally');
  const run = await nightlyRun(w);
  expect(run.vouchers[0]?.cause.includes('accepted') && run.clean === true, 'the nightly check names it as accepted, and is clean');
});

it('a voucher deleted in Tally is found at night and can be re-sent, and the look-up keeps it to one', async () => {
  const w = await world();
  const sale = addSale(w);
  await scanNow(w);
  await drain(w);
  w.tally.delete(await masterIdOf(w, refOf('SALES', sale.id)));
  await regularRead(w);
  expect(!(await difference(w, 'DELETED')), 'the regular read cannot see a deletion');
  const run = await nightlyRun(w);
  expect(run.clean === false, 'not clean');
  const d = await difference(w, 'DELETED');
  expect(d && d.foundBy === 'NIGHTLY' && (await jobOf(w, refOf('SALES', sale.id))).state === 'DRIFT', 'missing from Tally, found at night');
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
  expect(Number((await conn(w)).readWatermark) === 100, 'the watermark stays');
});

it('the exports are read defensively: bad entries left out', async () => {
  const m = readMasterList('<ENVELOPE><HEADER><SVCURRENTCOMPANY>CHOICE TRADE LINKS</SVCURRENTCOMPANY></HEADER><LEDGER NAME="X"><PARENT>Sundry Debtors</PARENT><LEDGERENTRIES.LIST/></LEDGER><UNIT NAME="Kg"><DECIMALPLACES> 3</DECIMALPLACES></UNIT><VOUCHERTYPE NAME="Sales"/></ENVELOPE>');
  expect(m.company === 'CHOICE TRADE LINKS' && m.masters.length === 3 && m.masters.find((x) => x.type === 'UNIT')?.decimals === 3, 'masters, units with decimals, and the company');
  const v = readVouchers('<ENVELOPE><VOUCHER VCHTYPE="Payment"><DATE>20261107</DATE><MASTERID>7</MASTERID></VOUCHER><VOUCHER><DATE>not a date</DATE></VOUCHER><VOUCHER VCHTYPE="X"><DATE>20261107</DATE>');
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
  const j = await jobOf(w, refOf('SALES', sale.id));
  expect(j.state === 'DLQ' && j.errorCode === 'NO_TALLY_NAME', 'pre-flight refuses a name Tally does not hold');
  await w.actions.fix('CTL', ADMIN as any, j.id, 'Hotel Sea Pearl (RENAMED)');
  expect((await jobOf(w, refOf('SALES', sale.id))).state === 'QUEUED', 'Fix mapping takes the name; pre-flight finds it in Tally');
  // A master export that names another company never replaces the list
  w.tally.masterList = [{ type: 'LEDGER', name: 'Other' }];
  await w.reads.requestMasters(w.prisma as any, 'CTL');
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
  expect(run.verified >= 2 && (await jobOf(w, refOf('SALES', sale.id))).state === 'VERIFIED', 'sale and receipt VERIFIED');
  expect((await w.read.chips('CTL', refOf('SALES', sale.id)))[refOf('SALES', sale.id)]?.label === 'In Tally', 'still In Tally on the chip');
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
  expect((await w.prisma.tallyReadRequest.count({ where: { runId: run.id } })) === 1, 'only the day export: no closing balance or stock export');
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
  w.readers.add('v_tally_item_quantities', { company_id: 'CTL', item_id: 'item-2', godown_id: 'gdn-wm', qty_physical: 5 });
  w.tally.openingStock.set('WM-Mango Juice', 8);
  const sale = addSale(w, { receipt: false });
  Object.assign(w.readers.views.get('v_tally_sales_lines')!.find((l) => l.doc_id === sale.id)!, { item_id: 'item-2', item_name: 'Mango Juice', uom: 'Nos', godown_id: 'gdn-wm' });
  await scanNow(w);
  const run = await nightlyRun(w);
  const row = run.items.find((r: any) => r.stockItem === 'WM-Mango Juice');
  expect(row && row.app === 5 && row.tally === 7 && row.name === 'Mango Juice', 'compared as WM-Mango Juice: the 2 the unsent sale moved, not Tally’s opening 8');
});

it('nightly: runs at 02:30 once across pods, waits for every export, and keeps the latest 30 runs', async () => {
  const w = await world();
  await serveReads(w); // the master list asked for at pairing, out of the way
  const c = await conn(w);
  const first = await w.nightly.startScheduled(c);
  const second = await w.nightly.startScheduled(c);
  expect(first?.requests === 1 && second === null, 'one scheduled run a day: the 31 days in one range');
  await throws(() => w.nightly.start('CTL', ADMIN as any), 'NIGHTLY_RUNNING', 'a second run while one waits');
  // The window is one export, one range (business logic 12, step 1). It arrives in two parts, split on voucher boundaries as
  // the agent splits a large export, and the run waits for every part
  const { requests } = (await w.agent.readRequests(AGENT, 'CTL', 1)) as { requests: any[] };
  const r = requests[0];
  const dayAfter = (d: string) => new Date(Date.parse(`${d}T00:00:00Z`) + DAY).toISOString().slice(0, 10);
  const parts = [w.tally.exportFor(r.kind, { from: r.params.from, to: r.params.from }), w.tally.exportFor(r.kind, { from: dayAfter(r.params.from), to: r.params.to })];
  await w.agent.upload(AGENT, 'CTL', { requestId: r.requestId, exportId: r.exportId, part: 1, parts: 2, sha256: sha(parts[0]), xml: parts[0] } as any);
  await w.reads.process(r.requestId);
  expect((await w.prisma.tallyNightlyRun.findUnique({ where: { id: first!.runId } }) as any).state === 'WAITING_FOR_TALLY', 'still waiting for the rest of the export');
  await w.agent.upload(AGENT, 'CTL', { requestId: r.requestId, exportId: r.exportId, part: 2, parts: 2, sha256: sha(parts[1]), xml: parts[1] } as any);
  await w.reads.process(r.requestId);
  expect((await w.prisma.tallyNightlyRun.findUnique({ where: { id: first!.runId } }) as any).state === 'DONE', 'done when the last part is in');
  for (let i = 0; i < 31; i++) await w.prisma.tallyNightlyRun.create({ data: { companyId: 'CTL', mode: 'SIMULATED', state: 'DONE', by: 'usr-arun', at: new Date(Date.now() - (i + 2) * DAY), windowFrom: new Date(), compared: {}, vouchers: [], parties: [], items: [] } });
  await nightlyRun(w);
  expect((await w.prisma.tallyNightlyRun.count({ where: { companyId: 'CTL' } })) === 30, 'only the latest 30 are kept');
});

it('nightly: an export the agent could not make is asked for again, and a run left waiting fails after 2 hours', async () => {
  const w = await world();
  await serveReads(w); // the master list asked for at pairing, out of the way
  const started = await w.nightly.start('CTL', ADMIN as any);
  const { requests } = (await w.agent.readRequests(AGENT, 'CTL', 1)) as { requests: any[] };
  await w.agent.upload(AGENT, 'CTL', { requestId: requests[0].requestId, exportId: requests[0].exportId, part: 1, parts: 1, error: 'TALLY_DOWN' } as any);
  expect((await w.prisma.tallyReadRequest.findUnique({ where: { id: requests[0].requestId } }) as any).state === 'PENDING', 'back to the agent');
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
  const job = await jobOf(w, refOf('SALES', sale.id));
  expect(job.state === 'DLQ', 'to a person');
  await w.actions.resolve('CTL', ADMIN as any, job.id, 'Accounts entered it by hand');
  w.tally.locked = false;
  const run = await nightlyRun(w);
  expect(JSON.stringify(run.unsent) === JSON.stringify([{ docNo: sale.docNo, note: 'Accounts entered it by hand' }]), 'named as not sent, with the note');
  expect(run.clean === true, 'clean: a person decided');
  expect(run.vouchers[0]?.appCount === 1 && run.vouchers[0].appTotal === sale.total && run.vouchers[0].tallyCount === 0 && run.vouchers[0].tallyTotal === 0, 'the app holds it, Tally does not');
  expect(run.vouchers[0].cause.includes(`1 not sent, closed with a note (${sale.docNo})`), 'the cause names it');
  const party = run.parties.find((r: any) => r.name === 'Hotel Sea Pearl');
  expect(party && party.tally === Math.round((party.app - sale.total) * 100) / 100 && party.cause.includes('not sent'), 'the customer row');
  expect((await jobOf(w, refOf('SALES', sale.id))).state === 'RESOLVED' && run.verified === 0, 'never counted as verified');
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
  expect((await jobOf(w, refOf('SALES', first.id))).errorCode === 'DUPLICATE_NUMBER', 'still open: settle it under Differences');
  await w.differences.resolve('CTL', ADMIN as any, d.id, 'Typing mistake in Tally');
  await w.actions.retry('CTL', ADMIN as any, (await jobOf(w, refOf('SALES', first.id))).id);
  await step(w);
  const job = await jobOf(w, refOf('SALES', first.id));
  expect(job.state === 'DLQ' && job.errorCode === 'DUPLICATE_LEFT_OUT' && /left out of the app with a note/.test(job.errorText), 'left out: nothing is left to settle');
  // Accounts deletes the entry in Tally, as the advice says
  w.tally.delete(entered.masterId);
  await w.actions.retry('CTL', ADMIN as any, job.id);
  await step(w);
  expect((await jobOf(w, refOf('SALES', first.id))).state === 'SYNCED', 'then it goes');
  expect(w.tally.vouchers.filter((v) => !v.deleted && v.number === first.docNo).length === 1, 'and nothing posts twice');
  const run = await nightlyRun(w);
  expect(run.clean === true && run.vouchers.length === 0, 'the deleted entry is no longer given as a cause');
});

it('a settled difference shows what Tally held when found, in the heading and the lines alike', async () => {
  const w = await world();
  const sale = addSale(w);
  await scanNow(w);
  await drain(w);
  w.tally.edit(await masterIdOf(w, refOf('SALES', sale.id)), `>-${sale.total.toFixed(2)}<`, `>-${(sale.total - 10).toFixed(2)}<`);
  await regularRead(w);
  const d = await difference(w, 'EDITED');
  await w.differences.resend('CTL', ADMIN as any, d.id);
  await drain(w);
  const after = await w.prisma.tallyDifference.findUnique({ where: { id: d.id } }) as any;
  const view = diffView(after, await jobOf(w, refOf('SALES', sale.id)));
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
  const one = causeFor({ ledgerName: (n) => n, itemName: (n) => n, pending: [], open: [], accepted: [{ voucherType: 'Contra', number: null, date: '2026-11-07', party: null, narration: null, ledgers: [], stock: [] }], leftOut: [], unsent: [] }, { type: 'Contra', date: '2026-11-07' });
  expect(one === '1 difference accepted with a note', 'one, not ones');
});

// ---------------------------------------------------------------------------
// Agent protocol additions: BACKUP_WINDOW, WRONG_COMPANY, a null product, lookup and expect, EXPORT_TOO_LARGE
// ---------------------------------------------------------------------------

/** Leases the next job and reports `outcome` on its first step (or on the read-back with `afterImport`). */
async function report(w: World, outcome: string, opts: { afterImport?: boolean; agentError?: string } = {}): Promise<{ jobId: string; answer: any }> {
  const job: any = await w.agent.lease(AGENT, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.0.0');
  let cur = { attemptId: job.attemptId, step: job.step, request: job.request };
  if (opts.afterImport) {
    const ans: any = await w.agent.result(AGENT, 'CTL', job.jobId, { attemptId: cur.attemptId, step: cur.step, ...w.tally.answer(cur.step, cur.request) });
    cur = ans.next;
  }
  const answer = await w.agent.result(AGENT, 'CTL', job.jobId, { attemptId: cur.attemptId, step: cur.step, outcome, agentError: opts.agentError ?? null } as any);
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
  expect(!(await w.agent.lease(AGENT, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.0.0')), 'nothing is leased during it');
  await hello(w);
  await drain(w);
  expect((await jobOf(w, refOf('SALES', sale.id))).state === 'SYNCED' && w.tally.vouchers.length === 1, 'sent once the backup ends');
});

it('BACKUP_WINDOW on a read-back: the job is looked up before anything is sent again, so it never posts twice', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  const { jobId } = await report(w, 'BACKUP_WINDOW', { afterImport: true });
  expect((await jobById(w, jobId)).outcomeUnknown === true && (await jobById(w, jobId)).attempts === 1, 'the import counted, the backup did not; looked up next');
  await hello(w);
  await drain(w);
  expect((await jobOf(w, refOf('SALES', sale.id))).state === 'SYNCED' && w.tally.vouchers.length === 1, 'one voucher in Tally');
});

it('WRONG_COMPANY: straight to a person with no retries, the health shows it, and only a person’s Retry sends it', async () => {
  const w = await world();
  const a = addSale(w, { receipt: false, no: 5, at: new Date(w.now.getTime() - 2 * HOUR) });
  addSale(w, { receipt: false, no: 6 });
  await scanNow(w);
  const { jobId } = await report(w, 'WRONG_COMPANY', { agentError: 'FOOD SOLUTIONS is loaded' });
  const j = await jobById(w, jobId);
  expect(j.state === 'DLQ' && j.errorCode === 'WRONG_COMPANY' && /FOOD SOLUTIONS is loaded/.test(j.errorText) && /Open it in Tally/.test(j.howToFix ?? j.errorText), 'to a person, with the reason');
  expect((await conn(w)).wrongCompany === true && /another company loaded/.test((await w.read.console('CTL')).health.text ?? ''), 'the health strip shows it');
  expect(!(await w.agent.lease(AGENT, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.0.0')), 'nothing else is sent to the wrong company');
  await hello(w);
  expect((await jobById(w, jobId)).state === 'DLQ' && (await conn(w)).wrongCompany === false, 'a hello with the paired company open ends the hold, but never retries by itself');
  await w.actions.retry('CTL', ADMIN as any, jobId);
  await drain(w);
  expect((await jobOf(w, refOf('SALES', a.id))).state === 'SYNCED' && w.tally.vouchers.length === 2, 'Retry from the console sends it');
});

it('hello with no product (Tally down): accepted, and no job is leased until a hello names the product', async () => {
  const w = await world();
  const { plainToInstance } = await import('class-transformer');
  const { validate } = await import('class-validator');
  const { HelloDto } = await import('../src/modules/tally/agent/dto/agent.dto');
  const body = { agentVersion: '1.0.0', tally: { product: null, reachable: false, companies: [] } };
  expect((await validate(plainToInstance(HelloDto, body))).length === 0, 'a null product passes validation');
  addSale(w, { receipt: false });
  await scanNow(w);
  await w.agent.hello({ ...AGENT, companies: ['CTL'] }, body as any);
  expect((await conn(w)).agentProduct === null, 'the product is unknown');
  expect(!(await w.agent.lease(AGENT, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.0.0')), 'no lease while it is unknown');
  await hello(w);
  await skipBackoff(w);
  expect(!!(await w.agent.lease(AGENT, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.0.0')), 'leased once a hello names FAKE');
});

it('every next step carries lookup and expect, as the lease does', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  const job: any = await w.agent.lease(AGENT, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.0.0');
  expect(job.lookup.kind === 'EXPORT_VOUCHER_BY_REMOTEID' && job.lookup.params.remoteId === sale.id && job.expect.number === sale.docNo, 'the lease');
  const ans: any = await w.agent.result(AGENT, 'CTL', job.jobId, { attemptId: job.attemptId, step: job.step, ...w.tally.answer(job.step, job.request) });
  const n = ans.next;
  expect(n.step === 'READ_BACK' && n.request.kind === 'EXPORT_VOUCHER_BY_MASTERID', 'the read-back');
  expect(n.lookup.kind === 'EXPORT_VOUCHER_BY_REMOTEID' && n.lookup.params.remoteId === sale.id && n.lookup.params.voucherType === 'Sales (R) Retail', 'lookup on next');
  expect(n.expect.remoteId === sale.id && n.expect.number === sale.docNo && typeof n.expect.masterId === 'number', 'expect on next, with Tally’s id');
});

it('EXPORT_TOO_LARGE: a nightly range is asked for again in halves until it fits, and the run finishes', async () => {
  const w = await world();
  await serveReads(w); // the master list asked for at pairing, out of the way
  const sale = addSale(w);
  await scanNow(w);
  await drain(w);
  const started = await w.nightly.start('CTL', ADMIN as any);
  const span = (r: any) => (r.kind === 'EXPORT_DAY' ? (new Date(`${r.params.to}T00:00:00Z`).getTime() - new Date(`${r.params.from}T00:00:00Z`).getTime()) / DAY + 1 : 0);
  await serveReads(w, 'CTL', { tooLarge: (r) => span(r) > 8 });
  const reqs = await w.prisma.tallyReadRequest.findMany({ where: { runId: started.runId, kind: 'EXPORT_DAY' } }) as any[];
  const split = reqs.filter((r) => r.state === 'FAILED' && /Split in two/.test(r.error));
  const done = reqs.filter((r) => r.state === 'DONE');
  expect(split.length >= 2 && done.every((r) => span({ kind: 'EXPORT_DAY', params: r.params }) <= 8), 'split in halves until each fits');
  const covered = new Set(done.flatMap((r) => { const out: string[] = []; for (let d = new Date(`${r.params.from}T00:00:00Z`).getTime(); d <= new Date(`${r.params.to}T00:00:00Z`).getTime(); d += DAY) out.push(new Date(d).toISOString().slice(0, 10)); return out; }));
  expect(covered.size === 31, 'the halves cover the 31 days once');
  const run = await w.prisma.tallyNightlyRun.findUnique({ where: { id: started.runId } }) as any;
  expect(run.state === 'DONE' && run.clean === true && (await jobOf(w, refOf('SALES', sale.id))).state === 'VERIFIED', 'the run finishes as usual');
});

it('EXPORT_TOO_LARGE: one day that will not fit fails the nightly run with the reason; a read-back that will not fit goes to a person', async () => {
  const w = await world();
  await serveReads(w);
  const started = await w.nightly.start('CTL', ADMIN as any);
  await serveReads(w, 'CTL', { tooLarge: (r) => r.kind === 'EXPORT_DAY' });
  const run = await w.prisma.tallyNightlyRun.findUnique({ where: { id: started.runId } }) as any;
  expect(run.state === 'FAILED' && /even for one day/.test(run.failedReason), 'the run shows why it failed');
  expect((await w.prisma.tallyAuditLog.count({ where: { action: 'TALLY_NIGHTLY' } })) === 1, 'audited once');
  addSale(w, { receipt: false });
  await scanNow(w);
  await throws(() => report(w, 'EXPORT_TOO_LARGE'), 'VALIDATION_FAILED', 'an import is never too large to export');
  // The refused report changed nothing: the agent still holds the job, and gets the same attempt back
  const { jobId } = await report(w, 'EXPORT_TOO_LARGE', { afterImport: true });
  const j = await jobById(w, jobId);
  expect(j.state === 'DLQ' && j.errorCode === 'EXPORT_TOO_LARGE' && j.outcomeUnknown === true, 'to a person, looked up first on any retry');
});

it('the regular read never starts from watermark 0: a synced job’s read-back, or the first nightly check, sets it first', async () => {
  const w = await world();
  await w.prisma.tallyConnection.updateMany({ where: { companyId: 'CTL' }, data: { readWatermark: BigInt(0) } });
  expect((await w.reads.requestRegularRead(w.prisma as any, await conn(w))) === false, 'not asked for from 0');
  await w.reads.schedule(await conn(w));
  await w.actions.sendNext('CTL');
  expect((await w.prisma.tallyReadRequest.count({ where: { kind: 'EXPORT_ALTERED_SINCE' } })) === 0, 'neither by the scan nor by Send next');
  // The first nightly check: the highest alteration id in its exports starts the read
  const direct = w.tally.direct('Contra', ist(new Date()), '9', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await nightlyRun(w);
  expect(Number((await conn(w)).readWatermark) === direct.alterId && !!(await difference(w, 'DIRECT')), 'set from the nightly, which found the entry itself');
  // A synced job's read-back sets it too, when nothing has
  await w.prisma.tallyConnection.updateMany({ where: { companyId: 'CTL' }, data: { readWatermark: BigInt(0) } });
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  await drain(w);
  const v = w.tally.byNumber(sale.docNo);
  expect(Number((await conn(w)).readWatermark) === v.alterId, 'set from the read-back');
  expect((await w.reads.requestRegularRead(w.prisma as any, await conn(w))) === true, 'now the regular read is asked for');
  const req = await w.prisma.tallyReadRequest.findFirst({ where: { kind: 'EXPORT_ALTERED_SINCE' } }) as any;
  expect(req.params.alterIdAfter === v.alterId, 'from that alteration id');
});

// ---------------------------------------------------------------------------
// Never twice, once Tally may hold it: review fixes
// ---------------------------------------------------------------------------

/** The world the case below works in, and a CTL lease in it with no wait. */
let w0: World | null = null;
const leaseCtl = () => w0!.agent.lease(AGENT, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.0.0') as Promise<any>;

it('a person’s Retry of a job Tally may hold starts with a lookup: refused read-back, unreadable export, export from another company', async () => {
  for (const how of ['REFUSED', 'UNREADABLE', 'OTHER_COMPANY'] as const) {
    const w = (w0 = await world());
    const sale = addSale(w, { receipt: false });
    await scanNow(w);
    const job: any = await leaseCtl();
    const ans: any = await w.agent.result(AGENT, 'CTL', job.jobId, { attemptId: job.attemptId, step: job.step, ...w.tally.answer(job.step, job.request) });
    const rb = ans.next;
    const body: any =
      how === 'REFUSED' ? { outcome: 'REFUSED_BY_AGENT', agentError: 'BAD_PARAMS: masterId' }
      : how === 'UNREADABLE' ? { outcome: 'EXPORTED', exportXml: '<ENVELOPE><BODY>' }
      : { outcome: 'EXPORTED', exportXml: '<ENVELOPE><BODY><DESC><STATICVARIABLES><SVCURRENTCOMPANY>FOOD SOLUTIONS</SVCURRENTCOMPANY></STATICVARIABLES></DESC></BODY></ENVELOPE>' };
    await w.agent.result(AGENT, 'CTL', job.jobId, { attemptId: rb.attemptId, step: 'READ_BACK', ...body });
    const j = await jobById(w, job.jobId);
    expect(j.state === 'DLQ' && j.outcomeUnknown === true, `${how}: to a person, marked for a lookup`);
    await w.actions.retry('CTL', ADMIN as any, job.jobId);
    expect((await jobById(w, job.jobId)).outcomeUnknown === true, `${how}: Retry keeps it`);
    const again: any = await leaseCtl();
    expect(again.jobId === job.jobId && again.step === 'LOOKUP', `${how}: the Retry starts with a lookup, never an import`);
    await drain(w);
    expect((await jobOf(w, refOf('SALES', sale.id))).state === 'SYNCED' && w.tally.vouchers.length === 1, `${how}: one voucher in Tally`);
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
  const ans: any = await w.agent.result(AGENT, 'CTL', job.jobId, { attemptId: job.attemptId, step: job.step, ...w.tally.answer(job.step, job.request) });
  w.tally.delete(Number((await jobById(w, job.jobId)).tallyMasterId));
  let cur: any = ans.next;
  let tries = 0;
  for (let i = 0; i < 8; i++) {
    await w.agent.result(AGENT, 'CTL', job.jobId, { attemptId: cur.attemptId, step: cur.step, ...w.tally.answer(cur.step, cur.request) });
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
  // The agent sent it, Tally saved it, and the agent went quiet past its lease
  w.tally.answer(job.step, job.request);
  await w.prisma.tallyJob.updateMany({ where: { id: job.jobId }, data: { leaseExpiresAt: new Date(Date.now() - 1000) } });
  expect(!(await leaseCtl()), 'the expired lease is not handed back');
  const j = await jobById(w, job.jobId);
  expect(j.state === 'QUEUED' && j.outcomeUnknown === true && j.errorCode === 'NO_REPLY', 'back in line, to be looked up');
  await skipBackoff(w);
  const again: any = await leaseCtl();
  expect(again.jobId === job.jobId && again.step === 'LOOKUP' && again.attemptId !== job.attemptId, 'a lookup, on a new attempt');
  await drain(w);
  expect((await jobOf(w, refOf('SALES', sale.id))).state === 'SYNCED' && w.tally.vouchers.length === 1, 'one voucher in Tally');

  // An expired read-back is looked up too, not handed back
  const w2 = (w0 = await world());
  addSale(w2, { receipt: false });
  await scanNow(w2);
  const j2: any = await leaseCtl();
  await w2.agent.result(AGENT, 'CTL', j2.jobId, { attemptId: j2.attemptId, step: j2.step, ...w2.tally.answer(j2.step, j2.request) });
  await w2.prisma.tallyJob.updateMany({ where: { id: j2.jobId }, data: { leaseExpiresAt: new Date(Date.now() - 1000) } });
  await leaseCtl();
  expect((await jobById(w2, j2.jobId)).state === 'QUEUED' && (await jobById(w2, j2.jobId)).outcomeUnknown === true, 'an expired read-back goes back to be looked up');

  // Held for FS: a CTL lease gets neither that job nor a second one
  const w3 = (w0 = await world());
  addSale(w3, { receipt: false });
  await scanNow(w3);
  await w3.prisma.tallyJob.create({
    data: {
      companyId: 'FS', mode: 'SIMULATED', ref: 'SALES:fs-1', kind: 'SALES', action: 'CREATE', lane: 'VOUCHER', docId: 'fs-1', docNo: 'FR-00001/26-27', docDate: new Date(), docAt: new Date(), key: '',
      state: 'SENDING', step: 'IMPORT', attemptId: 'a-fs', leasedBy: AGENT.clientId, leaseExpiresAt: new Date(Date.now() + 60_000),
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

it('holds read only what each waiting series needs, never its history', async () => {
  const w = (w0 = await world());
  const base = { companyId: 'CTL', mode: 'SIMULATED', kind: 'SALES', action: 'CREATE', lane: 'VOUCHER', docDate: new Date(), docAt: new Date(), key: '', seriesKey: 'CR', seriesFy: '26-27', payloadXml: '<VOUCHER/>' };
  for (let n = 1; n <= 40; n++) await w.prisma.tallyJob.create({ data: { ...base, ref: `SALES:h${n}`, docId: `h${n}`, docNo: `CR-${n}`, seriesNo: n, state: 'SYNCED' } });
  await w.prisma.seriesExpected.create({ data: { companyId: 'CTL', mode: 'SIMULATED', seriesKey: 'CR', fy: '26-27', expectedNext: 41 } });
  const j42 = await w.prisma.tallyJob.create({ data: { ...base, ref: 'SALES:h42', docId: 'h42', docNo: 'CR-42', seriesNo: 42, state: 'QUEUED' } });
  const loaded: number[] = [];
  const orig = w.prisma.tallyJob.findMany.bind(w.prisma.tallyJob);
  (w.prisma.tallyJob as any).findMany = async (args: any) => {
    const rows = await orig(args);
    if (args?.where?.seriesKey) loaded.push(rows.length);
    return rows;
  };
  const mapping = { ...defaultMapping('CTL'), backupWindows: [], sendSalesCancel: false } as any;
  await w.queue.refreshHolds(w.prisma as any, await conn(w), mapping, new Date());
  expect(loaded.length > 0 && loaded.every((n) => n <= 1), 'the series check loads no done history');
  const held = await jobById(w, j42.id);
  expect(held.state === 'HELD' && /number 41/.test(held.heldReason), 'held behind the number not yet done');
  await w.prisma.tallyJob.create({ data: { ...base, ref: 'SALES:h41', docId: 'h41', docNo: 'CR-41', seriesNo: 41, state: 'SYNCED' } });
  loaded.length = 0;
  await w.queue.refreshHolds(w.prisma as any, await conn(w), mapping, new Date());
  (w.prisma.tallyJob as any).findMany = orig;
  expect((await jobById(w, j42.id)).state === 'QUEUED' && loaded.every((n) => n <= 1), 'goes once the number is done, still without the history');
});

it('upload parts from two runs of one read request never mix', async () => {
  const w = (w0 = await world());
  await serveReads(w);
  await w.reads.requestRegularRead(w.prisma as any, await conn(w));
  const first = ((await w.agent.readRequests(AGENT, 'CTL', 5)) as any).requests[0];
  expect(!!first?.exportId, 'a lease carries an export id');
  const xml = w.tally.exportFor(first.kind, first.params);
  await w.agent.upload(AGENT, 'CTL', { requestId: first.requestId, exportId: first.exportId, part: 1, parts: 2, sha256: sha(xml), xml } as any);
  // The lease runs out and the request is handed out again
  await w.prisma.tallyReadRequest.updateMany({ where: { id: first.requestId }, data: { leasedAt: new Date(Date.now() - 11 * 60_000) } });
  const second = ((await w.agent.readRequests(AGENT, 'CTL', 5)) as any).requests.find((r: any) => r.requestId === first.requestId);
  expect(second && second.exportId !== first.exportId, 'a new export id for the new lease');
  expect((await w.prisma.tallyUpload.count({ where: { requestId: first.requestId } })) === 0, 'the earlier run’s unparsed part is dropped');
  await throws(() => w.agent.upload(AGENT, 'CTL', { requestId: first.requestId, exportId: first.exportId, part: 2, parts: 2, sha256: sha(xml), xml } as any), 'LEASE_LOST', 'a part from the earlier run is refused');
  await throws(() => w.agent.upload(AGENT, 'CTL', { requestId: first.requestId, part: 2, parts: 2, sha256: sha(xml), xml } as any), 'LEASE_LOST', 'a part naming no run is refused');
  const res: any = await w.agent.upload(AGENT, 'CTL', { requestId: first.requestId, exportId: second.exportId, part: 1, parts: 1, sha256: sha(xml), xml } as any);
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
  await w.agent.hello({ ...AGENT, companies: ['CTL'] }, { agentVersion: '1.0.1', tally: { product: 'FAKE', reachable: true, backup: true, companies: [{ name: defaultMapping('CTL').tallyCompany, guid: null, open: true }] } } as any);
  (w.prisma as any).$queryRaw = orig;
  const c = await conn(w);
  expect(c.agentVersion === '1.0.1' && c.backup === true && c.lastHelloAt > before, 'health written while a sweep holds the lock');
});

it('a hello naming a journal entry the service took back marks the job for a lookup and says CLEAR', async () => {
  const w = (w0 = await world());
  addSale(w, { receipt: false });
  await scanNow(w);
  const job: any = await leaseCtl();
  const say = (state: string, attemptId = job.attemptId) =>
    w.agent.hello({ ...AGENT, companies: ['CTL'] }, { agentVersion: '1.0.0', tally: { product: 'FAKE', reachable: true, backup: false, companies: [{ name: defaultMapping('CTL').tallyCompany, guid: null, open: true }] }, journal: { inFlight: { jobId: job.jobId, attemptId, step: 'IMPORT', state } } } as any) as Promise<any>;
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
  await throws(() => w.agent.result(AGENT, 'CTL', job.jobId, { attemptId: job.attemptId, step: job.step, outcome: 'TALLY_DOWN', agentError: 'x' } as any), 'LEASE_LOST', 'LEASE_LOST');
});

it('masters are matched without regard to case, as Tally matches them', async () => {
  const w = (w0 = await world());
  // Made after the pairing's baseline: a new ledger
  await new Promise((r) => setTimeout(r, 5));
  w.readers.add('v_tally_customers', customer('cust-2', 'Hotel Blue Moon', new Date()));
  await scanNow(w);
  const m = await jobOf(w, refOf('LEDGER_CUSTOMER', 'cust-2'));
  expect(!!m && m.action === 'CREATE', 'a new customer gets its ledger job');
  // Its reply was lost, and Tally holds the ledger in capitals
  await w.prisma.tallyJob.updateMany({ where: { id: m.id }, data: { outcomeUnknown: true } });
  w.tally.masters.push({ type: 'LEDGER', name: 'HOTEL BLUE MOON' });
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
    w.agent.hello({ ...AGENT, companies: ['CTL'] }, { agentVersion: '1.0.0', tally: { product: null, reachable: false, backup, companies: [] } } as any);
  // Inside a backup window: a hold, no attempt
  await w.prisma.tallyMapping.update({ where: { companyId: 'CTL' }, data: { backupWindows: [{ from: '00:00', to: '23:59' }] } });
  await down();
  expect(!(await leaseCtl()) && (await jobOf(w, refOf('SALES', a.id))).attempts === 0, 'a backup uses no attempt');
  await w.prisma.tallyMapping.update({ where: { companyId: 'CTL' }, data: { backupWindows: [] } });
  await down();
  expect(!(await leaseCtl()), 'nothing is leased while Tally is down');
  const head = await jobOf(w, refOf('SALES', a.id));
  expect(head.attempts === 1 && head.state === 'QUEUED' && head.errorCode === 'TALLY_DOWN' && head.nextAttemptAt > new Date(), 'one attempt, then its backoff');
  expect(!(await leaseCtl()) && (await jobOf(w, refOf('SALES', a.id))).attempts === 1, 'too soon: no attempt during the backoff');
  for (let i = 0; i < 6; i++) {
    await skipBackoff(w);
    await leaseCtl();
  }
  const failed = await jobOf(w, refOf('SALES', a.id));
  expect(failed.state === 'FAILED' && failed.attempts === 5 && failed.outcomeUnknown === false, 'FAILED after 5, nothing sent so no lookup needed');
  expect((await w.read.chips('CTL', failed.ref))[failed.ref]?.label === 'Failed: see supervisor', 'chip says to see the supervisor');
  expect((await jobOf(w, refOf('SALES', b.id))).attempts === 0 && w.tally.vouchers.length === 0, 'the rest used no attempts and nothing was sent');
  await hello(w);
  const back = await jobOf(w, refOf('SALES', a.id));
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
  Object.assign(c, { tally_group_pending: 'BIJU', key: 'BIJU' });
  const sale = addSale(w, { receipt: false });
  await scanNow(w);
  await drain(w);
  const m = await jobOf(w, refOf('LEDGER_CUSTOMER', 'cust-1'));
  expect(m.state === 'SYNCED' && m.writeBack === 'PENDING' && /SERVICE_JWT_PRIVATE_KEY/.test(m.writeBackNote), 'the write-back waits for the key');
  expect((await jobOf(w, refOf('SALES', sale.id))).state === 'SYNCED', 'the queue went on');
  expect((await w.writeBack.flush()) === 0 && (await jobOf(w, refOf('LEDGER_CUSTOMER', 'cust-1'))).writeBack === 'PENDING', 'still waiting, retried each round');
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
    jwt.sign({ iss: 'auth-staff-service', aud: 'choice-external', sub: `ext:${AGENT.clientId}`, client_type: 'TALLY_CONNECTOR', companies: ['CTL'], permissions: AGENT.permissions, token_use: 'external', jti: randomUUID(), iat: now, exp: now + 3600, ...claims }, key, { algorithm: 'RS256', keyid: k });
  const redis = new FakeRedis();
  const prisma = new FakePrisma();
  await prisma.tallyConnection.create({ data: { companyId: 'CTL', clientId: AGENT.clientId, tallyCompanyName: 'CHOICE TRADE LINKS', syncStart: new Date(), baselineAt: new Date(), createdBy: 'x' } });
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
  redis.store.set(`choice:${process.env.REDIS_KEY_ENV ?? 'prod'}:auth:external_client:${AGENT.clientId}`, String(now - 10));
  expect((await status(sign({}))) === 200, 'a valid token passes');
  redis.store.set(`choice:${process.env.REDIS_KEY_ENV ?? 'prod'}:auth:external_client:${AGENT.clientId}`, String(now + 10));
  expect((await status(sign({}))) === 401, 'tokens issued before tokensValidAfter are revoked');
  redis.store.set(`choice:${process.env.REDIS_KEY_ENV ?? 'prod'}:auth:external_client:${AGENT.clientId}`, String(now - 10));
  expect((await status(sign({ aud: 'choice-erp' }))) === 401, 'wrong audience');
  expect((await status(sign({ token_use: 'access', sub: 'usr-1' }, user.privateKey, keyId(user.publicKey)))) === 401, 'a user token is refused');
  expect((await status(sign({ permissions: ['*'] }))) === 401, 'a wildcard is refused');
  expect((await status(sign({}), 'FS')) === 403, 'a company outside the token');
  expect((await status(sign({ companies: ['CTL', 'FS'] }), 'FS')) === 403, 'a company not paired with this client');
  // The cap: 6000 calls an hour by default, and a 429 says what is left of the hour, not a whole hour again
  const { REDIS_KEYS } = await import('../src/common/constants/redis-keys.constant');
  const rateKey = REDIS_KEYS.agentRateLimit(AGENT.clientId);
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
  const it1 = b.items.get('item-1')!;
  const master = V.itemMaster(b, { ...it1, tally_name: 'Sugar 1kg (new)' } as any);
  expect(master.xml.includes('<BASEUNITS>KG</BASEUNITS>'), 'item master: the Tally unit');
  const s = V.salesVoucher(b, salesDoc(b) as any);
  expect(!!s && s.xml.includes('2.00 KG') && s.xml.includes('/KG'), 'quantities and rates in the Tally unit with its decimals');
});

it('units: filled when Tally’s master list is read, and jobs held only for UNKNOWN_UNIT go again', async () => {
  const w = await world();
  await w.prisma.tallyMapping.update({ where: { companyId: 'CTL' }, data: { units: [] } });
  const first = addSale(w, { receipt: false, no: 5, at: new Date(w.now.getTime() - 2 * HOUR) });
  await scanNow(w);
  const j1 = await jobOf(w, refOf('SALES', first.id));
  expect(j1.state !== 'DLQ' && j1.payloadXml.includes('2.000 Kg'), 'no unit list and no Tally list: the ERP unit, never UNKNOWN_UNIT');
  // Tally's list holds Nos only: a Kg voucher now waits for a person
  w.tally.masterList = [{ type: 'UNIT', name: 'NOS', decimals: 0 }];
  await serveReads(w, 'CTL', { masters: true });
  const second = addSale(w, { receipt: false, no: 6 });
  await scanNow(w);
  const j2 = await jobOf(w, refOf('SALES', second.id));
  expect(j2.state === 'DLQ' && j2.errorCode === 'UNKNOWN_UNIT', 'Tally’s units known and no Kg: UNKNOWN_UNIT');
  // The next list holds KG: the unit is filled automatically and the job goes again
  w.tally.masterList = [{ type: 'UNIT', name: 'NOS', decimals: 0 }, { type: 'UNIT', name: 'KG', decimals: 2 }];
  await w.reads.requestMasters(w.prisma as any, 'CTL');
  await serveReads(w, 'CTL', { masters: true });
  const units = (await w.prisma.tallyMapping.findUnique({ where: { companyId: 'CTL' } }) as any).units as any[];
  expect(units.some((u) => u.name === 'KG' && u.decimals === 2 && u.auto), 'the mapping holds Tally’s units with their decimals');
  const again = await jobOf(w, refOf('SALES', second.id));
  expect(['QUEUED', 'HELD'].includes(again.state) && again.payloadXml.includes('2.00 KG'), 'requeued and rebuilt with KG and 2 decimals');
  expect((await w.prisma.tallyAttempt.findMany({ where: { jobId: again.id } }) as any[]).some((a) => /units were read/.test(a.text)), 'the history says why');
  // A person's units replace their own earlier ones and keep Tally's
  await w.actions.editMapping('CTL', ADMIN as any, { units: [{ name: 'KG', decimals: 3, erp: 'Kg' }] } as any);
  const after = (await w.prisma.tallyMapping.findUnique({ where: { companyId: 'CTL' } }) as any).units as any[];
  expect(after.some((u) => !u.auto && u.erp === 'Kg' && u.decimals === 3) && after.filter((u) => u.auto).length === 2, 'a person’s entry added, Tally’s kept');
});

it('a bank or expense head with no Tally name goes by its ERP name, as the demo does', async () => {
  const b = book('CTL');
  b.banks.set('bank-3', { company_id: 'CTL', bank_id: 'bank-3', name: 'Federal Bank 4455', tally_name: null, active: true });
  b.heads.set('head-2', { company_id: 'CTL', head_id: 'head-2', name: 'Courier charges', tally_name: null, group: null, active: true });
  const c = V.contraVoucher(b, { company_id: 'CTL', doc_id: 'c-new', doc_no: 'CTR-9', type: 'BANK_TO_BANK', from_bank_id: 'bank-1', to_bank_id: 'bank-3', amount: 300, reference: null, note: null, at, ready: true, cancelled: false, key: '' });
  expect(!!c && c.xml.includes('Federal Bank 4455') && balanced(c.xml), 'the bank’s ERP name as its ledger');
  const p = V.pettyVoucher(b, { company_id: 'CTL', doc_id: 'p9', doc_no: 'PCV-9', head_id: 'head-2', paid_to: 'Courier', amount: 80, status: 'PAID', at, ready: true, cancelled: false, key: '' });
  expect(!!p && p.xml.includes('Courier charges') && balanced(p.xml), 'the head’s ERP name as its ledger');
  // Once Tally's list is known, pre-flight still tests that name, and masks a bank's account number in the reason
  const problem = V.checkNamesInTally(c!.names, { ledgers: new Set(['HDFC BANK']), items: new Set() }, () => false);
  expect(problem?.code === 'NO_TALLY_NAME' && !problem.message.includes('4455 ') && !/Federal Bank 4455/.test(problem.message), 'pre-flight refuses it, the bank name masked');
});

it('moving the sync start back sweeps from the new start at once, under the lock', async () => {
  const w = await world();
  const older = addSale(w, { receipt: false, at: new Date(w.now.getTime() - 20 * DAY) });
  await scanNow(w);
  expect(!(await jobOf(w, refOf('SALES', older.id))), 'before the sync start: no job');
  const res = await w.actions.setSyncStart('CTL', ADMIN as any, ist(new Date(w.now.getTime() - 30 * DAY)));
  expect(res.swept === true && res.queuedOlder >= 1, 'swept at once, with the count');
  const j = await jobOf(w, refOf('SALES', older.id));
  expect(j && j.action === 'CREATE' && j.payloadXml.includes(older.docNo), 'the older invoice is queued now, not at 02:30');
  expect((await w.prisma.tallyAuditLog.count({ where: { action: 'TALLY_SYNC_START' } })) === 1, 'audited');
  // Moving it forward sweeps nothing
  const fwd = await w.actions.setSyncStart('CTL', ADMIN as any, ist(w.now));
  expect(fwd.swept === false && fwd.queuedOlder === 0, 'forward: no sweep');
});

it('every scan compares every customer, supplier and item master: an older supplier’s edit is altered within a minute', async () => {
  const w = await world();
  await scanNow(w);
  expect(!(await jobOf(w, refOf('LEDGER_SUPPLIER', 'sup-1'))), 'an unchanged older supplier gets no job');
  const s = w.readers.views.get('v_tally_suppliers')![0];
  Object.assign(s, { address: 'Ernakulam', key: 'k2' });
  await scanNow(w);
  const j = await jobOf(w, refOf('LEDGER_SUPPLIER', 'sup-1'));
  expect(j?.action === 'ALTER' && j.payloadXml.includes('Ernakulam'), 'the edit is altered on the next minute’s scan, not at night');
  // An item older than the scan's 7 days with no job yet is found too (an item's key is constant: its edits queue nothing, demo)
  const at10 = new Date(w.now.getTime() - 10 * DAY);
  await w.prisma.tallyConnection.updateMany({ where: { companyId: 'CTL' }, data: { baselineAt: new Date(w.now.getTime() - 15 * DAY), syncStart: new Date(w.now.getTime() - 15 * DAY) } });
  w.readers.add('v_tally_items', item('item-9', 'Cashew 500g', 'Kg', 5, at10, 'CTL'));
  await scanNow(w);
  expect((await jobOf(w, refOf('STOCK_ITEM', 'item-9')))?.action === 'CREATE', 'a new item is created though older than 7 days');
  await scanNow(w);
  expect((await jobsOf(w, refOf('STOCK_ITEM', 'item-9'))).length === 1, 'the same key on the next scan: nothing more');
});

it('the regular read is asked for every minute while the agent is connected, never from watermark 0', async () => {
  const w = await world();
  await serveReads(w);
  const c = await conn(w);
  const t0 = new Date();
  await w.reads.schedule(c, t0);
  expect((await w.prisma.tallyReadRequest.count({ where: { kind: 'EXPORT_ALTERED_SINCE', state: 'PENDING' } })) === 1, 'asked for');
  await serveReads(w);
  await w.prisma.tallyReadRequest.updateMany({ where: { kind: 'EXPORT_ALTERED_SINCE' }, data: { createdAt: new Date(t0.getTime() - 60_000) } });
  await w.reads.schedule(await conn(w), t0);
  expect((await w.prisma.tallyReadRequest.count({ where: { kind: 'EXPORT_ALTERED_SINCE' } })) === 2, 'again a minute later, not after 5');
  await w.prisma.tallyConnection.updateMany({ where: { companyId: 'CTL' }, data: { readWatermark: BigInt(0) } });
  await serveReads(w);
  await w.prisma.tallyReadRequest.updateMany({ where: { kind: 'EXPORT_ALTERED_SINCE' }, data: { createdAt: new Date(t0.getTime() - 120_000) } });
  await w.reads.schedule(await conn(w), t0);
  expect((await w.prisma.tallyReadRequest.count({ where: { kind: 'EXPORT_ALTERED_SINCE' } })) === 2, 'never from watermark 0');
});

it('who did it: byName and settledByName come from auth’s staff directory', async () => {
  const w = await world();
  const sale = addSale(w);
  await scanNow(w);
  w.tally.locked = true;
  await step(w);
  w.tally.locked = false;
  const j = await jobOf(w, refOf('SALES', sale.id));
  await w.actions.retry('CTL', ADMIN as any, j.id);
  const view = await w.read.job('CTL', j.id);
  const byPerson = view.history.find((h: any) => h.by === 'usr-arun');
  expect(byPerson?.byName === 'Arun', 'a person’s step names them');
  expect(view.history.filter((h: any) => !h.by).every((h: any) => h.byName === null), 'the service’s own steps have no name');
  await drain(w);
  w.tally.edit(await masterIdOf(w, refOf('SALES', sale.id)), `>-${sale.total.toFixed(2)}<`, `>-${(sale.total - 10).toFixed(2)}<`);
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
  w.readers.add('v_tally_suppliers', { company_id: 'CTL', supplier_id: 'sup-lock', code: 'S8', name: 'Lock Test Traders', tally_name: null, gstin: '32AAKFM7706Q1ZE', state_code: '32', address: 'X', payment_terms_days: 15, sister_company: null, at: new Date(), key: 'k8' });
  const seen = watchLock(w);
  expect((await scanNow(w)) === true, 'the round ran');
  expect(seen.underLock.length === 0, `no owner read under the lock (read: ${seen.underLock.join(', ')})`);
  expect(seen.transactions === 3, `one locked page for the supplier, one for the sale, one for the end of the round (${seen.transactions})`);
  expect(!!(await jobOf(w, refOf('LEDGER_SUPPLIER', 'sup-lock'))) && !!(await jobOf(w, refOf('SALES', (w.readers.views.get('v_tally_sales') ?? [])[0].doc_id))), 'both jobs made');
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
  expect(raced && (await jobsOf(w, refOf('SALES', sale.id))).length === 1, 'one CREATE: the lock re-reads the latest job and decides again');
});

it('the scan holds a lease on its company: a second round skips, and a sweep that cannot start is left to the next round', async () => {
  const w = await world();
  const c = await conn(w);
  await w.prisma.tallyScanState.create({ data: { companyId: 'CTL', mode: c.mode, leaseToken: 'other-pod', leaseUntil: new Date(Date.now() + 60_000) } });
  const sale = addSale(w, { receipt: false });
  expect((await w.scan.round(c, 'SCAN', new Date())) === false, 'another round holds the company: skipped');
  expect(!(await jobOf(w, refOf('SALES', sale.id))), 'and it made nothing');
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
  expect(!(await jobOf(w, refOf('SALES', sale.id))), 'the views before its position are not read again');
  expect(!!(await jobOf(w, refOf('RECEIPT', sale.receiptId!))), 'it carried on from the receipts');
  const st = await w.prisma.tallyScanState.findFirst({ where: { companyId: 'CTL' } });
  expect(!!st?.sweepDoneAt && st?.sweepKind === null && st?.sweepNow === false, 'and recorded the end');
  await w.scan.round(c, 'SWEEP', new Date());
  expect(!!(await jobOf(w, refOf('SALES', sale.id))), 'the next sweep starts from the top');
});

it('held jobs are rebuilt with their documents read in batches, never one by one', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false });
  // A job held unbuilt (as one waiting for its parent to exist is), its document now readable
  const held = await w.prisma.tallyJob.create({
    data: { companyId: 'CTL', mode: 'SIMULATED', ref: refOf('SALES', sale.id), kind: 'SALES', action: 'CREATE', lane: 'VOUCHER', docId: sale.id, docNo: sale.docNo, docDate: new Date(), docAt: new Date(), key: '||', state: 'HELD', heldReason: 'Waits for its invoice', payloadXml: '' },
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
  expect(rebuilt.payloadXml.includes(sale.docNo) && (await jobsOf(w, refOf('SALES', sale.id))).length === 1, 'rebuilt in place, no second job');
});

it('holds page through the waiting jobs and never read a payload', async () => {
  const w = await world();
  const base = { companyId: 'CTL', mode: 'SIMULATED', kind: 'PETTY_CASH', action: 'CREATE', lane: 'VOUCHER', docDate: new Date(), docAt: new Date(), key: '', payloadXml: '<VOUCHER/>' };
  for (let n = 1; n <= 1005; n++) w.prisma.tallyJob.rows.push({ ...base, id: `hp${n}`, ref: `PETTY_CASH:hp${n}`, docId: `hp${n}`, docNo: `PC-${n}`, seq: BigInt(++w.prisma.seq), state: 'QUEUED', dependsOn: [], heldReason: null, errorCode: null, seriesKey: null, seriesFy: null, seriesNo: null });
  const calls: any[] = [];
  const orig = w.prisma.tallyJob.findMany.bind(w.prisma.tallyJob);
  (w.prisma.tallyJob as any).findMany = async (args: any) => {
    if (args?.where?.state?.in?.includes?.('QUEUED') && args?.where?.NOT) calls.push(args);
    return orig(args);
  };
  const mapping = { ...defaultMapping('CTL'), backupWindows: [], sendSalesCancel: false } as any;
  await w.queue.refreshHolds(w.prisma as any, { ...(await conn(w)), backup: true }, mapping, new Date());
  (w.prisma.tallyJob as any).findMany = orig;
  expect(calls.length === 2 && calls.every((a) => a.take === 1000 && !a.select.payloadXml), 'two pages of 1000 by seq, no payload selected');
  expect((await w.prisma.tallyJob.count({ where: { state: 'HELD', heldReason: { contains: 'backup' } } })) >= 1005, 'every page held');
});

it('Download XML streams the envelope, and a range past the cap is refused, never cut', async () => {
  const w = await world();
  const sale = addSale(w);
  await scanNow(w);
  const j = await jobOf(w, refOf('SALES', sale.id));
  const d = j.docDate.toISOString().slice(0, 10);
  const dl = await w.read.xmlDownload('CTL', { from: d, to: d });
  const text = await xmlText(dl);
  expect(text.startsWith('<ENVELOPE>') && text.endsWith('</ENVELOPE>') && text.includes(sale.docNo) && dl.count >= 1, 'a whole envelope with the voucher');
  const base = { companyId: 'CTL', mode: 'SIMULATED', kind: 'PETTY_CASH', action: 'CREATE', lane: 'VOUCHER', docDate: j.docDate, docAt: new Date(), key: '', payloadXml: '<VOUCHER/>', state: 'SYNCED' };
  for (let n = 1; n <= 5001; n++) w.prisma.tallyJob.rows.push({ ...base, id: `x${n}`, ref: `PETTY_CASH:x${n}`, docId: `x${n}`, docNo: `PC-${n}`, seq: BigInt(++w.prisma.seq) });
  await throws(() => w.read.xmlDownload('CTL', { from: d, to: d }), 'RANGE_TOO_LARGE', 'more than 5000 vouchers');
});

it('the console shows every open difference before settled ones', async () => {
  const w = await world();
  const diff = (state: string, foundAt: Date, i: number) => ({ id: `d${i}`, companyId: 'CTL', mode: 'SIMULATED', kind: 'DIRECT', state, voucherLinkId: `l${i}`, voucherType: 'Payment', date: new Date(), foundAt, foundBy: 'READ', tally: { voucherType: 'Payment', number: null, date: '2026-11-01', party: null, narration: '', ledgers: [], stock: [] }, jobRef: null, docNo: null, number: null, party: null, settledBy: null, settledAt: null, note: null, appEffect: null, refusedReason: null });
  w.prisma.tallyDifference.rows.push(diff('OPEN', new Date(Date.now() - 30 * DAY), 0));
  for (let i = 1; i <= 300; i++) w.prisma.tallyDifference.rows.push(diff('RESOLVED', new Date(Date.now() - i * 1000), i));
  const view = await w.read.console('CTL');
  expect(view.differences[0]?.id === 'd0' && view.differences.length === 100, 'the old open one first, 100 in all');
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
    const doc = this.docFor.get(path) ?? { docId: `doc-${this.next}`, docNo: body.invoiceNo ?? body.cnNo ?? `DOC-${this.next}` };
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
    steps: [{ path: '/orders/tally-bring-in', body: { customerId: 'cust-1', channel: 'RETAIL', invoiceNo: 'CR-00077/26-27', lines: [{ itemId: 'item-1', godownId: 'gdn-chk', qty: 2, rate: 52.5, value: 105 }], tallyTotal: 110.25 } }],
  },
  {
    name: 'sale of World Market stock (a WM- item)',
    parsed: () => pv('Sales (I) Institutions', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', -55), L('GST SALES', 52.5)], [S('WM-Sugar 1kg', -1, 52.5)], 'CW-05698/26-27'),
    steps: [{ path: '/orders/tally-bring-in', body: { customerId: 'cust-1', channel: 'INSTITUTIONAL', invoiceNo: 'CW-05698/26-27', lines: [{ itemId: 'item-1', godownId: 'gdn-wm', qty: 1, rate: 52.5, value: 52.5 }], tallyTotal: 55 } }],
  },
  {
    name: 'receipt against a bill, cash and bank',
    parsed: () => pv('Receipt', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', 500, [{ name: 'CR-00005/26-27', type: 'Agst Ref', amount: 500 }]), L(CASH, -300), L('HDFC BANK', -200)]),
    steps: [{ path: '/receivables/tally-bring-in/receipt', body: { customerId: 'cust-1', allocations: [{ billRef: 'CR-00005/26-27', amount: 500 }], tenders: [{ mode: 'CASH', amount: 300 }, { mode: 'BANK', bankId: 'bank-1', amount: 200 }] } }],
  },
  {
    name: 'supplier payment in cash: the payment, then the office cash line',
    parsed: () => pv('Payment', null, [L('Kerala Traders', -1000, [{ name: 'KT-11', type: 'Agst Ref', amount: -1000 }]), L(CASH, 1000)]),
    steps: [
      { path: '/payables/payments/tally-bring-in', body: { supplierId: 'sup-1', allocations: [{ billNo: 'KT-11', amount: 1000 }], mode: 'CASH', amount: 1000 } },
      { path: '/office-cash/tally-bring-in/cash-line', body: { direction: 'OUT', amount: 1000, narration: 'Payment to Kerala Traders entered in Tally' } },
    ],
  },
  {
    name: 'supplier bill: stock first, then the bill',
    parsed: () => pv('Purchase', 'Kerala Traders', [L('Kerala Traders', 1050, [{ name: 'KT-12', type: 'New Ref', amount: 1050 }]), L('LOCAL PURCHASE', -1000), L('CGST', -25), L('SGST', -25)], [S('Sugar 1kg', 20, 1000)]),
    steps: [
      { path: '/inventory/tally-bring-in/stock-in', body: { lines: [{ itemId: 'item-1', godownId: 'gdn-chk', qty: 20 }] } },
      { path: '/payables/bills/tally-bring-in', body: { supplierId: 'sup-1', supplierBillNo: 'KT-12', lines: [{ itemId: 'item-1', godownId: 'gdn-chk', qty: 20, rate: 50 }], tallyTotal: 1050 } },
    ],
  },
  {
    name: 'credit note against an invoice, Tally’s number',
    parsed: () => pv('Credit Note', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', 55.13, [{ name: 'CR-00005/26-27', type: 'Agst Ref', amount: 55.13 }]), L('GST SALES', -52.5)], [S('Sugar 1kg', 1, -52.5)], 'CN-00009/26-27'),
    steps: [{ path: '/receivables/credit-notes/tally-bring-in', body: { customerId: 'cust-1', cnNo: 'CN-00009/26-27', invoiceNo: 'CR-00005/26-27', lines: [{ itemId: 'item-1', qty: 1 }], tallyTotal: 55.13 } }],
  },
  {
    name: 'credit note on account (no invoice)',
    parsed: () => pv('Credit Note', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', 105)], [S('Sugar 1kg', 2, -105)], 'CN-00010/26-27'),
    steps: [{ path: '/receivables/credit-notes/tally-bring-in', body: { customerId: 'cust-1', cnNo: 'CN-00010/26-27', invoiceNo: null, lines: [{ itemId: 'item-1', qty: 2, rate: 52.5 }], tallyTotal: 105 } }],
  },
  {
    name: 'cash to the MD',
    parsed: () => pv('Payment', null, [L('CASH TAKEN BY MD', -2000), L(CASH, 2000)]),
    steps: [{ path: '/office-cash/tally-bring-in/md', body: { amount: 2000 } }],
  },
  {
    name: 'petty cash to an expense head',
    parsed: () => pv('Payment', null, [L('STAFF WELFARE', -150), L(CASH, 150)]),
    steps: [{ path: '/office-cash/tally-bring-in/petty', body: { headId: 'head-1', amount: 150 } }],
  },
  {
    name: 'Contra: a deposit',
    parsed: () => pv('Contra', null, [L('HDFC BANK', -5000), L(CASH, 5000)]),
    steps: [{ path: '/office-cash/tally-bring-in/contra', body: { type: 'DEPOSIT', toBankId: 'bank-1', amount: 5000 } }],
  },
  {
    name: 'Contra: bank to bank',
    parsed: () => pv('Contra', null, [L('SBI CURRENT', -100), L('HDFC BANK', 100)]),
    steps: [{ path: '/office-cash/tally-bring-in/contra', body: { type: 'BANK_TO_BANK', fromBankId: 'bank-1', toBankId: 'bank-2', amount: 100 } }],
  },
  {
    name: 'Stock Journal: out and in',
    parsed: () => pv('Stock Journal', null, [], [S('Sugar 1kg', -2, -100), S('Mango Juice', 2, 100)]),
    steps: [{ path: '/stock-docs/tally-bring-in', body: { lines: [{ itemId: 'item-1', godownId: 'gdn-chk', qty: -2 }, { itemId: 'item-2', godownId: 'gdn-chk', qty: 2 }] } }],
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
  const r = await bringIn(w, sale.d.id);
  expect(r.brought && r.docNo === 'CR-00077/26-27', 'the sale is known by Tally’s invoice number');
  const pay = await directEntry(w, KINDS[3].parsed());
  w.ownerCalls.docFor.set('/payables/payments/tally-bring-in', { docId: 'pay-9', docNo: 'PAY-0009' });
  await bringIn(w, pay.d.id);
  const line = w.ownerCalls.applies().find((c) => c.path.endsWith('/cash-line'))!;
  expect(line?.body.ref === 'PAY-0009', 'the cash line’s ref is the payment’s number');
  expect((await diffRow(w, pay.d.id)).docNo === 'PAY-0009', 'the difference shows the payment, not the cash line');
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
  { name: 'a credit note with no item lines', parsed: () => pv('Credit Note', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', 105)], [], 'CN-00011/26-27'), words: 'This credit note in Tally has no item lines.' },
  { name: 'a voucher type the app has no document for', parsed: () => pv('Journal', null, [L('SALARY', -100), L('OUTSTANDING', 100)]), words: 'The app has no document for a "Journal" voucher. Resolve this with a note.' },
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
  w.ownerCalls.docFor.set('/orders/tally-bring-in', { docId: 'so-brought', docNo: 'CR-00077/26-27' });
  expect((await bringIn(w, d.id)).brought === true, 'brought in');
  expect(!(await jobOf(w, refOf('SALES', 'so-brought'))), 'no job yet: the view does not show it');
  const sale = addSale(w, { receipt: false, no: 77, series: 'CR', at: new Date(w.now.getTime() - 10 * 60_000) });
  const row = w.readers.views.get('v_tally_sales')!.find((r) => r.doc_id === sale.id)!;
  row.tally_master_id = Number(masterId);
  row.tally_brought_in_by = ADMIN.id;
  await scanNow(w);
  const job = await jobOf(w, refOf('SALES', sale.id));
  expect(job?.state === 'SYNCED' && job.origin === 'BROUGHT_IN' && Number(job.tallyMasterId) === Number(masterId), 'its job is SYNCED, linked to the voucher');
  expect(job?.dependsOn.length === 0 && JSON.stringify(job?.compareTo) === JSON.stringify(parsed), 'judged by Tally’s version, waiting for nothing');
  const history: any[] = await w.prisma.tallyAttempt.findMany({ where: { jobId: job.id } });
  expect(history.length === 1 && history[0].outcome === 'BROUGHT_IN' && history[0].by === ADMIN.id, 'its history: brought in, by the person');
  expect((await w.prisma.tallyVoucherLink.findUnique({ where: { id: link.id } }) as any).ref === refOf('SALES', sale.id), 'the voucher link names the job');
  await scanNow(w);
  expect((await jobsOf(w, refOf('SALES', sale.id))).length === 1, 'a second round adds nothing');
  expect((await step(w)) === null && w.tally.vouchers.length === 0, 'nothing is handed to the agent, nothing reaches Tally');
});

it('bring-in: never queued back: linked at once when the owner’s view already shows the document', async () => {
  const w = await world();
  const sale = addSale(w, { receipt: false, no: 78, series: 'CR', at: new Date(w.now.getTime() - 10 * 60_000) });
  const { d, masterId } = await directEntry(w, pv('Sales (R) Retail', 'Hotel Sea Pearl', [L('Hotel Sea Pearl', -110.25)], [S('Sugar 1kg', -2, 105)], sale.docNo));
  w.ownerCalls.docFor.set('/orders/tally-bring-in', { docId: sale.id, docNo: sale.docNo });
  // Even before the owner's view shows tally_master_id, the Tally id this bring-in knows is used
  expect((await bringIn(w, d.id)).brought === true, 'brought in');
  const job = await jobOf(w, refOf('SALES', sale.id));
  expect(job?.state === 'SYNCED' && job.origin === 'BROUGHT_IN' && Number(job.tallyMasterId) === Number(masterId), 'SYNCED right away');
  // The view has no tally_brought_in_by yet: the person this bring-in knows is used, and the job shows who brought it in
  const detail: any = await w.read.job('CTL', job.id);
  expect(detail.broughtIn?.by === ADMIN.id && detail.broughtIn?.byName === 'Arun', 'the linked job names who brought it in');
  await scanNow(w);
  expect((await jobsOf(w, refOf('SALES', sale.id))).length === 1 && (await step(w)) === null, 'the scan adds nothing and nothing is sent');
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
  expect(w.ownerCalls.applies().some((c) => c.path === '/office-cash/tally-bring-in/contra' && c.body.toBankId === 'bank-1'), 'to that bank');
  const petty = await directEntry(w, KINDS[8].parsed());
  expect((await bringIn(w, petty.d.id)).brought === true, 'petty cash to a retired head is brought in');
  expect(w.ownerCalls.applies().some((c) => c.path === '/office-cash/tally-bring-in/petty' && c.body.headId === 'head-1'), 'to that head');
});

it('bring-in: a brought-in job whose voucher cannot be built still takes its place in its series, read from its number', async () => {
  expect(JSON.stringify(V.seriesOfDocNo('SALES', 'CR-00077/26-27', 'CTL')) === JSON.stringify({ seriesKey: 'CR', seriesFy: '26-27', seriesNo: 77 }), 'a sale: its prefix, year and number');
  expect(V.seriesOfDocNo('SALES', 'FR-00077/26-27', 'CTL').seriesKey === null, 'another company’s series is none of this one');
  expect(JSON.stringify(V.seriesOfDocNo('CREDIT_NOTE', 'CTL/CN-281/26-27', 'CTL')) === JSON.stringify({ seriesKey: 'CN', seriesFy: '26-27', seriesNo: 281 }), 'a credit note: CN and its number');
  expect(V.seriesOfDocNo('RECEIPT', 'RCT-0001', 'CTL').seriesKey === null && V.seriesOfDocNo('SALES', 'Tally 4521', 'CTL').seriesNo === null, 'no series for other kinds or shapes');
  const w = await world();
  const c = await conn(w);
  const ctx = await w.queue.context(w.prisma as any, c, w.now);
  const job: any = await w.queue.createFor(w.prisma as any, ctx, { kind: 'SALES', docId: 'so-unbuilt', docNo: 'CR-00090/26-27', at: w.now, key: '||', ready: true, cancelled: false, tallyMasterId: BigInt(80001) } as any, 'CREATE', null);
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

// Every GST rate the business uses (the owner, 18 Nov 2026): the stock item Tally gets carries half the rate as CGST and
// SGST and the whole as IGST, and 0% is Nil Rated
it('every GST rate, 0, 5, 12, 18, 28 and 40%: the Tally stock item carries CGST, SGST and IGST at that rate', async () => {
  const b = book('CTL');
  const it1 = b.items.get('item-1')!;
  const halves: Record<number, string> = { 0: '0', 5: '2.50', 12: '6', 18: '9', 28: '14', 40: '20' };
  for (const rate of [0, 5, 12, 18, 28, 40]) {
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

(async () => {
  // The streaming code's drain timers are unref'd (a stuck client must not hold the server open). A case that waits on one
  // has nothing else holding the event loop, and Node would exit quietly, with code 0, before the timer fires: every later
  // case unrun and no summary. This handle holds the loop until the summary is written
  const keepAlive = setInterval(() => undefined, 1_000);
  for (const [name, fn] of cases) {
    const before = failures.length;
    try {
      await fn();
    } catch (e: any) {
      failures.push(`${name}: threw ${e?.response?.error ?? ''} ${e?.message ?? e}`);
    }
    console.log(`${failures.length === before ? 'PASS' : 'FAIL'}  ${name}`);
  }
  clearInterval(keepAlive);
  console.log(`\n${passed} checks passed, ${failures.length} failed`);
  for (const f of failures) console.log(`  FAIL ${f}`);
  process.exit(failures.length ? 1 : 0);
})();
