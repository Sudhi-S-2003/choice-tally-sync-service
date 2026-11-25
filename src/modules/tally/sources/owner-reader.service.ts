import { Injectable } from '@nestjs/common';
import { creditNotePrefix } from '../domain/mapping';
import { businessDateOf } from '../../../common/utils/date.util';
import { ContractReadersService, Owner } from '../../../infrastructure/readers/contract-readers.service';
import type {
  AnyDoc, BankRow, Book, ContraRow, CreditNoteAllocationRow, CreditNoteDocumentRow, CreditNoteLineRow, CreditNoteRow, CustomerRow, EwayBillRow, GodownRow,
  HeadRow, InvoiceDocumentRow, ItemRow, MdRow, PettyRow, PurchaseBillRow, PurchaseLineRow, PurchaseSplitRow, ReceiptAllocationRow, ReceiptRow,
  ReceiptTenderRow, RefundRow, ReturnLineRow, SalesLineRow, SalesRow, StockDocCostRow, StockDocLineRow, StockDocRow, SupplierPaymentAllocationRow,
  SupplierPaymentRow, SupplierRow, SystemSettings, TallyJobKind, TransferCostRow, TransferLineRow, TransferRow,
} from '../domain/types';

/** The nightly check's balance and quantity rows (contracts 3.2, 4.2, 5.6). Numeric columns arrive as numbers. */
export interface CustomerBalanceRow { company_id: string; customer_id: string; current_outstanding: number; sister_company: string | null }
export interface SupplierBalanceRow { company_id: string; supplier_id: string; pending: number; sister_company: string | null }
export interface ItemQuantityRow { company_id: string; item_id: string; godown_id: string; qty_physical: number }

/** One owner view a job kind is found in (docs/architecture/tally-sync-contracts.md). WM_ITEM is never scanned. */
export interface SourceDef {
  kind: TallyJobKind;
  owner: Owner;
  view: string;
  idCol: string;
}

/** In the order the scan works: masters first, then vouchers (business logic section 1). */
export const SOURCES: SourceDef[] = [
  { kind: 'LEDGER_CUSTOMER', owner: 'customer', view: 'v_tally_customers', idCol: 'customer_id' },
  { kind: 'LEDGER_SUPPLIER', owner: 'procurement', view: 'v_tally_suppliers', idCol: 'supplier_id' },
  { kind: 'STOCK_ITEM', owner: 'inventory', view: 'v_tally_items', idCol: 'item_id' },
  { kind: 'SALES', owner: 'order', view: 'v_tally_sales', idCol: 'doc_id' },
  { kind: 'RECEIPT', owner: 'customer', view: 'v_tally_receipts', idCol: 'doc_id' },
  { kind: 'PURCHASE', owner: 'procurement', view: 'v_tally_purchase_bills', idCol: 'doc_id' },
  { kind: 'SUPPLIER_PAYMENT', owner: 'procurement', view: 'v_tally_supplier_payments', idCol: 'doc_id' },
  { kind: 'CREDIT_NOTE', owner: 'customer', view: 'v_tally_credit_notes', idCol: 'doc_id' },
  { kind: 'CN_REFUND', owner: 'customer', view: 'v_tally_refunds', idCol: 'doc_id' },
  { kind: 'STOCK_TRANSFER', owner: 'inventory', view: 'v_tally_transfers', idCol: 'doc_id' },
  { kind: 'STOCK_DOC', owner: 'inventory', view: 'v_tally_stock_docs', idCol: 'doc_id' },
  { kind: 'PETTY_CASH', owner: 'customer', view: 'v_tally_petty_vouchers', idCol: 'doc_id' },
  { kind: 'CASH_TO_MD', owner: 'customer', view: 'v_tally_md_vouchers', idCol: 'doc_id' },
  { kind: 'CONTRA', owner: 'customer', view: 'v_tally_contra_vouchers', idCol: 'doc_id' },
];

export const sourceOf = (kind: TallyJobKind): SourceDef => {
  const s = SOURCES.find((x) => x.kind === (kind === 'WM_ITEM' ? 'STOCK_ITEM' : kind));
  if (!s) throw new Error(`No source for ${kind}`);
  return s;
};

/** What the scan compares with the latest job (demo JobSource). */
export interface JobSource {
  kind: TallyJobKind;
  docId: string;
  docNo: string;
  at: Date;
  key: string;
  ready: boolean;
  cancelled: boolean;
  /** Stage 3: the Tally voucher a brought-in document came from (the view's tally_master_id). Its job is made SYNCED. */
  tallyMasterId?: bigint | null;
  /** Who brought it in (the view's tally_brought_in_by), for the job's history. */
  tallyBroughtInBy?: string | null;
}

/** The view's tally_master_id as a bigint, whatever type the owner gives it. */
export const masterIdOf = (v: unknown): bigint | null => {
  if (v === null || v === undefined || v === '') return null;
  try {
    return BigInt(typeof v === 'number' ? Math.trunc(v) : String(v));
  } catch {
    return null;
  }
};

/** A page of a view: at most this many rows per statement. */
export const PAGE = 500;
const ID_CHUNK = 500;
/** This company's own credit notes, by the prefix customer-receivables mints them with: the view's series_no reads the digits of any number. */
const ownCreditNotes = (companyId: string) => `${creditNotePrefix(companyId).toUpperCase()}-%`;

/** The base parts of a company's book, read once per scan. */
export interface BookBase {
  settings: SystemSettings;
  godowns: Map<string, GodownRow>;
  banks: Map<string, BankRow>;
  heads: Map<string, HeadRow>;
  priceLevels: Map<string, string | null>;
}

const chunks = <T>(xs: T[], n = ID_CHUNK): T[][] => {
  const out: T[][] = [];
  for (let i = 0; i < xs.length; i += n) out.push(xs.slice(i, i + n));
  return out;
};
const uniq = (xs: (string | null | undefined)[]) => [...new Set(xs.filter((x): x is string => !!x))];
/** Rows by key, in their order. Each row is pushed onto its key's array: one pass, O(n), never a copy per row. */
const groupBy = <T>(rows: T[], key: (r: T) => string) => {
  const m = new Map<string, T[]>();
  for (const r of rows) {
    const k = key(r);
    const group = m.get(k);
    if (group) group.push(r);
    else m.set(k, [r]);
  }
  return m;
};

/**
 * Every read of the owners' views, bounded by a company, a time or an id list, and a LIMIT. Read only: this service never
 * writes to an owner's database. Values come back with numeric columns as numbers (pg-reader.ts).
 */
@Injectable()
export class OwnerReaderService {
  constructor(private readonly readers: ContractReadersService) {}

  private async byIds<T>(owner: Owner, sql: string, companyId: string | null, ids: string[]): Promise<T[]> {
    const out: T[] = [];
    for (const part of chunks(uniq(ids))) {
      out.push(...(await this.readers.query<T>(owner, sql, companyId ? [companyId, part] : [part])));
    }
    return out;
  }

  /** One page of a header view from `from`, keyset by (at, id), oldest first. */
  headerPage(kind: TallyJobKind, companyId: string, from: Date, after: { at: Date; id: string } | null): Promise<any[]> {
    const s = sourceOf(kind);
    const at = (after?.at ?? from).toISOString();
    return this.readers.query(s.owner, `SELECT * FROM ${s.view} WHERE company_id = $1 AND at >= $2::timestamptz AND (at, ${s.idCol}) > ($3::timestamptz, $4::text) ORDER BY at, ${s.idCol} LIMIT ${PAGE}`, [companyId, from.toISOString(), at, after?.id ?? '']);
  }

  headersByIds(kind: TallyJobKind, companyId: string, ids: string[]): Promise<any[]> {
    const s = sourceOf(kind);
    return this.byIds(s.owner, `SELECT * FROM ${s.view} WHERE company_id = $1 AND ${s.idCol} = ANY($2::text[])`, companyId, ids);
  }

  /**
   * Every master of a kind, keyset on the owner's whole (company, id) key: each scan round, the baseline at pairing, the night
   * report. Ordered and bounded by both columns, so no other index of the owner can be walked instead (background-jobs.md 1a;
   * measured by customer-receivables, 24 Nov 2026). Every owner has the index: suppliers ("companyId", id) since 24 Nov.
   */
  mastersPage(kind: 'LEDGER_CUSTOMER' | 'LEDGER_SUPPLIER' | 'STOCK_ITEM', companyId: string, afterId: string): Promise<any[]> {
    const s = sourceOf(kind);
    return this.readers.query(s.owner, `SELECT * FROM ${s.view} WHERE (company_id, ${s.idCol}) > ($1, $2) AND company_id <= $1 ORDER BY company_id, ${s.idCol} LIMIT ${PAGE}`, [companyId, afterId]);
  }

  /** The SALES key lives in compliance (contracts 2.1): e-Way Bill number, vehicle and IRN. No row yet: '||'. */
  async salesKeys(companyId: string, orderIds: string[], docNos: Map<string, string | null>): Promise<Map<string, string>> {
    const rows = await this.byIds<InvoiceDocumentRow>('compliance', 'SELECT * FROM v_tally_invoice_documents WHERE company_id = $1 AND order_id = ANY($2::text[])', companyId, orderIds);
    const out = new Map<string, string>();
    for (const [orderId, docs] of groupBy(rows, (r) => r.order_id)) out.set(orderId, pickDocument(docs, docNos.get(orderId) ?? null)?.key ?? '||');
    return out;
  }

  /** A header row as the scan compares it, with the Tally voucher a brought-in document came from. */
  toSource(kind: TallyJobKind, row: any, salesKey?: string): JobSource {
    const src = this.baseSource(kind, row, salesKey);
    const tallyMasterId = masterIdOf(row.tally_master_id);
    return tallyMasterId == null ? src : { ...src, tallyMasterId, tallyBroughtInBy: row.tally_brought_in_by ?? null };
  }

  private baseSource(kind: TallyJobKind, row: any, salesKey?: string): JobSource {
    switch (kind) {
      case 'LEDGER_CUSTOMER':
        return { kind, docId: row.customer_id, docNo: row.tally_name ?? row.name, at: row.at, key: row.key ?? '', ready: true, cancelled: false };
      case 'LEDGER_SUPPLIER':
        return { kind, docId: row.supplier_id, docNo: row.tally_name ?? row.name, at: row.at, key: row.key ?? '', ready: true, cancelled: false };
      case 'STOCK_ITEM':
        return { kind, docId: row.item_id, docNo: row.tally_name ?? row.name, at: row.at, key: row.key ?? '', ready: row.ready !== false, cancelled: false };
      case 'SALES':
        return { kind, docId: row.doc_id, docNo: row.doc_no ?? row.order_no ?? row.doc_id, at: row.at, key: salesKey ?? '||', ready: !!row.ready, cancelled: !!row.cancelled };
      case 'CN_REFUND':
        return { kind, docId: row.doc_id, docNo: `${row.cn_no} refund`, at: row.at, key: row.key ?? '', ready: !!row.ready, cancelled: !!row.cancelled };
      default:
        return { kind, docId: row.doc_id, docNo: row.doc_no ?? row.doc_id, at: row.at, key: row.key ?? '', ready: row.ready !== false, cancelled: !!row.cancelled };
    }
  }

  /** The company's settings, godowns, banks, expense heads and price levels (at most 45). Small, read whole once per run. */
  async loadBase(companyId: string): Promise<BookBase> {
    const [settings, ledgers, godowns, banks, heads, levels] = await Promise.all([
      this.readers.query<{ office_cash_ledger: string | null; md_cash_ledger: string | null; company_state_code: string | null }>('compliance', 'SELECT office_cash_ledger, md_cash_ledger, company_state_code FROM v_system_settings WHERE company_id = $1 LIMIT 1', [companyId]),
      this.readers.query<{ discount_ledger: string | null; freight_ledger: string | null }>('order', 'SELECT discount_ledger, freight_ledger FROM v_tally_sales_ledgers WHERE company_id = $1 LIMIT 1', [companyId]),
      this.readers.query<GodownRow>('inventory', `SELECT * FROM v_tally_godowns WHERE company_id = $1 LIMIT ${PAGE}`, [companyId]),
      this.readers.query<BankRow>('customer', `SELECT * FROM v_tally_banks WHERE company_id = $1 LIMIT ${PAGE}`, [companyId]),
      this.readers.query<HeadRow>('customer', `SELECT * FROM v_tally_expense_heads WHERE company_id = $1 LIMIT ${PAGE}`, [companyId]),
      // Retired levels too: an old bill is still at one
      this.readers.query<{ code: string; tally_udf: string | null }>('inventory', `SELECT code, tally_udf FROM v_price_levels WHERE company_id = $1 ORDER BY sort_order, code LIMIT ${PAGE}`, [companyId]),
    ]);
    return {
      settings: {
        officeCashLedger: settings[0]?.office_cash_ledger ?? null,
        mdCashLedger: settings[0]?.md_cash_ledger ?? null,
        companyStateCode: settings[0]?.company_state_code ?? null,
        discountLedger: ledgers[0]?.discount_ledger ?? null,
        freightLedger: ledgers[0]?.freight_ledger ?? null,
      },
      godowns: new Map(godowns.map((g) => [g.godown_id, g])),
      banks: new Map(banks.map((b) => [b.bank_id, b])),
      heads: new Map(heads.map((h) => [h.head_id, h])),
      priceLevels: new Map(levels.map((l) => [l.code, l.tally_udf])),
    };
  }

  /**
   * Staff names by id (auth v_staff_directory), for "who did it" on the console: at most 500 ids a statement, only the ids
   * asked for. `system` and other non-staff ids are simply not found.
   */
  async staffNames(ids: (string | null | undefined)[]): Promise<Map<string, string>> {
    const out = new Map<string, string>();
    const wanted = uniq(ids).filter((id) => id !== 'system');
    if (!wanted.length) return out;
    for (const r of await this.byIds<{ user_id: string; name: string }>('auth', `SELECT user_id, name FROM v_staff_directory WHERE user_id = ANY($1::text[]) LIMIT ${ID_CHUNK}`, null, wanted)) out.set(r.user_id, r.name);
    return out;
  }

  /** The company's name in Tally (compliance v_company_master.tally_name): a new connection's default. */
  async companyTallyName(companyId: string): Promise<string | null> {
    const rows = await this.readers.query<{ tally_name: string | null }>('compliance', 'SELECT tally_name FROM v_company_master WHERE company_id = $1 LIMIT 1', [companyId]);
    return rows[0]?.tally_name ?? null;
  }

  /** Fills the book's customers, suppliers and items with any the documents name that it does not hold yet. */
  async ensureParties(book: Book, ids: { customers?: string[]; suppliers?: string[]; items?: string[] }) {
    const missing = (xs: string[] | undefined, have: Map<string, unknown>) => uniq(xs ?? []).filter((x) => !have.has(x));
    const c = missing(ids.customers, book.customers);
    const s = missing(ids.suppliers, book.suppliers);
    const i = missing(ids.items, book.items);
    if (c.length) for (const r of await this.byIds<CustomerRow>('customer', 'SELECT * FROM v_tally_customers WHERE company_id = $1 AND customer_id = ANY($2::text[])', book.companyId, c)) book.customers.set(r.customer_id, r);
    if (s.length) for (const r of await this.byIds<SupplierRow>('procurement', 'SELECT * FROM v_tally_suppliers WHERE company_id = $1 AND supplier_id = ANY($2::text[])', book.companyId, s)) book.suppliers.set(r.supplier_id, r);
    if (i.length) for (const r of await this.byIds<ItemRow>('inventory', 'SELECT * FROM v_tally_items WHERE company_id = $1 AND item_id = ANY($2::text[])', book.companyId, i)) book.items.set(r.item_id, r);
  }

  // ---------------------------------------------------------------------------
  // Bring-in (Stage 3): Tally names back to ERP ids, a few reads by name, never a whole master list
  // ---------------------------------------------------------------------------

  /**
   * The masters of a kind whose Tally name may be one of `names` (their Tally name, their ERP name, or an item's WM- name), or
   * whose id is one of `ids` (a person's name override). The caller keeps only those whose resolved name matches exactly.
   */
  async mastersByNames(kind: 'LEDGER_CUSTOMER' | 'LEDGER_SUPPLIER' | 'STOCK_ITEM', companyId: string, names: string[], ids: string[]): Promise<any[]> {
    const s = sourceOf(kind);
    const cols = kind === 'STOCK_ITEM' ? ['tally_name', 'name', 'wm_tally_name'] : ['tally_name', 'name'];
    const out = new Map<string, any>();
    const wanted = uniq(names).slice(0, ID_CHUNK);
    if (wanted.length) {
      for (const col of cols) {
        for (const r of await this.readers.query<any>(s.owner, `SELECT * FROM ${s.view} WHERE company_id = $1 AND ${col} = ANY($2::text[]) LIMIT 50`, [companyId, wanted])) out.set(r[s.idCol], r);
      }
    }
    const byId = uniq(ids).filter((id) => !out.has(id));
    if (byId.length) for (const r of await this.headersByIds(kind, companyId, byId)) out.set(r[s.idCol], r);
    return [...out.values()];
  }

  private salesByIds(companyId: string, ids: string[]) {
    return this.byIds<SalesRow>('order', 'SELECT * FROM v_tally_sales WHERE company_id = $1 AND doc_id = ANY($2::text[])', companyId, ids);
  }

  /**
   * Each header with the details its voucher needs, read in a few statements per page. The book gains the parties and items
   * the documents name. A header with no doc id in the result had nothing to build.
   */
  async loadDocs(book: Book, kind: TallyJobKind, headers: any[]): Promise<Map<string, AnyDoc>> {
    const out = new Map<string, AnyDoc>();
    if (!headers.length) return out;
    const company = book.companyId;
    const ids = headers.map((h) => (kind === 'LEDGER_CUSTOMER' ? h.customer_id : kind === 'LEDGER_SUPPLIER' ? h.supplier_id : kind === 'STOCK_ITEM' || kind === 'WM_ITEM' ? h.item_id : h.doc_id) as string);
    switch (kind) {
      case 'LEDGER_CUSTOMER':
        for (const h of headers as CustomerRow[]) {
          book.customers.set(h.customer_id, h);
          out.set(h.customer_id, { kind, doc: h });
        }
        break;
      case 'LEDGER_SUPPLIER':
        for (const h of headers as SupplierRow[]) {
          book.suppliers.set(h.supplier_id, h);
          out.set(h.supplier_id, { kind, doc: h });
        }
        break;
      case 'STOCK_ITEM':
      case 'WM_ITEM':
        for (const h of headers as ItemRow[]) {
          book.items.set(h.item_id, h);
          out.set(h.item_id, { kind, doc: h });
        }
        break;
      case 'SALES': {
        const hs = headers as SalesRow[];
        const [lines, docs, eways] = await Promise.all([
          this.byIds<SalesLineRow>('order', 'SELECT * FROM v_tally_sales_lines WHERE doc_id = ANY($1::text[]) ORDER BY doc_id, line_id', null, ids),
          this.byIds<InvoiceDocumentRow>('compliance', 'SELECT * FROM v_tally_invoice_documents WHERE company_id = $1 AND order_id = ANY($2::text[])', company, ids),
          this.byIds<EwayBillRow>('compliance', "SELECT * FROM v_tally_eway_bills WHERE company_id = $1 AND order_id = ANY($2::text[]) AND doc_type = 'INV'", company, ids),
        ]);
        const byDoc = groupBy(lines, (l) => l.doc_id);
        const docsBy = groupBy(docs, (d) => d.order_id);
        const ewayBy = new Map(eways.map((e) => [e.order_id, e]));
        await this.ensureParties(book, { customers: hs.map((h) => h.customer_id), items: lines.map((l) => l.item_id) });
        for (const h of hs) out.set(h.doc_id, { kind, doc: { h, lines: byDoc.get(h.doc_id) ?? [], document: pickDocument(docsBy.get(h.doc_id) ?? [], h.doc_no), eway: ewayBy.get(h.doc_id) ?? null } });
        break;
      }
      case 'RECEIPT': {
        const hs = headers as ReceiptRow[];
        const [allocations, tenders, orders] = await Promise.all([
          this.byIds<ReceiptAllocationRow>('customer', 'SELECT * FROM v_tally_receipt_allocations WHERE doc_id = ANY($1::text[]) ORDER BY doc_id, allocation_id', null, ids),
          this.byIds<ReceiptTenderRow>('customer', 'SELECT * FROM v_tally_receipt_tenders WHERE doc_id = ANY($1::text[]) ORDER BY doc_id, component_id', null, ids),
          this.salesByIds(company, hs.map((h) => h.order_id).filter((x): x is string => !!x)),
        ]);
        const allocBy = groupBy(allocations, (a) => a.doc_id);
        const tenderBy = groupBy(tenders, (t) => t.doc_id);
        const orderBy = new Map(orders.map((o) => [o.doc_id, o]));
        await this.ensureParties(book, { customers: hs.map((h) => h.customer_id) });
        for (const h of hs) out.set(h.doc_id, { kind, doc: { h, allocations: allocBy.get(h.doc_id) ?? [], tenders: tenderBy.get(h.doc_id) ?? [], order: h.order_id ? orderBy.get(h.order_id) ?? null : null } });
        break;
      }
      case 'PURCHASE': {
        const hs = headers as PurchaseBillRow[];
        const [lines, split] = await Promise.all([
          this.byIds<PurchaseLineRow>('procurement', 'SELECT * FROM v_tally_purchase_bill_lines WHERE doc_id = ANY($1::text[]) ORDER BY doc_id, line_id', null, ids),
          this.byIds<PurchaseSplitRow>('procurement', 'SELECT * FROM v_tally_purchase_line_split WHERE doc_id = ANY($1::text[]) ORDER BY doc_id, grn_created_at', null, ids),
        ]);
        const lineBy = groupBy(lines, (l) => l.doc_id);
        const splitBy = groupBy(split, (s) => s.doc_id);
        await this.ensureParties(book, { suppliers: hs.map((h) => h.supplier_id), items: lines.map((l) => l.item_id) });
        for (const h of hs) out.set(h.doc_id, { kind, doc: { h, lines: lineBy.get(h.doc_id) ?? [], split: splitBy.get(h.doc_id) ?? [] } });
        break;
      }
      case 'SUPPLIER_PAYMENT': {
        const hs = headers as SupplierPaymentRow[];
        const allocations = await this.byIds<SupplierPaymentAllocationRow>('procurement', 'SELECT * FROM v_tally_supplier_payment_allocations WHERE doc_id = ANY($1::text[]) ORDER BY doc_id, bill_id', null, ids);
        const allocBy = groupBy(allocations, (a) => a.doc_id);
        await this.ensureParties(book, { suppliers: hs.map((h) => h.supplier_id) });
        for (const h of hs) out.set(h.doc_id, { kind, doc: { h, allocations: allocBy.get(h.doc_id) ?? [] } });
        break;
      }
      case 'CREDIT_NOTE': {
        const hs = headers as CreditNoteRow[];
        const inspections = hs.map((h) => h.inspection_id).filter((x): x is string => !!x);
        const [lines, allocations, returns, documents, orders] = await Promise.all([
          this.byIds<CreditNoteLineRow>('customer', 'SELECT * FROM v_tally_credit_note_lines WHERE doc_id = ANY($1::text[]) ORDER BY doc_id, line_no', null, ids),
          this.byIds<CreditNoteAllocationRow>('customer', 'SELECT * FROM v_tally_credit_note_allocations WHERE doc_id = ANY($1::text[]) ORDER BY doc_id, created_at', null, ids),
          inspections.length ? this.byIds<ReturnLineRow>('inventory', 'SELECT * FROM v_tally_return_lines WHERE company_id = $1 AND inspection_id = ANY($2::text[])', company, inspections) : Promise.resolve([]),
          this.byIds<CreditNoteDocumentRow>('compliance', 'SELECT credit_note_id, status, irn, ack_no, ack_date, signed_qr, is_sandbox FROM v_credit_note_documents WHERE credit_note_id = ANY($1::text[])', null, ids),
          this.salesByIds(company, hs.map((h) => h.order_id).filter((x): x is string => !!x)),
        ]);
        const lineBy = groupBy(lines, (l) => l.doc_id);
        const allocBy = groupBy(allocations, (a) => a.doc_id);
        const returnBy = groupBy(returns, (r) => r.inspection_id);
        const docBy = new Map(documents.map((d) => [d.credit_note_id, d]));
        const orderBy = new Map(orders.map((o) => [o.doc_id, o]));
        await this.ensureParties(book, { customers: hs.map((h) => h.customer_id), items: lines.map((l) => l.item_id) });
        for (const h of hs) {
          out.set(h.doc_id, {
            kind,
            doc: { h, lines: lineBy.get(h.doc_id) ?? [], allocations: allocBy.get(h.doc_id) ?? [], returns: h.inspection_id ? returnBy.get(h.inspection_id) ?? [] : [], document: docBy.get(h.doc_id) ?? null, order: h.order_id ? orderBy.get(h.order_id) ?? null : null },
          });
        }
        break;
      }
      case 'CN_REFUND': {
        const hs = headers as RefundRow[];
        await this.ensureParties(book, { customers: hs.map((h) => h.customer_id) });
        for (const h of hs) out.set(h.doc_id, { kind, doc: h });
        break;
      }
      case 'STOCK_TRANSFER': {
        const hs = headers as TransferRow[];
        const [lines, cost] = await Promise.all([
          this.byIds<TransferLineRow>('inventory', 'SELECT * FROM v_tally_transfer_lines WHERE doc_id = ANY($1::text[]) ORDER BY doc_id, line_id', null, ids),
          this.byIds<TransferCostRow>('inventory', 'SELECT line_id, doc_id, value FROM v_tally_transfer_cost WHERE doc_id = ANY($1::text[])', null, ids),
        ]);
        const lineBy = groupBy(lines, (l) => l.doc_id);
        const costBy = groupBy(cost, (c) => c.doc_id);
        await this.ensureParties(book, { items: lines.map((l) => l.item_id) });
        for (const h of hs) out.set(h.doc_id, { kind, doc: { h, lines: lineBy.get(h.doc_id) ?? [], cost: costBy.get(h.doc_id) ?? [] } });
        break;
      }
      case 'STOCK_DOC': {
        const hs = headers as StockDocRow[];
        const [lines, cost] = await Promise.all([
          this.byIds<StockDocLineRow>('inventory', 'SELECT line_id, doc_id, item_id, qty, tally_stock_item FROM v_analytics_stock_doc_lines WHERE doc_id = ANY($1::text[]) ORDER BY doc_id, line_id', null, ids),
          this.byIds<StockDocCostRow>('inventory', 'SELECT line_id, doc_id, value FROM v_stock_doc_cost WHERE doc_id = ANY($1::text[])', null, ids),
        ]);
        const lineBy = groupBy(lines, (l) => l.doc_id);
        const costBy = groupBy(cost, (c) => c.doc_id);
        await this.ensureParties(book, { items: lines.map((l) => l.item_id) });
        for (const h of hs) out.set(h.doc_id, { kind, doc: { h, lines: lineBy.get(h.doc_id) ?? [], cost: costBy.get(h.doc_id) ?? [] } });
        break;
      }
      case 'PETTY_CASH':
        for (const h of headers as PettyRow[]) out.set(h.doc_id, { kind, doc: h });
        break;
      case 'CASH_TO_MD':
        for (const h of headers as MdRow[]) out.set(h.doc_id, { kind, doc: h });
        break;
      case 'CONTRA':
        for (const h of headers as ContraRow[]) out.set(h.doc_id, { kind, doc: h });
        break;
    }
    return out;
  }

  /** How many ready documents of a kind fall in [from, to): what moving the sync start back will queue. */
  async countBetween(kind: TallyJobKind, companyId: string, from: Date, to: Date): Promise<number> {
    const s = sourceOf(kind);
    const rows = await this.readers.query<{ n: number }>(s.owner, `SELECT COUNT(*)::int AS n FROM ${s.view} WHERE company_id = $1 AND at >= $2::timestamptz AND at < $3::timestamptz AND ready`, [companyId, from.toISOString(), to.toISOString()]);
    return rows[0]?.n ?? 0;
  }

  /** One document by kind and id, with its details: for a rebuild outside the scan. Null when the owner no longer has it. */
  async loadOne(book: Book, kind: TallyJobKind, docId: string): Promise<AnyDoc | null> {
    const headers = await this.headersByIds(kind, book.companyId, [docId]);
    const docs = await this.loadDocs(book, kind, headers);
    return docs.get(docId) ?? null;
  }

  /** A parent's header, to tell a parent from before the sync start (never queued, already in Tally) from one not ready yet. */
  async parentHeader(companyId: string, kind: TallyJobKind, docId: string): Promise<{ at: Date | null; ready: boolean } | null> {
    return (await this.parentHeaders(companyId, kind, [docId])).get(docId) ?? null;
  }

  /** The same for several, by document id. */
  async parentHeaders(companyId: string, kind: TallyJobKind, docIds: string[]): Promise<Map<string, { at: Date | null; ready: boolean }>> {
    if (!['SALES', 'PURCHASE', 'CREDIT_NOTE'].includes(kind)) return new Map();
    const rows = await this.headersByIds(kind, companyId, docIds);
    return new Map(rows.map((r) => [String(r[sourceOf(kind).idCol]), { at: r.at ?? null, ready: r.ready !== false }]));
  }

  // ---------------------------------------------------------------------------
  // The nightly check's app side (contracts section 6): page by page, and only what the check asks for is kept
  // ---------------------------------------------------------------------------

  /** The balances in the app of some customers (v_tally_customer_balances), read page by page and kept only for those asked. */
  async customerBalancesOf(companyId: string, wanted: ReadonlyMap<string, unknown>): Promise<Map<string, number>> {
    const out = new Map<string, number>();
    let after = '';
    for (;;) {
      const rows = await this.readers.query<CustomerBalanceRow>('customer', `SELECT * FROM v_tally_customer_balances WHERE (company_id, customer_id) > ($1, $2) AND company_id <= $1 ORDER BY company_id, customer_id LIMIT ${PAGE}`, [companyId, after]);
      for (const r of rows) if (wanted.has(r.customer_id)) out.set(r.customer_id, Number(r.current_outstanding));
      if (rows.length < PAGE || out.size === wanted.size) return out;
      after = rows[rows.length - 1].customer_id;
    }
  }

  /** The pending totals in the app of some suppliers (v_tally_supplier_balances). */
  async supplierBalancesOf(companyId: string, wanted: ReadonlyMap<string, unknown>): Promise<Map<string, number>> {
    const rows = await this.byIds<SupplierBalanceRow>('procurement', 'SELECT * FROM v_tally_supplier_balances WHERE company_id = $1 AND supplier_id = ANY($2::text[])', companyId, [...wanted.keys()]);
    return new Map(rows.map((r) => [r.supplier_id, Number(r.pending)]));
  }

  /** The app's physical quantity per godown of some items (v_tally_item_quantities). */
  itemQuantitiesOf(companyId: string, itemIds: string[]): Promise<ItemQuantityRow[]> {
    return this.byIds<ItemQuantityRow>('inventory', 'SELECT * FROM v_tally_item_quantities WHERE company_id = $1 AND item_id = ANY($2::text[])', companyId, itemIds);
  }

  // ---------------------------------------------------------------------------
  // Series: issued numbers per series and financial year (business logic section 4)
  // ---------------------------------------------------------------------------

  /**
   * The lowest number issued in a series and year since the sync start: the instant the scan queues from, so a number issued
   * earlier on the day of the pairing, which is never queued, is not waited for. An invoice document's `invoice_date` (the business
   * date of `invoiced_at`) only bounds the rows read, by its index: a DATE against the sync start's business date in the business
   * zone, as a date against an instant would count from UTC midnight, 05:30 IST.
   */
  async lowestIssued(companyId: string, seriesKey: string, fy: string, since: Date): Promise<number | null> {
    const rows =
      seriesKey === 'CN'
        ? await this.readers.query<{ n: number | null }>('customer', 'SELECT MIN(series_no) AS n FROM v_tally_credit_notes WHERE company_id = $1 AND fy = $2 AND at >= $3::timestamptz AND doc_no IS NOT NULL AND upper(doc_no) LIKE $4', [companyId, fy, since.toISOString(), ownCreditNotes(companyId)])
        : await this.readers.query<{ n: number | null }>('compliance', 'SELECT MIN(series_no) AS n FROM v_tally_invoice_documents WHERE company_id = $1 AND series_key = $2 AND fy = $3 AND invoice_date >= $4::date AND invoiced_at >= $5::timestamptz', [companyId, seriesKey, fy, businessDateOf(since), since.toISOString()]);
    return rows[0]?.n ?? null;
  }

  /**
   * Every number issued in [from, to] of a series and year that may still be queued. A legal jump left no document, so it never
   * blocks; nor does a document cancelled or reversed, which is never queued now (one queued before has its job, and that is waited
   * for). An invoice is cancelled when its order is: an IRN cancelled alone changes nothing of the sale. One the order does not
   * show as its own goes by the document. At most 2,000 numbers, their orders by id.
   */
  async issuedBetween(companyId: string, seriesKey: string, fy: string, from: number, to: number): Promise<{ series_no: number }[]> {
    if (seriesKey === 'CN') {
      return this.readers.query('customer', 'SELECT series_no FROM v_tally_credit_notes WHERE company_id = $1 AND fy = $2 AND series_no BETWEEN $3 AND $4 AND doc_no IS NOT NULL AND NOT cancelled AND upper(doc_no) LIKE $5 ORDER BY series_no LIMIT 2000', [companyId, fy, from, to, ownCreditNotes(companyId)]);
    }
    const issued = await this.readers.query<{ series_no: number; order_id: string; cancelled_at: Date | null }>(
      'compliance', 'SELECT series_no, order_id, cancelled_at FROM v_tally_invoice_documents WHERE company_id = $1 AND series_key = $2 AND fy = $3 AND series_no BETWEEN $4 AND $5 ORDER BY series_no LIMIT 2000', [companyId, seriesKey, fy, from, to],
    );
    const orders = await this.byIds<{ doc_id: string; cancelled: boolean }>('order', `SELECT doc_id, cancelled FROM v_tally_sales WHERE company_id = $1 AND doc_id = ANY($2::text[]) LIMIT ${ID_CHUNK}`, companyId, issued.map((i) => i.order_id));
    const cancelled = new Map(orders.map((o) => [o.doc_id, !!o.cancelled]));
    return issued.filter((i) => !(cancelled.get(i.order_id) ?? !!i.cancelled_at));
  }
}

/** The compliance document for an invoice: the one with the invoice's number, else the latest. */
function pickDocument(docs: InvoiceDocumentRow[], docNo: string | null): InvoiceDocumentRow | null {
  if (!docs.length) return null;
  // Latest first by invoiced_at, the moment each was issued (compliance appends it for ordering): invoice_date is only a day
  return docs.find((d) => d.doc_no === docNo) ?? [...docs].sort((a, b) => b.invoiced_at.getTime() - a.invoiced_at.getTime())[0];
}
