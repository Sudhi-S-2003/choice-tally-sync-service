// The shapes the voucher builders work on: rows of the owners' v_tally_* views (docs/architecture/tally-sync-contracts.md),
// column for column, with numeric columns already numbers and DATE columns as YYYY-MM-DD text (pg-reader.ts).
// Pure types: nothing here touches a database.

import type { ParsedVoucher, Statutory } from './xml';

export type TallyJobKind =
  | 'LEDGER_CUSTOMER' | 'LEDGER_SUPPLIER' | 'STOCK_ITEM' | 'WM_ITEM'
  | 'SALES' | 'RECEIPT' | 'PURCHASE' | 'SUPPLIER_PAYMENT' | 'CREDIT_NOTE' | 'CN_REFUND'
  | 'STOCK_TRANSFER' | 'STOCK_DOC' | 'PETTY_CASH' | 'CASH_TO_MD' | 'CONTRA';
export type TallyAction = 'CREATE' | 'ALTER' | 'CANCEL';
export type TallyJobState = 'QUEUED' | 'HELD' | 'SENDING' | 'SYNCED' | 'VERIFIED' | 'FAILED' | 'DLQ' | 'DRIFT' | 'SUPERSEDED' | 'RESOLVED' | 'WITHDRAWN';
export type TallyLane = 'MASTER' | 'VOUCHER';
export type TallyMode = 'SIMULATED' | 'REAL';
export type TenderMode = 'CASH' | 'UPI' | 'BANK' | 'CARD' | 'CHEQUE';
export type BankMode = Exclude<TenderMode, 'CASH'>;

/** Demo TallyErrorCode, plus the agent's and P4's own codes (data models section 2, P4-BUILD-CONTRACT section 4). */
export type TallyErrorCode =
  | 'TALLY_DOWN' | 'COMPANY_NOT_OPEN' | 'NO_REPLY'
  | 'UNKNOWN_LEDGER' | 'UNKNOWN_ITEM' | 'DATE_LOCKED' | 'DUPLICATE_NUMBER' | 'DUPLICATE_LEFT_OUT'
  | 'NO_TALLY_NAME' | 'UNKNOWN_UNIT' | 'AMOUNT_MISMATCH' | 'BUILD_FAILED' | 'VOUCHER_MISSING'
  | 'REFUSED_BY_AGENT' | 'TALLY_ERROR' | 'WRONG_COMPANY' | 'EXPORT_TOO_LARGE'
  | 'TALLY_STOPPED_ON_IT' | 'CHANGED_IN_TALLY' | 'VOUCHER_TYPE_UNSAFE' | 'IDENTITY_MISMATCH' | 'EXPORT_SHAPE' | 'WRONG_ACTION' | 'NOT_APPLIED' | 'MASTER_CHANGED' | 'MASTER_DIFFERS' | 'PERIOD_NOT_SHOWN' | 'MOVED';

/** What the app and Tally last agreed on for a document. `sent` null: a version of Tally's, compared as one; else what the app says of its IRN and e-way bill. */
export interface VoucherAgreed { parsed: ParsedVoucher | null; cancelled: boolean; sent: Statutory | null; whole: boolean }

/** What needs a Tally name, for Fix mapping (demo TallyProblemSubject). */
export interface ProblemSubject {
  kind: 'CUSTOMER' | 'SUPPLIER' | 'ITEM' | 'WM_ITEM' | 'BANK' | 'HEAD' | 'TENDER' | 'LEDGER_SETTING' | 'RENAMED';
  id: string;
  name: string;
}

export interface MappingData {
  tallyCompany: string;
  voucherTypes: {
    salesInstitutional: string; salesRetail: string; salesLulu: string;
    creditNote: string; purchase: string; receipt: string; payment: string; contra: string; stockJournal: string;
  };
  ledgers: { sales: string; purchaseLocal: string; purchaseInterstate: string; cgst: string; sgst: string; igst: string; roundOff: string };
  tenderBanks: Record<BankMode, string | null>;
  batch: string;
  godown: string;
  wmPrefix: string;
  wmStockGroup: string;
  priceUdf: { tag: string; index: number };
  debtorsGroup: string;
  creditorsGroup: string;
  units: UnitEntry[];
  backupWindows: { from: string; to: string }[];
  sendSalesCancel: boolean;
  /** What an unsafe voucher type does (P4 4.8). */
  typeCheck: 'OFF' | 'WARN' | 'HOLD';
}

/**
 * A unit of this company's Tally: `name` as Tally holds it, with its decimals. `erp`: the ERP unit it stands for, when a
 * person set it and the names differ. `auto`: taken from Tally's master list, replaced each time the list is read.
 */
export interface UnitEntry {
  name: string;
  decimals: number;
  erp?: string;
  auto?: boolean;
}

/** A name kept in TallyNameOverride: a person's fix, a rename Tally made, or a master this service created. */
export interface NameOverride {
  subjectKind: string;
  subjectId: string;
  tallyName: string;
}

/** The company's system ledgers as their owners hold them (compliance v_system_settings, order v_tally_sales_ledgers). */
export interface SystemSettings {
  officeCashLedger: string | null;
  mdCashLedger: string | null;
  discountLedger: string | null;
  freightLedger: string | null;
  companyStateCode: string | null;
}

// ---------------------------------------------------------------------------
// Masters and lookups
// ---------------------------------------------------------------------------

export interface CustomerRow {
  company_id: string; customer_id: string; code: string | null; name: string; tally_name: string | null;
  tally_group: string | null; tally_group_pending: string | null; channel: string | null; default_price_level: string | null;
  sister_company: string | null; gstin: string | null; state_code: string | null; pincode: string | null; address: string | null;
  credit_days: number | null; at: Date; key: string;
  /** S2 credit terms (jsonb): null means "Days" (credit_days); otherwise MONTHLY, HALF_MONTHLY, WEEKLY or CUSTOM. */
  credit_cycle: Record<string, unknown> | null;
}

export interface SupplierRow {
  company_id: string; supplier_id: string; code: string | null; name: string; tally_name: string | null; gstin: string | null;
  state_code: string | null; address: string | null; payment_terms_days: number | null; sister_company: string | null; at: Date; key: string;
}

export interface ItemRow {
  company_id: string; item_id: string; sku: string | null; name: string; tally_name: string | null; wm_tally_name: string | null;
  wm_link: string | null; brand: string | null; category: string | null; primary_uom: string; uom_precision: number | null;
  hsn_code: string | null; gst_rate: number; at: Date; ready: boolean; key: string;
}

export interface GodownRow { company_id: string; godown_id: string; code: string | null; name: string; tally_posting: string; is_active: boolean }
export interface BankRow { company_id: string; bank_id: string; name: string; tally_name: string | null; active: boolean }
export interface HeadRow { company_id: string; head_id: string; name: string; tally_name: string | null; group: string | null; active: boolean }

// ---------------------------------------------------------------------------
// Documents
// ---------------------------------------------------------------------------

export interface SalesRow {
  company_id: string; doc_id: string; order_no: string | null; doc_no: string | null; at: Date | null; invoice_date: string | null;
  ready: boolean; cancelled: boolean; revoked_at: Date | null; status: string; released_at: Date | null; channel: string | null;
  series_prefix: string | null; price_level: string | null; customer_id: string; customer_name: string | null; customer_gstin: string | null;
  sister_company: string | null; place_of_supply: string | null; is_inter_state: boolean; delivery_required: boolean; credit_amount: number;
  subtotal: number; cgst_amount: number; sgst_amount: number; igst_amount: number; extra_charges: number; discount_amount: number;
  round_off: number; grand_total: number;
  /** The bill's due date, computed once at invoicing and stored by order-sales (S2); null when it has none. */
  due_date: string | null;
}

export interface SalesLineRow {
  company_id: string; doc_id: string; line_id: string; item_id: string; sku: string | null; item_name: string | null; uom: string | null;
  hsn_code: string | null; godown_id: string | null; requested_qty: number; verified_qty: number | null; unit_price: number; gst_rate: number;
  taxable_amount: number; cgst_amount: number; sgst_amount: number; igst_amount: number; line_total: number;
}

/** invoice_date: the document's business date (a DATE, YYYY-MM-DD); invoiced_at: the moment it was issued, for ordering. */
export interface InvoiceDocumentRow {
  company_id: string; order_id: string; document_id: string; doc_no: string; series_key: string | null; fy: string | null; series_no: number | null;
  invoice_date: string; einvoice_status: string | null; irn: string | null; ack_no: string | null; ack_date: Date | null; signed_qr: string | null;
  is_sandbox: boolean; cancelled_at: Date | null; key: string; invoiced_at: Date;
}

export interface EwayBillRow {
  company_id: string; order_id: string; doc_type: string; status: string; ewb_no: string | null; generated_at: Date | null;
  vehicle_no: string | null; distance_km: number | null; valid_upto: Date | null;
}

export interface ReceiptRow {
  company_id: string; doc_id: string; doc_no: string; customer_id: string; order_id: string | null; context: string | null; total: number;
  at: Date; ready: boolean; key: string;
}
export interface ReceiptAllocationRow { doc_id: string; allocation_id: string; bill_id: string; ref: string; amount: number; bill_order_id: string | null; bill_opening: boolean }
/** cheque_date: the date written on the cheque, a business date (a DATE, YYYY-MM-DD). */
export interface ReceiptTenderRow { doc_id: string; component_id: string; mode: TenderMode; amount: number; reference: string | null; bank_name: string | null; cheque_date: string | null }

export interface CreditNoteRow {
  company_id: string; doc_id: string; doc_no: string | null; series_no: number | null; fy: string | null; kind: string; status: string;
  customer_id: string; order_id: string | null; invoice_no: string | null; reason: string | null; note: string | null; is_inter_state: boolean;
  subtotal: number; cgst_amount: number; sgst_amount: number; igst_amount: number; discount_amount: number; round_off: number; total: number;
  on_account: number; refund_cash: boolean; cash_refunded: number; has_goods: boolean; inspection_id: string | null; inspected_at: Date | null;
  at: Date | null; ready: boolean; cancelled: boolean; key: string;
}
export interface CreditNoteLineRow {
  doc_id: string; line_id: string; line_no: number; item_id: string; item_name: string | null; uom: string | null; order_item_id: string | null;
  qty: number | null; rate: number | null; gst_rate: number; taxable_amount: number; cgst_amount: number; sgst_amount: number; igst_amount: number;
  line_total: number; godown_id: string | null; good_qty: number | null; damaged_qty: number | null; not_received_qty: number | null;
}
export interface CreditNoteAllocationRow { doc_id: string; allocation_id: string; bill_id: string | null; ref: string; amount: number; source: string; created_at: Date; bill_order_id: string | null }
export interface CreditNoteDocumentRow { credit_note_id: string; status: string | null; irn: string | null; ack_no: string | null; ack_date: Date | null; signed_qr: string | null; is_sandbox: boolean }
export interface ReturnLineRow {
  company_id: string; inspection_id: string; credit_note_id: string | null; status: string; inspected_at: Date | null; line_id: string;
  credit_note_line_id: string | null; item_id: string; returned_qty: number; godown_id: string | null; good_qty: number | null; damaged_qty: number | null;
  not_received_qty: number | null; tally_stock_item: string | null;
}

export interface RefundRow { company_id: string; doc_id: string; cn_no: string | null; customer_id: string; cash_refunded: number; at: Date; ready: boolean; cancelled: boolean; key: string }

export interface PurchaseBillRow {
  company_id: string; doc_id: string; doc_no: string; supplier_id: string; supplier_bill_no: string; bill_date: string; is_inter_state: boolean;
  subtotal: number; cgst_amount: number; sgst_amount: number; igst_amount: number; round_off: number; grand_total: number; status: string;
  grn_ids: unknown; first_grn_godown_id: string | null; at: Date; ready: boolean; cancelled: boolean; key: string;
}
export interface PurchaseLineRow {
  doc_id: string; line_id: string; po_line_id: string | null; item_id: string; item_name: string | null; qty: number; rate: number; gst_rate: number;
  taxable_amount: number; cgst_amount: number; sgst_amount: number; igst_amount: number; line_total: number;
}
export interface PurchaseSplitRow { doc_id: string; line_id: string; grn_id: string; grn_no: string | null; grn_created_at: Date; godown_id: string; accepted_qty: number }

export interface SupplierPaymentRow {
  company_id: string; doc_id: string; doc_no: string; supplier_id: string; amount: number; mode: TenderMode; reference: string | null;
  bank_name: string | null; cheque_date: string | null; from_counter: boolean; at: Date; ready: boolean; key: string;
}
export interface SupplierPaymentAllocationRow { doc_id: string; bill_id: string; ref: string | null; amount: number; supplier_bill_no: string | null; bill_status: string | null }

export interface TransferRow { company_id: string; doc_id: string; doc_no: string; from_godown_id: string; to_godown_id: string; status: string; at: Date | null; ready: boolean; key: string }
export interface TransferLineRow { doc_id: string; line_id: string; item_id: string; qty: number }
/** Cost: shown only to tally:view, never in chips, audit or logs. */
export interface TransferCostRow { line_id: string; doc_id: string; value: number }

export interface StockDocRow {
  company_id: string; doc_id: string; doc_no: string; kind: string; source: string | null; reason: string | null; note: string | null;
  godown_id: string; at: Date; ready: boolean; key: string;
}
export interface StockDocLineRow { line_id: string; doc_id: string; item_id: string; qty: number; tally_stock_item: string | null }
/** Cost, as above. */
export interface StockDocCostRow { line_id: string; doc_id: string; value: number }

export interface PettyRow { company_id: string; doc_id: string; doc_no: string; head_id: string; paid_to: string | null; amount: number; status: string; at: Date; ready: boolean; cancelled: boolean; key: string }
export interface MdRow { company_id: string; doc_id: string; doc_no: string; amount: number; note: string | null; debit_ledger: string | null; credit_ledger: string | null; at: Date; ready: boolean; cancelled: boolean; key: string }
export interface ContraRow {
  company_id: string; doc_id: string; doc_no: string; type: 'DEPOSIT' | 'WITHDRAWAL' | 'BANK_TO_BANK'; from_bank_id: string | null; to_bank_id: string | null;
  amount: number; reference: string | null; note: string | null; at: Date; ready: boolean; cancelled: boolean; key: string;
}

// ---------------------------------------------------------------------------
// What a builder gets: one company's book, and one document with its details
// ---------------------------------------------------------------------------

export interface Book {
  companyId: string;
  mode: TallyMode;
  mapping: MappingData;
  settings: SystemSettings;
  overrides: NameOverride[];
  customers: Map<string, CustomerRow>;
  suppliers: Map<string, SupplierRow>;
  items: Map<string, ItemRow>;
  godowns: Map<string, GodownRow>;
  banks: Map<string, BankRow>;
  heads: Map<string, HeadRow>;
  /** What the price UDF carries for each price level's code (inventory v_price_levels); null: the code. */
  priceLevels: Map<string, string | null>;
  /** Today's Indian business date: a master's docDate. */
  today: string;
  /**
   * A ledger alteration with no default credit period sends an empty BILLCREDITPERIOD, so a period set earlier is cleared in Tally
   * (S2-7). TALLY_CLEAR_CREDIT_PERIOD=false leaves it out, as before, should TallyPrime refuse the empty element (E28). Absent: on.
   */
  clearCreditPeriod?: boolean;
}

export interface SalesDoc { h: SalesRow; lines: SalesLineRow[]; document: InvoiceDocumentRow | null; eway: EwayBillRow | null }
export interface ReceiptDoc { h: ReceiptRow; allocations: ReceiptAllocationRow[]; tenders: ReceiptTenderRow[]; order: SalesRow | null }
export interface PurchaseDoc { h: PurchaseBillRow; lines: PurchaseLineRow[]; split: PurchaseSplitRow[] }
export interface SupplierPaymentDoc { h: SupplierPaymentRow; allocations: SupplierPaymentAllocationRow[] }
export interface CreditNoteDoc { h: CreditNoteRow; lines: CreditNoteLineRow[]; allocations: CreditNoteAllocationRow[]; returns: ReturnLineRow[]; document: CreditNoteDocumentRow | null; order: SalesRow | null }
export interface TransferDoc { h: TransferRow; lines: TransferLineRow[]; cost: TransferCostRow[] }
export interface StockDocDoc { h: StockDocRow; lines: StockDocLineRow[]; cost: StockDocCostRow[] }

export type AnyDoc =
  | { kind: 'SALES'; doc: SalesDoc }
  | { kind: 'RECEIPT'; doc: ReceiptDoc }
  | { kind: 'PURCHASE'; doc: PurchaseDoc }
  | { kind: 'SUPPLIER_PAYMENT'; doc: SupplierPaymentDoc }
  | { kind: 'CREDIT_NOTE'; doc: CreditNoteDoc }
  | { kind: 'CN_REFUND'; doc: RefundRow }
  | { kind: 'STOCK_TRANSFER'; doc: TransferDoc }
  | { kind: 'STOCK_DOC'; doc: StockDocDoc }
  | { kind: 'PETTY_CASH'; doc: PettyRow }
  | { kind: 'CASH_TO_MD'; doc: MdRow }
  | { kind: 'CONTRA'; doc: ContraRow }
  | { kind: 'LEDGER_CUSTOMER'; doc: CustomerRow }
  | { kind: 'LEDGER_SUPPLIER'; doc: SupplierRow }
  | { kind: 'STOCK_ITEM'; doc: ItemRow }
  | { kind: 'WM_ITEM'; doc: ItemRow };

/** A name a voucher uses, for the pre-flight check against Tally's master list. */
export interface UsedName {
  type: 'LEDGER' | 'STOCKITEM';
  name: string;
  subject: ProblemSubject | null;
  /** The master job that makes this name in Tally, when there is one (`<kind>:<id>`). */
  masterRef: string | null;
}

export interface BuiltVoucher {
  xml: string;
  voucherType: string | null;
  docNo: string;
  docDate: string;
  party: string | null;
  seriesKey: string | null;
  seriesFy: string | null;
  seriesNo: number | null;
  /** REMOTEID on the voucher; null for a master. */
  remoteId: string | null;
  /** Masters this voucher posts to (`<kind>:<id>`). */
  masters: string[];
  /** Vouchers that must reach Tally first: a receipt waits for its invoice. */
  parents: string[];
  /** What to call a parent while it has no job yet: "the invoice of SO-123". */
  parentLabels: Record<string, string>;
  names: UsedName[];
}
