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

/** Demo TallyErrorCode, plus the connector's and P4's own codes (data models section 2, P4-BUILD-CONTRACT section 4). */
export type TallyErrorCode =
  | 'TALLY_DOWN' | 'COMPANY_NOT_OPEN' | 'NO_REPLY'
  | 'UNKNOWN_LEDGER' | 'UNKNOWN_ITEM' | 'DATE_LOCKED' | 'DUPLICATE_NUMBER' | 'DUPLICATE_LEFT_OUT'
  | 'NO_TALLY_NAME' | 'UNKNOWN_UNIT' | 'AMOUNT_MISMATCH' | 'BUILD_FAILED' | 'VOUCHER_MISSING'
  | 'REFUSED_BY_CONNECTOR' | 'TALLY_ERROR' | 'WRONG_COMPANY' | 'EXPORT_TOO_LARGE'
  | 'TALLY_STOPPED_ON_IT' | 'CHANGED_IN_TALLY' | 'VOUCHER_TYPE_UNSAFE' | 'IDENTITY_MISMATCH' | 'EXPORT_SHAPE' | 'WRONG_ACTION' | 'NOT_APPLIED' | 'MASTER_CHANGED' | 'MASTER_DIFFERS' | 'PERIOD_NOT_SHOWN' | 'MOVED'
  // 0.2.0 piece 12a: a later job for a voucher whose cancellation was confirmed or sent (F-c); a cancellation the read-back never showed (F-a)
  | 'CANCEL_FINAL' | 'CANCEL_NOT_CONFIRMED'
  // 0.2.0 piece 13a (F-d): a cancellation refused while Tally holds another voucher set against this one's bill
  | 'SET_AGAINST'
  // 0.2.0 step 3: a same-named master in Tally not linked by its GUID (masters by GUID); a receipt or payment set against a bill Tally may lack (open item 2)
  | 'MASTER_NAME_TAKEN' | 'BILL_NOT_IN_TALLY'
  // 0.2.0 step 3-1 (D2-51): a voucher type not in the types read from Tally, so whether Tally numbers it is not known: held until the next
  // types read, then a person's if that read still does not list it
  | 'VOUCHER_TYPE_NOT_READ'
  // 0.2.0 3-2: Tally answered an import with a data exception (EXCEPTIONS) and the voucher was not found by a normal read; a voucher
  // typed in Tally that the app may not change there yet (only the proved direct-entry actions); a linked master renamed in Tally, or
  // no longer found by its GUID
  | 'TALLY_EXCEPTION' | 'DIRECT_ENTRY_NOT_PROVED' | 'MASTER_RENAMED_IN_TALLY' | 'MASTER_NOT_IN_TALLY'
  // 0.2.0 step 5-6: the job's voucher type is listed by Tally as not active (ISACTIVE No): held until a types read shows it active
  | 'VOUCHER_TYPE_INACTIVE';

/** What the app and Tally last agreed on for a document. `sent` null: a version of Tally's, compared as one; else what the app says of its IRN and e-way bill. */
export interface VoucherAgreed { parsed: ParsedVoucher | null; cancelled: boolean; sent: Statutory | null; whole: boolean }

/** What needs a Tally name, for Fix mapping (demo TallyProblemSubject). */
export interface ProblemSubject {
  kind: 'CUSTOMER' | 'SUPPLIER' | 'ITEM' | 'WM_ITEM' | 'BANK' | 'HEAD' | 'TENDER' | 'LEDGER_SETTING' | 'RENAMED';
  id: string;
  name: string;
  /** The name Tally holds now, when the ledger or item was renamed there (its Tally id still the one linked): offered in Fix mapping. */
  tallyName?: string;
  /** While a data exception is looked up only: the name Tally said it lacks is a ledger's or an item's (connector.service.ts onRefused). */
  lacks?: 'UNKNOWN_LEDGER' | 'UNKNOWN_ITEM';
}

export interface MappingData {
  tallyCompany: string;
  voucherTypes: {
    salesInstitutional: string; salesRetail: string; salesLulu: string;
    creditNote: string; purchase: string; receipt: string; payment: string; contra: string; stockJournal: string;
  };
  ledgers: {
    sales: string; purchaseLocal: string; purchaseInterstate: string; cgst: string; sgst: string; igst: string; roundOff: string;
    /**
     * 0.2.0 D2-52: the ledger a credit note without reference is debited to (party credited, no GST, no stock). Not set: the
     * company's discount ledger (the after-tax discount's, already a no-GST ledger in Tally: Trade Discount, DISCOUNT ALLOWED)
     */
    creditNoteWithoutRef?: string;
  };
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
  /**
   * One invoice per godown: an order with goods from several godowns has one invoice for each, each a row of its own with its own doc_id
   * (the first one's is the order id), lines, money and number. order_id is the order; part_no counts from 1 to part_count. Absent on an
   * owner's view from before this: one invoice, whose doc_id is the order id.
   */
  order_id?: string; part_no?: number; part_count?: number; godown_id?: string | null;
}

export interface SalesLineRow {
  company_id: string; doc_id: string; line_id: string; item_id: string; sku: string | null; item_name: string | null; uom: string | null;
  hsn_code: string | null; godown_id: string | null; requested_qty: number; verified_qty: number | null; unit_price: number; gst_rate: number;
  taxable_amount: number; cgst_amount: number; sgst_amount: number; igst_amount: number; line_total: number;
}

/**
 * invoice_date: the document's business date (a DATE, YYYY-MM-DD); invoiced_at: the moment it was issued, for ordering. 0.2.0 step 4-1:
 * doc_no and series_no are null while the number is pending from Tally; eway_status is the e-Way Bill row's status (PENDING_RETRY while
 * it waits, then PART_A, ACTIVE, EXPIRED, DEAD_LETTER or CANCELLED), null when the invoice has none.
 */
export interface InvoiceDocumentRow {
  company_id: string; order_id: string; document_id: string; doc_no: string | null; series_key: string | null; fy: string | null; series_no: number | null;
  invoice_date: string; einvoice_status: string | null; irn: string | null; ack_no: string | null; ack_date: Date | null; signed_qr: string | null;
  is_sandbox: boolean; cancelled_at: Date | null; key: string; invoiced_at: Date; eway_status?: string | null;
  /** The sale it is the document of (SalesRow.doc_id): an order with several invoices has one document for each. Absent: the order's only one. */
  doc_id?: string; part_no?: number;
}

export interface EwayBillRow {
  company_id: string; order_id: string; doc_type: string; status: string; ewb_no: string | null; generated_at: Date | null;
  vehicle_no: string | null; distance_km: number | null; valid_upto: Date | null; is_sandbox: boolean;
  /** As InvoiceDocumentRow.doc_id. */
  doc_id?: string; part_no?: number;
}

export interface ReceiptRow {
  company_id: string; doc_id: string; doc_no: string | null; customer_id: string; order_id: string | null; context: string | null; total: number;
  at: Date; ready: boolean; key: string;
}
/** bill_doc_id: the sale that made the bill (SalesRow.doc_id), one of its order's invoices; absent or null: the order's only one, bill_order_id. */
export interface ReceiptAllocationRow { doc_id: string; allocation_id: string; bill_id: string; ref: string; amount: number; bill_order_id: string | null; bill_opening: boolean; bill_doc_id?: string | null }
/** cheque_date: the date written on the cheque, a business date (a DATE, YYYY-MM-DD). */
export interface ReceiptTenderRow { doc_id: string; component_id: string; mode: TenderMode; amount: number; reference: string | null; bank_name: string | null; cheque_date: string | null }

export interface CreditNoteRow {
  company_id: string; doc_id: string; doc_no: string | null; series_no: number | null; fy: string | null; kind: string; status: string;
  customer_id: string; order_id: string | null; invoice_no: string | null; reason: string | null; note: string | null; is_inter_state: boolean;
  subtotal: number; cgst_amount: number; sgst_amount: number; igst_amount: number; discount_amount: number; round_off: number; total: number;
  on_account: number; refund_cash: boolean; cash_refunded: number; has_goods: boolean; inspection_id: string | null; inspected_at: Date | null;
  at: Date | null; ready: boolean; cancelled: boolean; key: string;
  /** The invoice it is against (SalesRow.doc_id) where its order has several; absent or null: the order's only one, order_id. */
  invoice_doc_id?: string | null;
}
export interface CreditNoteLineRow {
  doc_id: string; line_id: string; line_no: number; item_id: string; item_name: string | null; uom: string | null; order_item_id: string | null;
  qty: number | null; rate: number | null; gst_rate: number; taxable_amount: number; cgst_amount: number; sgst_amount: number; igst_amount: number;
  line_total: number; godown_id: string | null; good_qty: number | null; damaged_qty: number | null; not_received_qty: number | null;
}
export interface CreditNoteAllocationRow { doc_id: string; allocation_id: string; bill_id: string | null; ref: string; amount: number; source: string; created_at: Date; bill_order_id: string | null; bill_doc_id?: string | null }
export interface CreditNoteDocumentRow { credit_note_id: string; status: string | null; irn: string | null; ack_no: string | null; ack_date: Date | null; signed_qr: string | null; is_sandbox: boolean; doc_no?: string | null }
export interface ReturnLineRow {
  company_id: string; inspection_id: string; credit_note_id: string | null; status: string; inspected_at: Date | null; line_id: string;
  credit_note_line_id: string | null; item_id: string; returned_qty: number; godown_id: string | null; good_qty: number | null; damaged_qty: number | null;
  not_received_qty: number | null; tally_stock_item: string | null;
}

export interface RefundRow { company_id: string; doc_id: string; cn_no: string | null; customer_id: string; cash_refunded: number; at: Date; ready: boolean; cancelled: boolean; key: string }

export interface PurchaseBillRow {
  company_id: string; doc_id: string; doc_no: string | null; supplier_id: string; supplier_bill_no: string; bill_date: string; is_inter_state: boolean;
  subtotal: number; cgst_amount: number; sgst_amount: number; igst_amount: number; round_off: number; grand_total: number; status: string;
  grn_ids: unknown; first_grn_godown_id: string | null; at: Date; ready: boolean; cancelled: boolean; key: string;
}
export interface PurchaseLineRow {
  doc_id: string; line_id: string; po_line_id: string | null; item_id: string; item_name: string | null; qty: number; rate: number; gst_rate: number;
  taxable_amount: number; cgst_amount: number; sgst_amount: number; igst_amount: number; line_total: number;
}
export interface PurchaseSplitRow { doc_id: string; line_id: string; grn_id: string; grn_no: string | null; grn_created_at: Date; godown_id: string; accepted_qty: number }

export interface SupplierPaymentRow {
  company_id: string; doc_id: string; doc_no: string | null; supplier_id: string; amount: number; mode: TenderMode; reference: string | null;
  bank_name: string | null; cheque_date: string | null; from_counter: boolean; at: Date; ready: boolean; key: string;
}
export interface SupplierPaymentAllocationRow { doc_id: string; bill_id: string; ref: string | null; amount: number; supplier_bill_no: string | null; bill_status: string | null }

export interface TransferRow { company_id: string; doc_id: string; doc_no: string; from_godown_id: string; to_godown_id: string; status: string; at: Date | null; ready: boolean; key: string }
export interface TransferLineRow { doc_id: string; line_id: string; item_id: string; qty: number }
/** Cost: shown only to tally:view, never in chips, audit or logs. */
export interface TransferCostRow { line_id: string; doc_id: string; value: number }

export interface StockDocRow {
  company_id: string; doc_id: string; doc_no: string | null; kind: string; source: string | null; reason: string | null; note: string | null;
  godown_id: string; at: Date; ready: boolean; key: string;
}
export interface StockDocLineRow { line_id: string; doc_id: string; item_id: string; qty: number; tally_stock_item: string | null }
/** Cost, as above. */
export interface StockDocCostRow { line_id: string; doc_id: string; value: number }

export interface PettyRow { company_id: string; doc_id: string; doc_no: string | null; head_id: string; paid_to: string | null; amount: number; status: string; at: Date; ready: boolean; cancelled: boolean; key: string }
export interface MdRow { company_id: string; doc_id: string; doc_no: string | null; amount: number; note: string | null; debit_ledger: string | null; credit_ledger: string | null; at: Date; ready: boolean; cancelled: boolean; key: string }
export interface ContraRow {
  company_id: string; doc_id: string; doc_no: string | null; type: 'DEPOSIT' | 'WITHDRAWAL' | 'BANK_TO_BANK'; from_bank_id: string | null; to_bank_id: string | null;
  amount: number; reference: string | null; note: string | null; at: Date; ready: boolean; cancelled: boolean; key: string;
}

// ---------------------------------------------------------------------------
// What a builder gets: one company's book, and one document with its details
// ---------------------------------------------------------------------------

/** How Tally spells its ledgers and stock items, by lower-case name and by tallyNameKey (spellingByKey). Empty until its whole list is read. */
export interface TallySpelling {
  ledgers: Map<string, string>;
  items: Map<string, string>;
}

export interface Book {
  companyId: string;
  mode: TallyMode;
  mapping: MappingData;
  settings: SystemSettings;
  overrides: NameOverride[];
  /** Tally's own spelling of a name that differs from ours only in capitals or extra spaces (Names): what is sent then reads back the same. */
  spelling?: TallySpelling;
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
  /**
   * Who numbers each voucher type, by lower-case name (0.2.0 step 3, open item 1): TALLY where Tally's default series is not plain
   * Manual, ERP where it is (reconcile.ts numberingOf, from tally_voucher_types). A type not listed is not known: its voucher is held
   * (TypeNotRead, VOUCHER_TYPE_NOT_READ), never sent on a guess (D2-51).
   */
  numbering?: Map<string, VoucherNumbering>;
  /**
   * 0.2.0 step 4-1: the bill each parent opens in Tally, by the parent's ERP reference, for the vouchers set against it (a receipt or a
   * credit note against a sale, a refund against its note): its name as Tally holds it, or null while it still waits to take Tally's
   * number (the follow-up alteration renames it). A parent not listed is named by its owner's reference, as before (queue.service.ts
   * parentBills fills it per build).
   */
  bills?: Map<string, ParentBill>;
  /**
   * 0.2.0 step 4-1: the number Tally gave a voucher the ERP holds, by its ERP reference, for an alteration or cancellation of a type Tally
   * numbers: sent as VOUCHERNUMBER unchanged, and its New Ref bill named by it (queue.service.ts heldNumber fills it per build).
   */
  held?: Map<string, HeldNumber>;
}

/** A parent's bill as Tally holds it (Book.bills): its name, or null while it waits (`why`: in words, else for Tally's number); `label` names the parent. */
export interface ParentBill { name: string | null; label: string; why?: string }
/**
 * Tally's number of a voucher (Book.held): null with `pending` while its create is not yet read back, null alone when none is known.
 * `billById`: its create named its bill by the document id, so the bill takes Tally's number only if that carries its year (0.2.0 step
 * 5-1, vouchers.ts yearSuffixed).
 */
export interface HeldNumber { number: string | null; pending: boolean; billById?: boolean }

export interface SalesDoc { h: SalesRow; lines: SalesLineRow[]; document: InvoiceDocumentRow | null; eway: EwayBillRow | null }
/** `parts`: every invoice of the receipt's order in part order, only when it has more than one (one per godown); `order` is then the first. */
export interface ReceiptDoc { h: ReceiptRow; allocations: ReceiptAllocationRow[]; tenders: ReceiptTenderRow[]; order: SalesRow | null; parts?: SalesRow[] }
export interface PurchaseDoc { h: PurchaseBillRow; lines: PurchaseLineRow[]; split: PurchaseSplitRow[] }
export interface SupplierPaymentDoc { h: SupplierPaymentRow; allocations: SupplierPaymentAllocationRow[] }
/** Where Tally has a document's voucher: there, cancelled there (its number stays used), or no longer there (its number is free). */
export type Standing = 'IN_TALLY' | 'CANCELLED' | 'REMOVED';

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
  /** Masters this voucher posts to (their ERP references). */
  masters: string[];
  /** Vouchers that must reach Tally first: a receipt waits for its invoice. */
  parents: string[];
  /** What to call a parent while it has no job yet: "the invoice of SO-123". */
  parentLabels: Record<string, string>;
  /**
   * Open item 2 (0.2.0 step 3): the bills a receipt or supplier payment is set against (Agst Ref), each with the ERP reference of
   * the sale or purchase that makes it (null: none, an opening bill or a bill of no document of ours). The queue checks those Tally
   * may lack (an opening bill, or a parent from before the sync start) before the voucher goes.
   */
  agstBills?: AgstBill[];
  /**
   * 0.2.0 step 4-1: the name of the bill this voucher opens on its party's ledger (its New Ref), null when it opens none: the document
   * id until Tally's number is known, then that number (the follow-up alteration). Kept on the job (tally_jobs.billName), so the
   * vouchers set against it go only once Tally holds it under its final name.
   */
  billName?: string | null;
  names: UsedName[];
}

/** Who gives a voucher type's numbers (0.2.0 step 3): Tally itself, or the ERP (a Manual type). */
export type VoucherNumbering = 'TALLY' | 'ERP';

/** A bill a voucher is set against (Agst Ref) on a party ledger, with the document that makes it (open item 2). */
export interface AgstBill { ledger: string; name: string; parent: string | null; opening: boolean }
