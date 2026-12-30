// Every document as the import XML Tally expects, per company: ported from the demo's services/tally/vouchers.ts, built from
// the owners' view rows instead of the demo's in-memory book. The shapes follow the client's own vouchers (voucher-anatomy.md,
// tally-mapping.md §3), and the tag order is the demo's:
// - debit lines carry a negative AMOUNT, credit lines a positive one;
// - ISDEEMEDPOSITIVE belongs to the line's role in the voucher type, not to the amount's sign: on a sale every non-party line is
//   `No` (ROUNDED OFF stays `No` when negative); on a purchase and a credit note every non-party line is `Yes`;
// - the cash or bank line of a receipt, payment or contra has ISPARTYLEDGER `Yes`;
// - every inventory line has one batch allocation (Main Location, Primary Batch): batches, the good / damaged split and
//   quarantine live in the app.
// Amounts are sent explicitly and checked against the app's own arithmetic first, to the paisa, so Tally never re-rounds what
// the customer saw.
//
// What gets no voucher (stock did not leave the books, or Tally cannot see it): damage logged and a release from quarantine;
// a transfer between two godowns that post to the same Tally item; goods received; a counter closing; opening balances and
// opening bills; a bill waiting for acceptance. Those never reach a builder, or the builder returns null.
// Pure: no I/O. A problem a person must fix throws TallyProblem; a document that cannot be built yet throws TallyWait.
import { businessDateOf, daysBetween } from '../../../common/utils/date.util';
import { financialYearOf as financialYearStartOf } from '../../../common/utils/financial-year.util';
import { LineAmounts, lineAmounts, near, OrderTotals, orderTotals, round2, round3, withRoundOff } from './calc';
import { isWmGodown, Names, resolveUnit, SALES_SERIES, SETTING_LABEL, SettingLedger, stateName, CREDIT_NOTE_SERIES, maskBank, onCreditNoteSeries } from './mapping';
import { refOf, seriesFyOf, seriesNumber, TallyProblem, TallyWait, TypeNotRead } from './rules';
import type {
  AgstBill, AnyDoc, BankMode, Book, BuiltVoucher, ContraRow, CreditNoteDoc, CustomerRow, GodownRow, ItemRow, MappingData, MdRow, PettyRow, ProblemSubject,
  PurchaseDoc, ReceiptDoc, RefundRow, SalesDoc, SalesRow, StockDocDoc, SupplierPaymentDoc, SupplierRow, TallyAction, TallyJobKind, TenderMode, TransferDoc, UsedName,
} from './types';
import { amt, esc, tag, tallyDate } from './xml';

const yesNo = (b: boolean) => (b ? 'Yes' : 'No');
/**
 * A voucher date from an instant of an owner's row: its business date in the business zone (date.util businessDateOf). A DATE
 * column (invoice_date, cheque_date, bill_date) already arrives as YYYY-MM-DD text and is used as it is.
 */
const dateOf = (d: Date) => businessDateOf(d);

const OPENING_TAG = (action: TallyAction, type: string, view: string, ref: string, date: string, fields: string) =>
  `<VOUCHER REMOTEID="${esc(ref)}" VCHTYPE="${esc(type)}" ACTION="${action === 'ALTER' ? 'Alter' : action === 'CANCEL' ? 'Cancel' : 'Create'}" OBJVIEW="${view}">` +
  tag('DATE', tallyDate(date)) + tag('EFFECTIVEDATE', tallyDate(date)) + tag('VOUCHERTYPENAME', type) + fields + tag('PERSISTEDVIEW', view);

const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
/** A business date (YYYY-MM-DD) as Tally writes a date in an attribute: 1-Dec-2026. */
const attrDate = (iso: string) => {
  const [y, m, d] = iso.split('-').map(Number);
  return `${d}-${MONTHS[m - 1]}-${y}`;
};

/**
 * The VOUCHER element that acts on a voucher typed in Tally, which carries no reference of ours (0.2.0 piece 12, TALLY-LINK-FIXES
 * section 2): Tally finds it only by its number tag and date. By REMOTEID (Tally's own GUID) it answered "Voucher does not exist", and
 * by date, type and number alone "Cannot delete unnamed object" (local Tally, 1 Dec 2026); in this form the delete was proved. Alter
 * and Cancel were proved in this form by the step 4-4 T0 (local Tally, 7 Dec 2026, TALLY-DATA-CHECK 6i, on receipts that run made
 * itself): an Alter carrying the voucher's fields was answered ALTERED 1 and read back changed; a Cancel with no fields was refused
 * ("Cannot process 'empty' object: VOUCHER!", nothing changed), and one carrying the voucher's fields was answered ALTERED 1 and read
 * back cancelled (ISCANCELLED Yes). So `inner` is the voucher's fields for an Alter and a Cancel, and nothing for a Delete. This is the
 * one place the form is written. The date attribute is written as Tally's own samples write it (2-Dec-2026), as T0 sent it.
 */
export function directEntryVoucher(action: 'Alter' | 'Cancel' | 'Delete', voucherType: string, number: string, date: string, inner = ''): string {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) throw new Error('A direct entry is named by its date, as YYYY-MM-DD');
  if (!number.trim() || !voucherType.trim()) throw new Error('A direct entry is named by its voucher type and number');
  if (action === 'Delete' && inner) throw new Error('Delete sends no fields');
  if (action !== 'Delete' && !inner.trim()) throw new Error(`${action} carries the voucher's fields: Tally refuses an empty one`);
  return `<VOUCHER DATE="${attrDate(date)}" TAGNAME="Voucher Number" TAGVALUE="${esc(number)}" VCHTYPE="${esc(voucherType)}" ACTION="${action}">${inner}</VOUCHER>`;
}

/** A payload in the direct-entry form (directEntryVoucher): named by its number tag, not by our reference. */
export const isDirectEntry = (payloadXml: string | null | undefined): boolean => !!payloadXml && /^<VOUCHER DATE="[^"]*" TAGNAME="Voucher Number" /.test(payloadXml);

/**
 * The direct-entry actions T0 proved on a voucher typed in Tally: only these may ever be sent in that form. Delete (local Tally, 1 Dec
 * 2026; the app never deletes in Tally), Alter and Cancel (step 4-4 T0, 7 Dec 2026). The connector's allow list takes the form for
 * Alter and Cancel only.
 */
export const PROVED_DIRECT_ACTIONS: readonly ('Alter' | 'Cancel' | 'Delete')[] = ['Alter', 'Cancel', 'Delete'];

/**
 * A later ALTER or CANCEL of a document brought in from Tally (its voucher typed there, with no reference of ours), in the direct-entry
 * form (0.2.0 3-2, proved in 4-4): both carry the built voucher's fields, never its own VOUCHER tag (that names our reference, which
 * Tally would take for a new voucher). Named by the voucher's type, number and date as Tally holds them. Pure: no I/O.
 */
export function directEntryFor(action: 'ALTER' | 'CANCEL', builtXml: string, voucherType: string, number: string, date: string): { action: 'Alter' | 'Cancel'; xml: string; proved: boolean } {
  const word = action === 'ALTER' ? 'Alter' : 'Cancel';
  const m = /^\s*<VOUCHER\b[^>]*>([\s\S]*)<\/VOUCHER>\s*$/.exec(builtXml);
  if (!m) throw new Error('The built voucher is not one VOUCHER element');
  return { action: word, xml: directEntryVoucher(word, voucherType, number, date, m[1]), proved: PROVED_DIRECT_ACTIONS.includes(word) };
}

const INVOICE_VIEW = 'Invoice Voucher View';
const ACCOUNTING_VIEW = 'Accounting Voucher View';
const STOCK_VIEW = 'Consumption Voucher View';

const narration = (ref: string, text?: string | null) => tag('NARRATION', `${text ? `${text} · ` : ''}ERP ref ${ref}`);

/**
 * Whether Tally gives this voucher type's numbers itself (0.2.0 step 3, open item 1): every type whose default number series is neither
 * plain Manual nor None (Automatic, Automatic (Manual Override), Multi-user Auto), as read from Tally's voucher types (tally_voucher_types,
 * reconcile.ts numberingOf) and kept in the book. One rule (D2-51, the safest option): a type not in the types read is not known, and
 * its voucher waits (TypeNotRead, held as VOUCHER_TYPE_NOT_READ) until the types are read; a Manual type would otherwise land with no number.
 */
export function tallyNumbers(book: Pick<Book, 'numbering'>, voucherType: string): boolean {
  const n = book.numbering?.get(voucherType.toLowerCase());
  if (!n) throw new TypeNotRead(voucherType);
  return n === 'TALLY';
}

/**
 * The number sent as VOUCHERNUMBER: none where Tally numbers the type itself, the document's own where the type is Manual. A Manual
 * type with a document that has no number cannot go (Tally would store it unnumbered): a person's, never sent.
 */
function ownNumber(book: Book, voucherType: string, docNo: string | null | undefined, what: string): string | null {
  if (tallyNumbers(book, voucherType)) return null;
  if (!docNo) throw new TallyProblem('BUILD_FAILED', `${what} has no number, and Tally's voucher type ${voucherType} is numbered by hand (Manual): it cannot go without one. Set the type to Automatic in Tally, or give the document its number.`);
  return docNo;
}

/**
 * 0.2.0 step 4-1: the number an alteration or cancellation of a voucher Tally numbered carries: Tally's own, unchanged (Book.held, the
 * number its create was read back with). The create sends none (ownNumber). An alteration whose create is not read back yet waits for
 * the number; one whose number is not known at all goes without, which keeps Tally's (T0, 7 Dec 2026). A cancellation never waits.
 */
function heldNumber(book: Book, voucherType: string, ref: string, action: TallyAction, what: string): string | null {
  if (action === 'CREATE' || !tallyNumbers(book, voucherType)) return null;
  const held = book.held?.get(ref);
  if (held?.pending && !held.number && action === 'ALTER') throw new TallyWait(`Waits for Tally's number of ${what}: the change carries it unchanged`);
  return held?.number ?? null;
}

/**
 * 0.2.0 step 5-1: whether Tally's number ends with its own financial year (`.../26-27`, `-2026-27`), the year of `date` (the document's
 * business date). Only such a number may rename the bill of a voucher created under its document id (the 4-1 rename): a number is
 * unique per series and financial year, never for all time, so a bill named by a number with no year, or another year's, could meet
 * the same name for the same party in another year, and Tally's bill-wise would take the two for one bill. The recorded settings
 * (TALLY-DATA-CHECK 6d to 6j) give both companies' sales and credit-note series a year suffix, entered only up to /26-27: a number of
 * 2027-28 that still ends /26-27 is not renamed either. A running number must come before the year; a form not recognised keeps the
 * document id (fails safe: a bill is never merged).
 */
export function yearSuffixed(number: string | null | undefined, date: string): boolean {
  if (!number) return false;
  const fy = financialYearStartOf(date);
  const m = /\d\D*[/-](?:20)?(\d{2})[-/](?:20)?(\d{2})$/.exec(number.trim());
  return !!m && Number(m[1]) === fy % 100 && Number(m[2]) === (fy + 1) % 100;
}

/**
 * The number that names a voucher's own bill, or null for its document id: the app's number (`docNo`), else Tally's (`held`). One
 * created under its document id because Tally numbers it (Book.held, billById) takes Tally's number only when it carries its own
 * financial year (yearSuffixed, 0.2.0 step 5-1); otherwise it keeps the document id for good.
 */
function billNumber(book: Book, ref: string, docNo: string | null, held: string | null, date: string): string | null {
  const h = book.held?.get(ref);
  if (!h?.billById) return docNo ?? held;
  const n = docNo ?? h.number;
  return yearSuffixed(n, date) ? n : null;
}

/**
 * 0.2.0 step 4-1: the name of a bill this voucher is set against (Agst Ref) whose parent opens it: the parent's bill as Tally holds it
 * (Book.bills), waited for while it has not taken Tally's number yet (T0, 7 Dec 2026: a bill renamed after a receipt was set against it
 * leaves that receipt on a loose bill of the old name). A parent not listed: the owner's reference, as before; none yet, it waits.
 */
function agstName(book: Book, parent: string | null, ownerRef: string | null | undefined, label: string): string {
  const named = parent ? book.bills?.get(parent) : undefined;
  if (named) {
    if (named.name == null) throw new TallyWait(named.why ?? `Waits for the bill of ${named.label} to take its number from Tally`);
    return named.name;
  }
  if (!ownerRef || !ownerRef.trim()) {
    if (parent) throw new TallyWait(`Waits for the number of ${label}`);
    throw new TallyProblem('BUILD_FAILED', `A bill it is set against (${label}) has no name: Tally would keep a hidden voucher for an empty bill name, so it is not sent. Correct the allocation in the app.`);
  }
  return ownerRef;
}

/** One of several invoices of its order (one per godown): SalesRow.part_count. */
const isPart = (h: Pick<SalesRow, 'part_count'>) => (h.part_count ?? 1) > 1;
/** What a sale is called: its number, else its order; one of several invoices of the order, which of them too, or two would have one name. */
export const saleName = (h: Pick<SalesRow, 'doc_id' | 'doc_no' | 'order_no' | 'part_no' | 'part_count'>): string =>
  h.doc_no ?? (h.order_no && isPart(h) ? `${h.order_no}, invoice ${h.part_no} of ${h.part_count}` : h.order_no) ?? h.doc_id;
/** What to call a sale that is waited for: "the invoice of SO-123", or "invoice 2 of 2 of SO-123". */
const saleLabel = (h: SalesRow): string => (isPart(h) ? `invoice ${h.part_no} of ${h.part_count} of ${h.order_no ?? h.order_id}` : `the invoice of ${h.order_no ?? h.doc_id}`);
/** The sale that made a bill: that invoice of its order, else (an owner that does not say which) the order's first, whose id is the order's. */
const billSale = (a: { bill_doc_id?: string | null; bill_order_id: string | null }): string | null => a.bill_doc_id ?? a.bill_order_id;
/** The sale a credit note is against, by the same rule. */
export const noteSale = (h: { invoice_doc_id?: string | null; order_id: string | null }): string | null => h.invoice_doc_id ?? h.order_id;
/** The invoices of a receipt's order, the first first; none while order-sales does not show it. */
const salesOf = (d: ReceiptDoc): SalesRow[] => d.parts ?? (d.order ? [d.order] : []);

/**
 * 0.2.0 step 4-1: the parents whose bills a document is set against (Agst Ref), each with what to call it: a receipt's sales (its
 * allocations' bills, or the counter order's invoices), a credit note's sales (its allocations' bills), a refund's credit note. Their
 * bills are looked up before the build (Book.bills, queue.service.ts parentBills).
 */
export function billParents(companyId: string, d: AnyDoc): Map<string, string> {
  const out = new Map<string, string>();
  const sale = (docId: string | null, label: string) => {
    if (docId && !out.has(refOf(companyId, 'SALES', docId))) out.set(refOf(companyId, 'SALES', docId), label);
  };
  if (d.kind === 'RECEIPT') {
    for (const a of d.doc.allocations) if (!a.bill_opening) sale(billSale(a), a.ref || 'its invoice');
    if (!d.doc.allocations.length && d.doc.h.order_id) {
      const sales = salesOf(d.doc);
      for (const s of sales) sale(s.doc_id, saleLabel(s));
      if (!sales.length) sale(d.doc.h.order_id, `the invoice of ${d.doc.h.order_id}`);
    }
  } else if (d.kind === 'CREDIT_NOTE') {
    for (const a of d.doc.allocations) sale(billSale(a), a.ref || 'its invoice');
  } else if (d.kind === 'CN_REFUND') out.set(refOf(companyId, 'CREDIT_NOTE', d.doc.doc_id), d.doc.cn_no ?? 'its credit note');
  return out;
}

/** The voucher type a document goes as, when it can be told without building it (a document that waits keeps it, for date order). */
export function voucherTypeOf(book: Pick<Book, 'mapping'>, kind: TallyJobKind): string | null {
  const v = book.mapping.voucherTypes;
  switch (kind) {
    case 'RECEIPT':
      return v.receipt;
    case 'CREDIT_NOTE':
      return v.creditNote;
    case 'CN_REFUND':
      return v.payment;
    default:
      return null;
  }
}

interface Line { ledger: string; deemedPositive: boolean; party?: boolean; amount: number; inner?: string }
const ledgerLine = (list: 'LEDGERENTRIES.LIST' | 'ALLLEDGERENTRIES.LIST', l: Line) =>
  `<${list}>${tag('LEDGERNAME', l.ledger)}<ISDEEMEDPOSITIVE>${yesNo(l.deemedPositive)}</ISDEEMEDPOSITIVE><ISPARTYLEDGER>${yesNo(!!l.party)}</ISPARTYLEDGER><AMOUNT>${amt(l.amount)}</AMOUNT>${l.inner ?? ''}</${list}>`;

export function billNameOf(name: string | null | undefined, type: string): string {
  if (typeof name !== 'string' || !name.trim()) throw new TallyProblem('BUILD_FAILED', `A bill allocation (${type}) has no name: Tally would keep a hidden voucher for an empty bill name, so it is not sent.`);
  return name;
}

/**
 * One bill allocation. Never without a name (0.2.0 step 4-1, T0 7 Dec 2026): Tally answers an empty NAME with CREATED 0 and EXCEPTIONS 1
 * and keeps a hidden voucher, so a bill with no name is refused here, before anything is sent.
 */
const bill = (name: string | null | undefined, type: 'New Ref' | 'Agst Ref', amount: number, creditDays?: number | null) =>
  `<BILLALLOCATIONS.LIST>${tag('NAME', billNameOf(name, type))}${creditDays ? tag('BILLCREDITPERIOD', `${creditDays} Days`) : ''}<BILLTYPE>${type}</BILLTYPE><AMOUNT>${amt(amount)}</AMOUNT></BILLALLOCATIONS.LIST>`;

interface InvLine { stockItem: string; godown: string; batch: string; actual: string | null; billed: string | null; rate: string; amount: number; deemedPositive: boolean; ledger?: string }
const inventoryLine = (list: string, l: InvLine) =>
  `<${list}>${tag('STOCKITEMNAME', l.stockItem)}<ISDEEMEDPOSITIVE>${yesNo(l.deemedPositive)}</ISDEEMEDPOSITIVE>${tag('RATE', l.rate)}<AMOUNT>${amt(l.amount)}</AMOUNT>${tag('ACTUALQTY', l.actual)}${tag('BILLEDQTY', l.billed)}` +
  `<BATCHALLOCATIONS.LIST>${tag('GODOWNNAME', l.godown)}${tag('BATCHNAME', l.batch)}<AMOUNT>${amt(l.amount)}</AMOUNT>${tag('ACTUALQTY', l.actual)}${tag('BILLEDQTY', l.billed)}</BATCHALLOCATIONS.LIST>` +
  (l.ledger ? `<ACCOUNTINGALLOCATIONS.LIST>${tag('LEDGERNAME', l.ledger)}<ISDEEMEDPOSITIVE>${yesNo(l.deemedPositive)}</ISDEEMEDPOSITIVE><ISPARTYLEDGER>No</ISPARTYLEDGER><AMOUNT>${amt(l.amount)}</AMOUNT></ACCOUNTINGALLOCATIONS.LIST>` : '') +
  `</${list}>`;

/** A rate as sent: two decimals, and a document's own up to four, zeros after the second cut: `52.50/Kg`, `52.1234/Kg`. */
const rateText = (r: number, unit: string, decimals: 2 | 4) => `${r.toFixed(decimals).replace(/(\.\d\d\d*?)0+$/, '$1')}/${unit}`;

const settingSubject = (which: SettingLedger): ProblemSubject => ({ kind: 'LEDGER_SETTING', id: which, name: SETTING_LABEL[which] });
const mappedSubject = (key: keyof MappingData['ledgers']): ProblemSubject => ({ kind: 'LEDGER_SETTING', id: `MAPPING:${key}`, name: `The ${key} ledger in the Tally mapping` });

/** One build: the book, the names it resolves, and the masters and names the voucher turns out to need. */
class Build {
  readonly masters: string[] = [];
  readonly names: UsedName[] = [];
  readonly parentLabels: Record<string, string> = {};
  readonly n: Names;
  readonly m: MappingData;

  constructor(readonly book: Book) {
    this.n = new Names(book);
    this.m = book.mapping;
  }

  ledger(name: string | null | undefined, what: string, subject: ProblemSubject | null, masterRef: string | null = null): string {
    if (!name || !name.trim()) throw new TallyProblem('NO_TALLY_NAME', `${what} has no Tally name.`, subject);
    this.names.push({ type: 'LEDGER', name, subject, masterRef });
    return name;
  }

  stock(name: string | null | undefined, what: string, subject: ProblemSubject | null, masterRef: string | null): string {
    if (!name || !name.trim()) throw new TallyProblem('NO_TALLY_NAME', `${what} has no Tally name.`, subject);
    this.names.push({ type: 'STOCKITEM', name, subject, masterRef });
    return name;
  }

  setting(which: SettingLedger) {
    return this.ledger(this.n.setting(which), SETTING_LABEL[which], settingSubject(which));
  }

  mapped(key: keyof MappingData['ledgers']) {
    return this.ledger(this.n.mapped(key), mappedSubject(key).name, mappedSubject(key));
  }

  /** The Tally unit an item's quantities go in (resolveUnit): UNKNOWN_UNIT once Tally's list is known and lacks it. */
  unit(it: Pick<ItemRow, 'primary_uom' | 'uom_precision'>) {
    const u = resolveUnit(this.m.units, it.primary_uom, it.uom_precision);
    if (!u) throw new TallyProblem('UNKNOWN_UNIT', `The unit "${it.primary_uom}" is not a unit of this company's Tally.`);
    return u;
  }

  /** Quantity with the Tally unit's decimals: `12.500 Kg`, `3.00 Nos` (FS) or `3.000 Nos` (CTL). */
  qty(q: number, it: Pick<ItemRow, 'primary_uom' | 'uom_precision'>) {
    const u = this.unit(it);
    return `${q.toFixed(u.decimals)} ${u.name}`;
  }

  /** A rate per the item's Tally unit: `52.50/Kg`. The rate of a bill, a credit note or a supplier's bill has up to four decimals. */
  rate(r: number, it: Pick<ItemRow, 'primary_uom' | 'uom_precision'>, decimals: 2 | 4 = 2) {
    return rateText(r, this.unit(it).name, decimals);
  }

  item(id: string): ItemRow {
    const it = this.book.items.get(id);
    if (!it) throw new TallyProblem('BUILD_FAILED', `Item ${id} is not in this company's book.`);
    return it;
  }

  godown(id: string | null | undefined): GodownRow | undefined {
    return id ? this.book.godowns.get(id) : undefined;
  }

  customer(id: string): CustomerRow {
    const c = this.book.customers.get(id);
    if (!c) throw new TallyProblem('BUILD_FAILED', `Customer ${id} is not in the book.`);
    return c;
  }

  supplier(id: string): SupplierRow {
    const s = this.book.suppliers.get(id);
    if (!s) throw new TallyProblem('BUILD_FAILED', `Supplier ${id} is not in the book.`);
    return s;
  }

  customerLedger(c: CustomerRow) {
    this.masters.push(refOf(this.book.companyId, 'LEDGER_CUSTOMER', c.customer_id));
    return this.ledger(this.n.customer(c), `Customer ${c.name}`, { kind: 'CUSTOMER', id: c.customer_id, name: c.name }, refOf(this.book.companyId, 'LEDGER_CUSTOMER', c.customer_id));
  }

  supplierLedger(s: SupplierRow) {
    this.masters.push(refOf(this.book.companyId, 'LEDGER_SUPPLIER', s.supplier_id));
    return this.ledger(this.n.supplier(s), `Supplier ${s.name}`, { kind: 'SUPPLIER', id: s.supplier_id, name: s.name }, refOf(this.book.companyId, 'LEDGER_SUPPLIER', s.supplier_id));
  }

  /** The stock item a line posts to at its godown, and the masters it may still be waiting for (demo stockMasters). */
  stockAt(it: ItemRow, godown: GodownRow | undefined, override?: string | null) {
    const wm = isWmGodown(godown);
    this.masters.push(refOf(this.book.companyId, 'STOCK_ITEM', it.item_id));
    const needsWmJob = wm && !this.n.hasWmName(it);
    if (needsWmJob) this.masters.push(refOf(this.book.companyId, 'WM_ITEM', it.item_id));
    const name = override ?? this.n.itemAt(it, godown);
    const masterRef = wm ? (needsWmJob ? refOf(this.book.companyId, 'WM_ITEM', it.item_id) : null) : refOf(this.book.companyId, 'STOCK_ITEM', it.item_id);
    return this.stock(name, `Item ${it.name}`, { kind: wm ? 'WM_ITEM' : 'ITEM', id: it.item_id, name: it.name }, masterRef);
  }

  /** A tender's ledger: office cash for cash, else the bank the mapping gives that way of being paid. */
  tender(mode: TenderMode) {
    if (mode === 'CASH') return this.setting('OFFICE_CASH');
    const bankId = this.m.tenderBanks[mode as BankMode] ?? null;
    if (!bankId) throw new TallyProblem('NO_TALLY_NAME', `No Tally bank ledger is set for ${mode} payments in this company.`, { kind: 'TENDER', id: mode, name: mode });
    const bank = this.book.banks.get(bankId);
    const label = maskBank(bank?.name ?? bankId);
    return this.ledger(this.n.bank(bank), `Bank ${label}`, { kind: 'BANK', id: bankId, name: label });
  }

  bankLedger(id: string | null) {
    const b = id ? this.book.banks.get(id) : undefined;
    const label = maskBank(b?.name ?? id ?? '');
    return this.ledger(this.n.bank(b), `Bank ${label}`, { kind: 'BANK', id: id ?? '', name: label });
  }

  done(v: Omit<BuiltVoucher, 'masters' | 'names' | 'parentLabels'> & { parentLabels?: Record<string, string> }): BuiltVoucher {
    return { ...v, masters: [...new Set(this.masters)], names: this.names, parentLabels: { ...this.parentLabels, ...(v.parentLabels ?? {}) } };
  }
}

// ---------------------------------------------------------------------------
// Sales (CW / FW, CR / FR, CLU / FLU)
// ---------------------------------------------------------------------------

/**
 * A numbered document's series read from its number alone, for when its voucher cannot be built (a brought-in job still
 * belongs to its series, or the series would wait for it for ever): a sale's key is the prefix before the dash when it is a
 * sales series of this company (CR-00077/26-27 → CR, 77, 26-27); a credit note is CN with the number in it
 * (CTL/CN-281/26-27 → 281) only on this company's own prefix (TCN-90000 of a type of Tally's own has none). Any other kind, or
 * a number of another shape, has no series.
 */
export function seriesOfDocNo(kind: TallyJobKind, docNo: string | null | undefined, companyId: string): { seriesKey: string | null; seriesFy: string | null; seriesNo: number | null } {
  const none = { seriesKey: null, seriesFy: null, seriesNo: null };
  const no = seriesNumber(docNo);
  if (no == null) return none;
  if (kind === 'CREDIT_NOTE') {
    // Only this company's own prefix: a note numbered in a type of Tally's own (TCN-90000) is in no series of the app
    const own = onCreditNoteSeries(companyId, docNo);
    return own ? { seriesKey: CREDIT_NOTE_SERIES, seriesFy: own.fy ?? seriesFyOf(docNo), seriesNo: own.value } : none;
  }
  if (kind !== 'SALES') return none;
  const key = /^([A-Z]+)-/.exec(docNo ?? '')?.[1];
  return key && SALES_SERIES[key]?.company === companyId ? { seriesKey: key, seriesFy: seriesFyOf(docNo), seriesNo: no } : none;
}

// A Bill of Supply (every line 0%, no freight: 0.2.0 D2-52) goes on the same sales voucher type, its lines nil-rated as Tally's items
// have them; a voucher type or series of its own is the accountant's choice (plans/0.2.0/README.md section 8, the D2-13 list)
export function salesVoucherType(book: Book, invoiceNo: string, seriesKey: string | null) {
  const s = seriesKey ? SALES_SERIES[seriesKey] : undefined;
  if (!s || s.company !== book.companyId) throw new TallyProblem('BUILD_FAILED', `${invoiceNo} is not in a sales series of this company.`);
  const v = book.mapping.voucherTypes;
  return s.type === 'LULU' ? v.salesLulu : s.type === 'RET' ? v.salesRetail : v.salesInstitutional;
}

/** What the price UDF carries for a bill at a level: the level's own text (inventory, v_price_levels.tally_udf), else its code. */
const levelLabel = (book: Book, level: string | null | undefined) => {
  if (!level) throw new TallyProblem('BUILD_FAILED', 'The document and its customer name no price level.');
  return book.priceLevels.get(level) ?? level;
};
const udf = (m: MappingData, label: string) =>
  `<UDF:${m.priceUdf.tag}.LIST DESC="" ISLIST="YES" TYPE="String" INDEX="${m.priceUdf.index}"><UDF:${m.priceUdf.tag} DESC="">${esc(label)}</UDF:${m.priceUdf.tag}></UDF:${m.priceUdf.tag}.LIST>`;

/** A test IRN or e-Way Bill number never enters the statutory books of a REAL company (README decision 15). */
const isSample = (book: Book, doc: { is_sandbox: boolean }) => book.mode === 'REAL' && doc.is_sandbox;

function irnTags(book: Book, doc: { irn: string | null; ack_no: string | null; ack_date: Date | null; signed_qr: string | null; is_sandbox: boolean } | null) {
  if (!doc?.irn || isSample(book, doc)) return '';
  return tag('IRN', doc.irn) + tag('IRNACKNO', doc.ack_no) + tag('IRNACKDATE', doc.ack_date ? tallyDate(dateOf(doc.ack_date)) : null) + tag('IRNQRCODE', doc.signed_qr);
}

const EWAY_LIVE = ['PART_A', 'ACTIVE', 'EXPIRED'];

/**
 * 0.2.0 piece 12a (F-b): what Tally may still hold of a document's IRN and e-way bill before an alteration. true: it carried one (our
 * last read of it showed one, or we sent one); false: known not to (our last read showed the field empty and we never sent one, or
 * the IRN in Tally is its own: a brought-in document); null: unknown. An alteration that leaves the tags out keeps Tally's old IRN
 * (TALLY-DATA-CHECK 6b), so one whose document now has none sends them empty unless it is known that Tally carries none.
 */
export interface CarriedLaw { irn: boolean | null; eway: boolean | null }
/** Empty tags clear what Tally holds (proved 2 and 3 Dec, TALLY-DATA-CHECK 6b). `tag()` drops empty values, so these are written out. */
export const IRN_CLEARED = '<IRN></IRN><IRNACKNO></IRNACKNO><IRNACKDATE></IRNACKDATE><IRNQRCODE></IRNQRCODE>';
export const EWAY_CLEARED = '<EWAYBILLDETAILS.LIST></EWAYBILLDETAILS.LIST>';
const clears = (action: TallyAction, carried: boolean | null | undefined) => action === 'ALTER' && carried !== false;

interface StoredLine { gst_rate: number; taxable_amount: number; cgst_amount: number; sgst_amount: number; igst_amount: number; line_total: number }
/** A line's amounts as its owner stored them, exact: what the document says. */
const storedLine = (l: StoredLine): LineAmounts => ({ taxableAmount: round2(l.taxable_amount), cgstAmount: round2(l.cgst_amount), sgstAmount: round2(l.sgst_amount), igstAmount: round2(l.igst_amount), lineTotal: round2(l.line_total) });

/**
 * The totals with the round-off the document was given (withRoundOff), for one of several invoices of an order (one per godown) and a
 * credit note against one: up to a rupee either way. Its total must be whole rupees, as an only invoice's is, and the caller still
 * checks it is the lines, tax, freight and discount with that round-off.
 */
function givenRoundOff(own: OrderTotals, roundOff: number, total: number, docName: string): OrderTotals {
  if (Math.abs(roundOff) > 1 || !near(total, Math.round(total))) throw new TallyProblem('AMOUNT_MISMATCH', `${docName}: a round-off of ${roundOff} to ${total} is not one to whole rupees within a rupee.`);
  return withRoundOff(own, roundOff);
}

export function salesVoucher(book: Book, d: SalesDoc, action: TallyAction = 'CREATE', carried?: CarriedLaw): BuiltVoucher {
  const b = new Build(book);
  const { h } = d;
  const m = book.mapping;
  if (!h.at) throw new TallyProblem('BUILD_FAILED', `${h.order_no ?? h.doc_id} has no invoice yet.`);
  // 0.2.0 step 3: an invoice may come unnumbered (Tally gives the number); it is named by its order until then
  const docName = saleName(h);
  const ref = refOf(book.companyId, 'SALES', h.doc_id);
  const c = b.customer(h.customer_id);
  const party = b.customerLedger(c);
  const seriesKey = d.document?.series_key ?? h.series_prefix;
  const type = salesVoucherType(book, docName, seriesKey);
  // 0.2.0 step 4-1: an alteration of a sale Tally numbered carries Tally's number unchanged (heldNumber)
  const held = heldNumber(book, type, ref, action, docName);
  const number = ownNumber(book, type, h.doc_no, docName) ?? held;
  const reference = h.doc_no ?? d.document?.doc_no ?? held;
  const lines = d.lines.map(storedLine);
  // Freight carries its GST at 18%, SAC 9965 (0.2.0 D2-52), split by the sale's supply
  const own = orderTotals(lines, h.extra_charges, h.discount_amount ?? 0, h.is_inter_state);
  const t = isPart(h) ? givenRoundOff(own, h.round_off, h.grand_total, docName) : own;
  d.lines.forEach((i, k) => {
    const l = lineAmounts(i.requested_qty, i.unit_price, i.gst_rate, h.is_inter_state);
    if (!near(l.taxableAmount, i.taxable_amount) || !near(l.cgstAmount, i.cgst_amount) || !near(l.sgstAmount, i.sgst_amount) || !near(l.igstAmount, i.igst_amount)) {
      throw new TallyProblem('AMOUNT_MISMATCH', `${docName}: line ${k + 1} does not match the app's arithmetic.`);
    }
  });
  for (const [k, stored] of [['subtotal', h.subtotal], ['cgstAmount', h.cgst_amount], ['sgstAmount', h.sgst_amount], ['igstAmount', h.igst_amount], ['roundOff', h.round_off], ['grandTotal', h.grand_total]] as const) {
    if (!near(t[k], stored)) throw new TallyProblem('AMOUNT_MISMATCH', `${docName}: ${k} ${stored} differs from the recomputed ${t[k]}.`);
  }
  const date = h.invoice_date ?? dateOf(h.at);
  // The sale's own bill: its number, or the document id until it has one; the follow-up alteration of one created by its id names it
  // by Tally's number (4-1) when that number carries its year (5-1, billNumber). One the ERP numbered before keeps its number as the
  // bill's name: receipts may be set against it (T0 1)
  const billName = billNumber(book, ref, h.doc_no, held, date) ?? h.doc_id;
  // S2: the credit period is the bill's own due date (stored by order-sales at invoicing) less the invoice date, per invoice,
  // so Tally's due date is the app's whatever the customer's terms are now. Sent on account or on a delivery, as before; a
  // sale with no due date sends none.
  const dueIn = (h.credit_amount > 0 || h.delivery_required) && h.due_date ? daysBetween(date, h.due_date) : 0;
  const creditDays = dueIn > 0 ? dueIn : undefined;
  const state = stateName(c.state_code) ?? 'Kerala';
  // The order's place of supply (0.2.0 D2-52, D8): its Ship to's state, or the customer's with third party delivery or no Ship to,
  // as order-sales decided it and the tax split follows; STATENAME stays the party's own. A Ship to's consignee block is not sent
  // yet: how this Tally takes it is a T0 case (TALLY-NUMBERS-AND-IDS section 7)
  const placeOfSupply = stateName(h.place_of_supply) ?? state;
  const label = levelLabel(book, h.price_level ?? c.default_price_level);
  const header =
    tag('VOUCHERNUMBER', number) + tag('REFERENCE', reference) + tag('REFERENCEDATE', tallyDate(date)) +
    tag('PARTYLEDGERNAME', party) + tag('PARTYNAME', party) + tag('BASICBUYERNAME', c.name) + tag('BASICBASEPARTYNAME', party) + tag('PARTYMAILINGNAME', c.name) + tag('PARTYGSTIN', c.gstin) +
    tag('GSTREGISTRATIONTYPE', c.gstin ? 'Regular' : 'Unregistered/Consumer') + tag('STATENAME', state) + tag('COUNTRYOFRESIDENCE', 'India') + tag('PLACEOFSUPPLY', placeOfSupply) + tag('PARTYPINCODE', c.pincode) +
    (creditDays ? tag('BASICDUEDATEOFPYMT', `${creditDays} Days`) : '') +
    (irnTags(book, d.document) || (clears(action, carried?.irn) ? IRN_CLEARED : '')) +
    tag('VCHENTRYMODE', 'Item Invoice') + '<ISINVOICE>Yes</ISINVOICE>' + narration(ref) + udf(m, label);
  const w = d.eway?.ewb_no && EWAY_LIVE.includes(d.eway.status) && !isSample(book, d.eway) ? d.eway : null;
  const ewb = w
    ? `<EWAYBILLDETAILS.LIST>${tag('BILLDATE', tallyDate(w.generated_at ? dateOf(w.generated_at) : date))}${tag('BILLNUMBER', w.ewb_no)}${tag('SUBTYPE', 'Supply')}` +
      `<TRANSPORTDETAILS.LIST>${tag('TRANSPORTMODE', '1 - Road')}${tag('VEHICLENUMBER', w.vehicle_no)}${tag('VEHICLETYPE', 'R - Regular')}${tag('DISTANCE', w.distance_km)}</TRANSPORTDETAILS.LIST></EWAYBILLDETAILS.LIST>`
    : clears(action, carried?.eway) ? EWAY_CLEARED : '';
  const sales = b.mapped('sales');
  const items = d.lines
    .map((i, k) => {
      const it = b.item(i.item_id);
      const stockItem = b.stockAt(it, b.godown(i.godown_id));
      const q = b.qty(i.requested_qty, it);
      return inventoryLine('ALLINVENTORYENTRIES.LIST', { stockItem, godown: m.godown, batch: m.batch, actual: q, billed: q, rate: b.rate(i.unit_price, it, 4), amount: lines[k].taxableAmount, deemedPositive: false, ledger: sales });
    })
    .join('');
  const partyLine = ledgerLine('LEDGERENTRIES.LIST', { ledger: party, deemedPositive: true, party: true, amount: -t.grandTotal, inner: bill(billName, 'New Ref', -t.grandTotal, creditDays) });
  // 0.2.0 D2-52: the duty ledgers carry the goods' tax and the freight's 18% together, sent as amounts as every duty line is;
  // the freight ledger carries the freight's value, a plain line whose GST (SAC 9965, 18%) is the ledger's own setting in Tally
  // (TALLY-NUMBERS-AND-IDS section 7, a T0 case: Tally accepts it and its GST matches)
  const duty = { cgst: round2(t.cgstAmount + t.freightGst.cgstAmount), sgst: round2(t.sgstAmount + t.freightGst.sgstAmount), igst: round2(t.igstAmount + t.freightGst.igstAmount) };
  const others = [
    duty.cgst ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.mapped('cgst'), deemedPositive: false, amount: duty.cgst }) : '',
    duty.sgst ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.mapped('sgst'), deemedPositive: false, amount: duty.sgst }) : '',
    duty.igst ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.mapped('igst'), deemedPositive: false, amount: duty.igst }) : '',
    t.extraCharges ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.setting('FREIGHT'), deemedPositive: false, amount: t.extraCharges }) : '',
    // A3: the discount is after tax, a separate negative line before the round-off (ISDEEMEDPOSITIVE stays No, as on every sale line).
    t.discountAmount ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.setting('DISCOUNT'), deemedPositive: false, amount: -t.discountAmount }) : '',
    t.roundOff ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.mapped('roundOff'), deemedPositive: false, amount: t.roundOff }) : '',
  ].join('');
  return b.done({
    xml: `${OPENING_TAG(action, type, INVOICE_VIEW, ref, date, header)}${ewb}${items}${partyLine}${others}</VOUCHER>`,
    voucherType: type, docNo: docName, docDate: date, party, remoteId: ref,
    seriesKey, seriesFy: h.doc_no ? d.document?.fy ?? seriesFyOf(h.doc_no) : null, seriesNo: h.doc_no ? d.document?.series_no ?? seriesNumber(h.doc_no) : null, parents: [], billName,
  });
}

// ---------------------------------------------------------------------------
// Money: tender → ledger
// ---------------------------------------------------------------------------

const TRANSACTION: Record<BankMode, string> = { UPI: 'UPI', BANK: 'Inter Bank Transfer', CARD: 'Card', CHEQUE: 'Cheque/DD' };

// ---------------------------------------------------------------------------
// Receipts
// ---------------------------------------------------------------------------

export function receiptVoucher(book: Book, d: ReceiptDoc, action: TallyAction = 'CREATE'): BuiltVoucher {
  const b = new Build(book);
  const { h, order } = d;
  const c = b.customer(h.customer_id);
  const party = b.customerLedger(c);
  const date = dateOf(h.at);
  let bills: { ref: string; amount: number; parent: string | null; opening: boolean }[];
  // 0.2.0 step 4-1: a bill of a sale of ours is named as Tally holds it, and only once it took Tally's number (agstName)
  const saleRef = (docId: string | null) => (docId ? refOf(book.companyId, 'SALES', docId) : null);
  // Its order's invoices: one, or one per godown
  const sales = salesOf(d);
  if (d.allocations.length) {
    bills = d.allocations.map((a) => {
      const parent = a.bill_opening ? null : saleRef(billSale(a));
      return { ref: agstName(book, parent, a.ref, a.ref || 'its bill'), amount: a.amount, parent, opening: !!a.bill_opening };
    });
  } else if (h.order_id) {
    // The counter mints the receipt before the invoice (plan section 3): its bill cannot be named yet, so it waits. For every invoice of
    // the order: with one of them missing, its money would be set against another's bill
    if (!order || sales.length < (order.part_count ?? 1) || !sales.every((s) => s.ready)) throw new TallyWait(`Waits for the invoice of ${order?.order_no ?? h.order_id}`);
    // Several: the money fills them in part order, each up to its value, and the last takes the rest, as order-sales and
    // customer-receivables count it; one it does not reach is not named
    let left = h.total;
    bills = sales.flatMap((s, i) => {
      const amount = i === sales.length - 1 ? left : Math.min(left, s.grand_total);
      left = round2(left - amount);
      return amount || sales.length === 1 ? [{ ref: agstName(book, saleRef(s.doc_id), s.doc_no, saleLabel(s)), amount, parent: saleRef(s.doc_id), opening: false }] : [];
    });
  } else throw new TallyProblem('BUILD_FAILED', `${h.doc_no ?? 'The receipt'} settles no bill.`);
  const total = round2(d.tenders.reduce((s, x) => s + x.amount, 0));
  if (!near(total, h.total) || !near(total, round2(bills.reduce((s, x) => s + x.amount, 0)))) throw new TallyProblem('AMOUNT_MISMATCH', `${h.doc_no ?? 'The receipt'}: tenders, total and bills disagree.`);
  const partyLine = ledgerLine('ALLLEDGERENTRIES.LIST', { ledger: party, deemedPositive: false, party: true, amount: total, inner: bills.map((x) => bill(x.ref, 'Agst Ref', x.amount)).join('') });
  const byLedger = new Map<string, typeof d.tenders>();
  for (const x of d.tenders) {
    const l = b.tender(x.mode);
    byLedger.set(l, [...(byLedger.get(l) ?? []), x]);
  }
  const money = [...byLedger.entries()]
    .map(([ledger, xs]) => {
      const banks = xs
        .filter((x) => x.mode !== 'CASH')
        .map((x) =>
          `<BANKALLOCATIONS.LIST>${tag('DATE', tallyDate(date))}${tag('INSTRUMENTDATE', tallyDate(x.cheque_date ?? date))}${tag('TRANSACTIONTYPE', TRANSACTION[x.mode as BankMode])}${tag('PAYMENTFAVOURING', party)}` +
          `${tag('INSTRUMENTNUMBER', x.reference)}${tag('BANKNAME', x.bank_name)}${tag('PAYMENTMODE', 'Transacted')}${tag('BANKPARTYNAME', party)}<AMOUNT>${amt(-x.amount)}</AMOUNT></BANKALLOCATIONS.LIST>`)
        .join('');
      return ledgerLine('ALLLEDGERENTRIES.LIST', { ledger, deemedPositive: true, party: true, amount: -round2(xs.reduce((s, x) => s + x.amount, 0)), inner: banks });
    })
    .join('');
  // 0.2.0 step 3 (open item 1): no number where Tally numbers the receipt type (Automatic in both companies), so Tally's number is the
  // one; the read-back stores it and announces it (voucher.numbered). The receipt's own number goes only on a Manual type
  const ref = refOf(book.companyId, 'RECEIPT', h.doc_id);
  const type = book.mapping.voucherTypes.receipt;
  const header = tag('VOUCHERNUMBER', ownNumber(book, type, h.doc_no, h.doc_no ?? 'The receipt')) + tag('PARTYLEDGERNAME', party) + narration(ref, h.doc_no);
  const parents = new Set<string>();
  const labels: Record<string, string> = {};
  // Open item 2: every bill set against, with the sale it waits for (null: an opening bill), so the queue checks those Tally may lack
  const agst: AgstBill[] = bills.map((x) => ({ ledger: party, name: x.ref, parent: x.parent, opening: x.opening }));
  for (const s of sales) {
    parents.add(refOf(book.companyId, 'SALES', s.doc_id));
    labels[refOf(book.companyId, 'SALES', s.doc_id)] = saleLabel(s);
  }
  d.allocations.forEach((a, k) => {
    const { parent } = bills[k];
    if (!parent) return;
    parents.add(parent);
    labels[parent] ??= a.ref;
  });
  return b.done({
    xml: `${OPENING_TAG(action, type, ACCOUNTING_VIEW, ref, date, header)}${partyLine}${money}</VOUCHER>`,
    voucherType: type, docNo: h.doc_no ?? h.doc_id, docDate: date, party, remoteId: ref, seriesKey: null, seriesFy: null, seriesNo: null, parents: [...parents], parentLabels: labels, agstBills: agst,
  });
}

// ---------------------------------------------------------------------------
// Supplier bills and payments
// ---------------------------------------------------------------------------

/** The book's godowns in the order loadBase read them: main ones by code (or name), then World Market. */
const sortedGodowns = (book: Book) => [...book.godowns.values()];

/** The bill's goods post to the godown its first receiving note was received into (the WM- item at World Market). */
export function billGodownId(book: Book, d: PurchaseDoc) {
  const all = sortedGodowns(book);
  return d.h.first_grn_godown_id ?? all.find((g) => g.tally_posting !== 'WM_ITEMS')?.godown_id ?? all[0]?.godown_id ?? null;
}

/**
 * Where a bill line's goods went, from its receiving notes (contracts 4.5, demo billLineSplit). A bill can cover notes at both
 * godowns. Billed less than accepted fills the earlier notes first; billed more puts the extra on the last.
 */
export function billLineSplit(book: Book, d: PurchaseDoc, l: PurchaseDoc['lines'][number]) {
  // The bill's split rows come oldest note first (ORDER BY doc_id, grn_created_at): this line's, in that order
  const rows = d.split.filter((r) => r.line_id === l.line_id && r.accepted_qty > 0);
  const accepted = new Map<string, number>();
  for (const r of rows) accepted.set(r.godown_id, round3((accepted.get(r.godown_id) ?? 0) + r.accepted_qty));
  if (!accepted.size || l.qty <= 0) return [{ godownId: billGodownId(book, d), qty: l.qty }];
  const parts = [...accepted.entries()];
  let left = l.qty;
  return parts
    .map(([godownId, qty], i) => {
      const take = i === parts.length - 1 ? left : Math.min(left, qty);
      left = round3(left - take);
      return { godownId: godownId as string | null, qty: take };
    })
    .filter((r) => r.qty > 0);
}

export function purchaseVoucher(book: Book, d: PurchaseDoc, action: TallyAction = 'CREATE'): BuiltVoucher {
  const b = new Build(book);
  const { h } = d;
  const m = book.mapping;
  const s = b.supplier(h.supplier_id);
  const party = b.supplierLedger(s);
  const lines = d.lines.map(storedLine);
  const t = orderTotals(lines);
  for (const [k, stored] of [['subtotal', h.subtotal], ['cgstAmount', h.cgst_amount], ['sgstAmount', h.sgst_amount], ['igstAmount', h.igst_amount]] as const) {
    if (!near(t[k], stored)) throw new TallyProblem('AMOUNT_MISMATCH', `${h.doc_no ?? h.supplier_bill_no}: ${k} ${stored} differs from the recomputed ${t[k]}.`);
  }
  // The supplier's total wins: round-off = total − (taxable + tax), whatever its size.
  const roundOff = round2(h.grand_total - (t.subtotal + t.cgstAmount + t.sgstAmount + t.igstAmount));
  if (!near(roundOff, h.round_off)) throw new TallyProblem('AMOUNT_MISMATCH', `${h.doc_no ?? h.supplier_bill_no}: round-off ${h.round_off} differs from ${roundOff}.`);
  const state = stateName(s.state_code) ?? 'Kerala';
  const type = m.voucherTypes.purchase;
  // 0.2.0 step 4-3: procurement numbers a bill (PB-) only where the ERP numbers the purchase series in that book (v_tally_numbering);
  // the number goes as VOUCHERNUMBER on a Manual type, none where Tally numbers the type (its number comes back on voucher.numbered)
  const header =
    tag('VOUCHERNUMBER', ownNumber(book, type, h.doc_no, h.doc_no ?? `The bill ${h.supplier_bill_no}`)) +
    tag('REFERENCE', h.supplier_bill_no) + tag('REFERENCEDATE', tallyDate(h.bill_date)) + tag('PARTYLEDGERNAME', party) + tag('PARTYNAME', party) + tag('PARTYGSTIN', s.gstin) +
    tag('GSTREGISTRATIONTYPE', s.gstin ? 'Regular' : 'Unregistered/Consumer') + tag('STATENAME', state) + tag('COUNTRYOFRESIDENCE', 'India') + tag('PLACEOFSUPPLY', stateName(book.settings.companyStateCode) ?? 'Kerala') +
    tag('VCHENTRYMODE', 'Item Invoice') + '<ISINVOICE>Yes</ISINVOICE>' + narration(refOf(book.companyId, 'PURCHASE', h.doc_id), h.doc_no);
  const ledger = h.is_inter_state ? b.mapped('purchaseInterstate') : b.mapped('purchaseLocal');
  const items = d.lines
    .flatMap((l, k) => {
      const it = b.item(l.item_id);
      const parts = billLineSplit(book, d, l);
      const taxable = lines[k].taxableAmount;
      let used = 0;
      return parts.map((part, i) => {
        // The last part takes what is left, so the rows always add up to the line to the paisa.
        const amount = i === parts.length - 1 ? round2(taxable - used) : round2((taxable * part.qty) / l.qty);
        used = round2(used + amount);
        const stockItem = b.stockAt(it, b.godown(part.godownId));
        const q = b.qty(part.qty, it);
        return inventoryLine('ALLINVENTORYENTRIES.LIST', { stockItem, godown: m.godown, batch: m.batch, actual: q, billed: q, rate: b.rate(l.rate, it, 4), amount: -amount, deemedPositive: true, ledger });
      });
    })
    .join('');
  const partyLine = ledgerLine('LEDGERENTRIES.LIST', { ledger: party, deemedPositive: false, party: true, amount: h.grand_total, inner: bill(h.supplier_bill_no, 'New Ref', h.grand_total, s.payment_terms_days || undefined) });
  const others = [
    t.cgstAmount ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.mapped('cgst'), deemedPositive: true, amount: -t.cgstAmount }) : '',
    t.sgstAmount ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.mapped('sgst'), deemedPositive: true, amount: -t.sgstAmount }) : '',
    t.igstAmount ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.mapped('igst'), deemedPositive: true, amount: -t.igstAmount }) : '',
    roundOff ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.mapped('roundOff'), deemedPositive: true, amount: -roundOff }) : '',
  ].join('');
  return b.done({
    xml: `${OPENING_TAG(action, type, INVOICE_VIEW, refOf(book.companyId, 'PURCHASE', h.doc_id), h.bill_date, header)}${items}${partyLine}${others}</VOUCHER>`,
    voucherType: type, docNo: h.doc_no ?? h.supplier_bill_no, docDate: h.bill_date, party, remoteId: refOf(book.companyId, 'PURCHASE', h.doc_id), seriesKey: null, seriesFy: null, seriesNo: null, parents: [],
  });
}

export function supplierPaymentVoucher(book: Book, d: SupplierPaymentDoc, action: TallyAction = 'CREATE'): BuiltVoucher {
  const b = new Build(book);
  const { h } = d;
  const s = b.supplier(h.supplier_id);
  const party = b.supplierLedger(s);
  const date = dateOf(h.at);
  if (!near(h.amount, round2(d.allocations.reduce((x, a) => x + a.amount, 0)))) throw new TallyProblem('AMOUNT_MISMATCH', `${h.doc_no ?? 'The supplier payment'}: allocations do not add up to the amount.`);
  // Tally knows a bill by the supplier's own bill number, not the app's PB- reference.
  const billName = (a: SupplierPaymentDoc['allocations'][number]) => a.supplier_bill_no ?? a.ref ?? a.bill_id;
  const partyLine = ledgerLine('ALLLEDGERENTRIES.LIST', { ledger: party, deemedPositive: true, party: true, amount: -h.amount, inner: d.allocations.map((a) => bill(billName(a), 'Agst Ref', -a.amount)).join('') });
  const ledger = b.tender(h.mode);
  const bank =
    h.mode === 'CASH'
      ? ''
      : `<BANKALLOCATIONS.LIST>${tag('DATE', tallyDate(date))}${tag('INSTRUMENTDATE', tallyDate(h.cheque_date ?? date))}${tag('TRANSACTIONTYPE', h.mode === 'CHEQUE' ? 'Cheque' : 'Inter Bank Transfer')}${tag('PAYMENTFAVOURING', party)}` +
        `${tag('INSTRUMENTNUMBER', h.reference)}${tag('PAYMENTMODE', 'Transacted')}${tag('BANKPARTYNAME', party)}<AMOUNT>${amt(h.amount)}</AMOUNT></BANKALLOCATIONS.LIST>`;
  const money = ledgerLine('ALLLEDGERENTRIES.LIST', { ledger, deemedPositive: false, party: true, amount: h.amount, inner: bank });
  const type = book.mapping.voucherTypes.payment;
  // 0.2.0 step 4-3: PAY- only where the ERP numbers the payment series (ownNumber), as on the purchase
  const header = tag('VOUCHERNUMBER', ownNumber(book, type, h.doc_no, h.doc_no ?? 'The supplier payment')) + tag('PARTYLEDGERNAME', party) + narration(refOf(book.companyId, 'SUPPLIER_PAYMENT', h.doc_id), h.doc_no);
  const labels: Record<string, string> = {};
  const parents = d.allocations
    .filter((a) => a.bill_status !== 'OPENING')
    .map((a) => {
      labels[refOf(book.companyId, 'PURCHASE', a.bill_id)] = billName(a);
      return refOf(book.companyId, 'PURCHASE', a.bill_id);
    });
  return b.done({
    xml: `${OPENING_TAG(action, type, ACCOUNTING_VIEW, refOf(book.companyId, 'SUPPLIER_PAYMENT', h.doc_id), date, header)}${partyLine}${money}</VOUCHER>`,
    voucherType: type, docNo: h.doc_no ?? h.doc_id, docDate: date, party, remoteId: refOf(book.companyId, 'SUPPLIER_PAYMENT', h.doc_id), seriesKey: null, seriesFy: null, seriesNo: null, parents: [...new Set(parents)], parentLabels: labels, agstBills: d.allocations.map((a) => ({ ledger: party, name: billName(a), parent: a.bill_status !== 'OPENING' ? refOf(book.companyId, 'PURCHASE', a.bill_id) : null, opening: a.bill_status === 'OPENING' })),
  });
}

// ---------------------------------------------------------------------------
// Credit notes (Tally: Credit Note, in series CTL/CN-n or FS/CN-n). With reference: Item Invoice view, with GST and stock.
// Without reference (0.2.0 D2-52, kind ON_ACCOUNT): Accounting Voucher view, a financial note with no GST and no stock
// ---------------------------------------------------------------------------

/**
 * Item lines to GST SALES as on an invoice, mirrored: party credited, items and tax debited. Bills: Agst Ref per invoice
 * settled, netted per bill (issue, set-off and reversal rows; a bill at zero is left out), New Ref named after the note for
 * anything left on account.
 *
 * Returned goods: the note goes when issued with its BILLEDQTY and an ACTUALQTY of zero (Tally moves stock on the actual
 * quantity), and the sign-off sends an alteration with what really came back, to the stock item it went back to. Good and
 * damaged both count: Tally has no quarantine. Goods not received never enter stock.
 *
 * A note without reference goes to financialCreditNoteVoucher instead.
 */
export function creditNoteVoucher(book: Book, d: CreditNoteDoc, action: TallyAction = 'CREATE', carried?: CarriedLaw): BuiltVoucher {
  if (d.h.kind === WITHOUT_REFERENCE_KIND) return financialCreditNoteVoucher(book, d, action);
  const b = new Build(book);
  const { h, order } = d;
  const m = book.mapping;
  if (!h.at) throw new TallyProblem('BUILD_FAILED', 'The credit note is not issued yet.');
  const c = b.customer(h.customer_id);
  const party = b.customerLedger(c);
  const date = dateOf(h.at);
  const type = m.voucherTypes.creditNote;
  // 0.2.0 step 3: a note may come unnumbered (Tally gives the number); its own bill is named by its id until then
  const name = h.doc_no ?? h.doc_id;
  const ref = refOf(book.companyId, 'CREDIT_NOTE', h.doc_id);
  const noteNo = noteNumber(book, d, type, ref, action, name, date);
  const lines = d.lines.map(storedLine);
  const own = orderTotals(lines, 0, h.discount_amount ?? 0);
  // Against one of several invoices of an order, the note that finishes it takes exactly what is left of it (givenRoundOff)
  const t = order && isPart(order) ? givenRoundOff(own, h.round_off, h.total, name) : own;
  if (!near(t.grandTotal, h.total) || !near(t.roundOff, h.round_off)) throw new TallyProblem('AMOUNT_MISMATCH', `${name}: the total does not match the app's arithmetic.`);
  const state = stateName(c.state_code) ?? 'Kerala';
  // A note follows its invoice's place of supply (0.2.0 D2-52, D8): the invoice's, which a Ship to may have moved
  const placeOfSupply = stateName(order?.place_of_supply) ?? state;
  const label = levelLabel(book, order?.price_level ?? c.default_price_level);
  const header =
    tag('VOUCHERNUMBER', noteNo.number) + tag('REFERENCE', h.invoice_no ?? h.doc_no) + tag('REFERENCEDATE', tallyDate(order?.at ? order.invoice_date ?? dateOf(order.at) : date)) +
    tag('PARTYLEDGERNAME', party) + tag('PARTYNAME', party) + tag('BASICBUYERNAME', c.name) + tag('BASICBASEPARTYNAME', party) + tag('PARTYMAILINGNAME', c.name) + tag('PARTYGSTIN', c.gstin) +
    tag('GSTREGISTRATIONTYPE', c.gstin ? 'Regular' : 'Unregistered/Consumer') + tag('STATENAME', state) + tag('COUNTRYOFRESIDENCE', 'India') + tag('PLACEOFSUPPLY', placeOfSupply) + tag('PARTYPINCODE', c.pincode) +
    // A note whose IRN was cancelled carries none (0.2.0 piece 13a): an alteration sends the tags empty where Tally may hold it (F-b)
    (irnTags(book, d.document?.status === 'CANCELLED' ? null : d.document) || (clears(action, carried?.irn) ? IRN_CLEARED : '')) +
    tag('VCHENTRYMODE', 'Item Invoice') + '<ISINVOICE>Yes</ISINVOICE>' + narration(ref, noteReason(h)) + udf(m, label);
  const sales = b.mapped('sales');
  const wmGodown = sortedGodowns(book).find((g) => isWmGodown(g));
  const items = d.lines
    .map((l, k) => {
      const it = b.item(l.item_id);
      const insp = d.returns.find((x) => x.credit_note_line_id === l.line_id) ?? null;
      const godownId = insp?.godown_id ?? l.godown_id;
      const at = it.wm_link === 'WM_ONLY' && !insp?.godown_id ? wmGodown : b.godown(godownId);
      const stockItem = b.stockAt(it, at, insp?.tally_stock_item ?? null);
      const amount = -lines[k].taxableAmount;
      if (l.qty == null) return inventoryLine('ALLINVENTORYENTRIES.LIST', { stockItem, godown: m.godown, batch: m.batch, actual: null, billed: null, rate: '', amount, deemedPositive: true, ledger: sales });
      const received = insp?.status === 'INSPECTED' ? round3((insp.good_qty ?? 0) + (insp.damaged_qty ?? 0)) : 0;
      return inventoryLine('ALLINVENTORYENTRIES.LIST', { stockItem, godown: m.godown, batch: m.batch, actual: b.qty(received, it), billed: b.qty(l.qty, it), rate: b.rate(l.rate ?? 0, it, 4), amount, deemedPositive: true, ledger: sales });
    })
    .join('');
  const partyLine = ledgerLine('LEDGERENTRIES.LIST', { ledger: party, deemedPositive: false, party: true, amount: h.total, inner: noteBills(book, d, noteNo.own).join('') });
  const others = [
    t.cgstAmount ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.mapped('cgst'), deemedPositive: true, amount: -t.cgstAmount }) : '',
    t.sgstAmount ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.mapped('sgst'), deemedPositive: true, amount: -t.sgstAmount }) : '',
    t.igstAmount ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.mapped('igst'), deemedPositive: true, amount: -t.igstAmount }) : '',
    t.discountAmount ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.setting('DISCOUNT'), deemedPositive: true, amount: t.discountAmount }) : '',
    t.roundOff ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.mapped('roundOff'), deemedPositive: true, amount: -t.roundOff }) : '',
  ].join('');
  const { parents, labels } = noteParents(book, d);
  return b.done({
    xml: `${OPENING_TAG(action, type, INVOICE_VIEW, ref, date, header)}${items}${partyLine}${others}</VOUCHER>`,
    voucherType: type, docNo: name, docDate: date, party, remoteId: ref, ...noteSeries(book, h), parents, parentLabels: labels, billName: noteNo.opened,
  });
}

/** The kind of a credit note without reference in the owner's view (customer-receivables keeps the enum name ON_ACCOUNT). */
export const WITHOUT_REFERENCE_KIND = 'ON_ACCOUNT';

/**
 * A credit note without reference (0.2.0 D2-52): the customer's balance only, no GST and no stock, so a financial note. The same
 * Credit Note voucher type and number (the ERP's one CN series, which Tally's Credit Note numbering follows), in Accounting Voucher
 * view: party credited with the note's total and its bills (Agst Ref netted per bill, New Ref for what is left on account), the
 * mapping's creditNoteWithoutRef ledger debited (not set: the company's discount ledger, the one the after-tax discount already
 * posts to with no GST). No GST ledger, no inventory line, no party GSTIN, state, place of supply or IRN tags: nothing that makes
 * Tally treat it as a GST document. A note whose figures carry tax or lines is refused (AMOUNT_MISMATCH): it is not this kind.
 */
export function financialCreditNoteVoucher(book: Book, d: CreditNoteDoc, action: TallyAction = 'CREATE'): BuiltVoucher {
  const b = new Build(book);
  const { h } = d;
  const m = book.mapping;
  if (!h.at) throw new TallyProblem('BUILD_FAILED', 'The credit note is not issued yet.');
  const value = round2(h.subtotal - (h.discount_amount ?? 0));
  if (d.lines.length > 0 || !near(h.cgst_amount, 0) || !near(h.sgst_amount, 0) || !near(h.igst_amount, 0) || !near(round2(value + h.round_off), h.total)) {
    throw new TallyProblem('AMOUNT_MISMATCH', `${h.doc_no ?? 'The credit note'}: a credit note without reference carries no lines and no GST, and its value is its total.`);
  }
  const c = b.customer(h.customer_id);
  const party = b.customerLedger(c);
  const date = dateOf(h.at);
  const type = m.voucherTypes.creditNote;
  const name = h.doc_no ?? h.doc_id;
  const ref = refOf(book.companyId, 'CREDIT_NOTE', h.doc_id);
  const noteNo = noteNumber(book, d, type, ref, action, name, date);
  const ledger = m.ledgers.creditNoteWithoutRef?.trim() ? b.mapped('creditNoteWithoutRef') : b.setting('DISCOUNT');
  const header =
    tag('VOUCHERNUMBER', noteNo.number) + tag('REFERENCE', h.doc_no) + tag('PARTYLEDGERNAME', party) + tag('PARTYNAME', party) + tag('BASICBASEPARTYNAME', party) +
    '<ISINVOICE>No</ISINVOICE>' + narration(ref, `Credit note without reference, no GST: ${noteReason(h)}`);
  const body =
    ledgerLine('ALLLEDGERENTRIES.LIST', { ledger: party, deemedPositive: false, party: true, amount: h.total, inner: noteBills(book, d, noteNo.own).join('') }) +
    ledgerLine('ALLLEDGERENTRIES.LIST', { ledger, deemedPositive: true, amount: -value }) +
    (h.round_off ? ledgerLine('ALLLEDGERENTRIES.LIST', { ledger: b.mapped('roundOff'), deemedPositive: true, amount: -h.round_off }) : '');
  const { parents, labels } = noteParents(book, d);
  return b.done({
    xml: `${OPENING_TAG(action, type, ACCOUNTING_VIEW, ref, date, header)}${body}</VOUCHER>`,
    voucherType: type, docNo: name, docDate: date, party, remoteId: ref, ...noteSeries(book, h), parents, parentLabels: labels, billName: noteNo.opened,
  });
}

/** Customer receivables' names of the reasons (its CREDIT_NOTE_REASON_LABEL): an accountant reads the narration in Tally. */
const NOTE_REASONS: Record<string, string> = {
  GOODS_RETURNED: 'Goods returned by the customer', DAMAGED_IN_TRANSIT: 'Damaged on the way or on arrival', NEAR_EXPIRY: 'Near expiry or expired', WRONG_ITEM: 'Wrong item supplied',
  SHORT_SUPPLY: 'Short supply', RATE_CORRECTION: 'Rate billed too high', SCHEME: 'Scheme or promotion', OTHER: 'Other',
};
/** The reason as the narration gives it: the note's own words for OTHER. */
const noteReason = (h: CreditNoteDoc['h']) => (h.reason === 'OTHER' && h.note ? h.note : NOTE_REASONS[h.reason ?? ''] ?? h.reason);

/**
 * The party line's bills: one Agst Ref per bill, issue, set-off and reversal rows netted (README decision 4), then New Ref for the rest,
 * named `own` (the note's number, its id until it has one, or Tally's number on the follow-up alteration). A bill of a sale of ours is
 * named as Tally holds it, once it took Tally's number (0.2.0 step 4-1, agstName).
 */
function noteBills(book: Book, d: CreditNoteDoc, own: string): string[] {
  const { h } = d;
  const perBill = new Map<string, { ref: string; parent: string | null; amount: number }>();
  for (const a of d.allocations) {
    const key = a.bill_id ?? a.ref;
    const cur = perBill.get(key) ?? { ref: a.ref, parent: billSale(a) ? refOf(book.companyId, 'SALES', billSale(a)!) : null, amount: 0 };
    cur.amount = round2(cur.amount + a.amount);
    perBill.set(key, cur);
  }
  const bills = [...perBill.values()].filter((x) => !near(x.amount, 0)).map((x) => bill(agstName(book, x.parent, x.ref, x.ref || 'its invoice'), 'Agst Ref', x.amount));
  if (noteLeft(h) > 0) bills.push(bill(own, 'New Ref', noteLeft(h)));
  return bills;
}

/** What a note leaves open on its party's ledger: its New Ref. */
const noteLeft = (h: CreditNoteDoc['h']) => (h.refund_cash ? h.total : h.on_account);

/**
 * A note's VOUCHERNUMBER and its own bill (0.2.0 step 4-1): the app's number on a Manual type; none on a create Tally numbers, and
 * Tally's number unchanged on its alteration (heldNumber). `own` names its New Ref; `opened` is that name, null when it opens none.
 */
function noteNumber(book: Book, d: CreditNoteDoc, type: string, ref: string, action: TallyAction, name: string, date: string) {
  const held = heldNumber(book, type, ref, action, name);
  const number = ownNumber(book, type, d.h.doc_no, name) ?? held;
  // Its own bill: Tally's number only when it carries its year (0.2.0 step 5-1, billNumber), else the document id
  const own = billNumber(book, ref, d.h.doc_no, held, date) ?? d.h.doc_id;
  return { number, own, opened: noteLeft(d.h) > 0 ? own : null };
}

/** The sales a note waits for: its invoice's, and every bill's it was set against. */
function noteParents(book: Book, d: CreditNoteDoc): { parents: string[]; labels: Record<string, string> } {
  const { h, order } = d;
  const parents = new Set<string>();
  const labels: Record<string, string> = {};
  const against = noteSale(h);
  if (against) {
    parents.add(refOf(book.companyId, 'SALES', against));
    labels[refOf(book.companyId, 'SALES', against)] = h.invoice_no ?? (order ? saleLabel(order) : `the invoice of ${h.order_id ?? against}`);
  }
  for (const a of d.allocations) {
    const sale = billSale(a);
    if (sale) {
      parents.add(refOf(book.companyId, 'SALES', sale));
      labels[refOf(book.companyId, 'SALES', sale)] ??= a.ref;
    }
  }
  return { parents: [...parents], labels };
}

/**
 * In the CN series only on this company's own prefix: the view's series_no reads the digits of any number (a note brought in from
 * a type of Tally's own keeps Tally's number), so it is not taken on its own. Both kinds of note share the series.
 */
function noteSeries(book: Book, h: CreditNoteDoc['h']): Pick<BuiltVoucher, 'seriesKey' | 'seriesFy' | 'seriesNo'> {
  const own = onCreditNoteSeries(book.companyId, h.doc_no);
  return { seriesKey: own ? CREDIT_NOTE_SERIES : null, seriesFy: own ? (own.fy ?? h.fy ?? seriesFyOf(h.doc_no as string)) : null, seriesNo: own ? own.value : null };
}

/** Cash paid back on a credit note: Payment, Dr the customer Agst Ref the note, Cr office cash. Its own ERP reference, kind CN_REFUND. */
export function refundVoucher(book: Book, h: RefundRow, action: TallyAction = 'CREATE'): BuiltVoucher {
  const b = new Build(book);
  // Its bill is the note's New Ref: named as Tally holds it once the note took Tally's number (0.2.0 step 4-1, agstName), else by the
  // note's number; a note still waiting for either is waited for
  const note = refOf(book.companyId, 'CREDIT_NOTE', h.doc_id);
  const cnName = agstName(book, note, h.cn_no, 'its credit note');
  const c = b.customer(h.customer_id);
  const party = b.customerLedger(c);
  const date = dateOf(h.at);
  const cash = b.setting('OFFICE_CASH');
  const ref = refOf(book.companyId, 'CN_REFUND', h.doc_id);
  const body =
    ledgerLine('ALLLEDGERENTRIES.LIST', { ledger: party, deemedPositive: true, party: true, amount: -h.cash_refunded, inner: bill(cnName, 'Agst Ref', -h.cash_refunded) }) +
    ledgerLine('ALLLEDGERENTRIES.LIST', { ledger: cash, deemedPositive: false, party: true, amount: h.cash_refunded });
  const type = book.mapping.voucherTypes.payment;
  return b.done({
    xml: `${OPENING_TAG(action, type, ACCOUNTING_VIEW, ref, date, tag('PARTYLEDGERNAME', party) + narration(ref, `Refund on ${cnName}`))}${body}</VOUCHER>`,
    voucherType: type, docNo: `${cnName} refund`, docDate: date, party, remoteId: ref, seriesKey: null, seriesFy: null, seriesNo: null,
    parents: [note], parentLabels: { [note]: cnName },
  });
}

// ---------------------------------------------------------------------------
// Office cash: cash to the MD, petty cash, Contra
// ---------------------------------------------------------------------------

/** A voucher of its own: Payment, Dr the voucher's debit ledger (CASH TAKEN BY MD), Cr its credit ledger (CASH IN HAND - OFFICE). */
export function cashToMdVoucher(book: Book, v: MdRow, action: TallyAction = 'CREATE'): BuiltVoucher {
  const b = new Build(book);
  const date = dateOf(v.at);
  const cr = b.ledger(b.n.ledger(b.n.override('LEDGER_SETTING', 'OFFICE_CASH') ?? v.credit_ledger), SETTING_LABEL.OFFICE_CASH, settingSubject('OFFICE_CASH'));
  const dr = b.ledger(b.n.ledger(b.n.override('LEDGER_SETTING', 'MD_CASH') ?? v.debit_ledger), SETTING_LABEL.MD_CASH, settingSubject('MD_CASH'));
  const body = ledgerLine('ALLLEDGERENTRIES.LIST', { ledger: dr, deemedPositive: true, amount: -v.amount }) + ledgerLine('ALLLEDGERENTRIES.LIST', { ledger: cr, deemedPositive: false, party: true, amount: v.amount });
  const type = book.mapping.voucherTypes.payment;
  // 0.2.0 step 4-3: CMD- only where the ERP numbers the payment series; none where Tally numbers it (ownNumber)
  const header = tag('VOUCHERNUMBER', ownNumber(book, type, v.doc_no, v.doc_no ?? 'The cash to MD voucher')) + tag('PARTYLEDGERNAME', cr) + narration(v.doc_id, v.doc_no);
  return b.done({
    xml: `${OPENING_TAG(action, type, ACCOUNTING_VIEW, refOf(book.companyId, 'CASH_TO_MD', v.doc_id), date, header)}${body}</VOUCHER>`,
    voucherType: type, docNo: v.doc_no ?? v.doc_id, docDate: date, party: dr, remoteId: refOf(book.companyId, 'CASH_TO_MD', v.doc_id), seriesKey: null, seriesFy: null, seriesNo: null, parents: [],
  });
}

export function pettyVoucher(book: Book, v: PettyRow, action: TallyAction = 'CREATE'): BuiltVoucher {
  const b = new Build(book);
  const date = dateOf(v.at);
  const head = book.heads.get(v.head_id);
  const dr = b.ledger(b.n.head(head, v.head_id), `Expense head ${head?.name ?? v.head_id}`, { kind: 'HEAD', id: v.head_id, name: head?.name ?? v.head_id });
  const cr = b.setting('OFFICE_CASH');
  const body = ledgerLine('ALLLEDGERENTRIES.LIST', { ledger: dr, deemedPositive: true, amount: -v.amount }) + ledgerLine('ALLLEDGERENTRIES.LIST', { ledger: cr, deemedPositive: false, party: true, amount: v.amount });
  const type = book.mapping.voucherTypes.payment;
  // 0.2.0 step 4-3: PCV- only where the ERP numbers the payment series; none where Tally numbers it (ownNumber)
  const header = tag('VOUCHERNUMBER', ownNumber(book, type, v.doc_no, v.doc_no ?? 'The petty cash voucher')) + tag('PARTYLEDGERNAME', cr) + narration(v.doc_id, `${v.doc_no ?? ''} ${v.paid_to ?? ''}`.trim());
  return b.done({
    xml: `${OPENING_TAG(action, type, ACCOUNTING_VIEW, refOf(book.companyId, 'PETTY_CASH', v.doc_id), date, header)}${body}</VOUCHER>`,
    voucherType: type, docNo: v.doc_no ?? v.doc_id, docDate: date, party: dr, remoteId: refOf(book.companyId, 'PETTY_CASH', v.doc_id), seriesKey: null, seriesFy: null, seriesNo: null, parents: [],
  });
}

/** Contra in all three directions. TRANSACTIONTYPE Cash when cash moves, Inter Bank Transfer between banks. */
export function contraVoucher(book: Book, v: ContraRow, action: TallyAction = 'CREATE'): BuiltVoucher {
  const b = new Build(book);
  const date = dateOf(v.at);
  const cash = b.setting('OFFICE_CASH');
  const dr = v.type === 'WITHDRAWAL' ? cash : b.bankLedger(v.to_bank_id);
  const cr = v.type === 'DEPOSIT' ? cash : b.bankLedger(v.from_bank_id);
  const txn = v.type === 'BANK_TO_BANK' ? 'Inter Bank Transfer' : 'Cash';
  const alloc = (amount: number) =>
    `<BANKALLOCATIONS.LIST>${tag('DATE', tallyDate(date))}${tag('INSTRUMENTDATE', tallyDate(date))}${tag('TRANSACTIONTYPE', txn)}${tag('INSTRUMENTNUMBER', v.reference)}${tag('PAYMENTMODE', 'Transacted')}<AMOUNT>${amt(amount)}</AMOUNT></BANKALLOCATIONS.LIST>`;
  const body =
    ledgerLine('ALLLEDGERENTRIES.LIST', { ledger: dr, deemedPositive: true, party: true, amount: -v.amount, inner: v.type === 'WITHDRAWAL' ? '' : alloc(-v.amount) }) +
    ledgerLine('ALLLEDGERENTRIES.LIST', { ledger: cr, deemedPositive: false, party: true, amount: v.amount, inner: v.type === 'DEPOSIT' ? '' : alloc(v.amount) });
  const type = book.mapping.voucherTypes.contra;
  // 0.2.0 step 4-3: CTR- only where the ERP numbers the contra series; none where Tally numbers it (ownNumber)
  const header = tag('VOUCHERNUMBER', ownNumber(book, type, v.doc_no, v.doc_no ?? 'The contra voucher')) + tag('PARTYLEDGERNAME', cr) + narration(v.doc_id, `${v.doc_no ?? ''}${v.reference ? ` ${v.reference}` : ''}`.trim());
  return b.done({
    xml: `${OPENING_TAG(action, type, ACCOUNTING_VIEW, refOf(book.companyId, 'CONTRA', v.doc_id), date, header)}${body}</VOUCHER>`,
    voucherType: type, docNo: v.doc_no ?? v.doc_id, docDate: date, party: null, remoteId: refOf(book.companyId, 'CONTRA', v.doc_id), seriesKey: null, seriesFy: null, seriesNo: null, parents: [],
  });
}

// ---------------------------------------------------------------------------
// Stock Journal: transfers, adjustments (picking shortages, stock counts, by hand), write-offs. Values are at cost.
// ---------------------------------------------------------------------------

interface StockMove { stockItem: string; item: ItemRow; qty: number; value: number }

/**
 * 0.2.0 step 4-3: `number` is the document's own number, sent as VOUCHERNUMBER only where the Stock Journal type is Manual (ownNumber;
 * `what` names the document in the refusal); none where Tally numbers the type, whose number comes back on voucher.numbered.
 */
function stockJournal(b: Build, action: TallyAction, ref: string, date: string, text: string, outs: StockMove[], ins: StockMove[], destination: string | null, number: string | null, what: string) {
  const m = b.m;
  const type = m.voucherTypes.stockJournal;
  const line = (list: string, x: StockMove, inward: boolean) => {
    const value = round2(x.value);
    const q = b.qty(x.qty, x.item);
    return inventoryLine(list, { stockItem: x.stockItem, godown: m.godown, batch: m.batch, actual: q, billed: q, rate: b.rate(x.qty ? value / x.qty : 0, x.item), amount: inward ? -value : value, deemedPositive: inward });
  };
  const header = tag('VOUCHERNUMBER', ownNumber(b.book, type, number, what)) + tag('VCHENTRYMODE', 'Use for Stock Journal') + tag('DESTINATIONGODOWN', destination) + narration(ref, text);
  return { type, xml: `${OPENING_TAG(action, type, STOCK_VIEW, ref, date, header)}${outs.map((x) => line('INVENTORYENTRIESOUT.LIST', x, false)).join('')}${ins.map((x) => line('INVENTORYENTRIESIN.LIST', x, true)).join('')}</VOUCHER>` };
}

/** Dated when the goods are received; the challan number in the narration. Null: Tally cannot see the move. */
export function transferVoucher(book: Book, d: TransferDoc, action: TallyAction = 'CREATE'): BuiltVoucher | null {
  const { h } = d;
  if (h.status !== 'RECEIVED' || !h.at) return null;
  const b = new Build(book);
  const from = b.godown(h.from_godown_id);
  const to = b.godown(h.to_godown_id);
  const cost = new Map(d.cost.map((c) => [c.line_id, c.value]));
  const outs: StockMove[] = [];
  const ins: StockMove[] = [];
  for (const l of d.lines) {
    const it = b.item(l.item_id);
    if (b.n.itemAt(it, from) === b.n.itemAt(it, to)) continue;
    const value = Math.abs(cost.get(l.line_id) ?? 0);
    outs.push({ stockItem: b.stockAt(it, from), item: it, qty: l.qty, value });
    ins.push({ stockItem: b.stockAt(it, to), item: it, qty: l.qty, value });
  }
  if (!outs.length) return null;
  const date = dateOf(h.at);
  // 0.2.0 step 4-3: the challan number (the ERP's, D2-4) goes as the voucher's number only on a Manual Stock Journal type
  const j = stockJournal(b, action, refOf(book.companyId, 'STOCK_TRANSFER', h.doc_id), date, h.doc_no, outs, ins, book.mapping.godown, h.doc_no, h.doc_no);
  return b.done({ xml: j.xml, voucherType: j.type, docNo: h.doc_no, docDate: date, party: null, remoteId: refOf(book.companyId, 'STOCK_TRANSFER', h.doc_id), seriesKey: null, seriesFy: null, seriesNo: null, parents: [] });
}

/** An adjustment moves physical stock in or out; a write-off takes quarantined stock out. A release moves nothing in Tally: null. */
export function stockDocVoucher(book: Book, d: StockDocDoc, action: TallyAction = 'CREATE'): BuiltVoucher | null {
  const { h } = d;
  if (!h.ready || h.kind === 'RELEASE') return null;
  const b = new Build(book);
  const godown = b.godown(h.godown_id);
  const cost = new Map(d.cost.map((c) => [c.line_id, c.value]));
  const outs: StockMove[] = [];
  const ins: StockMove[] = [];
  for (const l of d.lines) {
    const it = b.item(l.item_id);
    const name = b.stockAt(it, godown, l.tally_stock_item);
    const move = { stockItem: name, item: it, qty: Math.abs(l.qty), value: Math.abs(cost.get(l.line_id) ?? 0) };
    if (h.kind === 'WRITE_OFF' || l.qty < 0) outs.push(move);
    else if (l.qty > 0) ins.push(move);
  }
  if (!outs.length && !ins.length) return null;
  const date = dateOf(h.at);
  // 0.2.0 step 4-3: ADJ- or WO- only where the ERP numbers the Stock Journal series; none where Tally numbers it
  const j = stockJournal(b, action, refOf(book.companyId, 'STOCK_DOC', h.doc_id), date, `${h.doc_no ?? ''} ${h.reason ?? ''}`.trim(), outs, ins, null, h.doc_no, h.doc_no ?? 'The stock journal');
  return b.done({ xml: j.xml, voucherType: j.type, docNo: h.doc_no ?? h.doc_id, docDate: date, party: null, remoteId: refOf(book.companyId, 'STOCK_DOC', h.doc_id), seriesKey: null, seriesFy: null, seriesNo: null, parents: [] });
}

// ---------------------------------------------------------------------------
// Masters
// ---------------------------------------------------------------------------

const langName = (n: string) => `<LANGUAGENAME.LIST><NAME.LIST TYPE="String"><NAME>${esc(n)}</NAME></NAME.LIST></LANGUAGENAME.LIST>`;
const verb = (a: TallyAction) => (a === 'ALTER' ? 'Alter' : 'Create');

/**
 * The ledger's default credit period. A ledger with none: nothing on a create; on an alteration, the empty element when the book
 * says so (Book.clearCreditPeriod), so a period set earlier does not stay in Tally (S2-7). An alteration leaves out what it does not
 * carry, so the element is the only way to clear it; whether TallyPrime clears it on an empty element is to be seen on a copy (E28).
 */
const creditPeriodTag = (days: number | null | undefined, action: TallyAction, clear: boolean) =>
  days ? tag('BILLCREDITPERIOD', `${days} Days`) : action === 'ALTER' && clear ? '<BILLCREDITPERIOD></BILLCREDITPERIOD>' : '';

function ledgerMaster(name: string, parent: string, p: { gstin: string | null; state: string; pincode?: string | null; address?: string | null; creditDays?: number | null }, action: TallyAction, clearCredit = false) {
  const reg = p.gstin ? 'Regular' : 'Unregistered';
  return (
    `<LEDGER NAME="${esc(name)}" ACTION="${verb(action)}">${tag('PARENT', parent)}${tag('COUNTRYOFRESIDENCE', 'India')}${tag('TAXTYPE', 'Others')}${tag('GSTREGISTRATIONTYPE', reg)}${tag('PARTYGSTIN', p.gstin)}<ISBILLWISEON>Yes</ISBILLWISEON>` +
    creditPeriodTag(p.creditDays, action, clearCredit) +
    `<LEDGSTREGDETAILS.LIST>${tag('APPLICABLEFROM', '20230401')}${tag('GSTREGISTRATIONTYPE', p.gstin ? 'Regular' : 'Unregistered/Consumer')}${tag('PLACEOFSUPPLY', p.state)}${tag('STATE', p.state)}${tag('GSTIN', p.gstin)}</LEDGSTREGDETAILS.LIST>` +
    `<LEDMAILINGDETAILS.LIST>${p.address ? `<ADDRESS.LIST TYPE="String">${tag('ADDRESS', p.address)}</ADDRESS.LIST>` : ''}${tag('APPLICABLEFROM', '20230401')}${tag('PINCODE', p.pincode)}${tag('MAILINGNAME', name)}${tag('STATE', p.state)}${tag('COUNTRY', 'India')}</LEDMAILINGDETAILS.LIST>` +
    `${langName(name)}</LEDGER>`
  );
}

const masterBuilt = (b: Build, xml: string, name: string, party: string | null): BuiltVoucher =>
  b.done({ xml, voucherType: null, docNo: name, docDate: b.book.today, party, remoteId: null, seriesKey: null, seriesFy: null, seriesNo: null, parents: [] });

export function customerMaster(book: Book, c: CustomerRow, action: TallyAction = 'CREATE'): BuiltVoucher {
  const b = new Build(book);
  const name = b.n.customer(c);
  if (!name) throw new TallyProblem('NO_TALLY_NAME', `Customer ${c.name} has no Tally name.`, { kind: 'CUSTOMER', id: c.customer_id, name: c.name });
  const parent = c.tally_group_pending ?? c.tally_group ?? book.mapping.debtorsGroup;
  // S2: a customer on a credit cycle has no default credit period (each sale carries its own); a "Days" customer keeps its days.
  // Moved to a cycle, the alteration clears the period Tally still holds (S2-7)
  const creditDays = c.credit_cycle == null ? c.credit_days : null;
  return masterBuilt(b, ledgerMaster(name, parent, { gstin: c.gstin, state: stateName(c.state_code) ?? 'Kerala', pincode: c.pincode, address: c.address, creditDays }, action, book.clearCreditPeriod !== false), name, name);
}

export function supplierMaster(book: Book, s: SupplierRow, action: TallyAction = 'CREATE'): BuiltVoucher {
  const b = new Build(book);
  const name = b.n.supplier(s);
  if (!name) throw new TallyProblem('NO_TALLY_NAME', `Supplier ${s.name} has no Tally name.`, { kind: 'SUPPLIER', id: s.supplier_id, name: s.name });
  return masterBuilt(b, ledgerMaster(name, book.mapping.creditorsGroup, { gstin: s.gstin, state: stateName(s.state_code) ?? 'Kerala', address: s.address, creditDays: s.payment_terms_days }, action, book.clearCreditPeriod !== false), name, name);
}

/**
 * The stock group an item master is sent under. Tally's root group carries a control character in its name, so a plain "Primary"
 * is refused ("Stock Group 'Primary' does not exist!", EXCEPTIONS 1, the item kept as a hidden exception: step 4-6b, 8 Dec 2026):
 * no group, or "Primary", sends no PARENT and Tally puts the item under its root.
 */
export const stockParent = (group: string | null | undefined): string | null => (group && group.trim().toLowerCase() !== 'primary' ? group : null);

function stockItemMaster(b: Build, name: string, group: string | null, it: ItemRow, action: TallyAction) {
  const unit = b.unit(it).name;
  const half = (it.gst_rate / 2).toFixed(2).replace(/\.00$/, '');
  const rates = [['CGST', half], ['SGST/UTGST', half], ['IGST', String(it.gst_rate)], ['Cess', '0'], ['State Cess', '0']]
    .map(([hd, r]) => `<RATEDETAILS.LIST>${tag('GSTRATEDUTYHEAD', hd)}${tag('GSTRATEVALUATIONTYPE', 'Based on Value')}${tag('GSTRATE', r)}</RATEDETAILS.LIST>`)
    .join('');
  return (
    `<STOCKITEM NAME="${esc(name)}" ACTION="${verb(action)}">${tag('PARENT', stockParent(group))}${tag('CATEGORY', it.category && it.category !== 'Not Applicable' ? it.category : null)}${tag('GSTAPPLICABLE', 'Applicable')}${tag('GSTTYPEOFSUPPLY', 'Goods')}${tag('BASEUNITS', unit)}${tag('COSTINGMETHOD', 'Avg. Cost')}` +
    `<GSTDETAILS.LIST>${tag('APPLICABLEFROM', '20250401')}${tag('SRCOFGSTDETAILS', 'Specify Details Here')}${tag('TAXABILITY', it.gst_rate ? 'Taxable' : 'Nil Rated')}<STATEWISEDETAILS.LIST>${tag('STATENAME', 'Any')}${rates}</STATEWISEDETAILS.LIST></GSTDETAILS.LIST>` +
    `<HSNDETAILS.LIST>${tag('APPLICABLEFROM', '20250401')}${tag('SRCOFHSNDETAILS', 'Specify Details Here')}${tag('HSNCODE', it.hsn_code)}</HSNDETAILS.LIST>${langName(name)}</STOCKITEM>`
  );
}

export function itemMaster(book: Book, it: ItemRow, action: TallyAction = 'CREATE'): BuiltVoucher {
  const b = new Build(book);
  const name = b.n.itemMasterName(it);
  if (!name) throw new TallyProblem('NO_TALLY_NAME', `Item ${it.name} has no Tally name.`, { kind: it.wm_link === 'WM_ONLY' ? 'WM_ITEM' : 'ITEM', id: it.item_id, name: it.name });
  const group = it.wm_link === 'WM_ONLY' ? book.mapping.wmStockGroup : it.brand;
  return masterBuilt(b, stockItemMaster(b, name, group, it, action), name, null);
}

/** The World Market twin of a product: same unit, HSN and GST rate as the main item, in the WM stock group (spelled as in Tally). */
export function wmItemMaster(book: Book, it: ItemRow, action: TallyAction = 'CREATE'): BuiltVoucher {
  const b = new Build(book);
  const name = b.n.wmItem(it);
  if (!name) throw new TallyProblem('NO_TALLY_NAME', `Item ${it.name} has no World Market name.`, { kind: 'WM_ITEM', id: it.item_id, name: it.name });
  return masterBuilt(b, stockItemMaster(b, name, book.mapping.wmStockGroup, it, action), name, null);
}

/**
 * The frozen payload of one document action. Null: it needs no voucher (Tally cannot see it). `carried`: what Tally may hold of the
 * IRN and e-way bill, for an alteration of a sale or a credit note (F-b); left out, it is unknown and cleared when the document has none.
 */
export function buildFor(book: Book, d: AnyDoc, action: TallyAction, carried?: CarriedLaw): BuiltVoucher | null {
  switch (d.kind) {
    case 'SALES': return salesVoucher(book, d.doc, action, carried);
    case 'RECEIPT': return receiptVoucher(book, d.doc, action);
    case 'PURCHASE': return purchaseVoucher(book, d.doc, action);
    case 'SUPPLIER_PAYMENT': return supplierPaymentVoucher(book, d.doc, action);
    case 'CREDIT_NOTE': return creditNoteVoucher(book, d.doc, action, carried);
    case 'CN_REFUND': return refundVoucher(book, d.doc, action);
    case 'STOCK_TRANSFER': return transferVoucher(book, d.doc, action);
    case 'STOCK_DOC': return stockDocVoucher(book, d.doc, action);
    case 'PETTY_CASH': return pettyVoucher(book, d.doc, action);
    case 'CASH_TO_MD': return cashToMdVoucher(book, d.doc, action);
    case 'CONTRA': return contraVoucher(book, d.doc, action);
    case 'LEDGER_CUSTOMER': return customerMaster(book, d.doc, action);
    case 'LEDGER_SUPPLIER': return supplierMaster(book, d.doc, action);
    case 'STOCK_ITEM': return itemMaster(book, d.doc, action);
    case 'WM_ITEM': return wmItemMaster(book, d.doc, action);
  }
}

/**
 * Pre-flight against Tally's master list (TallyMasterName), once the connector has uploaded it: a name Tally does not hold, and
 * that no master job is still to make, sends the job to a person. Until the list exists this checks nothing. A master job that is done
 * excuses nothing (16 Dec 2026): its ledger was in Tally, so a name missing now was renamed or deleted there, and Tally would refuse it.
 */
export function checkNamesInTally(
  names: UsedName[],
  known: { ledgers: Set<string>; items: Set<string> },
  stillToMake: (ref: string) => boolean,
): TallyProblem | null {
  for (const u of names) {
    const list = u.type === 'LEDGER' ? known.ledgers : known.items;
    if (!list.size || list.has(u.name)) continue;
    if (u.masterRef && stillToMake(u.masterRef)) continue;
    // A bank's ERP name can hold its account number: masked in the text
    const shown = u.subject?.kind === 'BANK' ? maskBank(u.name) : u.name;
    return new TallyProblem('NO_TALLY_NAME', `Tally has no ${u.type === 'LEDGER' ? 'ledger' : 'stock item'} named "${shown}".`, u.subject, u.masterRef);
  }
  return null;
}
