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
import { LineAmounts, lineAmounts, near, orderTotals, round2, round3 } from './calc';
import { isWmGodown, Names, resolveUnit, SALES_SERIES, SETTING_LABEL, SettingLedger, stateName, CREDIT_NOTE_SERIES, maskBank, onCreditNoteSeries } from './mapping';
import { refOf, seriesFyOf, seriesNumber, TallyProblem, TallyWait } from './rules';
import type {
  AnyDoc, BankMode, Book, BuiltVoucher, ContraRow, CreditNoteDoc, CustomerRow, GodownRow, ItemRow, MappingData, MdRow, PettyRow, ProblemSubject,
  PurchaseDoc, ReceiptDoc, RefundRow, SalesDoc, StockDocDoc, SupplierPaymentDoc, SupplierRow, TallyAction, TallyJobKind, TenderMode, TransferDoc, UsedName,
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

const INVOICE_VIEW = 'Invoice Voucher View';
const ACCOUNTING_VIEW = 'Accounting Voucher View';
const STOCK_VIEW = 'Consumption Voucher View';

const narration = (ref: string, text?: string | null) => tag('NARRATION', `${text ? `${text} · ` : ''}ERP ref ${ref}`);

interface Line { ledger: string; deemedPositive: boolean; party?: boolean; amount: number; inner?: string }
const ledgerLine = (list: 'LEDGERENTRIES.LIST' | 'ALLLEDGERENTRIES.LIST', l: Line) =>
  `<${list}>${tag('LEDGERNAME', l.ledger)}<ISDEEMEDPOSITIVE>${yesNo(l.deemedPositive)}</ISDEEMEDPOSITIVE><ISPARTYLEDGER>${yesNo(!!l.party)}</ISPARTYLEDGER><AMOUNT>${amt(l.amount)}</AMOUNT>${l.inner ?? ''}</${list}>`;

const bill = (name: string, type: 'New Ref' | 'Agst Ref', amount: number, creditDays?: number | null) =>
  `<BILLALLOCATIONS.LIST>${tag('NAME', name)}${creditDays ? tag('BILLCREDITPERIOD', `${creditDays} Days`) : ''}<BILLTYPE>${type}</BILLTYPE><AMOUNT>${amt(amount)}</AMOUNT></BILLALLOCATIONS.LIST>`;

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
    this.masters.push(refOf('LEDGER_CUSTOMER', c.customer_id));
    return this.ledger(this.n.customer(c), `Customer ${c.name}`, { kind: 'CUSTOMER', id: c.customer_id, name: c.name }, refOf('LEDGER_CUSTOMER', c.customer_id));
  }

  supplierLedger(s: SupplierRow) {
    this.masters.push(refOf('LEDGER_SUPPLIER', s.supplier_id));
    return this.ledger(this.n.supplier(s), `Supplier ${s.name}`, { kind: 'SUPPLIER', id: s.supplier_id, name: s.name }, refOf('LEDGER_SUPPLIER', s.supplier_id));
  }

  /** The stock item a line posts to at its godown, and the masters it may still be waiting for (demo stockMasters). */
  stockAt(it: ItemRow, godown: GodownRow | undefined, override?: string | null) {
    const wm = isWmGodown(godown);
    this.masters.push(refOf('STOCK_ITEM', it.item_id));
    const needsWmJob = wm && !this.n.hasWmName(it);
    if (needsWmJob) this.masters.push(refOf('WM_ITEM', it.item_id));
    const name = override ?? this.n.itemAt(it, godown);
    const masterRef = wm ? (needsWmJob ? refOf('WM_ITEM', it.item_id) : null) : refOf('STOCK_ITEM', it.item_id);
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

/** IRN tags, unless it is a sandbox IRN in REAL mode: a test IRN never enters the statutory books (README decision 15). */
function irnTags(book: Book, doc: { irn: string | null; ack_no: string | null; ack_date: Date | null; signed_qr: string | null; is_sandbox: boolean } | null) {
  if (!doc?.irn || (book.mode === 'REAL' && doc.is_sandbox)) return '';
  return tag('IRN', doc.irn) + tag('IRNACKNO', doc.ack_no) + tag('IRNACKDATE', doc.ack_date ? tallyDate(dateOf(doc.ack_date)) : null) + tag('IRNQRCODE', doc.signed_qr);
}

const EWAY_LIVE = ['PART_A', 'ACTIVE', 'EXPIRED'];

interface StoredLine { gst_rate: number; taxable_amount: number; cgst_amount: number; sgst_amount: number; igst_amount: number; line_total: number }
/** A line's amounts as its owner stored them, exact: what the document says. */
const storedLine = (l: StoredLine): LineAmounts => ({ taxableAmount: round2(l.taxable_amount), cgstAmount: round2(l.cgst_amount), sgstAmount: round2(l.sgst_amount), igstAmount: round2(l.igst_amount), lineTotal: round2(l.line_total) });

export function salesVoucher(book: Book, d: SalesDoc, action: TallyAction = 'CREATE'): BuiltVoucher {
  const b = new Build(book);
  const { h } = d;
  const m = book.mapping;
  if (!h.doc_no || !h.at) throw new TallyProblem('BUILD_FAILED', `${h.order_no ?? h.doc_id} has no invoice yet.`);
  const c = b.customer(h.customer_id);
  const party = b.customerLedger(c);
  const seriesKey = d.document?.series_key ?? h.series_prefix;
  const type = salesVoucherType(book, h.doc_no, seriesKey);
  const lines = d.lines.map(storedLine);
  const t = orderTotals(lines, h.extra_charges, h.discount_amount ?? 0);
  d.lines.forEach((i, k) => {
    const l = lineAmounts(i.requested_qty, i.unit_price, i.gst_rate, h.is_inter_state);
    if (!near(l.taxableAmount, i.taxable_amount) || !near(l.cgstAmount, i.cgst_amount) || !near(l.sgstAmount, i.sgst_amount) || !near(l.igstAmount, i.igst_amount)) {
      throw new TallyProblem('AMOUNT_MISMATCH', `${h.doc_no}: line ${k + 1} does not match the app's arithmetic.`);
    }
  });
  for (const [k, stored] of [['subtotal', h.subtotal], ['cgstAmount', h.cgst_amount], ['sgstAmount', h.sgst_amount], ['igstAmount', h.igst_amount], ['roundOff', h.round_off], ['grandTotal', h.grand_total]] as const) {
    if (!near(t[k], stored)) throw new TallyProblem('AMOUNT_MISMATCH', `${h.doc_no}: ${k} ${stored} differs from the recomputed ${t[k]}.`);
  }
  const date = h.invoice_date ?? dateOf(h.at);
  // S2: the credit period is the bill's own due date (stored by order-sales at invoicing) less the invoice date, per invoice,
  // so Tally's due date is the app's whatever the customer's terms are now. Sent on account or on a delivery, as before; a
  // sale with no due date sends none.
  const dueIn = (h.credit_amount > 0 || h.delivery_required) && h.due_date ? daysBetween(date, h.due_date) : 0;
  const creditDays = dueIn > 0 ? dueIn : undefined;
  const state = stateName(c.state_code) ?? 'Kerala';
  const label = levelLabel(book, h.price_level ?? c.default_price_level);
  const header =
    tag('VOUCHERNUMBER', h.doc_no) + tag('REFERENCE', h.doc_no) + tag('REFERENCEDATE', tallyDate(date)) +
    tag('PARTYLEDGERNAME', party) + tag('PARTYNAME', party) + tag('BASICBUYERNAME', c.name) + tag('BASICBASEPARTYNAME', party) + tag('PARTYMAILINGNAME', c.name) + tag('PARTYGSTIN', c.gstin) +
    tag('GSTREGISTRATIONTYPE', c.gstin ? 'Regular' : 'Unregistered/Consumer') + tag('STATENAME', state) + tag('COUNTRYOFRESIDENCE', 'India') + tag('PLACEOFSUPPLY', state) + tag('PARTYPINCODE', c.pincode) +
    (creditDays ? tag('BASICDUEDATEOFPYMT', `${creditDays} Days`) : '') +
    irnTags(book, d.document) +
    tag('VCHENTRYMODE', 'Item Invoice') + '<ISINVOICE>Yes</ISINVOICE>' + narration(h.doc_id) + udf(m, label);
  const w = d.eway && EWAY_LIVE.includes(d.eway.status) && d.eway.ewb_no ? d.eway : null;
  const ewb = w
    ? `<EWAYBILLDETAILS.LIST>${tag('BILLDATE', tallyDate(w.generated_at ? dateOf(w.generated_at) : date))}${tag('BILLNUMBER', w.ewb_no)}${tag('SUBTYPE', 'Supply')}` +
      `<TRANSPORTDETAILS.LIST>${tag('TRANSPORTMODE', '1 - Road')}${tag('VEHICLENUMBER', w.vehicle_no)}${tag('VEHICLETYPE', 'R - Regular')}${tag('DISTANCE', w.distance_km)}</TRANSPORTDETAILS.LIST></EWAYBILLDETAILS.LIST>`
    : '';
  const sales = b.mapped('sales');
  const items = d.lines
    .map((i, k) => {
      const it = b.item(i.item_id);
      const stockItem = b.stockAt(it, b.godown(i.godown_id));
      const q = b.qty(i.requested_qty, it);
      return inventoryLine('ALLINVENTORYENTRIES.LIST', { stockItem, godown: m.godown, batch: m.batch, actual: q, billed: q, rate: b.rate(i.unit_price, it, 4), amount: lines[k].taxableAmount, deemedPositive: false, ledger: sales });
    })
    .join('');
  const partyLine = ledgerLine('LEDGERENTRIES.LIST', { ledger: party, deemedPositive: true, party: true, amount: -t.grandTotal, inner: bill(h.doc_no, 'New Ref', -t.grandTotal, creditDays) });
  const others = [
    t.cgstAmount ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.mapped('cgst'), deemedPositive: false, amount: t.cgstAmount }) : '',
    t.sgstAmount ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.mapped('sgst'), deemedPositive: false, amount: t.sgstAmount }) : '',
    t.igstAmount ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.mapped('igst'), deemedPositive: false, amount: t.igstAmount }) : '',
    t.extraCharges ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.setting('FREIGHT'), deemedPositive: false, amount: t.extraCharges }) : '',
    // A3: the discount is after tax, a separate negative line before the round-off (ISDEEMEDPOSITIVE stays No, as on every sale line).
    t.discountAmount ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.setting('DISCOUNT'), deemedPositive: false, amount: -t.discountAmount }) : '',
    t.roundOff ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.mapped('roundOff'), deemedPositive: false, amount: t.roundOff }) : '',
  ].join('');
  return b.done({
    xml: `${OPENING_TAG(action, type, INVOICE_VIEW, h.doc_id, date, header)}${ewb}${items}${partyLine}${others}</VOUCHER>`,
    voucherType: type, docNo: h.doc_no, docDate: date, party, remoteId: h.doc_id,
    seriesKey, seriesFy: d.document?.fy ?? seriesFyOf(h.doc_no), seriesNo: d.document?.series_no ?? seriesNumber(h.doc_no), parents: [],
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
  let bills: { ref: string; amount: number }[];
  if (d.allocations.length) bills = d.allocations.map((a) => ({ ref: a.ref, amount: a.amount }));
  else if (h.order_id) {
    // The counter mints the receipt before the invoice (plan section 3): its bill cannot be named yet, so it waits
    if (!order || !order.ready || !order.doc_no) throw new TallyWait(`Waits for the invoice of ${order?.order_no ?? h.order_id}`);
    bills = [{ ref: order.doc_no, amount: h.total }];
  } else throw new TallyProblem('BUILD_FAILED', `${h.doc_no} settles no bill.`);
  const total = round2(d.tenders.reduce((s, x) => s + x.amount, 0));
  if (!near(total, h.total) || !near(total, round2(bills.reduce((s, x) => s + x.amount, 0)))) throw new TallyProblem('AMOUNT_MISMATCH', `${h.doc_no}: tenders, total and bills disagree.`);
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
  // D-N1 (S1 3.1): a receipt goes with the app's RCT number, as a sale does, so Tally and the app show one number. Whether the
  // receipt type keeps it is the voucher-type check's (P4 4.8): a type that numbers by itself is warned of, or held with HOLD
  if (!h.doc_no) throw new TallyProblem('BUILD_FAILED', 'The receipt has no number yet.');
  const header = tag('VOUCHERNUMBER', h.doc_no) + tag('PARTYLEDGERNAME', party) + narration(h.doc_id, h.doc_no);
  const parents = new Set<string>();
  const labels: Record<string, string> = {};
  if (order) {
    parents.add(refOf('SALES', order.doc_id));
    labels[refOf('SALES', order.doc_id)] = `the invoice of ${order.order_no ?? order.doc_id}`;
  }
  for (const a of d.allocations) {
    if (a.bill_order_id && !a.bill_opening) {
      parents.add(refOf('SALES', a.bill_order_id));
      labels[refOf('SALES', a.bill_order_id)] ??= a.ref;
    }
  }
  const type = book.mapping.voucherTypes.receipt;
  return b.done({
    xml: `${OPENING_TAG(action, type, ACCOUNTING_VIEW, h.doc_id, date, header)}${partyLine}${money}</VOUCHER>`,
    voucherType: type, docNo: h.doc_no, docDate: date, party, remoteId: h.doc_id, seriesKey: null, seriesFy: null, seriesNo: null, parents: [...parents], parentLabels: labels,
  });
}

// ---------------------------------------------------------------------------
// Supplier bills and payments
// ---------------------------------------------------------------------------

const sortedGodowns = (book: Book) => [...book.godowns.values()].sort((a, b) => (a.code ?? a.name).localeCompare(b.code ?? b.name));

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
  const rows = d.split.filter((r) => r.line_id === l.line_id && r.accepted_qty > 0).sort((a, b) => new Date(a.grn_created_at).getTime() - new Date(b.grn_created_at).getTime());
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
    if (!near(t[k], stored)) throw new TallyProblem('AMOUNT_MISMATCH', `${h.doc_no}: ${k} ${stored} differs from the recomputed ${t[k]}.`);
  }
  // The supplier's total wins: round-off = total − (taxable + tax), whatever its size.
  const roundOff = round2(h.grand_total - (t.subtotal + t.cgstAmount + t.sgstAmount + t.igstAmount));
  if (!near(roundOff, h.round_off)) throw new TallyProblem('AMOUNT_MISMATCH', `${h.doc_no}: round-off ${h.round_off} differs from ${roundOff}.`);
  const state = stateName(s.state_code) ?? 'Kerala';
  const header =
    tag('REFERENCE', h.supplier_bill_no) + tag('REFERENCEDATE', tallyDate(h.bill_date)) + tag('PARTYLEDGERNAME', party) + tag('PARTYNAME', party) + tag('PARTYGSTIN', s.gstin) +
    tag('GSTREGISTRATIONTYPE', s.gstin ? 'Regular' : 'Unregistered/Consumer') + tag('STATENAME', state) + tag('COUNTRYOFRESIDENCE', 'India') + tag('PLACEOFSUPPLY', stateName(book.settings.companyStateCode) ?? 'Kerala') +
    tag('VCHENTRYMODE', 'Item Invoice') + '<ISINVOICE>Yes</ISINVOICE>' + narration(h.doc_id, h.doc_no);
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
  const type = m.voucherTypes.purchase;
  return b.done({
    xml: `${OPENING_TAG(action, type, INVOICE_VIEW, h.doc_id, h.bill_date, header)}${items}${partyLine}${others}</VOUCHER>`,
    voucherType: type, docNo: h.doc_no, docDate: h.bill_date, party, remoteId: h.doc_id, seriesKey: null, seriesFy: null, seriesNo: null, parents: [],
  });
}

export function supplierPaymentVoucher(book: Book, d: SupplierPaymentDoc, action: TallyAction = 'CREATE'): BuiltVoucher {
  const b = new Build(book);
  const { h } = d;
  const s = b.supplier(h.supplier_id);
  const party = b.supplierLedger(s);
  const date = dateOf(h.at);
  if (!near(h.amount, round2(d.allocations.reduce((x, a) => x + a.amount, 0)))) throw new TallyProblem('AMOUNT_MISMATCH', `${h.doc_no}: allocations do not add up to the amount.`);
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
  const header = tag('PARTYLEDGERNAME', party) + narration(h.doc_id, h.doc_no);
  const labels: Record<string, string> = {};
  const parents = d.allocations
    .filter((a) => a.bill_status !== 'OPENING')
    .map((a) => {
      labels[refOf('PURCHASE', a.bill_id)] = billName(a);
      return refOf('PURCHASE', a.bill_id);
    });
  const type = book.mapping.voucherTypes.payment;
  return b.done({
    xml: `${OPENING_TAG(action, type, ACCOUNTING_VIEW, h.doc_id, date, header)}${partyLine}${money}</VOUCHER>`,
    voucherType: type, docNo: h.doc_no, docDate: date, party, remoteId: h.doc_id, seriesKey: null, seriesFy: null, seriesNo: null, parents: [...new Set(parents)], parentLabels: labels,
  });
}

// ---------------------------------------------------------------------------
// Credit notes (Tally: Credit Note, Item Invoice view, in series CTL/CN-n or FS/CN-n)
// ---------------------------------------------------------------------------

/**
 * Item lines to GST SALES as on an invoice, mirrored: party credited, items and tax debited. Bills: Agst Ref per invoice
 * settled, netted per bill (issue, set-off and reversal rows; a bill at zero is left out), New Ref named after the note for
 * anything left on account.
 *
 * Returned goods: the note goes when issued with its BILLEDQTY and an ACTUALQTY of zero (Tally moves stock on the actual
 * quantity), and the sign-off sends an alteration with what really came back, to the stock item it went back to. Good and
 * damaged both count: Tally has no quarantine. Goods not received never enter stock.
 */
export function creditNoteVoucher(book: Book, d: CreditNoteDoc, action: TallyAction = 'CREATE'): BuiltVoucher {
  const b = new Build(book);
  const { h, order } = d;
  const m = book.mapping;
  if (!h.doc_no || !h.at) throw new TallyProblem('BUILD_FAILED', 'The credit note has no number yet.');
  const c = b.customer(h.customer_id);
  const party = b.customerLedger(c);
  const date = dateOf(h.at);
  const type = m.voucherTypes.creditNote;
  const lines = d.lines.map(storedLine);
  const t = orderTotals(lines, 0, h.discount_amount ?? 0);
  if (!near(t.grandTotal, h.total) || !near(t.roundOff, h.round_off)) throw new TallyProblem('AMOUNT_MISMATCH', `${h.doc_no}: the total does not match the app's arithmetic.`);
  const state = stateName(c.state_code) ?? 'Kerala';
  const label = levelLabel(book, order?.price_level ?? c.default_price_level);
  const reason = h.reason === 'OTHER' && h.note ? h.note : h.reason;
  const header =
    tag('VOUCHERNUMBER', h.doc_no) + tag('REFERENCE', h.invoice_no ?? h.doc_no) + tag('REFERENCEDATE', tallyDate(order?.at ? order.invoice_date ?? dateOf(order.at) : date)) +
    tag('PARTYLEDGERNAME', party) + tag('PARTYNAME', party) + tag('BASICBUYERNAME', c.name) + tag('BASICBASEPARTYNAME', party) + tag('PARTYMAILINGNAME', c.name) + tag('PARTYGSTIN', c.gstin) +
    tag('GSTREGISTRATIONTYPE', c.gstin ? 'Regular' : 'Unregistered/Consumer') + tag('STATENAME', state) + tag('COUNTRYOFRESIDENCE', 'India') + tag('PLACEOFSUPPLY', state) + tag('PARTYPINCODE', c.pincode) +
    irnTags(book, d.document) +
    tag('VCHENTRYMODE', 'Item Invoice') + '<ISINVOICE>Yes</ISINVOICE>' + narration(h.doc_id, reason) + udf(m, label);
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
  // One Agst Ref per bill: issue, set-off and reversal rows netted (README decision 4)
  const perBill = new Map<string, { ref: string; amount: number }>();
  for (const a of d.allocations) {
    const key = a.bill_id ?? a.ref;
    const cur = perBill.get(key) ?? { ref: a.ref, amount: 0 };
    cur.amount = round2(cur.amount + a.amount);
    perBill.set(key, cur);
  }
  const bills = [...perBill.values()].filter((x) => !near(x.amount, 0)).map((x) => bill(x.ref, 'Agst Ref', x.amount));
  const left = h.refund_cash ? h.total : h.on_account;
  if (left > 0) bills.push(bill(h.doc_no, 'New Ref', left));
  const partyLine = ledgerLine('LEDGERENTRIES.LIST', { ledger: party, deemedPositive: false, party: true, amount: h.total, inner: bills.join('') });
  const others = [
    t.cgstAmount ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.mapped('cgst'), deemedPositive: true, amount: -t.cgstAmount }) : '',
    t.sgstAmount ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.mapped('sgst'), deemedPositive: true, amount: -t.sgstAmount }) : '',
    t.igstAmount ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.mapped('igst'), deemedPositive: true, amount: -t.igstAmount }) : '',
    t.discountAmount ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.setting('DISCOUNT'), deemedPositive: true, amount: t.discountAmount }) : '',
    t.roundOff ? ledgerLine('LEDGERENTRIES.LIST', { ledger: b.mapped('roundOff'), deemedPositive: true, amount: -t.roundOff }) : '',
  ].join('');
  const parents = new Set<string>();
  const labels: Record<string, string> = {};
  if (h.order_id) {
    parents.add(refOf('SALES', h.order_id));
    labels[refOf('SALES', h.order_id)] = h.invoice_no ?? `the invoice of ${order?.order_no ?? h.order_id}`;
  }
  for (const a of d.allocations) {
    if (a.bill_order_id) {
      parents.add(refOf('SALES', a.bill_order_id));
      labels[refOf('SALES', a.bill_order_id)] ??= a.ref;
    }
  }
  // In the CN series only on this company's own prefix: the view's series_no reads the digits of any number (a note brought in from
  // a type of Tally's own keeps Tally's number), so it is not taken on its own
  const own = onCreditNoteSeries(book.companyId, h.doc_no);
  return b.done({
    xml: `${OPENING_TAG(action, type, INVOICE_VIEW, h.doc_id, date, header)}${items}${partyLine}${others}</VOUCHER>`,
    voucherType: type, docNo: h.doc_no, docDate: date, party, remoteId: h.doc_id,
    seriesKey: own ? CREDIT_NOTE_SERIES : null, seriesFy: own ? (own.fy ?? h.fy ?? seriesFyOf(h.doc_no)) : null, seriesNo: own ? own.value : null, parents: [...parents], parentLabels: labels,
  });
}

/** Cash paid back on a credit note: Payment, Dr the customer Agst Ref the note, Cr office cash. Its reference is the note's id + `-R`. */
export function refundVoucher(book: Book, h: RefundRow, action: TallyAction = 'CREATE'): BuiltVoucher {
  const b = new Build(book);
  if (!h.cn_no) throw new TallyProblem('BUILD_FAILED', 'The credit note has no number yet.');
  const c = b.customer(h.customer_id);
  const party = b.customerLedger(c);
  const date = dateOf(h.at);
  const cash = b.setting('OFFICE_CASH');
  const ref = `${h.doc_id}-R`;
  const body =
    ledgerLine('ALLLEDGERENTRIES.LIST', { ledger: party, deemedPositive: true, party: true, amount: -h.cash_refunded, inner: bill(h.cn_no, 'Agst Ref', -h.cash_refunded) }) +
    ledgerLine('ALLLEDGERENTRIES.LIST', { ledger: cash, deemedPositive: false, party: true, amount: h.cash_refunded });
  const type = book.mapping.voucherTypes.payment;
  return b.done({
    xml: `${OPENING_TAG(action, type, ACCOUNTING_VIEW, ref, date, tag('PARTYLEDGERNAME', party) + narration(ref, `Refund on ${h.cn_no}`))}${body}</VOUCHER>`,
    voucherType: type, docNo: `${h.cn_no} refund`, docDate: date, party, remoteId: ref, seriesKey: null, seriesFy: null, seriesNo: null,
    parents: [refOf('CREDIT_NOTE', h.doc_id)], parentLabels: { [refOf('CREDIT_NOTE', h.doc_id)]: h.cn_no },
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
  return b.done({
    xml: `${OPENING_TAG(action, type, ACCOUNTING_VIEW, v.doc_id, date, tag('PARTYLEDGERNAME', cr) + narration(v.doc_id, v.doc_no))}${body}</VOUCHER>`,
    voucherType: type, docNo: v.doc_no, docDate: date, party: dr, remoteId: v.doc_id, seriesKey: null, seriesFy: null, seriesNo: null, parents: [],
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
  return b.done({
    xml: `${OPENING_TAG(action, type, ACCOUNTING_VIEW, v.doc_id, date, tag('PARTYLEDGERNAME', cr) + narration(v.doc_id, `${v.doc_no} ${v.paid_to ?? ''}`.trim()))}${body}</VOUCHER>`,
    voucherType: type, docNo: v.doc_no, docDate: date, party: dr, remoteId: v.doc_id, seriesKey: null, seriesFy: null, seriesNo: null, parents: [],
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
  return b.done({
    xml: `${OPENING_TAG(action, type, ACCOUNTING_VIEW, v.doc_id, date, tag('PARTYLEDGERNAME', cr) + narration(v.doc_id, `${v.doc_no}${v.reference ? ` ${v.reference}` : ''}`))}${body}</VOUCHER>`,
    voucherType: type, docNo: v.doc_no, docDate: date, party: null, remoteId: v.doc_id, seriesKey: null, seriesFy: null, seriesNo: null, parents: [],
  });
}

// ---------------------------------------------------------------------------
// Stock Journal: transfers, adjustments (picking shortages, stock counts, by hand), write-offs. Values are at cost.
// ---------------------------------------------------------------------------

interface StockMove { stockItem: string; item: ItemRow; qty: number; value: number }

function stockJournal(b: Build, action: TallyAction, ref: string, date: string, text: string, outs: StockMove[], ins: StockMove[], destination: string | null) {
  const m = b.m;
  const type = m.voucherTypes.stockJournal;
  const line = (list: string, x: StockMove, inward: boolean) => {
    const value = round2(x.value);
    const q = b.qty(x.qty, x.item);
    return inventoryLine(list, { stockItem: x.stockItem, godown: m.godown, batch: m.batch, actual: q, billed: q, rate: b.rate(x.qty ? value / x.qty : 0, x.item), amount: inward ? -value : value, deemedPositive: inward });
  };
  const header = tag('VCHENTRYMODE', 'Use for Stock Journal') + tag('DESTINATIONGODOWN', destination) + narration(ref, text);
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
  const j = stockJournal(b, action, h.doc_id, date, h.doc_no, outs, ins, book.mapping.godown);
  return b.done({ xml: j.xml, voucherType: j.type, docNo: h.doc_no, docDate: date, party: null, remoteId: h.doc_id, seriesKey: null, seriesFy: null, seriesNo: null, parents: [] });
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
  const j = stockJournal(b, action, h.doc_id, date, `${h.doc_no} ${h.reason ?? ''}`.trim(), outs, ins, null);
  return b.done({ xml: j.xml, voucherType: j.type, docNo: h.doc_no, docDate: date, party: null, remoteId: h.doc_id, seriesKey: null, seriesFy: null, seriesNo: null, parents: [] });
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

function stockItemMaster(b: Build, name: string, group: string, it: ItemRow, action: TallyAction) {
  const unit = b.unit(it).name;
  const half = (it.gst_rate / 2).toFixed(2).replace(/\.00$/, '');
  const rates = [['CGST', half], ['SGST/UTGST', half], ['IGST', String(it.gst_rate)], ['Cess', '0'], ['State Cess', '0']]
    .map(([hd, r]) => `<RATEDETAILS.LIST>${tag('GSTRATEDUTYHEAD', hd)}${tag('GSTRATEVALUATIONTYPE', 'Based on Value')}${tag('GSTRATE', r)}</RATEDETAILS.LIST>`)
    .join('');
  return (
    `<STOCKITEM NAME="${esc(name)}" ACTION="${verb(action)}">${tag('PARENT', group)}${tag('CATEGORY', it.category && it.category !== 'Not Applicable' ? it.category : null)}${tag('GSTAPPLICABLE', 'Applicable')}${tag('GSTTYPEOFSUPPLY', 'Goods')}${tag('BASEUNITS', unit)}${tag('COSTINGMETHOD', 'Avg. Cost')}` +
    `<GSTDETAILS.LIST>${tag('APPLICABLEFROM', '20250401')}${tag('SRCOFGSTDETAILS', 'Specify Details Here')}${tag('TAXABILITY', it.gst_rate ? 'Taxable' : 'Nil Rated')}<STATEWISEDETAILS.LIST>${tag('STATENAME', 'Any')}${rates}</STATEWISEDETAILS.LIST></GSTDETAILS.LIST>` +
    `<HSNDETAILS.LIST>${tag('APPLICABLEFROM', '20250401')}${tag('SRCOFHSNDETAILS', 'Specify Details Here')}${tag('HSNCODE', it.hsn_code)}</HSNDETAILS.LIST>${langName(name)}</STOCKITEM>`
  );
}

export function itemMaster(book: Book, it: ItemRow, action: TallyAction = 'CREATE'): BuiltVoucher {
  const b = new Build(book);
  const name = b.n.itemMasterName(it);
  if (!name) throw new TallyProblem('NO_TALLY_NAME', `Item ${it.name} has no Tally name.`, { kind: it.wm_link === 'WM_ONLY' ? 'WM_ITEM' : 'ITEM', id: it.item_id, name: it.name });
  const group = it.wm_link === 'WM_ONLY' ? book.mapping.wmStockGroup : it.brand ?? 'Primary';
  return masterBuilt(b, stockItemMaster(b, name, group, it, action), name, null);
}

/** The World Market twin of a product: same unit, HSN and GST rate as the main item, in the WM stock group (spelled as in Tally). */
export function wmItemMaster(book: Book, it: ItemRow, action: TallyAction = 'CREATE'): BuiltVoucher {
  const b = new Build(book);
  const name = b.n.wmItem(it);
  if (!name) throw new TallyProblem('NO_TALLY_NAME', `Item ${it.name} has no World Market name.`, { kind: 'WM_ITEM', id: it.item_id, name: it.name });
  return masterBuilt(b, stockItemMaster(b, name, book.mapping.wmStockGroup, it, action), name, null);
}

/** The frozen payload of one document action. Null: it needs no voucher (Tally cannot see it). */
export function buildFor(book: Book, d: AnyDoc, action: TallyAction): BuiltVoucher | null {
  switch (d.kind) {
    case 'SALES': return salesVoucher(book, d.doc, action);
    case 'RECEIPT': return receiptVoucher(book, d.doc, action);
    case 'PURCHASE': return purchaseVoucher(book, d.doc, action);
    case 'SUPPLIER_PAYMENT': return supplierPaymentVoucher(book, d.doc, action);
    case 'CREDIT_NOTE': return creditNoteVoucher(book, d.doc, action);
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
 * Pre-flight against Tally's master list (TallyMasterName), once the agent has uploaded it: a name Tally does not hold, and
 * that no master job will make, sends the job to a person. Until the list exists this checks nothing.
 */
export function checkNamesInTally(
  names: UsedName[],
  known: { ledgers: Set<string>; items: Set<string> },
  hasMasterJob: (ref: string) => boolean,
): TallyProblem | null {
  for (const u of names) {
    const list = u.type === 'LEDGER' ? known.ledgers : known.items;
    if (!list.size || list.has(u.name)) continue;
    if (u.masterRef && hasMasterJob(u.masterRef)) continue;
    // A bank's ERP name can hold its account number: masked in the text
    const shown = u.subject?.kind === 'BANK' ? maskBank(u.name) : u.name;
    return new TallyProblem('NO_TALLY_NAME', `Tally has no ${u.type === 'LEDGER' ? 'ledger' : 'stock item'} named "${shown}".`, u.subject);
  }
  return null;
}
