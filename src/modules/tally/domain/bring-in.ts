// Stage 3: bringing an entry made only in Tally into the ERP (docs/architecture/tally-bring-in-contract.md; demo
// services/tally/bringIn.ts). This file is pure: it classifies the Tally voucher by its type with the company's mapping,
// resolves names through a lookup it is given, refuses in the demo's words, and returns the owner steps in order (stock first,
// money last). It calls nobody: bring-in.service.ts runs the steps, every one with dryRun first.
import { round2, round3, round4 } from './calc';
import type { MappingData, TallyJobKind } from './types';
import type { ParsedLedgerLine, ParsedStockLine, ParsedVoucher } from './xml';

/** The plain-words reason an entry cannot come in by itself (demo BringInRefused). Nothing was created. */
export class BringInRefused extends Error {}
const refuse = (reason: string): never => {
  throw new BringInRefused(reason);
};

/** The owner services a step can go to. Their base URLs come from config (owner-commands.client.ts). */
export type BringInOwner = 'order' | 'customer' | 'inventory' | 'procurement';

/** One owner call. `body` is the kind-specific part; dryRun, sourceRequestId and tallyOrigin are added when it is sent. */
export interface BringInStep {
  /** Part of the sourceRequestId: tally-bring-in:<differenceId>:<step>. */
  step: string;
  owner: BringInOwner;
  path: string;
  body: Record<string, unknown>;
  /** The owner's undo route for a stock step, used only when a half-done bring-in is resolved with a note. */
  undoPath?: string;
  /** The step that creates the document Tally holds the voucher for: its docNo goes on the difference. */
  main?: boolean;
  /** The body's `ref` is the docNo an earlier step answered with (the cash line of a supplier payment names the payment). */
  refFrom?: string;
}

export interface BringInPlan {
  /** The job kind of the document the main step creates: the scan links that job to the Tally voucher, already SYNCED. */
  kind: TallyJobKind;
  steps: BringInStep[];
}

/** What the planner may ask about names. Every answer comes from the owners' views (bring-in.service.ts). */
export interface BringInLookup {
  /** The office cash and MD ledgers as this company's Tally holds them (v_system_settings and overrides). */
  officeCash: string | null;
  mdCash: string | null;
  customer(ledger: string): Promise<{ id: string; name: string } | null>;
  supplier(ledger: string): Promise<{ id: string; name: string } | null>;
  /** A Tally stock item: a product at a godown. A WM- item is the product's World Market stock. */
  item(stockItem: string): Promise<{ itemId: string; godownId: string; name: string } | null>;
  bank(ledger: string): { id: string; name: string } | null;
  head(ledger: string): { id: string; name: string } | null;
}

export const STOCK_IN_PATH = '/inventory/tally-bring-in/stock-in';

const moneyLines = (p: ParsedVoucher, partyLedger: string | null) => p.ledgers.filter((l) => l.ledger !== partyLedger);
const partyLine = (p: ParsedVoucher, party: string | null): ParsedLedgerLine | undefined => p.ledgers.find((l) => l.ledger === party);

async function customerOf(look: BringInLookup, ledger: string | null) {
  const c = ledger ? await look.customer(ledger) : null;
  return c ?? refuse(`"${ledger ?? 'No party'}" is not a customer in the app. Add the customer first, or resolve this with a note: nothing was created.`);
}
async function supplierOf(look: BringInLookup, ledger: string | null) {
  const s = ledger ? await look.supplier(ledger) : null;
  return s ?? refuse(`"${ledger ?? 'No party'}" is not a supplier in the app. Add the supplier first, or resolve this with a note: nothing was created.`);
}
async function itemOf(look: BringInLookup, stockItem: string) {
  const it = await look.item(stockItem);
  return it ?? refuse(`"${stockItem}" is not a product in the app. Add the product first, or resolve this with a note: nothing was created.`);
}

/** A line's selling rate: the one Tally gives when it makes the line's value; else (a discount, a rate Tally shortened) the value over the quantity, to four decimals. */
function sellingRate(s: ParsedStockLine, qty: number): number {
  const value = round2(Math.abs(s.amount));
  const given = s.rate && (s.rate.split('.')[1]?.length ?? 0) <= 4 ? Number(s.rate) : null;
  return given != null && round2(Math.abs(qty) * given) === value ? given : round4(value / qty);
}

type Channel = 'INSTITUTIONAL' | 'RETAIL' | 'LULU';

async function sale(p: ParsedVoucher, channel: Channel, look: BringInLookup): Promise<BringInPlan> {
  const number = p.number ?? refuse('This sale has no voucher number in Tally.');
  const c = await customerOf(look, p.party);
  // The owner takes at least one line: an empty list would be its validation error (400), not a refusal in words
  if (!p.stock.length) refuse('This sale in Tally has no item lines, so the app has nothing to invoice.');
  const lines = [];
  for (const s of p.stock) {
    const it = await itemOf(look, s.item);
    const qty = round3(Math.abs(s.qty));
    if (!qty) refuse(`${it.name}: this line of the Tally sale has no quantity.`);
    // Tally's own value goes too, so order-sales checks it is quantity × a rate the app can hold (demo bringInSale)
    lines.push({ itemId: it.itemId, godownId: it.godownId, qty, rate: sellingRate(s, qty), value: round2(Math.abs(s.amount)) });
  }
  const tallyTotal = round2(Math.abs(partyLine(p, p.party)?.amount ?? 0));
  return {
    kind: 'SALES',
    steps: [{ step: 'sale', owner: 'order', path: '/orders/tally-bring-in', main: true, body: { customerId: c.id, channel, invoiceNo: number, lines, tallyTotal } }],
  };
}

async function receipt(p: ParsedVoucher, look: BringInLookup): Promise<BringInPlan> {
  const c = await customerOf(look, p.party);
  const line = partyLine(p, p.party);
  if (!line || !line.bills.every((b) => b.type === 'Agst Ref')) refuse('The app has no receipt on account: this one in Tally carries a New Ref. Set it against bills in Tally, or resolve this with a note.');
  // No bill at all is a receipt on account too (every() holds on an empty list): the same words
  if (!line!.bills.length) refuse('The app has no receipt on account: this one in Tally is set against no bill. Set it against bills in Tally, or resolve this with a note.');
  if (!moneyLines(p, p.party).length) refuse('This Receipt in Tally has no cash or bank line, so the app has nothing to receive.');
  const allocations = line!.bills.map((b) => ({ billRef: b.name, amount: round2(b.amount) }));
  const tenders = moneyLines(p, p.party).map((l) => {
    const cash = l.ledger === look.officeCash;
    const bank = cash ? null : look.bank(l.ledger);
    return { mode: cash ? 'CASH' : 'BANK', ...(bank ? { bankId: bank.id } : {}), amount: round2(-l.amount) };
  });
  return { kind: 'RECEIPT', steps: [{ step: 'receipt', owner: 'customer', path: '/receivables/tally-bring-in/receipt', main: true, body: { customerId: c.id, allocations, tenders } }] };
}

/** A Payment debiting a supplier: the payment, then (paid in cash) the office cash line, money last. */
async function supplierPayment(p: ParsedVoucher, party: string, supplier: { id: string; name: string }, look: BringInLookup): Promise<BringInPlan> {
  const line = partyLine(p, party)!;
  const amount = round2(-line.amount);
  if (!line.bills.every((b) => b.type === 'Agst Ref')) refuse('Advance payments to suppliers are not supported yet: this one in Tally carries a New Ref. Resolve this with a note.');
  // Set against no bill is money on account, an advance: the same words, before procurement is asked
  if (!line.bills.length) refuse('Advance payments to suppliers are not supported yet: this one in Tally is set against no bill. Resolve this with a note.');
  const allocations = line.bills.map((b) => ({ billNo: b.name, amount: round2(-b.amount) }));
  const money = moneyLines(p, party)[0];
  const cash = !!money && money.ledger === look.officeCash;
  const bank = !cash && money ? look.bank(money.ledger) : null;
  const steps: BringInStep[] = [
    { step: 'payment', owner: 'procurement', path: '/payables/payments/tally-bring-in', main: true, body: { supplierId: supplier.id, allocations, mode: cash ? 'CASH' : 'BANK', ...(bank ? { bankId: bank.id } : {}), amount } },
  ];
  if (cash) {
    steps.push({ step: 'cash-line', owner: 'customer', path: '/office-cash/tally-bring-in/cash-line', refFrom: 'payment', body: { direction: 'OUT', amount, ref: null, narration: `Payment to ${supplier.name} entered in Tally` } });
  }
  return { kind: 'SUPPLIER_PAYMENT', steps };
}

async function bill(p: ParsedVoucher, masterId: number, look: BringInLookup): Promise<BringInPlan> {
  const s = await supplierOf(look, p.party);
  const party = partyLine(p, p.party);
  const billNo = party?.bills.find((b) => b.type === 'New Ref')?.name ?? `Tally ${masterId}`;
  const lines = [];
  for (const l of p.stock) {
    const it = await itemOf(look, l.item);
    if (l.qty <= 0) refuse(`${it.name}: this line of the Tally purchase has no quantity.`);
    lines.push({ itemId: it.itemId, godownId: it.godownId, qty: round3(l.qty), rate: round2(Math.abs(l.amount) / l.qty) });
  }
  if (!lines.length) refuse('This purchase in Tally has no item lines, so the app has nothing to receive.');
  const tallyTotal = round2(party?.amount ?? 0);
  return {
    kind: 'PURCHASE',
    steps: [
      { step: 'stock-in', owner: 'inventory', path: STOCK_IN_PATH, undoPath: `${STOCK_IN_PATH}/undo`, body: { lines: lines.map(({ itemId, godownId, qty }) => ({ itemId, godownId, qty })), batchHint: `TALLY-${masterId}` } },
      { step: 'bill', owner: 'procurement', path: '/payables/bills/tally-bring-in', main: true, body: { supplierId: s.id, supplierBillNo: billNo, lines, tallyTotal } },
    ],
  };
}

async function creditNote(p: ParsedVoucher, look: BringInLookup): Promise<BringInPlan> {
  const number = p.number ?? refuse('This credit note has no number in Tally.');
  const c = await customerOf(look, p.party);
  const party = partyLine(p, p.party);
  const agst = party?.bills.find((b) => b.type === 'Agst Ref');
  // 0.2.0 D2-52: a note set against no invoice is a note without reference, a financial note with no item lines and no GST: Tally's
  // total, nothing else. Item lines with no invoice are refused in words: goods and GST go back only against their invoice
  if (!agst) {
    if (p.stock.length) refuse('This credit note in Tally has item lines but is set against no invoice. The app takes goods and GST back only against their invoice: set it against the invoice in Tally, or make it a financial note with no items, or resolve this with a note.');
    return {
      kind: 'CREDIT_NOTE',
      steps: [{ step: 'credit-note', owner: 'customer', path: '/receivables/credit-notes/tally-bring-in', main: true, body: { customerId: c.id, cnNo: number, invoiceNo: null, lines: [], tallyTotal: round2(party?.amount ?? 0) } }],
    };
  }
  // A note against an invoice takes at least one line, as the demo ("Add at least one line"): refused in words, not the owner's 400
  if (!p.stock.length) refuse('This credit note in Tally has no item lines. Add at least one line in Tally, or resolve this with a note.');
  const lines = [];
  for (const s of p.stock) {
    const it = await itemOf(look, s.item);
    lines.push({ itemId: it.itemId, qty: round3(s.qty) });
  }
  return {
    kind: 'CREDIT_NOTE',
    steps: [{ step: 'credit-note', owner: 'customer', path: '/receivables/credit-notes/tally-bring-in', main: true, body: { customerId: c.id, cnNo: number, invoiceNo: agst.name, lines, tallyTotal: round2(party?.amount ?? 0) } }],
  };
}

/** A Payment is one of three app documents, told apart by who is debited (demo bringInPayment). */
async function payment(p: ParsedVoucher, look: BringInLookup): Promise<BringInPlan> {
  const cash = look.officeCash;
  const debit = p.ledgers.find((l) => l.amount < 0);
  const credit = p.ledgers.find((l) => l.amount > 0);
  if (!debit || !credit) return refuse('This Payment in Tally does not have one debit and one credit line.');
  const amount = round2(credit.amount);
  const supplier = await look.supplier(debit.ledger);
  if (supplier) return supplierPayment(p, debit.ledger, supplier, look);
  const isCash = credit.ledger === cash;
  if (debit.ledger === look.mdCash) {
    if (!isCash) refuse(`Cash to the MD comes from ${cash} in the app; this one in Tally comes from ${credit.ledger}.`);
    return { kind: 'CASH_TO_MD', steps: [{ step: 'md', owner: 'customer', path: '/office-cash/tally-bring-in/md', main: true, body: { amount } }] };
  }
  const head = look.head(debit.ledger);
  if (head) {
    if (!isCash) refuse(`Petty cash is paid from ${cash} in the app, and bank-paid expenses are not supported yet; this one in Tally comes from ${credit.ledger}.`);
    return { kind: 'PETTY_CASH', steps: [{ step: 'petty', owner: 'customer', path: '/office-cash/tally-bring-in/petty', main: true, body: { headId: head.id, amount } }] };
  }
  return refuse(`The app has no document for a Payment to "${debit.ledger}": it is not a supplier, an expense head or the MD's ledger. Resolve this with a note.`);
}

function contra(p: ParsedVoucher, look: BringInLookup): BringInPlan {
  const cash = look.officeCash;
  const debit = p.ledgers.find((l) => l.amount < 0);
  const credit = p.ledgers.find((l) => l.amount > 0);
  if (!debit || !credit) return refuse('This Contra in Tally does not have one debit and one credit line.');
  const amount = round2(credit.amount);
  const bank = (ledger: string) => look.bank(ledger) ?? refuse(`"${ledger}" is not a bank on this company's list. Add it first, or resolve this with a note.`);
  const type = credit.ledger === cash ? 'DEPOSIT' : debit.ledger === cash ? 'WITHDRAWAL' : 'BANK_TO_BANK';
  const from = type === 'DEPOSIT' ? null : bank(credit.ledger);
  const to = type === 'WITHDRAWAL' ? null : bank(debit.ledger);
  return {
    kind: 'CONTRA',
    steps: [{ step: 'contra', owner: 'customer', path: '/office-cash/tally-bring-in/contra', main: true, body: { type, ...(from ? { fromBankId: from.id } : {}), ...(to ? { toBankId: to.id } : {}), amount } }],
  };
}

/** A Stock Journal is a stock adjustment in the app: negative lines take stock off, positive ones put it in. */
async function stockJournal(p: ParsedVoucher, look: BringInLookup): Promise<BringInPlan> {
  if (!p.stock.length) refuse('This Stock Journal in Tally has no stock lines.');
  const lines = [];
  for (const s of p.stock) {
    const it = await itemOf(look, s.item);
    if (s.qty) lines.push({ itemId: it.itemId, godownId: it.godownId, qty: round3(s.qty) });
  }
  if (!lines.length) refuse('This Stock Journal in Tally has no stock lines.');
  return { kind: 'STOCK_DOC', steps: [{ step: 'stock-journal', owner: 'inventory', path: '/stock-docs/tally-bring-in', main: true, body: { lines } }] };
}

/**
 * The owner steps that bring this Tally voucher in, in order, or BringInRefused with the demo's reason. Every name is resolved
 * here, before any owner is called: an unknown party, product, bank or head refuses at once.
 */
export async function planBringIn(p: ParsedVoucher, masterId: number, m: MappingData, look: BringInLookup): Promise<BringInPlan> {
  const why = noDocumentReason(p.voucherType, m.voucherTypes);
  if (why) refuse(why);
  const what = kindOf(p.voucherType, m.voucherTypes)!;
  switch (what.kind) {
    case 'SALES': return sale(p, what.channel!, look);
    case 'RECEIPT': return receipt(p, look);
    case 'PURCHASE': return bill(p, masterId, look);
    case 'CREDIT_NOTE': return creditNote(p, look);
    case 'PAYMENT': return payment(p, look);
    case 'CONTRA': return contra(p, look);
    case 'STOCK_JOURNAL': return stockJournal(p, look);
  }
}

/** Tally's own voucher types every company has: the root a type of its own is made under. */
const BASE_TYPES: Record<string, TypeKind> = {
  sales: 'SALES', receipt: 'RECEIPT', purchase: 'PURCHASE', 'credit note': 'CREDIT_NOTE', payment: 'PAYMENT', contra: 'CONTRA', 'stock journal': 'STOCK_JOURNAL',
};
type TypeKind = 'SALES' | 'RECEIPT' | 'PURCHASE' | 'CREDIT_NOTE' | 'PAYMENT' | 'CONTRA' | 'STOCK_JOURNAL';
const sameType = (a: string | null | undefined, b: string | null | undefined) => !!a && !!b && a.trim().toLowerCase() === b.trim().toLowerCase();

/**
 * What a voucher is, by its type alone (0.2.0 step 5-6, D2-57): one of the types in this company's Tally mapping, whatever its case,
 * or a type named exactly as one of Tally's own base types (a sale there has no channel, so it is refused in words). A type of Tally's
 * own made under another is no longer told by its parent (D-N7 as built in 0.1.0): on the client's books every sales type, a proforma,
 * the counter sales and a service bill too, sits under the renamed institutional type, and "Credit Note - Purchase" under Credit
 * Note, so following the parent would bring a proforma in as an institutional sale and a purchase return as a customer's note
 * (TALLY-DATA-CHECK 6l). Those stay in Tally, raised as entered only there with the reason (noDocumentReason); mapping them type by
 * type is the next version's (step 6, D2-13).
 */
export function kindOf(type: string, t: MappingData['voucherTypes']): { kind: TypeKind; channel: Channel | null } | null {
  if (sameType(type, t.salesInstitutional)) return { kind: 'SALES', channel: 'INSTITUTIONAL' };
  if (sameType(type, t.salesRetail)) return { kind: 'SALES', channel: 'RETAIL' };
  if (sameType(type, t.salesLulu)) return { kind: 'SALES', channel: 'LULU' };
  const other = ([['RECEIPT', t.receipt], ['PURCHASE', t.purchase], ['CREDIT_NOTE', t.creditNote], ['PAYMENT', t.payment], ['CONTRA', t.contra], ['STOCK_JOURNAL', t.stockJournal]] as const).find(([, n]) => sameType(type, n));
  if (other) return { kind: other[0], channel: null };
  const base = BASE_TYPES[type.trim().toLowerCase()];
  return base ? { kind: base, channel: null } : null;
}

/**
 * Why an entry typed in Tally cannot be brought in by its voucher type alone, in plain words, or null when its type can (0.2.0 step
 * 5-6). Kept on the difference the moment it is raised (refusedReason), so the Tally sync screen says it before anyone clicks, and the
 * same words refuse Bring in. The entry stays in Tally; nothing of it is lost: it is counted as entered only in Tally every night.
 */
export function noDocumentReason(type: string, t: MappingData['voucherTypes']): string | null {
  const what = kindOf(type, t);
  if (!what) return `The app has no document for a "${type}" voucher: 0.2.0 sends and brings in only the voucher types in this company's Tally mapping, so it stays in Tally only. Check it there, then resolve it with a note.`;
  if (what.kind === 'SALES' && !what.channel) return `"${type}" is Tally's own sales type, not one of the app's three, so the app cannot tell whether the sale is institutional, retail or Lulu. It stays in Tally only: resolve it with a note.`;
  return null;
}

/** The idempotency key of one step in its owner: unique per company there, so a repeat returns the first result. */
export const sourceRequestIdOf = (differenceId: string, step: string) => `tally-bring-in:${differenceId}:${step}`;

/** What the difference keeps while and after it is brought in (TallyDifference.bringIn). No amounts are shown from it. */
export interface BringInState {
  /** Tally's version the steps were made from: what the new document is judged by, whatever Tally holds by then. */
  planned?: ParsedVoucher;
  kind: TallyJobKind;
  steps: BringInStep[];
  /** Steps the owner applied, in order, with what it answered. */
  done: { step: string; docId: string | null; docNo: string | null; at: string }[];
  /** Steps sent with dryRun false, answered or not (a lost reply may have applied): an undo covers these too. */
  attempted: string[];
  failedStep: string | null;
  /** Set once a person resolved it with a note and the stock steps were taken back. */
  undone?: string[];
}
