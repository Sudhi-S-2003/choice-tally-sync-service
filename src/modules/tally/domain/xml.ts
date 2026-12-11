// Tally's XML, written and read: ported from the demo's services/tally/xml.ts. The writing helpers and the envelope follow
// the research toolkit; the reader is a small, dependency-free one, enough to read our own vouchers back, Tally's replies and
// the connector's exports. Pure: no I/O.
import { round2 } from './calc';

export interface ParsedLedgerLine {
  ledger: string;
  amount: number;
  party: boolean;
  bills: { name: string; type: string; amount: number }[];
}

export interface ParsedStockLine {
  item: string;
  /** Stock coming in is positive, stock leaving is negative. */
  qty: number;
  unit: string;
  /** The line's AMOUNT in Tally's sign. */
  amount: number;
  /** The ledger of its accounting allocation (sales and purchases), which carries the same amount. */
  ledger: string | null;
  /** The rate per unit as written, its decimals kept; absent when the line has none. Shown, never compared. */
  rate?: string;
}

/**
 * What the law numbers on a voucher: its IRN and its e-way bill. A field is there when the XML carries its element at all: null when
 * that element is empty, left out when the XML does not have it (a limited fetch), and then nothing is said of it. The element names
 * are the ones the payload uses; that TallyPrime keeps and exports them under the same names is NOT PROVED (experiment E28, a copy's
 * e-invoiced sale read by its id with every field, before go-live). Until it is, a read-back that does not carry what was sent is a
 * difference for a person, never a confirmation.
 */
export const STATUTORY_FIELDS = ['irn', 'irnAckNo', 'irnAckDate', 'ewayNo', 'ewayDate', 'ewayVehicle'] as const;
export type StatutoryField = (typeof STATUTORY_FIELDS)[number];
export type Statutory = Partial<Record<StatutoryField, string | null>>;

export interface ParsedVoucher {
  voucherType: string;
  number: string | null;
  date: string;
  party: string | null;
  narration: string | null;
  ledgers: ParsedLedgerLine[];
  stock: ParsedStockLine[];
  statutory?: Statutory;
}

export const esc = (v: string | number) => String(v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;').replace(/'/g, '&apos;');

/** `<NAME>value</NAME>`, or nothing for empty values (Tally treats an empty tag as "clear this field"). */
export const tag = (name: string, value: string | number | null | undefined) => (value === null || value === undefined || value === '' ? '' : `<${name}>${esc(value)}</${name}>`);

/** 2026-10-16 → 20261016. */
export const tallyDate = (iso: string) => iso.replace(/-/g, '');
export const isoDate = (d: string) => (/^\d{8}$/.test(d) ? `${d.slice(0, 4)}-${d.slice(4, 6)}-${d.slice(6, 8)}` : d);
export const amt = (n: number) => n.toFixed(2);

export type ImportReport = 'Vouchers' | 'All Masters';

/** The envelope every request names its company in: without it, data goes to whichever company is active in Tally. */
export function importEnvelope(company: string, report: ImportReport, messages: string) {
  return (
    `<ENVELOPE><HEADER><VERSION>1</VERSION><TALLYREQUEST>Import</TALLYREQUEST><TYPE>Data</TYPE><ID>${report}</ID></HEADER>` +
    `<BODY><DESC><STATICVARIABLES><SVCURRENTCOMPANY>${esc(company)}</SVCURRENTCOMPANY></STATICVARIABLES></DESC>` +
    `<DATA><TALLYMESSAGE xmlns:UDF="TallyUDF">${messages}</TALLYMESSAGE></DATA></BODY></ENVELOPE>`
  );
}

export interface XmlNode {
  tag: string;
  attrs: Record<string, string>;
  text: string;
  children: XmlNode[];
}

const ENTITIES: Record<string, string> = { amp: '&', lt: '<', gt: '>', quot: '"', apos: "'" };

export const decode = (s: string) =>
  s.replace(/&(#x[0-9a-f]+|#\d+|\w+);/gi, (m, e: string) => {
    if (e[0] === '#') {
      const code = e[1] === 'x' || e[1] === 'X' ? parseInt(e.slice(2), 16) : Number(e.slice(1));
      // Tally writes &#4; ("not set") and other control characters that XML 1.0 forbids: drop them.
      if (code < 32 && code !== 9 && code !== 10 && code !== 13) return '';
      // Half a surrogate pair, or no character at all: PostgreSQL keeps neither
      return !(code <= 0x10ffff) || (code >= 0xd800 && code <= 0xdfff) ? '�' : String.fromCodePoint(code);
    }
    return ENTITIES[e] ?? m;
  });

const ATTR = /([\w:.-]+)\s*=\s*"([^"]*)"/g;

/** Parse one XML fragment (a single `<VOUCHER>…</VOUCHER>`, say) into a tree. Not a general parser: no CDATA, no DTD. */
export function parseXml(xml: string): XmlNode {
  const root: XmlNode = { tag: '#root', attrs: {}, text: '', children: [] };
  const stack: XmlNode[] = [root];
  const re = /<(\/?)([\w:.-]+)((?:\s+[\w:.-]+\s*=\s*"[^"]*")*)\s*(\/?)>|<\?[^>]*\?>|<!--[\s\S]*?-->|([^<]+)/g;
  for (const m of xml.matchAll(re)) {
    const [, close, name, attrs, selfClose, text] = m;
    const top = stack[stack.length - 1];
    if (text !== undefined) top.text += decode(text);
    else if (!name) continue;
    else if (close) {
      if (top.tag !== name) throw new Error(`XML: </${name}> closes <${top.tag}>`);
      top.text = top.text.trim();
      stack.pop();
    } else {
      const node: XmlNode = { tag: name, attrs: {}, text: '', children: [] };
      for (const a of (attrs ?? '').matchAll(ATTR)) node.attrs[a[1]] = decode(a[2]);
      top.children.push(node);
      if (!selfClose) stack.push(node);
    }
  }
  if (stack.length !== 1) throw new Error(`XML: <${stack[stack.length - 1].tag}> not closed`);
  return root.children.length === 1 ? root.children[0] : root;
}

export const kids = (n: XmlNode, name: string) => n.children.filter((c) => c.tag === name);
export const val = (n: XmlNode | undefined, name: string) => (n ? n.children.find((c) => c.tag === name)?.text ?? '' : '');
export const filled = (n: XmlNode, name: string) => kids(n, name).filter((c) => c.children.length > 0 || c.text !== '');

/** Every node named `name` anywhere below `n`, depth first. */
export function findAll(n: XmlNode, name: string, out: XmlNode[] = []): XmlNode[] {
  for (const c of n.children) {
    if (c.tag === name) out.push(c);
    else findAll(c, name, out);
  }
  return out;
}

const DEFAULTS = new Set(['', 'No', '0', 'Not Applicable', '-1', '0.00']);

/** Every element path below `n` that carries a non-default value. */
export function filledPaths(n: XmlNode, prefix = '', out = new Set<string>()): Set<string> {
  for (const c of n.children) {
    const p = prefix ? `${prefix}/${c.tag}` : c.tag;
    const before = out.size;
    if (c.children.length) filledPaths(c, p, out);
    if (out.size > before || (!c.children.length && !DEFAULTS.has(c.text.trim()))) out.add(p);
  }
  return out;
}

/** Number in a Tally value: ` 12.500 Kg` → 12.5, `141.00/Kg` → 141, `-1,234.50` → -1234.5. */
export const num = (s: string) => {
  const m = /-?[\d,]*\.?\d+/.exec(s ?? '');
  return m ? Number(m[0].replace(/,/g, '')) : 0;
};

export const LEDGER_LISTS = ['LEDGERENTRIES.LIST', 'ALLLEDGERENTRIES.LIST'];
export const INV_LISTS = ['ALLINVENTORYENTRIES.LIST', 'INVENTORYENTRIESIN.LIST', 'INVENTORYENTRIESOUT.LIST'];

/**
 * A voucher's ledger lines, each once. TallyPrime gives an Invoice-view voucher back with two lists (measured 4 Dec 2026,
 * TALLY-DATA-CHECK section 6c): LEDGERENTRIES.LIST, the lines entered under the items (the party, the taxes, the round-off), and
 * ALLLEDGERENTRIES.LIST, every ledger the voucher moves: those again, and the items' sales or purchase ledger that the stock lines
 * already carry. An Accounting-view voucher comes with ALLLEDGERENTRIES.LIST alone. So the first list is the voucher's when it
 * has lines, as the builders send it; read together, the party and its bills came twice.
 */
export function ledgerNodes(v: XmlNode): XmlNode[] {
  const entered = filled(v, 'LEDGERENTRIES.LIST');
  return entered.length ? entered : filled(v, 'ALLLEDGERENTRIES.LIST');
}

/**
 * A voucher's stock lines, each once. TallyPrime gives a Stock Journal back with its lines twice (measured 8 Dec 2026,
 * TALLY-DATA-CHECK section 6j): INVENTORYENTRIESIN.LIST and INVENTORYENTRIESOUT.LIST as sent, and ALLINVENTORYENTRIES.LIST with
 * the same lines again; read together, every line came twice and the read-back saw a change that was not there. So the in and
 * out lists are the voucher's when they have lines; else ALLINVENTORYENTRIES.LIST (a sale, a purchase, a credit note).
 */
export function stockNodes(v: XmlNode): XmlNode[] {
  const inOut = [...filled(v, 'INVENTORYENTRIESIN.LIST'), ...filled(v, 'INVENTORYENTRIESOUT.LIST')];
  return inOut.length ? inOut : filled(v, 'ALLINVENTORYENTRIES.LIST');
}

/** Σ ledger lines + Σ accounting allocations: 0 for every voucher Tally accepts (mapping §3's sign rule). */
export function voucherBalance(v: XmlNode) {
  let s = 0;
  for (const l of ledgerNodes(v)) s += num(val(l, 'AMOUNT'));
  for (const i of stockNodes(v)) for (const a of filled(i, 'ACCOUNTINGALLOCATIONS.LIST')) s += num(val(a, 'AMOUNT'));
  return round2(s) || 0;
}

/** The IRN and the e-way bill as far as a voucher's XML carries them. */
function statutoryOf(v: XmlNode): Statutory | undefined {
  const out: Statutory = {};
  const has = (n: XmlNode, name: string) => n.children.some((c) => c.tag === name);
  const text = (n: XmlNode, name: string) => val(n, name).trim() || null;
  const date = (s: string | null) => (s ? isoDate(s) : null);
  if (has(v, 'IRN')) out.irn = text(v, 'IRN');
  if (has(v, 'IRNACKNO')) out.irnAckNo = text(v, 'IRNACKNO');
  if (has(v, 'IRNACKDATE')) out.irnAckDate = date(text(v, 'IRNACKDATE'));
  if (has(v, 'EWAYBILLDETAILS.LIST')) {
    const e = filled(v, 'EWAYBILLDETAILS.LIST')[0];
    const t = e ? filled(e, 'TRANSPORTDETAILS.LIST')[0] : undefined;
    if (!e || has(e, 'BILLNUMBER')) out.ewayNo = e ? text(e, 'BILLNUMBER') : null;
    if (!e || has(e, 'BILLDATE')) out.ewayDate = e ? date(text(e, 'BILLDATE')) : null;
    if (!e || (t && has(t, 'VEHICLENUMBER'))) out.ewayVehicle = t ? text(t, 'VEHICLENUMBER')?.replace(/\s+/g, '').toUpperCase() ?? null : null;
  }
  return Object.keys(out).length ? out : undefined;
}

/** A voucher node as the console shows it and the read-back compares it. */
export function parseVoucherNode(v: XmlNode): ParsedVoucher {
  const ledgers: ParsedLedgerLine[] = ledgerNodes(v).map((l) => ({
    ledger: val(l, 'LEDGERNAME'),
    amount: num(val(l, 'AMOUNT')),
    party: val(l, 'ISPARTYLEDGER') === 'Yes',
    bills: filled(l, 'BILLALLOCATIONS.LIST').map((b) => ({ name: val(b, 'NAME'), type: val(b, 'BILLTYPE'), amount: num(val(b, 'AMOUNT')) })),
  }));
  const stock: ParsedStockLine[] = stockNodes(v).map((i) => {
    const m = /(-?[\d.]+)\s+(\S+)/.exec(val(i, 'ACTUALQTY'));
    const qty = m ? Number(m[1]) : 0;
    // On a sale and a Stock Journal's out list stock leaves; a purchase, a credit note and the in list bring it in.
    const inward = val(i, 'ISDEEMEDPOSITIVE') === 'Yes';
    const rate = /[\d,]*\.?\d+/.exec(val(i, 'RATE'))?.[0].replace(/,/g, '');
    return {
      item: val(i, 'STOCKITEMNAME'),
      qty: inward ? qty : -qty,
      unit: m?.[2] ?? /(\S+)$/.exec(val(i, 'BILLEDQTY'))?.[1] ?? '',
      amount: num(val(i, 'AMOUNT')),
      ledger: val(filled(i, 'ACCOUNTINGALLOCATIONS.LIST')[0], 'LEDGERNAME') || null,
      ...(rate ? { rate } : {}),
    };
  });
  const statutory = statutoryOf(v);
  return {
    voucherType: v.attrs.VCHTYPE ?? val(v, 'VOUCHERTYPENAME'),
    number: val(v, 'VOUCHERNUMBER') || null,
    date: isoDate(val(v, 'DATE')),
    party: val(v, 'PARTYLEDGERNAME') || null,
    narration: val(v, 'NARRATION') || null,
    ledgers,
    stock,
    ...(statutory ? { statutory } : {}),
  };
}

/** A voucher as the console shows it and the nightly check counts it. */
export function parseVoucher(xml: string): ParsedVoucher {
  return parseVoucherNode(parseXml(xml));
}

/** Ledger-side value of a voucher: the party line's amount, or the larger side of an accounting voucher, or stock value. */
export function voucherTotal(p: ParsedVoucher) {
  const party = p.ledgers.filter((l) => l.party);
  const debit = round2(p.ledgers.filter((l) => l.amount < 0).reduce((s, l) => s - l.amount, 0));
  if (p.ledgers.length) return p.stock.some((s) => s.ledger) && party.length ? round2(Math.abs(party[0].amount)) : debit;
  return round2(p.stock.filter((s) => s.amount > 0).reduce((s, l) => s + l.amount, 0) || p.stock.reduce((s, l) => s + Math.abs(l.amount), 0));
}

/**
 * Comparison key: order of lines does not matter, narration does not count, nor do the capitals of a voucher type, ledger or item
 * (Tally ignores case, and answers with its own spelling of a name sent before its list was read). An "On Account" allocation does not count either:
 * it ties the amount to no bill, as a line with no allocation does, and TallyPrime adds one of the line's whole amount to a
 * bill-wise ledger line sent without any (measured 8 Dec 2026, TALLY-DATA-CHECK section 6j: a credit note's discount line, so the
 * read-back saw a change that was not there). The line's amount and every named bill are still compared.
 * A named bill counts by its name and amount, whether "Agst Ref" or "New Ref": TallyPrime keeps an Agst Ref only to a bill that comes
 * before the voucher in its own order (date, then entry) and turns one to a later bill into a New Ref of the same name, which it nets
 * into that bill all the same (measured 18 Dec 2026, M-11: a credit note made at 2:17 pm set against a sale made at 3 pm; the bill's
 * opening is the note's credit, its closing the sale less both). Which of the two Tally kept is its order, not a change.
 */
export function voucherKey(p: ParsedVoucher) {
  const billType = (t: string) => (/^(agst|new) ref$/.test(t.trim().toLowerCase()) ? 'ref' : t.trim().toLowerCase());
  const bills = (b: ParsedLedgerLine['bills']) => [...b].filter((x) => billType(x.type) !== 'on account').map((x) => `${billType(x.type)}|${x.name}|${round2(x.amount)}`).sort();
  return JSON.stringify({
    t: p.voucherType.toLowerCase(),
    n: p.number,
    d: p.date,
    l: [...p.ledgers].map((l) => [l.ledger.toLowerCase(), round2(l.amount), bills(l.bills)]).sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b))),
    s: [...p.stock].map((s) => [s.item.toLowerCase(), s.qty, round2(s.amount)]).sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b))),
  });
}

/** The voucher as plain debit and credit lines: what the job view shows above the XML. */
export function plainLines(p: ParsedVoucher) {
  const rows: { label: string; detail: string | null; debit: number | null; credit: number | null }[] = [];
  for (const s of p.stock) {
    if (s.ledger) continue;
    rows.push({ label: s.item, detail: `${s.qty > 0 ? 'in' : 'out'} ${Math.abs(s.qty)} ${s.unit}${s.rate ? ` at ${s.rate}` : ''}`, debit: s.amount < 0 ? -s.amount : null, credit: s.amount > 0 ? s.amount : null });
  }
  for (const s of p.stock) {
    if (!s.ledger) continue;
    rows.push({ label: `${s.ledger} · ${s.item}`, detail: `${Math.abs(s.qty)} ${s.unit}${s.rate ? ` at ${s.rate}` : ''}`, debit: s.amount < 0 ? -s.amount : null, credit: s.amount > 0 ? s.amount : null });
  }
  for (const l of p.ledgers) {
    rows.push({ label: l.ledger, detail: l.bills.map((b) => `${b.type} ${b.name}`).join(', ') || null, debit: l.amount < 0 ? -l.amount : null, credit: l.amount > 0 ? l.amount : null });
  }
  return rows;
}
