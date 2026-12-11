// Reading the connector's uploads and comparing them with the app: ported from the demo's services/tally/reconcile.ts (the regular
// read, the nightly check, causeFor) with readers for Tally's own exports. Pure: no I/O.
// Exports are read element by element, never as one tree, so a 5 MB part stays small in memory; an element that cannot be
// read is counted and left out, never guessed.
import { addMonths, isRealDate, monthStart } from '../../../common/utils/date.util';
import { financialYearOf } from '../../../common/utils/financial-year.util';
import { round2, round3 } from './calc';
import { ExportedVoucher, exportData, exportedVoucher, exportHead, exportProblem } from './tally-reply';
import type { VoucherNumbering } from './types';
import { parseXml, ParsedVoucher, Statutory, STATUTORY_FIELDS, StatutoryField, val, voucherKey, voucherTotal, XmlNode } from './xml';

/**
 * The first day the night check answers for, never before the sync start. A financial year is checked until the 31 December after
 * it ends: its GST corrections (30 November) and annual return (31 December) are over by then. The day reads still see any change.
 */
export function nightCheckFrom(syncDay: string, today: string): string {
  const yearStart = `${financialYearOf(addMonths(today, -9))}-04-01`;
  return syncDay > yearStart ? syncDay : yearStart;
}

/** Every month from the one `from` falls in to the one `to` falls in, as YYYY-MM; at most 120. Calendar months (date.util). */
export function monthsBetween(from: string, to: string): string[] {
  if (!isRealDate(from) || !isRealDate(to)) return [];
  const out: string[] = [];
  for (let m = monthStart(from); m <= to && out.length < 120; m = addMonths(m, 1)) out.push(m.slice(0, 7));
  return out;
}

/** One element is at most this long; anything bigger is not a voucher or a master. */
const MAX_ELEMENT_CHARS = 2 * 1024 * 1024;
/** At most this many elements are read from one part. */
const MAX_ELEMENTS = 50_000;
/** Names longer than this are not Tally names. */
const MAX_NAME = 250;

const escapeRe = (s: string) => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');

/**
 * Every `<tag …>…</tag>` (or `<tag …/>`) in the XML, outermost only, as its own string. `LEDGER` never matches
 * `LEDGERENTRIES.LIST`. Stops after MAX_ELEMENTS; an element that never closes ends the scan.
 */
export function elements(xml: string, tag: string): { items: string[]; skipped: number; truncated: boolean } {
  const items: string[] = [];
  let skipped = 0;
  const open = new RegExp(`<${escapeRe(tag)}(?=[\\s>/])[^>]*?(/?)>`, 'g');
  const close = `</${tag}>`;
  const anyOpen = new RegExp(`<${escapeRe(tag)}(?=[\\s>/])[^>]*?(/?)>`, 'g');
  let m: RegExpExecArray | null;
  while ((m = open.exec(xml))) {
    if (items.length + skipped >= MAX_ELEMENTS) return { items, skipped, truncated: true };
    const start = m.index;
    if (m[1] === '/') {
      items.push(m[0]);
      continue;
    }
    // Same-named elements inside it (rare) keep the depth
    let depth = 1;
    let pos = open.lastIndex;
    let end = -1;
    while (depth > 0) {
      const c = xml.indexOf(close, pos);
      if (c < 0) break;
      anyOpen.lastIndex = pos;
      const o = anyOpen.exec(xml);
      if (o && o.index < c) {
        if (o[1] !== '/') depth++;
        pos = anyOpen.lastIndex;
        continue;
      }
      depth--;
      pos = c + close.length;
      if (depth === 0) end = pos;
    }
    if (end < 0) {
      skipped++;
      return { items, skipped, truncated: true };
    }
    if (end - start > MAX_ELEMENT_CHARS) skipped++;
    else items.push(xml.slice(start, end));
    open.lastIndex = end;
  }
  return { items, skipped, truncated: false };
}

/** The company an export names, read from what stands before its data, or null. */
export function exportCompany(xml: string): string | null {
  const head = exportHead(xml);
  const m = /<SVCURRENTCOMPANY>([^<]*)<\/SVCURRENTCOMPANY>/.exec(head) ?? /<COMPANYNAME>([^<]*)<\/COMPANYNAME>/.exec(head);
  if (!m) return null;
  try {
    return parseXml(`<X>${m[1]}</X>`).text.trim() || null;
  } catch {
    return m[1].trim() || null;
  }
}

const idOf = (s: string | null | undefined) => {
  const n = Number((s ?? '').trim());
  return Number.isFinite(n) && n > 0 ? n : null;
};

/** Every element of one kind in the export's data, parsed one at a time. */
function each(xml: string, tag: string, fn: (n: XmlNode) => void): { skipped: number; truncated: boolean } {
  const { items, skipped, truncated } = elements(exportData(xml), tag);
  let bad = skipped;
  for (const s of items) {
    try {
      fn(parseXml(s));
    } catch {
      bad++;
    }
  }
  return { skipped: bad, truncated };
}

/** `problem`: why this is no answer at all (an error, a cut-off document); nothing may be concluded from it. */
export interface ReadResult { problem: string | null; company: string | null; skipped: number; truncated: boolean }

/** Every whole voucher of an export: Tally's ids, its reference and marks, and the voucher as compared. */
export function readVouchers(xml: string): ReadResult & { vouchers: ExportedVoucher[] } {
  const vouchers: ExportedVoucher[] = [];
  const r = each(xml, 'VOUCHER', (v) => {
    const voucher = exportedVoucher(v);
    if (!voucher.parsed.voucherType || !isRealDate(voucher.parsed.date)) throw new Error('not a voucher');
    vouchers.push(voucher);
  });
  return { problem: exportProblem(xml), company: exportCompany(xml), vouchers, ...r };
}

/** A light row: what Tally lists of a voucher without its lines (P4 3.3, 3.6.1). */
export interface LightRow {
  masterId: number;
  alterId: number;
  guid: string | null;
  remoteId: string | null;
  voucherType: string;
  number: string | null;
  date: string;
  party: string | null;
  amount: number | null;
  cancelled: boolean;
  optional: boolean;
  postDated: boolean;
}

/** Every light row of a list or a window. A row with no master id, change number, type or date is counted, never guessed. */
export function readLightRows(xml: string): ReadResult & { rows: LightRow[] } {
  const rows: LightRow[] = [];
  const r = each(xml, 'VOUCHER', (v) => {
    const x = exportedVoucher(v);
    if (x.masterId == null || x.alterId == null || !x.parsed.voucherType || !isRealDate(x.parsed.date)) throw new Error('not a row');
    rows.push({
      masterId: x.masterId, alterId: x.alterId, guid: x.guid, remoteId: x.remoteId, voucherType: x.parsed.voucherType, number: x.parsed.number, date: x.parsed.date,
      party: x.parsed.party, amount: x.amount, cancelled: x.cancelled, optional: x.optional, postDated: x.postDated,
    });
  });
  return { problem: exportProblem(xml), company: exportCompany(xml), rows, ...r };
}

/**
 * One number series of a voucher type. `subMethod`: what Tally does to later numbers when a voucher is put in before them or deleted
 * (NUMBERINGSUBMETHOD: "Auto Renumber" renumbers them; a "Retain" setting keeps them, D2-2b). Absent where Tally gave none.
 */
export interface TypeSeries { name: string; method: string; preventDuplicates: boolean; subMethod?: string }
/** `active`: Tally's "Activate this voucher type" (ISACTIVE, 0.2.0 step 5-6); a type that does not say is active, as Tally makes it. */
export interface VoucherTypeEntry { name: string; parent: string | null; series: TypeSeries[]; active: boolean }

/**
 * Voucher types with their number series. The numbering sits inside the series: the type's top level says "Default" for every
 * type (fault F4), so the top level is read only for a type that lists no series. Whether the type is active sits on its top level
 * (read on the local TallyPrime 7.2, 9 Dec 2026: CTL 38 types, 15 not active; FS 34, 14 not active; TALLY-DATA-CHECK 6l).
 */
export function readVoucherTypes(xml: string): ReadResult & { types: VoucherTypeEntry[] } {
  const types: VoucherTypeEntry[] = [];
  const seriesOf = (n: XmlNode): TypeSeries => {
    const sub = val(n, 'NUMBERINGSUBMETHOD').trim();
    return {
      name: val(n, 'NAME') || 'Default',
      method: val(n, 'NUMBERINGMETHOD').trim(),
      preventDuplicates: /^yes$/i.test(val(n, 'PREVENTDUPLICATES').trim()),
      ...(sub ? { subMethod: sub } : {}),
    };
  };
  const r = each(xml, 'VOUCHERTYPE', (n) => {
    const name = n.attrs.NAME ?? val(n, 'NAME');
    if (!name || name.length > MAX_NAME) throw new Error('no name');
    const lists = n.children.filter((c) => /NUMBERSERIES/.test(c.tag) && c.children.length);
    types.push({ name, parent: val(n, 'PARENT') || null, series: lists.length ? lists.map(seriesOf) : [seriesOf(n)], active: !/^no$/i.test(val(n, 'ISACTIVE').trim()) });
  });
  return { problem: exportProblem(xml), company: exportCompany(xml), types, ...r };
}

/**
 * Whether Tally keeps a type's numbers when an earlier voucher is put in or deleted (D2-2b: Multi-user Auto or Automatic with
 * "Retain original voucher number"): its default series' sub-method says Retain. Every type the app sends read "Auto Renumber" in
 * both companies on 9 Dec 2026 (TALLY-DATA-CHECK 6l): the client's accounts team sets it before production; 0.2.0 sends in date order.
 */
export function retainsNumbers(t: Pick<VoucherTypeEntry, 'series'>): boolean {
  return /retain/i.test(defaultSeries(t)?.subMethod ?? '');
}

/**
 * The series a voucher sent without a series name goes in: the type's Default series, else its first. Tally numbers it by that
 * series' method.
 */
export function defaultSeries(t: Pick<VoucherTypeEntry, 'series'>): TypeSeries | null {
  return t.series.find((s) => s.name.trim().toLowerCase() === 'default') ?? t.series[0] ?? null;
}

/**
 * Who numbers a voucher type (0.2.0 step 3, open item 1): ERP where its default series is plain Manual, so Tally takes the number
 * sent, or None, where Tally gives no number at all (CTL's "Credit Note - LULU", TALLY-LINK-FIXES section 3: the app's number is the
 * only one it can have, and unsafeSeries warns); TALLY for every other method (Automatic, Automatic (Manual Override), Multi-user
 * Auto), which gives its own number when none is sent. The builders send VOUCHERNUMBER only for an ERP type (vouchers.ts tallyNumbers).
 */
export function numberingOf(t: Pick<VoucherTypeEntry, 'series'>): VoucherNumbering {
  const method = defaultSeries(t)?.method.trim().toLowerCase();
  return method === 'manual' || method === 'none' ? 'ERP' : 'TALLY';
}

/**
 * Why a number the app sends could be repeated in this type, in words for accounts; null when nothing the app sends is at risk. Since
 * 0.2.0 step 3 the app sends a number only to a Manual type (numberingOf): there Tally keeps it, and refuses a repeat only with
 * Prevent Duplicates on (measured, plan section 4a E6). A type Tally numbers itself gets no number from the app, so it is safe.
 */
export function unsafeSeries(t: Pick<VoucherTypeEntry, 'name' | 'series'>): string | null {
  if (numberingOf(t) !== 'ERP') return null;
  const s = defaultSeries(t)!;
  if (s.method.trim().toLowerCase() === 'none') return `${t.name}, number series ${s.name}: the numbering is None, so Tally gives no number and keeps the app's without checking it. Set the numbering to Automatic so Tally gives the numbers.`;
  return s.preventDuplicates ? null : `${t.name}, number series ${s.name}: the numbering is Manual, so the app's number is sent, and Prevent Duplicates is off, so a number can be used twice. Switch it on, or set the numbering to Automatic so Tally gives the numbers.`;
}

export interface MasterEntry { type: 'LEDGER' | 'GROUP' | 'STOCKITEM' | 'UNIT' | 'VOUCHERTYPE'; name: string; parent: string | null; decimals: number | null; guid?: string | null }

/** Tally's master list: ledgers and their groups, stock items, units (with their decimals) and voucher types, names exactly as held. */
export function readMasterList(xml: string): ReadResult & { masters: MasterEntry[] } {
  const masters: MasterEntry[] = [];
  let skipped = 0;
  let truncated = false;
  for (const type of ['LEDGER', 'GROUP', 'STOCKITEM', 'UNIT', 'VOUCHERTYPE'] as const) {
    const r = each(xml, type, (n) => {
      const name = n.attrs.NAME ?? val(n, 'NAME');
      if (!name || name.length > MAX_NAME) throw new Error('no name');
      const dec = val(n, 'DECIMALPLACES').trim();
      // Tally's own id of the master when the read fetched it (0.2.0 step 5-5): a rename seen by change number removes the old name
      masters.push({ type, name, parent: val(n, 'PARENT') || null, decimals: type === 'UNIT' && /^\d+$/.test(dec) ? Number(dec) : null, guid: val(n, 'GUID').trim() || null });
    });
    skipped += r.skipped;
    truncated ||= r.truncated;
  }
  return { problem: exportProblem(xml), company: exportCompany(xml), masters, skipped, truncated };
}

/** One bill Tally holds open (EXPORT_OPEN_BILLS, 0.2.0 step 4-4): its party ledger, its name, its date when given, what is left of it. */
export interface OpenBillEntry { ledger: string; name: string; billDate: string | null; closing: number }

const MONTHS: Record<string, string> = { jan: '01', feb: '02', mar: '03', apr: '04', may: '05', jun: '06', jul: '07', aug: '08', sep: '09', oct: '10', nov: '11', dec: '12' };

/** A bill's date as Tally writes it, 20250401 or 1-Apr-25 (or 01-Apr-2025), as YYYY-MM-DD; null when it is none of these, or no real day. */
export function billDateOf(text: string): string | null {
  const t = (text ?? '').trim();
  let iso: string | null = null;
  const plain = /^(\d{4})(\d{2})(\d{2})$/.exec(t);
  if (plain) iso = `${plain[1]}-${plain[2]}-${plain[3]}`;
  const named = /^(\d{1,2})-([A-Za-z]{3})-(\d{2}|\d{4})$/.exec(t);
  if (named && MONTHS[named[2].toLowerCase()]) iso = `${named[3].length === 2 ? `20${named[3]}` : named[3]}-${MONTHS[named[2].toLowerCase()]}-${named[1].padStart(2, '0')}`;
  return iso && isRealDate(iso) ? iso : null;
}

/** A bill's closing balance as Tally signs it in XML (negative: debit). A "Dr" or "Cr" written after it is followed: Dr negative, Cr positive. */
export function billClosingOf(text: string): number | null {
  const t = (text ?? '').trim();
  if (!/\d/.test(t)) return null;
  const n = Number((/-?[\d,]*\.?\d+/.exec(t)?.[0] ?? '').replace(/,/g, ''));
  if (!Number.isFinite(n)) return null;
  const abs = Math.round(Math.abs(n) * 100) / 100;
  if (/\bDr\b/i.test(t)) return -abs;
  if (/\bCr\b/i.test(t)) return abs;
  return Math.round(n * 100) / 100;
}

/**
 * Tally's open bills (EXPORT_OPEN_BILLS: the collection of Bills with a closing balance, fetched Name, Parent, BillDate and ClosingBalance).
 * A BILL with no name, no party ledger, or no amount is counted as skipped and left out, never guessed. Names are kept as Tally holds them
 * (trimmed): the hold looks them up exactly, as it looks up a bill in the vouchers read.
 */
export function readOpenBills(xml: string): ReadResult & { bills: OpenBillEntry[] } {
  const bills: OpenBillEntry[] = [];
  const r = each(xml, 'BILL', (n) => {
    const name = (val(n, 'NAME') || n.attrs.NAME || '').trim();
    const ledger = val(n, 'PARENT').trim();
    const closing = billClosingOf(val(n, 'CLOSINGBALANCE'));
    if (!name || !ledger || name.length > MAX_NAME || ledger.length > MAX_NAME || closing === null) throw new Error('not a bill');
    bills.push({ ledger, name, billDate: billDateOf(val(n, 'BILLDATE')), closing });
  });
  return { problem: exportProblem(xml), company: exportCompany(xml), bills, ...r };
}

/** One ledger's balance as Tally holds it (EXPORT_LEDGER_BALANCE, 0.2.0 step 5-5), in Tally's sign: debit negative. */
export interface LedgerBalanceEntry { name: string; guid: string | null; parent: string | null; opening: number; closing: number }

/**
 * The answer of one ledger's balance: the LEDGER rows (one, or none when Tally has no ledger of that name). An empty balance is nil, as
 * Tally leaves a ledger with nothing on it; one that is not a number is counted as skipped, never guessed.
 */
export function readLedgerBalance(xml: string): ReadResult & { ledgers: LedgerBalanceEntry[] } {
  const ledgers: LedgerBalanceEntry[] = [];
  const amount = (text: string) => (/\d/.test(text ?? '') ? billClosingOf(text) : 0);
  const r = each(xml, 'LEDGER', (n) => {
    const name = (n.attrs.NAME ?? val(n, 'NAME') ?? '').trim();
    const opening = amount(val(n, 'OPENINGBALANCE'));
    const closing = amount(val(n, 'CLOSINGBALANCE'));
    if (!name || name.length > MAX_NAME || opening === null || closing === null) throw new Error('not a ledger');
    ledgers.push({ name, guid: val(n, 'GUID').trim() || null, parent: val(n, 'PARENT').trim() || null, opening, closing });
  });
  return { problem: exportProblem(xml), company: exportCompany(xml), ledgers, ...r };
}

/**
 * The demo's comparison key (type, number, date, ledgers with amounts and bills, stock lines; order and narration do not
 * count). A voucher sent with no number (every one whose type Tally numbers itself, 0.2.0 step 3) is compared without Tally's number. The
 * rate of a stock line is shown and never compared: its quantity and amount decide (what TallyPrime gives back of a rate is E28).
 */
export function sameVoucher(sent: ParsedVoucher, read: ParsedVoucher): boolean {
  const r = sent.number == null ? { ...read, number: null } : read;
  return voucherKey(sent) === voucherKey(r);
}

const STATUTORY_LABEL: Record<StatutoryField, string> = { irn: 'IRN', irnAckNo: 'IRN acknowledgement number', irnAckDate: 'IRN acknowledgement date', ewayNo: 'E-way bill number', ewayDate: 'E-way bill date', ewayVehicle: 'E-way bill vehicle' };
/**
 * 0.2.0 step 4-1: the voucher number of a sale or credit note Tally numbered, beside the IRN and e-way bill fields. Compliance made
 * the IRN and the e-way bill with that number (TALLY-NUMBERS-AND-IDS), so a number changed in Tally afterwards is a statutory matter.
 */
export type StatutoryDiffField = StatutoryField | 'voucherNumber';
/** The numbers themselves: one that differs is a statutory matter. */
const STATUTORY_NUMBERS: StatutoryDiffField[] = ['irn', 'ewayNo', 'voucherNumber'];

/** One statutory field that differs. `carried` false: Tally's answer did not have the field, so what it holds is not known. */
export interface StatutoryDiff { field: StatutoryDiffField; label: string; app: string | null; tally: string | null; carried: boolean }

/** Whether a set of these is serious: an IRN, an e-way bill number or a voucher number Tally gave. */
export const isStatutory = (diffs: StatutoryDiff[]) => diffs.some((d) => STATUTORY_NUMBERS.includes(d.field));

/**
 * 0.2.0 step 4-1: the number Tally gave a sale or credit note (held: its CREATE's tallyNumber, or the number a person accepted since)
 * against the number Tally holds now. A whole voucher always carries its number, so this is always carried. Null held: nothing to compare.
 */
export function numberDiffs(held: string | null, read: string | null): StatutoryDiff[] {
  return held != null && read !== held ? [{ field: 'voucherNumber', label: 'Voucher number', app: held, tally: read, carried: true }] : [];
}

/**
 * The IRN and e-way bill of what was sent against what Tally holds. What was not sent is not compared, but for a number Tally
 * holds and the app does not (`whole`: `sent` is all the app has). What the answer does not carry is not compared, but for a
 * read-back, which confirms only what it shows (fault: an alteration that only adds the IRN, dropped by Tally).
 */
export function statutoryDiffs(sent: Statutory, read: Statutory | undefined, o: { readBack?: boolean; whole: boolean }): StatutoryDiff[] {
  const out: StatutoryDiff[] = [];
  for (const field of STATUTORY_FIELDS) {
    const app = sent[field] ?? null;
    const carried = !!read && field in read;
    const tally = carried ? read![field] ?? null : null;
    const differs = app != null ? (carried ? tally !== app : !!o.readBack) : o.whole && STATUTORY_NUMBERS.includes(field) && tally != null;
    if (differs) out.push({ field, label: STATUTORY_LABEL[field], app, tally, carried });
  }
  return out;
}

/** Two versions Tally held: the same wherever both carry a field. */
export const sameStatutory = (a: Statutory | undefined, b: Statutory | undefined) => STATUTORY_FIELDS.every((f) => !a || !b || !(f in a) || !(f in b) || (a[f] ?? null) === (b[f] ?? null));

/** What the app says of a document's IRN and e-way bill: what it sent, and what a person accepted of Tally's since. */
export function expectedStatutory(sent: ParsedVoucher | null, accepted: ParsedVoucher | null): Statutory {
  const out: Statutory = {};
  for (const f of STATUTORY_FIELDS) {
    const s = sent?.statutory?.[f];
    const a = accepted?.statutory && f in accepted.statutory ? accepted.statutory[f] ?? null : undefined;
    const v = a === undefined ? s ?? null : a;
    if (v != null) out[f] = v;
  }
  return out;
}

/** What one voucher does: debit-positive per ledger, stock in − out per item, and its total (demo effects). */
export interface VoucherEffect { total: number; ledgers: Map<string, number>; items: Map<string, number> }

export function effectOf(p: ParsedVoucher): VoucherEffect {
  const ledgers = new Map<string, number>();
  const items = new Map<string, number>();
  for (const l of p.ledgers) ledgers.set(l.ledger, round2((ledgers.get(l.ledger) ?? 0) - l.amount));
  for (const s of p.stock) items.set(s.item, round3((items.get(s.item) ?? 0) + s.qty));
  return { total: voucherTotal(p), ledgers, items };
}

export interface NightlyVoucherRow { voucherType: string; date: string; appCount: number; appTotal: number; tallyCount: number; tallyTotal: number; cause: string }
export interface NightlyPartyRow { kind: 'CUSTOMER' | 'SUPPLIER'; name: string; ledger: string; app: number; tally: number; cause: string }
export interface NightlyItemRow { name: string; stockItem: string; app: number; tally: number; unit: string; cause: string }

const count = (n: number, one: string, many: string) => `${n} ${n === 1 ? one : many}`;

export const EVERY_VOUCHER_MATCHES = 'Every voucher matches: an opening balance or a change to the master in Tally. Accounts corrects it through the app.';

/** What was found to touch one difference: the queue, the differences and the documents closed with a note. */
export interface CauseCounts {
  pending: number;
  pendingDocs: string[];
  edited: number;
  direct: number;
  deleted: number;
  sameReference: number;
  mismatch: number;
  accepted: number;
  /** Entries a person resolved (not edits), still in Tally. */
  leftOut: number;
  unsent: number;
  unsentDocs: string[];
}
export const noCauses = (): CauseCounts => ({ pending: 0, pendingDocs: [], edited: 0, direct: 0, deleted: 0, sameReference: 0, mismatch: 0, accepted: 0, leftOut: 0, unsent: 0, unsentDocs: [] });

export const causeKey = {
  type: (type: string, date: string) => `T|${type}|${date}`,
  ledger: (name: string) => `L|${name}`,
  item: (name: string) => `I|${name}`,
};

/**
 * The likely causes of a known set of differences, counted while the queue and the differences are read page by page: memory is
 * one entry per difference, whatever the history (fault F16). `ledgerName` and `itemName` follow the renames.
 */
export class CauseTally {
  private readonly counts = new Map<string, CauseCounts>();

  constructor(keys: Iterable<string>, private readonly ledgerName: (n: string) => string, private readonly itemName: (n: string) => string) {
    for (const k of keys) this.counts.set(k, noCauses());
  }

  /** Every wanted difference this voucher touches. */
  private touched(p: ParsedVoucher): CauseCounts[] {
    const keys = new Set<string>([causeKey.type(p.voucherType, p.date)]);
    for (const l of p.ledgers) keys.add(causeKey.ledger(this.ledgerName(l.ledger)));
    for (const s of p.stock) keys.add(causeKey.item(this.itemName(s.item)));
    return [...keys].map((k) => this.counts.get(k)).filter((c): c is CauseCounts => !!c);
  }

  add(what: 'pending' | 'unsent', p: ParsedVoucher | null, docNo: string): void;
  add(what: 'edited' | 'direct' | 'deleted' | 'sameReference' | 'mismatch' | 'accepted' | 'leftOut', p: ParsedVoucher | null): void;
  add(what: Exclude<keyof CauseCounts, 'pendingDocs' | 'unsentDocs'>, p: ParsedVoucher | null, docNo?: string) {
    if (!p) return;
    for (const c of this.touched(p)) {
      c[what] += 1;
      const docs = what === 'pending' ? c.pendingDocs : what === 'unsent' ? c.unsentDocs : null;
      if (docs && docNo && docs.length < 3) docs.push(docNo);
    }
  }

  text(key: string): string {
    return causeText(this.counts.get(key) ?? noCauses());
  }
}

/** Why an amount might differ, in plain words (demo causeFor, sync design section 10). */
export function causeText(c: CauseCounts): string {
  const causes: string[] = [];
  if (c.pending) causes.push(`${c.pending} still on the way to Tally (${c.pendingDocs.join(', ')})`);
  if (c.edited) causes.push(`${c.edited} edited in Tally`);
  if (c.direct) causes.push(`${c.direct} entered only in Tally`);
  if (c.sameReference) causes.push(`${count(c.sameReference, 'voucher', 'vouchers')} in Tally with a reference used twice`);
  if (c.mismatch) causes.push(`${count(c.mismatch, 'voucher', 'vouchers')} in Tally that cannot be recognised`);
  if (c.deleted) causes.push(`${c.deleted} missing from Tally: deleted there, or restored from an older backup`);
  if (c.accepted) causes.push(`${count(c.accepted, 'difference', 'differences')} accepted with a note`);
  if (c.leftOut) causes.push(`${count(c.leftOut, 'Tally entry', 'Tally entries')} left out with a note`);
  if (c.unsent) causes.push(`${c.unsent} not sent, closed with a note (${c.unsentDocs.join(', ')})`);
  return causes.join('; ') || EVERY_VOUCHER_MATCHES;
}

/** Clean: every row is explained only by a person's notes, and no difference is open (demo runNightly). */
export function isClean(rows: { cause: string }[], openDifferences: number): boolean {
  return rows.every((r) => /with a note/.test(r.cause) && !/on the way|edited|entered only|used twice|cannot be recognised|missing|Every voucher/.test(r.cause)) && openDifferences === 0;
}
