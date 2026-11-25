// Reading the agent's uploads and comparing them with the app: ported from the demo's services/tally/reconcile.ts (the regular
// read, the nightly check, causeFor) with readers for Tally's own exports. Pure: no I/O.
// Exports are read element by element, never as one tree, so a 5 MB part stays small in memory; an element that cannot be
// read is counted and left out, never guessed.
import { addMonths, isRealDate, monthStart } from '../../../common/utils/date.util';
import { round2, round3 } from './calc';
import { ExportedVoucher, exportData, exportedVoucher, exportHead, exportProblem } from './tally-reply';
import { parseXml, ParsedVoucher, Statutory, STATUTORY_FIELDS, StatutoryField, val, voucherKey, voucherTotal, XmlNode } from './xml';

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

export interface TypeSeries { name: string; method: string; preventDuplicates: boolean }
export interface VoucherTypeEntry { name: string; parent: string | null; series: TypeSeries[] }

/**
 * Voucher types with their number series. The numbering sits inside the series: the type's top level says "Default" for every
 * type (fault F4), so the top level is read only for a type that lists no series.
 */
export function readVoucherTypes(xml: string): ReadResult & { types: VoucherTypeEntry[] } {
  const types: VoucherTypeEntry[] = [];
  const seriesOf = (n: XmlNode): TypeSeries => ({
    name: val(n, 'NAME') || 'Default',
    method: val(n, 'NUMBERINGMETHOD').trim(),
    preventDuplicates: /^yes$/i.test(val(n, 'PREVENTDUPLICATES').trim()),
  });
  const r = each(xml, 'VOUCHERTYPE', (n) => {
    const name = n.attrs.NAME ?? val(n, 'NAME');
    if (!name || name.length > MAX_NAME) throw new Error('no name');
    const lists = n.children.filter((c) => /NUMBERSERIES/.test(c.tag) && c.children.length);
    types.push({ name, parent: val(n, 'PARENT') || null, series: lists.length ? lists.map(seriesOf) : [seriesOf(n)] });
  });
  return { problem: exportProblem(xml), company: exportCompany(xml), types, ...r };
}

/**
 * Why a number the app sends could be changed or repeated in this type, in words for accounts; null when it is kept. Automatic
 * stores Tally's own number whatever is sent; Manual and Automatic (Manual Override) keep ours, and refuse a repeat only with
 * Prevent Duplicates on (measured, plan section 4a E6).
 */
export function unsafeSeries(t: VoucherTypeEntry): string | null {
  for (const s of t.series) {
    const where = `${t.name}, number series ${s.name}`;
    const method = s.method.toLowerCase();
    const keeps = method === 'manual' || /manual override/.test(method);
    if (!keeps) return `${where}: the numbering is ${s.method || 'not set'}, so Tally gives its own number instead of the app's. Set it to Manual, or Automatic (Manual Override), with Prevent Duplicates.`;
    if (!s.preventDuplicates) return `${where}: Prevent Duplicates is off, so a number can be used twice. Switch it on.`;
  }
  return null;
}

export interface MasterEntry { type: 'LEDGER' | 'GROUP' | 'STOCKITEM' | 'UNIT' | 'VOUCHERTYPE'; name: string; parent: string | null; decimals: number | null }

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
      masters.push({ type, name, parent: val(n, 'PARENT') || null, decimals: type === 'UNIT' && /^\d+$/.test(dec) ? Number(dec) : null });
    });
    skipped += r.skipped;
    truncated ||= r.truncated;
  }
  return { problem: exportProblem(xml), company: exportCompany(xml), masters, skipped, truncated };
}

/**
 * The demo's comparison key (type, number, date, ledgers with amounts and bills, stock lines; order and narration do not
 * count). A voucher sent with no number (none of the app's since D-N1: every voucher type carries one) is compared without Tally's number. The
 * rate of a stock line is shown and never compared: its quantity and amount decide (what TallyPrime gives back of a rate is E28).
 */
export function sameVoucher(sent: ParsedVoucher, read: ParsedVoucher): boolean {
  const r = sent.number == null ? { ...read, number: null } : read;
  return voucherKey(sent) === voucherKey(r);
}

const STATUTORY_LABEL: Record<StatutoryField, string> = { irn: 'IRN', irnAckNo: 'IRN acknowledgement number', irnAckDate: 'IRN acknowledgement date', ewayNo: 'E-way bill number', ewayDate: 'E-way bill date', ewayVehicle: 'E-way bill vehicle' };
/** The numbers themselves: one that differs is a statutory matter. */
const STATUTORY_NUMBERS: StatutoryField[] = ['irn', 'ewayNo'];

/** One statutory field that differs. `carried` false: Tally's answer did not have the field, so what it holds is not known. */
export interface StatutoryDiff { field: StatutoryField; label: string; app: string | null; tally: string | null; carried: boolean }

/** Whether a set of these is serious: an IRN or an e-way bill number. */
export const isStatutory = (diffs: StatutoryDiff[]) => diffs.some((d) => STATUTORY_NUMBERS.includes(d.field));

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
