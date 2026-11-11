// Reading the agent's uploads and comparing them with the app: ported from the demo's services/tally/reconcile.ts (the regular
// read, the nightly check, causeFor) with readers for Tally's own exports. Pure: no I/O.
// Exports are read element by element, never as one tree, so a 5 MB part stays small in memory; an element that cannot be
// read is counted and left out, never guessed.
import { round2, round3 } from './calc';
import type { ExportedVoucher } from './tally-reply';
import { num, parseVoucherNode, parseXml, ParsedVoucher, val, voucherKey, XmlNode } from './xml';

/** The error on a read request the service split in two because Tally's export was larger than an upload may be. */
export const SPLIT_NOTE = 'Split in two: larger than an upload may be.';

/** Every date from `from` to `to` (YYYY-MM-DD), both included; at most 400. */
export function datesBetween(from: string, to: string): string[] {
  const out: string[] = [];
  for (let d = new Date(`${from}T00:00:00.000Z`).getTime(), end = new Date(`${to}T00:00:00.000Z`).getTime(); d <= end && out.length < 400; d += 86_400_000) out.push(new Date(d).toISOString().slice(0, 10));
  return out;
}

/** The dates a day export covers: { from, to }, or the older { date }. */
export function exportDates(params: unknown): string[] {
  const p = (params ?? {}) as { from?: string; to?: string; date?: string };
  const from = p.from ?? p.date;
  const to = p.to ?? p.date;
  const iso = /^\d{4}-\d{2}-\d{2}$/;
  return from && to && iso.test(from) && iso.test(to) ? datesBetween(from, to) : [];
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

/** The company an export names, read from its header only (before the first element of any of `tags`), or null. */
export function exportCompany(xml: string, ...tags: string[]): string | null {
  const first = new RegExp(`<(?:${tags.map(escapeRe).join('|')})(?=[\\s>/])`).exec(xml);
  const head = first ? xml.slice(0, first.index) : xml.slice(0, 20_000);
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

function each(xml: string, tag: string, fn: (n: XmlNode) => void): { skipped: number; truncated: boolean } {
  const { items, skipped, truncated } = elements(xml, tag);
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

export interface ReadResult { company: string | null; skipped: number; truncated: boolean }

/** Every voucher of an export (the regular read, a day): Tally's ids, its ERP reference and the voucher as compared. */
export function readVouchers(xml: string): ReadResult & { vouchers: ExportedVoucher[] } {
  const vouchers: ExportedVoucher[] = [];
  const r = each(xml, 'VOUCHER', (v) => {
    const parsed = parseVoucherNode(v);
    if (!parsed.voucherType || !/^\d{4}-\d{2}-\d{2}$/.test(parsed.date)) throw new Error('not a voucher');
    vouchers.push({
      remoteId: v.attrs.REMOTEID?.trim() || null,
      masterId: idOf(val(v, 'MASTERID')),
      alterId: idOf(val(v, 'ALTERID')),
      guid: val(v, 'GUID') || null,
      cancelled: val(v, 'ISCANCELLED') === 'Yes',
      parsed,
    });
  });
  return { company: exportCompany(xml, 'VOUCHER'), vouchers, ...r };
}

export interface MasterEntry { type: 'LEDGER' | 'STOCKITEM' | 'UNIT' | 'VOUCHERTYPE'; name: string; parent: string | null; decimals: number | null }

/** Tally's master list: ledgers, stock items, units (with their decimals) and voucher types, names exactly as held. */
export function readMasterList(xml: string): ReadResult & { masters: MasterEntry[] } {
  const masters: MasterEntry[] = [];
  let skipped = 0;
  let truncated = false;
  for (const type of ['LEDGER', 'STOCKITEM', 'UNIT', 'VOUCHERTYPE'] as const) {
    const r = each(xml, type, (n) => {
      const name = n.attrs.NAME ?? val(n, 'NAME');
      if (!name || name.length > MAX_NAME) throw new Error('no name');
      const dec = val(n, 'DECIMALPLACES').trim();
      masters.push({ type, name, parent: val(n, 'PARENT') || null, decimals: type === 'UNIT' && /^\d+$/.test(dec) ? Number(dec) : null });
    });
    skipped += r.skipped;
    truncated ||= r.truncated;
  }
  return { company: exportCompany(xml, 'LEDGER', 'STOCKITEM', 'UNIT', 'VOUCHERTYPE', 'GROUP', 'STOCKGROUP'), masters, skipped, truncated };
}

/**
 * The demo's comparison key (type, number, date, ledgers with amounts and bills, stock lines; order and narration do not
 * count). A voucher sent with no number (a receipt: Tally numbers it) is compared without Tally's number (README decision 31).
 */
export function sameVoucher(sent: ParsedVoucher, read: ParsedVoucher): boolean {
  const r = sent.number == null ? { ...read, number: null } : read;
  return voucherKey(sent) === voucherKey(r);
}

/** Debit-positive effect of vouchers on each ledger, and stock in − out per item (demo effects), added a voucher at a time. */
export class Effects {
  readonly ledgers = new Map<string, number>();
  readonly stock = new Map<string, number>();
  constructor(private readonly ledgerName: (n: string) => string, private readonly itemName: (n: string) => string) {}

  add(p: ParsedVoucher) {
    for (const l of p.ledgers) {
      const k = this.ledgerName(l.ledger);
      this.ledgers.set(k, round2((this.ledgers.get(k) ?? 0) - l.amount));
    }
    for (const s of p.stock) {
      const k = this.itemName(s.item);
      this.stock.set(k, round3((this.stock.get(k) ?? 0) + s.qty));
    }
  }
  ledger(n: string) {
    return this.ledgers.get(n) ?? 0;
  }
  item(n: string) {
    return this.stock.get(n) ?? 0;
  }
}

export interface Bucket { type: string; date: string; count: number; total: number }

/** Count and total per voucher type and date (demo runNightly). */
export function buckets(rows: ParsedVoucher[], total: (p: ParsedVoucher) => number): Map<string, Bucket> {
  const m = new Map<string, Bucket>();
  for (const p of rows) {
    const k = `${p.voucherType}|${p.date}`;
    const cur = m.get(k) ?? { type: p.voucherType, date: p.date, count: 0, total: 0 };
    m.set(k, { ...cur, count: cur.count + 1, total: round2(cur.total + total(p)) });
  }
  return m;
}

export interface NightlyVoucherRow { voucherType: string; date: string; appCount: number; appTotal: number; tallyCount: number; tallyTotal: number; cause: string }
export interface NightlyPartyRow { kind: 'CUSTOMER' | 'SUPPLIER'; name: string; ledger: string; app: number; tally: number; cause: string }
export interface NightlyItemRow { name: string; stockItem: string; app: number; tally: number; unit: string; cause: string }

/** What the likely causes are worked out from: the queue, the differences and the jobs closed with a note. */
export interface CauseBook {
  ledgerName: (n: string) => string;
  itemName: (n: string) => string;
  pending: { docNo: string; p: ParsedVoucher | null }[];
  open: { kind: string; p: ParsedVoucher }[];
  accepted: ParsedVoucher[];
  /** Entries a person resolved (not edits), still in Tally. */
  leftOut: ParsedVoucher[];
  unsent: { docNo: string; p: ParsedVoucher | null }[];
}

const count = (n: number, one: string, many: string) => `${n} ${n === 1 ? one : many}`;

export const EVERY_VOUCHER_MATCHES = 'Every voucher matches: an opening balance or a change to the master in Tally. Accounts corrects it through the app.';

/** Why an amount might differ, in plain words (demo causeFor, sync design section 10). */
export function causeFor(b: CauseBook, inv: { type?: string; date?: string; ledger?: string; item?: string }): string {
  const touches = (p: ParsedVoucher | null) => {
    if (!p) return false;
    if (inv.ledger) return p.ledgers.some((l) => b.ledgerName(l.ledger) === inv.ledger);
    if (inv.item) return p.stock.some((s) => b.itemName(s.item) === inv.item);
    return p.voucherType === inv.type && p.date === inv.date;
  };
  const pending = b.pending.filter((j) => touches(j.p));
  const open = b.open.filter((d) => touches(d.p));
  const accepted = b.accepted.filter(touches);
  const leftOut = b.leftOut.filter(touches);
  const unsent = b.unsent.filter((j) => touches(j.p));
  const causes: string[] = [];
  if (pending.length) causes.push(`${pending.length} still on the way to Tally (${pending.slice(0, 3).map((j) => j.docNo).join(', ')})`);
  const edited = open.filter((d) => d.kind === 'EDITED');
  const direct = open.filter((d) => d.kind === 'DIRECT');
  const deleted = open.filter((d) => d.kind === 'DELETED');
  if (edited.length) causes.push(`${edited.length} edited in Tally`);
  if (direct.length) causes.push(`${direct.length} entered only in Tally`);
  if (deleted.length) causes.push(`${deleted.length} missing from Tally: deleted there, or restored from an older backup`);
  if (accepted.length) causes.push(`${count(accepted.length, 'difference', 'differences')} accepted with a note`);
  if (leftOut.length) causes.push(`${count(leftOut.length, 'Tally entry', 'Tally entries')} left out with a note`);
  if (unsent.length) causes.push(`${unsent.length} not sent, closed with a note (${unsent.slice(0, 3).map((j) => j.docNo).join(', ')})`);
  return causes.join('; ') || EVERY_VOUCHER_MATCHES;
}

/** Clean: every row is explained only by a person's notes, and no difference is open (demo runNightly). */
export function isClean(rows: { cause: string }[], openDifferences: number): boolean {
  return rows.every((r) => /with a note/.test(r.cause) && !/on the way|edited|entered only|missing|Every voucher/.test(r.cause)) && openDifferences === 0;
}
