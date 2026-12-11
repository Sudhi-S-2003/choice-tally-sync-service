// Reading what Tally said, as the connector passed it on unchanged (connector protocol section 5): an import's reply, and an export
// (a lookup or a read-back). The connector never interprets Tally; this does. Pure: no I/O.
// Tally's own error wording is matched loosely, and the fake Tally's (ported from the demo's simulator.ts) too. Whether real
// TallyPrime says exactly these words is a Stage 2 test (plan section 7): anything unrecognised is TALLY_ERROR, for a person.
import { decode, findAll, num, parseVoucherNode, parseXml, ParsedVoucher, val, XmlNode } from './xml';
import { maskDigits } from './mapping';
import { MasterValues, masterValues } from './masters';
import type { TallyErrorCode } from './types';

export interface TallyIds { masterId: number | null; alterId: number | null; guid: string | null }

/**
 * An import's reply. `exceptions` is Tally's EXCEPTIONS count, apart from its ERRORS (0.2.0 3-2): above 0 Tally may have kept a
 * half-made voucher hidden from normal collections (TALLY-DATA-CHECK test 8), and a refused duplicate number answers it too (F3), so
 * such a reply is never a plain refusal nor a plain success: code TALLY_EXCEPTION, and the voucher is looked up.
 */
export type ImportReply =
  | { ok: true; outcome: 'CREATED' | 'ALTERED' | 'CANCELLED'; ids: TallyIds; exceptions: 0 }
  | { ok: false; code: TallyErrorCode; text: string; name: string | null; noReason?: boolean; exceptions: number; /** With a data exception: Tally said it lacks this ledger or item (`name`). */ missing?: 'UNKNOWN_LEDGER' | 'UNKNOWN_ITEM' };

const MAX_TEXT = 500;

function firstText(root: XmlNode, name: string): string | null {
  if (root.tag === name) return root.text;
  const hit = findAll(root, name)[0];
  return hit ? hit.text : null;
}

const count = (root: XmlNode, name: string) => Number(firstText(root, name) ?? 0) || 0;
const idOf = (s: string | null) => {
  const n = Number((s ?? '').trim());
  return Number.isFinite(n) && n > 0 ? n : null;
};

/** One error line in plain words, sorted into the codes the queue acts on. */
export function classifyTallyError(text: string): { code: TallyErrorCode; name: string | null } {
  const ledger = /ledger\s+(?:named\s+)?["'‘“]([^"'’”]+)["'’”]\s*(?:does not exist|not found)|no ledger named\s+["'“]([^"”]+)["”]/i.exec(text);
  if (ledger) return { code: 'UNKNOWN_LEDGER', name: (ledger[1] ?? ledger[2]).trim() };
  const item = /stock\s*item\s+(?:named\s+)?["'‘“]([^"'’”]+)["'’”]\s*(?:does not exist|not found)|no stock item named\s+["'“]([^"”]+)["”]/i.exec(text);
  if (item) return { code: 'UNKNOWN_ITEM', name: (item[1] ?? item[2]).trim() };
  if (/\block(ed)?\b|period is closed|outside the (allowed|books)/i.test(text)) return { code: 'DATE_LOCKED', name: null };
  if (/left out of the app/i.test(text)) return { code: 'DUPLICATE_LEFT_OUT', name: null };
  if (/already (exists|has)|duplicate/i.test(text)) return { code: 'DUPLICATE_NUMBER', name: null };
  if (/voucher.*(does not exist|not found)|no longer has this voucher|cannot be (altered|cancelled)/i.test(text)) return { code: 'VOUCHER_MISSING', name: null };
  return { code: 'TALLY_ERROR', name: null };
}

/** An import's reply: created, altered or cancelled with Tally's ids, or the error sorted into a code. */
export function readImportReply(reply: string | null | undefined): ImportReply {
  if (!reply || !reply.trim()) return { ok: false, code: 'TALLY_ERROR', text: 'Tally sent an empty reply.', name: null, exceptions: 0 };
  let root: XmlNode;
  try {
    root = parseXml(reply);
  } catch {
    return { ok: false, code: 'TALLY_ERROR', text: 'Tally’s reply could not be read.', name: null, exceptions: 0 };
  }
  const lineErrors = findAll(root, 'LINEERROR').map((n) => n.text).filter(Boolean);
  if (root.tag === 'LINEERROR' && root.text) lineErrors.push(root.text);
  const errors = count(root, 'ERRORS');
  const exceptions = count(root, 'EXCEPTIONS');
  // A data exception, with or without Tally's words (they can mislead: "Voucher date is missing" for a date the period refuses),
  // and whatever it says it created: never a plain refusal, never a plain success (0.2.0 3-2)
  if (exceptions > 0) {
    const words = lineErrors.length ? maskDigits(lineErrors.join(' ').slice(0, MAX_TEXT)) : null;
    // TallyPrime answers a voucher naming a ledger or item it lacks this way too (16 Dec 2026, round trip point 16): which one is kept
    const c = classifyTallyError(lineErrors.join(' ').slice(0, MAX_TEXT));
    const missing = c.name && (c.code === 'UNKNOWN_LEDGER' || c.code === 'UNKNOWN_ITEM') ? { missing: c.code } : {};
    return { ok: false, code: 'TALLY_EXCEPTION', text: words ? `Tally answered with a data exception: ${words}` : 'Tally answered with a data exception.', name: missing.missing ? c.name : null, exceptions, ...missing };
  }
  // ERRORS and no line error: who holds the number is asked for next, as for a refused duplicate number (fault F3)
  if (errors > 0 && !lineErrors.length) return { ok: false, code: 'TALLY_ERROR', text: 'Tally refused it without a reason.', name: null, noReason: true, exceptions: 0 };
  if (lineErrors.length) {
    const text = lineErrors.join(' ').slice(0, MAX_TEXT);
    const c = classifyTallyError(text);
    // Tally's words can name a bank's ledger, account number and all: what is kept and shown has its last four digits
    return { ok: false, code: c.code, text: maskDigits(text), name: c.name, exceptions: 0 };
  }
  const ids: TallyIds = { masterId: idOf(firstText(root, 'LASTVCHID')) ?? idOf(firstText(root, 'LASTMID')), alterId: idOf(firstText(root, 'ALTERID')), guid: firstText(root, 'GUID') };
  if (count(root, 'CANCELLED') > 0) return { ok: true, outcome: 'CANCELLED', ids, exceptions: 0 };
  if (count(root, 'CREATED') > 0) return { ok: true, outcome: 'CREATED', ids, exceptions: 0 };
  if (count(root, 'ALTERED') > 0 || count(root, 'COMBINED') > 0) return { ok: true, outcome: 'ALTERED', ids, exceptions: 0 };
  return { ok: false, code: 'TALLY_ERROR', text: 'Tally answered without creating, altering or cancelling anything.', name: null, exceptions: 0 };
}

/**
 * A refusal that changed nothing in Tally (0.2.0 piece 12a, F-c): a reply Tally wrote, with an error, and no voucher created, altered,
 * cancelled or combined. Only then is a cancellation known not to have reached the voucher. An empty or unreadable reply proves nothing,
 * and neither does a data exception (EXCEPTIONS): Tally may have kept what it was sent, hidden (0.2.0 3-2).
 */
export function refusedCleanly(reply: string | null | undefined): boolean {
  if (!reply || !reply.trim()) return false;
  let root: XmlNode;
  try {
    root = parseXml(reply);
  } catch {
    return false;
  }
  if (count(root, 'EXCEPTIONS') > 0) return false;
  const errors = count(root, 'ERRORS') + findAll(root, 'LINEERROR').length + (root.tag === 'LINEERROR' ? 1 : 0);
  return errors > 0 && ['CREATED', 'ALTERED', 'CANCELLED', 'COMBINED'].every((n) => count(root, n) === 0);
}

/** One of Tally's marks that keep a voucher out of its books, or out of them until its date (P4 5.7). */
export type VoucherMark = 'OPTIONAL' | 'MEMORANDUM' | 'POST_DATED';

export interface ExportedVoucher {
  /**
   * The REMOTEGUID element, the reference the voucher was imported with; null when empty or absent. Never the REMOTEID
   * attribute: for a voucher typed in Tally that is Tally's own id (fault F19). Whether it is ours is the caller's to say.
   */
  remoteId: string | null;
  masterId: number | null;
  alterId: number | null;
  guid: string | null;
  cancelled: boolean;
  optional: boolean;
  postDated: boolean;
  /** Tally's own total of the voucher, without its sign; null when the export does not carry it. */
  amount: number | null;
  parsed: ParsedVoucher;
}

const yes = (n: XmlNode, name: string) => val(n, name).trim().toLowerCase() === 'yes';

/** A VOUCHER element as Tally exported it. */
export function exportedVoucher(v: XmlNode): ExportedVoucher {
  const amount = val(v, 'AMOUNT').trim();
  return {
    remoteId: val(v, 'REMOTEGUID').trim() || null,
    masterId: idOf(val(v, 'MASTERID')),
    alterId: idOf(val(v, 'ALTERID')),
    guid: val(v, 'GUID').trim() || null,
    cancelled: yes(v, 'ISCANCELLED'),
    optional: yes(v, 'ISOPTIONAL'),
    postDated: yes(v, 'ISPOSTDATED'),
    amount: amount ? Math.abs(num(amount)) : null,
    parsed: parseVoucherNode(v),
  };
}

export interface ExportedMaster { type: 'LEDGER' | 'STOCKITEM'; name: string; parent: string | null; masterId: number | null; alterId: number | null; guid: string | null; values: MasterValues }

/** Where an export's data begins: what stands before it (the status, the company, Tally's own counts) is not data. */
const dataStart = (xml: string) => xml.search(/<DATA(?=[\s>/])/);
/** What stands before an export's data. */
export const exportHead = (xml: string) => {
  const at = dataStart(xml);
  return at < 0 ? xml.slice(0, 20_000) : xml.slice(0, at);
};
/** An export's data alone. TallyPrime's header counts (<CMPINFO><VOUCHER>65</VOUCHER>) look like entries and are none. */
export const exportData = (xml: string) => {
  const at = dataStart(xml);
  return at < 0 ? '' : xml.slice(at);
};

/**
 * Why an export is no answer, in words; null when it is one. "Tally does not hold it" may be read only from a whole document with
 * status 1, a data block and no line error: an error Tally sends back for a look-up holds no voucher either, and taking it for
 * "not there" sends a document again.
 */
export function exportProblem(xml: string | null | undefined): string | null {
  const text = xml?.trim();
  if (!text) return 'Tally sent nothing.';
  const error = /<LINEERROR(?:\s[^>]*)?>([^<]*)<\/LINEERROR>/.exec(text);
  if (error && error[1].trim()) return `Tally answered with an error: ${maskDigits(decode(error[1]).trim())}`.slice(0, MAX_TEXT);
  if (!/<ENVELOPE(?=[\s>])/.test(text) || !text.endsWith('</ENVELOPE>')) return 'Tally’s answer is not a whole export.';
  if (dataStart(text) < 0) return 'Tally’s answer has no data in it.';
  if (/<STATUS>([^<]*)<\/STATUS>/.exec(exportHead(text))?.[1].trim() !== '1') return 'Tally’s answer does not say that the export was made.';
  return null;
}

export interface ParsedExport {
  /** The company the export names, when it names one. */
  company: string | null;
  vouchers: ExportedVoucher[];
  masters: ExportedMaster[];
}

/** An export as it came from Tally: its vouchers and masters, from its data only. Throws when it is not readable XML. */
export function readExport(xml: string): ParsedExport {
  const root = parseXml(xml);
  const company = firstText(root, 'SVCURRENTCOMPANY') ?? firstText(root, 'COMPANYNAME') ?? null;
  const data = findAll(root, 'DATA')[0] ?? null;
  const vouchers = data ? findAll(data, 'VOUCHER').map(exportedVoucher) : [];
  const masters: ExportedMaster[] = [];
  for (const type of ['LEDGER', 'STOCKITEM'] as const) {
    for (const n of data ? findAll(data, type) : []) {
      const name = n.attrs.NAME ?? val(n, 'NAME');
      if (name) masters.push({ type, name, parent: val(n, 'PARENT') || null, masterId: idOf(val(n, 'MASTERID')), alterId: idOf(val(n, 'ALTERID')), guid: val(n, 'GUID') || null, values: masterValues(type, n) });
    }
  }
  return { company: company?.trim() || null, vouchers, masters };
}
