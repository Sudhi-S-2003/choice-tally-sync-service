// Reading what Tally said, as the agent passed it on unchanged (agent protocol section 5): an import's reply, and an export
// (a lookup or a read-back). The agent never interprets Tally; this does. Pure: no I/O.
// Tally's own error wording is matched loosely, and the fake Tally's (ported from the demo's simulator.ts) too. Whether real
// TallyPrime says exactly these words is a Stage 2 test (plan section 7): anything unrecognised is TALLY_ERROR, for a person.
import { findAll, parseVoucherNode, parseXml, ParsedVoucher, val, XmlNode } from './xml';
import type { TallyErrorCode } from './types';

export interface TallyIds { masterId: number | null; alterId: number | null; guid: string | null }

export type ImportReply =
  | { ok: true; outcome: 'CREATED' | 'ALTERED' | 'CANCELLED'; ids: TallyIds }
  | { ok: false; code: TallyErrorCode; text: string; name: string | null };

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
  if (!reply || !reply.trim()) return { ok: false, code: 'TALLY_ERROR', text: 'Tally sent an empty reply.', name: null };
  let root: XmlNode;
  try {
    root = parseXml(reply);
  } catch {
    return { ok: false, code: 'TALLY_ERROR', text: 'Tally’s reply could not be read.', name: null };
  }
  const lineErrors = findAll(root, 'LINEERROR').map((n) => n.text).filter(Boolean);
  if (root.tag === 'LINEERROR' && root.text) lineErrors.push(root.text);
  const errors = count(root, 'ERRORS') + count(root, 'EXCEPTIONS');
  if (errors > 0 || lineErrors.length) {
    const text = (lineErrors.join(' ') || 'Tally reported an error without a reason.').slice(0, MAX_TEXT);
    const c = classifyTallyError(text);
    return { ok: false, code: c.code, text, name: c.name };
  }
  const ids: TallyIds = { masterId: idOf(firstText(root, 'LASTVCHID')) ?? idOf(firstText(root, 'LASTMID')), alterId: idOf(firstText(root, 'ALTERID')), guid: firstText(root, 'GUID') };
  if (count(root, 'CANCELLED') > 0) return { ok: true, outcome: 'CANCELLED', ids };
  if (count(root, 'CREATED') > 0) return { ok: true, outcome: 'CREATED', ids };
  if (count(root, 'ALTERED') > 0 || count(root, 'COMBINED') > 0) return { ok: true, outcome: 'ALTERED', ids };
  return { ok: false, code: 'TALLY_ERROR', text: 'Tally answered without creating, altering or cancelling anything.', name: null };
}

export interface ExportedVoucher {
  remoteId: string | null;
  masterId: number | null;
  alterId: number | null;
  guid: string | null;
  cancelled: boolean;
  parsed: ParsedVoucher;
}

export interface ExportedMaster { type: 'LEDGER' | 'STOCKITEM'; name: string; parent: string | null; masterId: number | null; alterId: number | null; guid: string | null }

export interface ParsedExport {
  /** The company the export names, when it names one. */
  company: string | null;
  vouchers: ExportedVoucher[];
  masters: ExportedMaster[];
}

/** An export as it came from Tally: its vouchers and masters. Throws when it is not readable XML. */
export function readExport(xml: string | null | undefined): ParsedExport {
  if (!xml || !xml.trim()) return { company: null, vouchers: [], masters: [] };
  const root = parseXml(xml);
  const company = firstText(root, 'SVCURRENTCOMPANY') ?? firstText(root, 'COMPANYNAME') ?? null;
  const voucherNodes = root.tag === 'VOUCHER' ? [root] : findAll(root, 'VOUCHER');
  const vouchers = voucherNodes.map((v) => ({
    remoteId: v.attrs.REMOTEID ?? null,
    masterId: idOf(val(v, 'MASTERID')),
    alterId: idOf(val(v, 'ALTERID')),
    guid: val(v, 'GUID') || null,
    cancelled: val(v, 'ISCANCELLED') === 'Yes',
    parsed: parseVoucherNode(v),
  }));
  const masters: ExportedMaster[] = [];
  for (const type of ['LEDGER', 'STOCKITEM'] as const) {
    const nodes = root.tag === type ? [root] : findAll(root, type);
    for (const n of nodes) {
      const name = n.attrs.NAME ?? val(n, 'NAME');
      if (name) masters.push({ type, name, parent: val(n, 'PARENT') || null, masterId: idOf(val(n, 'MASTERID')), alterId: idOf(val(n, 'ALTERID')), guid: val(n, 'GUID') || null });
    }
  }
  return { company: company?.trim() || null, vouchers, masters };
}
