// The fields of a ledger or a stock item that are compared with Tally's: before the app alters one, and when it is read back. Pure.
//
// Master jobs the app sends (scan.service.ts, queue.service.ts):
//   LEDGER_CUSTOMER  CREATE for a customer made after the pairing; ALTER when its Tally group is moved in the app, or its credit days
//                    or credit cycle change.
//   LEDGER_SUPPLIER  CREATE for a supplier made after the pairing; ALTER when its GSTIN, state, address or payment terms change.
//   STOCK_ITEM       CREATE for an item made after the pairing. Never altered.
//   WM_ITEM          CREATE when a voucher first needs the World Market twin of an item. Never altered.
// No opening balance or opening stock is ever sent.
import type { AnyDoc, MappingData, TallyJobKind } from './types';
import { XmlNode, parseXml } from './xml';

export type MasterType = 'LEDGER' | 'STOCKITEM';
export interface MasterField { tag: string; label: string }

/** Compared now: plain fields Tally exports under the name they are sent with, whose value is a name or a number and nothing else. */
export const MASTER_FIELDS: Record<MasterType, MasterField[]> = {
  LEDGER: [{ tag: 'PARENT', label: 'Under' }, { tag: 'PARTYGSTIN', label: 'GSTIN' }],
  STOCKITEM: [{ tag: 'PARENT', label: 'Under' }, { tag: 'BASEUNITS', label: 'Unit' }],
};

/**
 * Sent as well, and not compared yet: how TallyPrime exports each of them is not known (experiment E28, on a copy, before go-live).
 * An edit of one of these in Tally is still written over by an alteration. Moved to MASTER_FIELDS as each is proved.
 */
export const MASTER_FIELDS_E28: Record<MasterType, string[]> = {
  LEDGER: [
    'GSTREGISTRATIONTYPE', 'BILLCREDITPERIOD', 'ISBILLWISEON', 'TAXTYPE', 'COUNTRYOFRESIDENCE', 'LEDGSTREGDETAILS.LIST (GSTIN, STATE, PLACEOFSUPPLY, GSTREGISTRATIONTYPE)',
    'LEDMAILINGDETAILS.LIST (ADDRESS, PINCODE, STATE, MAILINGNAME, COUNTRY)',
  ],
  STOCKITEM: ['CATEGORY', 'GSTAPPLICABLE', 'GSTTYPEOFSUPPLY', 'COSTINGMETHOD', 'GSTDETAILS.LIST (TAXABILITY, rates)', 'HSNDETAILS.LIST (HSNCODE)'],
};

/** Values by field: a field is there when the XML carries its element; null when that is empty. */
export type MasterValues = Record<string, string | null>;
export interface MasterDiff { tag: string; label: string; app: string | null; agreed: string | null; tally: string | null }

/**
 * What a master job keeps beside its payload. `fallback`: what Tally should hold of a master older than the pairing, as far as the
 * app knows. `seen`: what Tally held when the job went to a person. `over`: the same, once they chose to send over it. `accepted`:
 * the same, once they chose to keep it.
 */
export interface MasterCheck { fallback?: MasterValues; seen?: MasterValues; over?: MasterValues; accepted?: MasterValues; diffs?: MasterDiff[] }

/** The compared fields of a master element, as far as it carries them. */
export function masterValues(type: MasterType, n: XmlNode): MasterValues {
  const out: MasterValues = {};
  for (const f of MASTER_FIELDS[type]) {
    const c = n.children.find((x) => x.tag === f.tag);
    if (c) out[f.tag] = c.text.trim() || null;
  }
  return out;
}

/** The compared fields of a job's payload. */
export function sentValues(payloadXml: string): { type: MasterType; values: MasterValues } | null {
  try {
    const n = parseXml(payloadXml);
    if (n.tag !== 'LEDGER' && n.tag !== 'STOCKITEM') return null;
    return { type: n.tag, values: masterValues(n.tag, n) };
  } catch {
    return null;
  }
}

/** As Tally compares names: case and spaces do not matter; a reserved name carries a control character, and "Primary" is no parent. */
const same = (a: string | null | undefined, b: string | null | undefined) => {
  // eslint-disable-next-line no-control-regex
  const norm = (s: string | null | undefined) => (s ?? '').replace(/[\x00-\x1f]/g, '').replace(/\s+/g, ' ').trim().toLowerCase().replace(/^primary$/, '');
  return norm(a) === norm(b);
};

/** The fields Tally holds with another value than was sent, where its answer carries them. */
export function readBackDiffs(type: MasterType, sent: MasterValues, tally: MasterValues): MasterDiff[] {
  return MASTER_FIELDS[type].filter((f) => f.tag in sent && f.tag in tally && !same(sent[f.tag], tally[f.tag])).map((f) => ({ ...f, app: sent[f.tag], agreed: null, tally: tally[f.tag] }));
}

/**
 * The fields an alteration would change that someone changed in Tally since they were agreed on. A field Tally holds empty, as agreed,
 * or as it is about to be set is no change; with nothing agreed, any other value is somebody's.
 */
export function changedSince(type: MasterType, target: MasterValues, agreed: MasterValues | null, tally: MasterValues): MasterDiff[] {
  return MASTER_FIELDS[type]
    .filter((f) => f.tag in target && f.tag in tally)
    .filter((f) => !same(tally[f.tag], target[f.tag]) && !(agreed && f.tag in agreed ? same(tally[f.tag], agreed[f.tag]) : same(tally[f.tag], null)))
    .map((f) => ({ ...f, app: target[f.tag], agreed: agreed?.[f.tag] ?? null, tally: tally[f.tag] }));
}

/** What Tally should hold of a ledger older than the pairing, before the app's first alteration of it, as far as the app knows. */
export function masterFallback(kind: TallyJobKind, doc: AnyDoc | null, mapping: Pick<MappingData, 'debtorsGroup' | 'creditorsGroup'>): MasterValues | null {
  if (kind === 'LEDGER_CUSTOMER' && doc?.kind === 'LEDGER_CUSTOMER') return { PARENT: doc.doc.tally_group ?? mapping.debtorsGroup };
  if (kind === 'LEDGER_SUPPLIER') return { PARENT: mapping.creditorsGroup };
  return null;
}

export const diffText = (diffs: MasterDiff[]) => diffs.map((d) => `${d.label}: "${d.tally ?? ''}" in Tally${d.agreed != null ? `, "${d.agreed}" when last agreed` : ''}, "${d.app ?? ''}" in the app`).join('; ');
