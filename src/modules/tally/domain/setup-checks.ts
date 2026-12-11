// The guided setup's consistency checks (0.2.0 step 3-4, TALLY-CONNECTOR section 4): does what the app will send match what Tally and
// auth hold? The external app (auth's v_tally_external_apps), the company (mapping, pairing, the connector's hello), and every voucher
// type, ledger and group the mapping names, against Tally's lists as last read through the connector's fixed read templates
// (EXPORT_VOUCHER_TYPES, EXPORT_MASTERS: read only, nothing is written to Tally). Pure: the service reads, this decides.
import { maskBank, Names } from './mapping';
import type { BankMode, Book, MappingData } from './types';
import type { SettingLedger } from './mapping';

export type SetupArea = 'APP' | 'COMPANY' | 'VOUCHER_TYPE' | 'LEDGER' | 'GROUP';
/** OK; MISSING (a person must fix it); NOT_READ (nothing to compare with yet: the list was not read, or auth could not be read). */
export type SetupState = 'OK' | 'MISSING' | 'NOT_READ';

export interface SetupCheck {
  area: SetupArea;
  /** What is checked: a mapping key (voucherTypes.receipt, ledgers.cgst, tenderBanks.UPI, settings.OFFICE_CASH), or app.* / company.*. */
  key: string;
  /** The name looked for, as the app will send it; a bank's account number masked. Null where there is no name. */
  name: string | null;
  state: SetupState;
  text: string;
}

/** A name the mapping makes the app send, with where it comes from. */
export interface WantedName {
  key: string;
  name: string;
  /** A bank ledger: its name can hold an account number, so it is masked wherever it is shown. */
  bank?: boolean;
}

export interface WantedNames {
  types: WantedName[];
  ledgers: WantedName[];
  groups: WantedName[];
}

const VOUCHER_TYPE_KEYS: (keyof MappingData['voucherTypes'])[] = ['salesInstitutional', 'salesRetail', 'salesLulu', 'creditNote', 'purchase', 'receipt', 'payment', 'contra', 'stockJournal'];
const LEDGER_KEYS: (keyof MappingData['ledgers'])[] = ['sales', 'cgst', 'sgst', 'igst', 'roundOff', 'purchaseLocal', 'purchaseInterstate', 'creditNoteWithoutRef'];
const SETTING_KEYS: SettingLedger[] = ['OFFICE_CASH', 'MD_CASH', 'DISCOUNT', 'FREIGHT'];
const TENDER_KEYS: BankMode[] = ['UPI', 'BANK', 'CARD', 'CHEQUE'];
const TENDER_WORD: Record<BankMode, string> = { UPI: 'UPI payments', BANK: 'bank transfers', CARD: 'card payments', CHEQUE: 'cheques' };

/**
 * Every voucher type, ledger and group the mapping makes the app send, resolved as the vouchers resolve them (Names: a person's
 * override, then the owner's setting, then a rename Tally made). An optional ledger not set is left out. A way of paying with no bank
 * chosen (or one no longer on the list) is kept with no name: its receipts would wait for a person (16 Dec 2026, a UPI receipt on staging).
 * The same name twice (both purchase ledgers of FS) is looked for once, under its first key.
 */
export function wantedNames(book: Pick<Book, 'mapping' | 'settings' | 'companyId' | 'overrides' | 'banks'>): WantedNames {
  const names = new Names(book);
  const m = book.mapping;
  const uniq = (xs: (WantedName | null)[]) => {
    const seen = new Set<string>();
    return xs.filter((x): x is WantedName => !!x && !!x.name.trim() && !seen.has(x.name) && !!seen.add(x.name));
  };
  // A voucher type the mapping leaves empty is kept, with no name (0.2.0 step 5-6): its documents would have no type to go to, so the
  // check says so instead of leaving it out
  const named = uniq(VOUCHER_TYPE_KEYS.map((k) => ({ key: `voucherTypes.${k}`, name: m.voucherTypes[k] ?? '' })));
  const types = VOUCHER_TYPE_KEYS.flatMap((k) => (m.voucherTypes[k]?.trim() ? named.filter((w) => w.key === `voucherTypes.${k}`) : [{ key: `voucherTypes.${k}`, name: '' }]));
  const tender = TENDER_KEYS.map((k) => {
    const id = m.tenderBanks[k];
    return { key: `tenderBanks.${k}`, name: (id ? names.bank(book.banks.get(id)) : null) ?? '', bank: true };
  });
  const ledgers = [...uniq([
    ...LEDGER_KEYS.map((k) => {
      const n = m.ledgers[k] ? names.mapped(k) : null;
      return n ? { key: `ledgers.${k}`, name: n } : null;
    }),
    ...SETTING_KEYS.map((k) => {
      const n = names.setting(k);
      return n ? { key: `settings.${k}`, name: n } : null;
    }),
    ...tender,
  ]), ...tender.filter((w) => !w.name.trim())];
  const groups = uniq([{ key: 'debtorsGroup', name: m.debtorsGroup }, { key: 'creditorsGroup', name: m.creditorsGroup }]);
  return { types, ledgers, groups };
}

/** auth's v_tally_external_apps row, or UNREAD when auth could not be read now. */
export interface SetupApp {
  type: string;
  status: string;
  companies: string[];
  activeKeys: number;
}

export interface SetupInput {
  companyId: string;
  /** The mapping's Tally company name. */
  mappingCompany: string;
  conn: {
    clientId: string | null;
    tallyCompanyName: string;
    tallyCompanyGuid: string | null;
    lastHelloAt: Date | null;
    companyOpen: boolean;
    wrongCompany: boolean;
    /** A connector app is paired and said no hello within CONNECTOR_ALIVE_MS: what it said last is not known to hold now. */
    silent: boolean;
    tallyReachable: boolean;
    /** The connector's word for why Tally does not answer: NOT_RUNNING, NOT_ANSWERING or SLOW. */
    tallyTrouble: string | null;
  } | null;
  /** The pairing's app (or the one chosen before pairing); null: none named, or auth has none; 'UNREAD': auth could not be read. */
  app: SetupApp | null | 'UNREAD';
  /** Whether an app is named at all (a simulated pairing may have none). */
  appNamed: boolean;
  wanted: WantedNames;
  /**
   * Tally's lists as last read; null: not read yet. Voucher types by lower-case name (Tally ignores case), with whether each is active
   * and how its default series numbers (0.2.0 step 5-6); masters by exact name.
   */
  types: Map<string, TypeFound> | null;
  ledgers: Set<string> | null;
  groups: Set<string> | null;
}

/** A voucher type as last read from Tally: active (ISACTIVE), its default series' numbering method, and whether it keeps numbers (Retain, D2-2b). */
export interface TypeFound {
  active: boolean;
  method: string;
  retains: boolean;
}

const shownName = (w: WantedName) => (w.bank ? maskBank(w.name) : w.name);

/**
 * One mapped voucher type against Tally's types (0.2.0 step 5-6): not mapped, not in Tally, or not active there is MISSING (Tally
 * would refuse its vouchers: the queue holds them, VOUCHER_TYPE_INACTIVE); found and active is OK, with how it numbers, and where
 * Tally numbers it and renumbers later vouchers, the D2-2b setting to make before production.
 */
function typeCheck(w: WantedName, found: Map<string, TypeFound> | null): SetupCheck {
  const base = { area: 'VOUCHER_TYPE' as const, key: w.key };
  if (!w.name.trim()) return { ...base, name: null, state: 'MISSING', text: `No voucher type is mapped for ${w.key.replace('voucherTypes.', '')}: its documents would have nowhere to go in Tally. Name the type in the Tally mapping.` };
  if (!found) return { ...base, name: w.name, state: 'NOT_READ', text: 'Tally’s voucher types are not read yet.' };
  const t = found.get(w.name.toLowerCase());
  if (!t) return { ...base, name: w.name, state: 'MISSING', text: `Tally has no voucher type named "${w.name}": create it in Tally, or correct the mapping.` };
  if (!t.active) return { ...base, name: w.name, state: 'MISSING', text: `"${w.name}" is not active in Tally (Activate this voucher type: No): Tally would refuse its vouchers, so they wait. Activate it in Tally, or correct the mapping.` };
  const method = t.method || 'not stated';
  const manual = /^(manual|none)$/i.test(t.method.trim());
  const retain = !manual && !t.retains ? ' Tally renumbers later vouchers of this type when one is put in before them or deleted: set it to keep the original numbers (Retain) before production (D2-2b).' : '';
  return { ...base, name: w.name, state: 'OK', text: `In Tally, active; numbering ${method}.${retain}` };
}

/**
 * Whether the paired company is open in Tally, as the connector last said (15 Dec 2026: a closed Tally, or a connector gone silent, read
 * "The company is not open"). Silent is NOT_READ, since nobody knows now; then the nearest cause first: Tally closed, Tally not
 * answering, another company loaded, this one not loaded.
 */
function openCheck(c: NonNullable<SetupInput['conn']>): SetupCheck {
  const is = (state: SetupState, text: string): SetupCheck => ({ area: 'COMPANY', key: 'company.open', name: c.tallyCompanyName, state, text });
  if (!c.lastHelloAt) return is('NOT_READ', 'Waiting for the connector’s first hello.');
  if (c.silent) {
    const last = c.tallyTrouble === 'NOT_RUNNING' ? ' It last said that Tally was closed.' : '';
    return is('NOT_READ', `The connector on the Tally PC is not reporting.${last} Check that the PC is on and online, and that the connector is running.`);
  }
  if (!c.tallyReachable) return is('MISSING', c.tallyTrouble === 'NOT_RUNNING' ? 'Tally is closed on the PC: open TallyPrime and load this company.' : 'Tally does not answer on the PC: look for an error window there.');
  if (c.wrongCompany) return is('MISSING', 'The connector finds another company loaded in Tally: load this one.');
  if (!c.companyOpen) return is('MISSING', 'Tally is open on the PC, but this company is not loaded: load it.');
  return is('OK', 'Open in Tally on the PC.');
}

/** The checks, in the setup's order: the app, the company, then voucher types, ledgers and groups. */
export function setupChecks(i: SetupInput): SetupCheck[] {
  const out: SetupCheck[] = [];
  // The external app
  if (!i.appNamed) {
    out.push({ area: 'APP', key: 'app.found', name: null, state: 'NOT_READ', text: 'No external app named yet: choose or create one for this Tally PC.' });
  } else if (i.app === 'UNREAD') {
    out.push({ area: 'APP', key: 'app.found', name: null, state: 'NOT_READ', text: 'The external apps could not be read just now: try again in a moment.' });
  } else if (!i.app || i.app.type !== 'TALLY_CONNECTOR') {
    out.push({ area: 'APP', key: 'app.found', name: null, state: 'MISSING', text: 'No Tally connector app has this client id: create one on External apps.' });
  } else {
    const a = i.app;
    out.push({ area: 'APP', key: 'app.found', name: null, state: 'OK', text: 'The external app is a Tally connector.' });
    out.push(
      a.status === 'DISABLED' ? { area: 'APP', key: 'app.active', name: null, state: 'MISSING', text: 'The external app is disabled: its connector cannot sign in.' }
      : a.status === 'PENDING' || a.activeKeys < 1 ? { area: 'APP', key: 'app.active', name: null, state: 'MISSING', text: 'The connector has not enrolled yet: run its enroll command on the Tally PC with the one-time code.' }
      : { area: 'APP', key: 'app.active', name: null, state: 'OK', text: `Enrolled, with ${a.activeKeys} active key${a.activeKeys === 1 ? '' : 's'}.` },
    );
    out.push(
      a.companies.includes(i.companyId) ? { area: 'APP', key: 'app.company', name: i.companyId, state: 'OK', text: `The app may use ${i.companyId}.` }
      : { area: 'APP', key: 'app.company', name: i.companyId, state: 'MISSING', text: `The app may not use ${i.companyId}: add the book to it on External apps.` },
    );
  }
  // The company: the mapping, the pairing and what the connector found open in Tally
  const c = i.conn;
  if (!c) {
    out.push({ area: 'COMPANY', key: 'company.paired', name: i.mappingCompany, state: 'NOT_READ', text: 'Not paired yet.' });
  } else {
    out.push(
      c.tallyCompanyName === i.mappingCompany ? { area: 'COMPANY', key: 'company.mapping', name: c.tallyCompanyName, state: 'OK', text: 'The connection and the Tally settings name the same company.' }
      : { area: 'COMPANY', key: 'company.mapping', name: c.tallyCompanyName, state: 'MISSING', text: `The connection names "${c.tallyCompanyName}" but the Tally settings name "${i.mappingCompany}": correct one of them.` },
    );
    out.push(openCheck(c));
  }
  // Voucher types, ledgers and groups against Tally's lists
  const against = (area: SetupArea, wanted: WantedName[], found: Set<string> | null, what: string, key: (n: string) => string) => {
    for (const w of wanted) {
      if (w.bank && !w.name.trim()) {
        out.push({ area, key: w.key, name: null, state: 'MISSING', text: `No bank is chosen for ${TENDER_WORD[w.key.replace('tenderBanks.', '') as BankMode]}: such receipts would wait for a person. Choose it under Names.` });
        continue;
      }
      const name = shownName(w);
      if (!found) out.push({ area, key: w.key, name, state: 'NOT_READ', text: `Tally’s ${what}s are not read yet.` });
      else if (found.has(key(w.name))) out.push({ area, key: w.key, name, state: 'OK', text: `In Tally.` });
      else out.push({ area, key: w.key, name, state: 'MISSING', text: `Tally has no ${what} named "${name}": create it in Tally, or correct the mapping.` });
    }
  };
  for (const w of i.wanted.types) out.push(typeCheck(w, i.types));
  against('LEDGER', i.wanted.ledgers, i.ledgers, 'ledger', (n) => n);
  against('GROUP', i.wanted.groups, i.groups, 'group', (n) => n);
  return out;
}

export interface SetupSummary {
  ok: number;
  missing: number;
  notRead: number;
}

export function setupSummary(checks: SetupCheck[]): SetupSummary {
  return {
    ok: checks.filter((c) => c.state === 'OK').length,
    missing: checks.filter((c) => c.state === 'MISSING').length,
    notRead: checks.filter((c) => c.state === 'NOT_READ').length,
  };
}
