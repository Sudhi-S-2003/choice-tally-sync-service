// Per-company names in Tally (demo mapping.ts, tally-mapping.md §2, §3, §5, database-and-seed.md §3.17): exact spelling and
// spacing matter (`Sales ( I ) Instituitions`); capitals do not, as Tally ignores case (Names takes Tally's own spelling). Bank ledgers are never here: their names can hold account numbers.
//
// One difference from the demo, on purpose (plan section 3): the demo reads a null tallyName as "no name" (mapping.ts:84),
// but the ERP's null only means "not set", so a customer, supplier or item with no Tally name goes by its ERP name and the
// pre-flight check then tests that name. Banks and expense heads go by their ERP name too when no Tally name is set, as the
// demo's bankLedger and headLedger do; pre-flight tests that name once Tally's master list is known.
import type { Book, CustomerRow, GodownRow, HeadRow, ItemRow, MappingData, NameOverride, SupplierRow, BankRow, UnitEntry } from './types';

export function defaultMapping(company: string): MappingData {
  const shared = {
    tenderBanks: { UPI: null, BANK: null, CARD: null, CHEQUE: null },
    batch: 'Primary Batch',
    godown: 'Main Location',
    wmPrefix: 'WM-',
    wmStockGroup: 'WOLRD MARKET', // spelled so in Tally
    priceUdf: { tag: '_UDF_788535242', index: 6089 },
    debtorsGroup: 'Sundry Debtors',
    creditorsGroup: 'Sundry Creditors for Purchases',
    // Filled from Tally's master list each time it is read (auto entries); a person's entries (PUT /tally/mapping) stay and
    // win. Until the list is read, a quantity goes in the ERP's own unit name, as the demo does (resolveUnit)
    units: [],
    backupWindows: [],
    // D-N10 settled decision 2: a sale cancelled after its voucher left is cancelled in Tally (before, its job is withdrawn). False holds those
    sendSalesCancel: true,
    typeCheck: 'WARN' as const,
  };
  const common = { creditNote: 'Credit Note', purchase: 'Purchase', receipt: 'Receipt', payment: 'Payment', contra: 'Contra', stockJournal: 'Stock Journal' };
  const taxes = { sales: 'GST SALES', cgst: 'CGST', sgst: 'SGST', igst: 'IGST', roundOff: 'ROUNDED OFF' };
  return company === 'FS'
    ? {
        ...shared,
        tallyCompany: 'FOOD SOLUTIONS',
        voucherTypes: { salesInstitutional: 'Sales ( I ) Instituitions', salesRetail: 'Sales (R) Retailers', salesLulu: 'Sales - Lulu', ...common },
        ledgers: { ...taxes, purchaseLocal: 'Purchase', purchaseInterstate: 'Purchase' },
      }
    : {
        ...shared,
        tallyCompany: 'CHOICE TRADE LINKS',
        voucherTypes: { salesInstitutional: 'Sales (I) Institutions', salesRetail: 'Sales (R) Retail', salesLulu: 'Sales - Lulu', ...common },
        ledgers: { ...taxes, purchaseLocal: 'LOCAL PURCHASE', purchaseInterstate: 'INTERSTATE PURCHASE' },
      };
}

/** The system ledgers' defaults when an owner has no row (A3, A4): the same values the owners' views fall back to. */
export const DEFAULT_SETTINGS: Record<string, { discount: string; freight: string; officeCash: string; mdCash: string }> = {
  CTL: { discount: 'Trade Discount', freight: 'CARRIAGE OUTWARDS', officeCash: 'CASH IN HAND - OFFICE', mdCash: 'CASH TAKEN BY MD' },
  FS: { discount: 'DISCOUNT ALLOWED', freight: 'PACKING AND FORWARDING', officeCash: 'CASH IN HAND - OFFICE', mdCash: 'CASH TAKEN BY MD' },
};

/** The sales series and the voucher type each one posts to: institutional, retail, Lulu. */
export const SALES_SERIES: Record<string, { company: string; type: 'INST' | 'RET' | 'LULU' }> = {
  CW: { company: 'CTL', type: 'INST' }, CR: { company: 'CTL', type: 'RET' }, CLU: { company: 'CTL', type: 'LULU' },
  FW: { company: 'FS', type: 'INST' }, FR: { company: 'FS', type: 'RET' }, FLU: { company: 'FS', type: 'LULU' },
};

/** The credit note series key. Each company numbers its own notes. */
export const CREDIT_NOTE_SERIES = 'CN';

/** Each company's own credit note prefix, as customer-receivables mints it (CREDIT_NOTE_PREFIXES there): CTL/CN-281/26-27. */
export const CREDIT_NOTE_PREFIXES: Record<string, string> = { CTL: 'CTL/CN', FS: 'FS/CN' };
export const creditNotePrefix = (companyId: string) => CREDIT_NOTE_PREFIXES[companyId] ?? `${companyId}/CN`;

/**
 * A credit note number on the company's own CN series (CTL/CN-281/26-27, or ctl/cn-0281/26-27 as Tally may write it): its serial and
 * year, as receivables reads it (onCreditNoteSeries). Any other format, another company's prefix or a type of Tally's own (TCN-90000),
 * is null: such a note is in no series of the app, never waited for in number order and never moves it.
 */
export function onCreditNoteSeries(companyId: string, no: string | null | undefined): { value: number; fy: string | null } | null {
  const prefix = creditNotePrefix(companyId).replace(/[.*+?^${}()|[\]\\/]/g, '\\$&');
  const m = new RegExp(`^${prefix}-(\\d{1,9})(?:/(\\d{2}-\\d{2}))?$`, 'i').exec((no ?? '').trim());
  const value = m ? Number(m[1]) : 0;
  return m && value >= 1 ? { value, fy: m[2] ?? null } : null;
}

/** GST state codes (first two digits of a GSTIN) → state names as Tally lists them (demo lib/gstStates.ts). */
export const GST_STATES: Record<string, string> = {
  '01': 'Jammu & Kashmir', '02': 'Himachal Pradesh', '03': 'Punjab', '04': 'Chandigarh', '05': 'Uttarakhand', '06': 'Haryana', '07': 'Delhi',
  '08': 'Rajasthan', '09': 'Uttar Pradesh', '10': 'Bihar', '11': 'Sikkim', '12': 'Arunachal Pradesh', '13': 'Nagaland', '14': 'Manipur',
  '15': 'Mizoram', '16': 'Tripura', '17': 'Meghalaya', '18': 'Assam', '19': 'West Bengal', '20': 'Jharkhand', '21': 'Odisha', '22': 'Chhattisgarh',
  '23': 'Madhya Pradesh', '24': 'Gujarat', '26': 'Dadra & Nagar Haveli and Daman & Diu', '27': 'Maharashtra', '29': 'Karnataka', '30': 'Goa',
  '31': 'Lakshadweep', '32': 'Kerala', '33': 'Tamil Nadu', '34': 'Puducherry', '35': 'Andaman & Nicobar Islands', '36': 'Telangana',
  '37': 'Andhra Pradesh', '38': 'Ladakh',
};

/** The demo's stateName: the name, else the code itself; null only when there is no code. */
export const stateName = (code: string | null | undefined) => (code ? GST_STATES[code] ?? code : null);

export const isWmGodown = (g: Pick<GodownRow, 'tally_posting'> | undefined | null) => g?.tally_posting === 'WM_ITEMS';

/** The settings a person can give a Tally name to (TallyNameOverride LEDGER_SETTING). */
export type SettingLedger = 'OFFICE_CASH' | 'MD_CASH' | 'FREIGHT' | 'DISCOUNT';

export const SETTING_LABEL: Record<SettingLedger, string> = {
  OFFICE_CASH: 'The office cash ledger',
  MD_CASH: 'The cash-to-MD ledger',
  FREIGHT: 'The freight ledger',
  DISCOUNT: 'The discount ledger',
};

const MAX_RENAMES = 10;

/**
 * Two names are the same Tally master when they match trimmed, with runs of spaces as one, in any case (the inventory service's
 * tallyNameKey). The ERP's imports tidy extra spaces, so "ITEM (1)  KG" in Tally is "ITEM (1) KG" in the ERP.
 */
export const tallyNameKey = (name: string) => tidyName(name).toLowerCase();

/** A name as the ERP's imports keep it: no spaces at the ends, one between words, the capitals as they were. */
export const tidyName = (name: string) => name.trim().replace(/\s+/g, ' ');

/**
 * Tally's own names, found by the lower-case name and by tallyNameKey. A name that differs only in capitals comes first; a key that two of
 * Tally's names share finds neither, so nothing is guessed and pre-flight gives it to a person.
 */
export function spellingByKey(names: Iterable<string>): Map<string, string> {
  const out = new Map<string, string>();
  const loose = new Map<string, string | null>();
  for (const n of names) {
    out.set(n.toLowerCase(), n);
    const key = tallyNameKey(n);
    const other = loose.get(key);
    loose.set(key, other === null || (other && other.toLowerCase() !== n.toLowerCase()) ? null : n);
  }
  for (const [key, n] of loose) if (n !== null && !out.has(key)) out.set(key, n);
  return out;
}

/**
 * Which Tally name to use (business logic section 2.1): TallyNameOverride first, then the owner's Tally name, then its name;
 * then a rename Tally made (LEDGER_NAME, ITEM_NAME), so older names follow a confirmed rename; last of all, Tally's own
 * spelling of that name once its list is read (Book.spelling): "GST SALES" goes as the "GST Sales" Tally holds, extra spaces too.
 */
export class Names {
  private readonly byKey = new Map<string, string>();
  private readonly renames = new Map<string, string>();

  constructor(private readonly book: Pick<Book, 'mapping' | 'settings' | 'companyId' | 'spelling'> & { overrides: NameOverride[] }) {
    for (const o of book.overrides) {
      this.byKey.set(`${o.subjectKind}:${o.subjectId}`, o.tallyName);
      // A rename is of a name, not of an id: found whatever its capitals
      if (o.subjectKind === 'LEDGER_NAME' || o.subjectKind === 'ITEM_NAME') this.renames.set(`${o.subjectKind}:${o.subjectId.toLowerCase()}`, o.tallyName);
    }
  }

  override(kind: string, id: string): string | null {
    return this.byKey.get(`${kind}:${id}`) ?? null;
  }

  private follow(kind: 'LEDGER_NAME' | 'ITEM_NAME', name: string | null): string | null {
    let out = name;
    for (let i = 0; out && i < MAX_RENAMES; i++) {
      const next: string | undefined = this.byKey.get(`${kind}:${out}`) ?? this.renames.get(`${kind}:${out.toLowerCase()}`);
      if (!next || next === out) break;
      out = next;
    }
    const held = kind === 'LEDGER_NAME' ? this.book.spelling?.ledgers : this.book.spelling?.items;
    return out ? held?.get(out.toLowerCase()) ?? held?.get(tallyNameKey(out)) ?? out : out;
  }

  ledger(name: string | null | undefined): string | null {
    return this.follow('LEDGER_NAME', name?.trim() ? name : null);
  }

  item(name: string | null | undefined): string | null {
    return this.follow('ITEM_NAME', name?.trim() ? name : null);
  }

  customer(c: Pick<CustomerRow, 'customer_id' | 'name' | 'tally_name'>): string | null {
    return this.ledger(this.override('CUSTOMER', c.customer_id) ?? c.tally_name ?? c.name);
  }

  supplier(s: Pick<SupplierRow, 'supplier_id' | 'name' | 'tally_name'>): string | null {
    return this.ledger(this.override('SUPPLIER', s.supplier_id) ?? s.tally_name ?? s.name);
  }

  /** The plain item at Main Location. A WM_ONLY item has none. */
  mainItem(it: ItemRow): string | null {
    if (it.wm_link === 'WM_ONLY') return null;
    return this.item(this.override('ITEM', it.item_id) ?? it.tally_name ?? it.name);
  }

  /** Whether this book already has a WM- name for the item, so no WM_ITEM master job is needed. */
  hasWmName(it: ItemRow): boolean {
    return !!(this.override('WM_ITEM', it.item_id) ?? it.wm_tally_name);
  }

  /** The WM- twin: its own name, else the prefix and the main name (which queues the WM- master). */
  wmItem(it: ItemRow): string | null {
    const own = this.override('WM_ITEM', it.item_id) ?? it.wm_tally_name;
    if (own) return this.item(own);
    return this.item(`${this.book.mapping.wmPrefix}${this.override('ITEM', it.item_id) ?? it.tally_name ?? it.name}`);
  }

  /** The stock item a quantity at a godown posts to: the WM- item at World Market, else the plain item. */
  itemAt(it: ItemRow, godown: GodownRow | undefined | null): string | null {
    return isWmGodown(godown) ? this.wmItem(it) : this.mainItem(it);
  }

  /** A stock item master's own name (demo itemMaster): a WM_ONLY item goes by its WM- name. */
  itemMasterName(it: ItemRow): string | null {
    if (it.wm_link === 'WM_ONLY') return this.item(this.override('WM_ITEM', it.item_id) ?? it.wm_tally_name);
    return this.mainItem(it);
  }

  /** A bank's ledger: a person's override, else its Tally name, else its ERP name (demo bankLedger). */
  bank(b: BankRow | undefined): string | null {
    return b ? this.ledger(this.override('BANK', b.bank_id) ?? b.tally_name ?? b.name) : null;
  }

  /** An expense head's ledger: a person's override, else its Tally name, else its ERP name (demo headLedger). */
  head(h: HeadRow | undefined, headId: string): string | null {
    return this.ledger(this.override('HEAD', h?.head_id ?? headId) ?? h?.tally_name ?? h?.name ?? null);
  }

  /** Office cash, MD, freight and discount ledgers: a person's override, else the owner's setting. */
  setting(which: SettingLedger): string | null {
    const s = this.book.settings;
    const fallback = DEFAULT_SETTINGS[this.book.companyId] ?? DEFAULT_SETTINGS.CTL;
    const owner =
      which === 'OFFICE_CASH' ? s.officeCashLedger ?? fallback.officeCash
      : which === 'MD_CASH' ? s.mdCashLedger ?? fallback.mdCash
      : which === 'FREIGHT' ? s.freightLedger ?? fallback.freight
      : s.discountLedger ?? fallback.discount;
    return this.ledger(this.override('LEDGER_SETTING', which) ?? owner);
  }

  /** A ledger from the mapping (GST SALES, CGST, ROUNDED OFF, purchase ledgers). */
  mapped(key: keyof MappingData['ledgers']): string | null {
    return this.ledger(this.book.mapping.ledgers[key]);
  }
}

/** Decimals for an ERP unit while Tally's unit list is not known and the item gives none. */
export const DEFAULT_UNIT_DECIMALS = 3;

/**
 * The Tally unit a quantity in an ERP unit goes in, with its decimals. A person's entry wins (matched on its `erp` name, else
 * its own name; exact first, then ignoring case). Then the Tally unit of the same name from Tally's master list (`auto`),
 * exact first, then ignoring case. While Tally's list has not been read (no auto entry at all), the ERP unit's own name and
 * decimals, as the demo does. Null: Tally's list is known and holds no such unit (UNKNOWN_UNIT).
 */
export function resolveUnit(units: UnitEntry[], erpUnit: string, erpDecimals: number | null | undefined): { name: string; decimals: number } | null {
  const lower = erpUnit.trim().toLowerCase();
  const manual = units.filter((u) => !u.auto);
  const auto = units.filter((u) => u.auto);
  const key = (u: UnitEntry) => u.erp ?? u.name;
  const hit =
    manual.find((u) => key(u) === erpUnit) ?? manual.find((u) => key(u).trim().toLowerCase() === lower) ??
    auto.find((u) => u.name === erpUnit) ?? auto.find((u) => u.name.trim().toLowerCase() === lower);
  if (hit) return { name: hit.name, decimals: hit.decimals };
  if (auto.length) return null;
  return { name: erpUnit, decimals: Number.isInteger(erpDecimals) ? (erpDecimals as number) : DEFAULT_UNIT_DECIMALS };
}

/**
 * The unit list after Tally's master list was read: a person's entries kept as they are, every unit Tally holds as an auto
 * entry with its decimals (0 when the export gives none, Tally's own default).
 */
export function unitsFromTally(current: UnitEntry[], tallyUnits: { name: string; decimals: number | null }[]): UnitEntry[] {
  const manual = current.filter((u) => !u.auto);
  const seen = new Set<string>();
  const auto: UnitEntry[] = [];
  for (const u of tallyUnits) {
    if (seen.has(u.name)) continue;
    seen.add(u.name);
    auto.push({ name: u.name, decimals: Number.isInteger(u.decimals) ? (u.decimals as number) : 0, auto: true });
  }
  return [...manual, ...auto];
}

/** Tally's own words, or a ledger's name that may be a bank's: a long run of digits keeps its last four. */
export const maskDigits = (text: string): string => text.replace(/\d{9,}/g, (m) => `••••${m.slice(-4)}`);

/** Masks a bank's name to its last 4 characters, as office cash narrations do: "HDFC ••••1234". */
export function maskBank(name: string | null | undefined): string {
  if (!name) return '';
  const words = name.trim().split(/\s+/);
  const lead = words.length > 1 && !/\d/.test(words[0]) ? `${words[0]} ` : '';
  const compact = name.replace(/\s+/g, '');
  return `${lead}••••${compact.slice(-4)}`;
}

/**
 * TallyNameOverride.source of a rename a person gave before Tally's master list was read: used at once, and checked when the
 * list next arrives (confirmed as RENAMED, or taken back).
 */
export const UNCHECKED_RENAME = 'RENAMED_UNCHECKED';
