// The words people see (demo console.ts): kinds, states, what to do about each problem, and the chip.
import type { TallyErrorCode, TallyJobKind, TallyJobState } from './types';

export const SIMULATED_BANNER = 'Simulated: nothing is sent to a real Tally';
export const XML_HONESTY = 'This XML follows the client’s real vouchers, but whether Tally accepts it is unproven until the write test on a test copy.';

export const KIND_LABEL: Record<TallyJobKind, string> = {
  LEDGER_CUSTOMER: 'Customer ledger', LEDGER_SUPPLIER: 'Supplier ledger', STOCK_ITEM: 'Stock item', WM_ITEM: 'World Market item', SALES: 'Sales invoice', RECEIPT: 'Receipt', PURCHASE: 'Supplier bill', SUPPLIER_PAYMENT: 'Supplier payment',
  CREDIT_NOTE: 'Credit note', CN_REFUND: 'Refund on a credit note', STOCK_TRANSFER: 'Godown transfer', STOCK_DOC: 'Stock adjustment or write-off', PETTY_CASH: 'Petty cash', CASH_TO_MD: 'Cash to the MD', CONTRA: 'Contra',
};

export const STATE_LABEL: Record<TallyJobState, string> = { QUEUED: 'Queued', HELD: 'Held', SENDING: 'Sending', SYNCED: 'In Tally', VERIFIED: 'Verified', FAILED: 'Failed', DLQ: 'Needs a person', DRIFT: 'Differs', SUPERSEDED: 'Replaced', RESOLVED: 'Resolved with a note' };
export const STATES: TallyJobState[] = ['QUEUED', 'HELD', 'SENDING', 'SYNCED', 'VERIFIED', 'FAILED', 'DLQ', 'DRIFT', 'SUPERSEDED', 'RESOLVED'];

/** What a person should do about each problem, in plain words (business logic section 7.2). */
export const HOW_TO_FIX: Partial<Record<TallyErrorCode, string>> = {
  UNKNOWN_LEDGER: 'The name in the app no longer matches Tally. Enter the name Tally holds (Fix mapping and retry).',
  UNKNOWN_ITEM: 'The name in the app no longer matches Tally. Enter the name Tally holds (Fix mapping and retry).',
  NO_TALLY_NAME: 'Set the Tally name, then this job goes (Fix mapping and retry).',
  UNKNOWN_UNIT: 'The unit is not in this company’s Tally. Correct the unit, or resolve this with a note.',
  DATE_LOCKED: 'Ask accounts to open the period in Tally, then Retry.',
  DUPLICATE_NUMBER: 'Someone used this number directly in Tally. Settle that entry under Differences, then Retry.',
  DUPLICATE_LEFT_OUT: 'That entry is already settled, so nothing is left to do under Differences. Accounts renumbers or deletes it in Tally, then Retry. Or resolve this job with a note.',
  AMOUNT_MISMATCH: 'The document’s stored figures do not match its own arithmetic, so it was not sent. Tell the developer.',
  BUILD_FAILED: 'The voucher could not be built. Tell the developer.',
  REFUSED_BY_AGENT: 'The agent on the Tally PC refused this request. Tell the developer.',
  TALLY_ERROR: 'Tally answered with an error this service cannot read. Tell the developer.',
  VOUCHER_MISSING: 'The voucher is gone from Tally. Re-send it from Differences, or resolve this with a note.',
  WRONG_COMPANY: 'Tally has another company loaded, not the paired one. Open the right company in Tally, then Retry.',
  EXPORT_TOO_LARGE: 'Tally’s copy of this voucher is larger than an upload may be, so it could not be read back. Check it in Tally, then resolve this with a note, or tell the developer.',
};

export interface TallyChipView {
  label: string;
  tone: 'slate' | 'emerald' | 'amber' | 'rose';
}

/** Document → chip word. No values, no names. A replaced job shows nothing. */
export function chipFor(s: TallyJobState): TallyChipView | null {
  switch (s) {
    case 'QUEUED': case 'HELD': case 'SENDING': return { label: 'Queued', tone: 'slate' };
    case 'SYNCED': case 'VERIFIED': return { label: 'In Tally', tone: 'emerald' };
    case 'FAILED': case 'DLQ': return { label: 'Failed: see supervisor', tone: 'rose' };
    case 'DRIFT': return { label: 'Differs from Tally: see supervisor', tone: 'amber' };
    case 'RESOLVED': return { label: 'Settled by supervisor', tone: 'slate' };
    case 'SUPERSEDED': return null;
  }
}

export const DIFFERENCE_KIND_LABEL: Record<string, string> = { EDITED: 'Edited in Tally', DELETED: 'Missing from Tally', DIRECT: 'Entered only in Tally' };

/** "₹1,234.50", Indian grouping. Only for values a tally:view caller already sees. */
export function inr(n: number): string {
  return `₹${n.toLocaleString('en-IN', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
}
