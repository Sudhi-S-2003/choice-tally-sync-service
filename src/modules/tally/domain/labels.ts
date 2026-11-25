// The words people see (demo console.ts): kinds, states, what to do about each problem, and the chip.
import type { TallyErrorCode, TallyJobKind, TallyJobState } from './types';

export const SIMULATED_BANNER = 'Simulated: nothing is sent to a real Tally';
export const XML_HONESTY = 'This XML follows the client’s real vouchers, but whether Tally accepts it is unproven until the write test on a test copy.';

export const KIND_LABEL: Record<TallyJobKind, string> = {
  LEDGER_CUSTOMER: 'Customer ledger', LEDGER_SUPPLIER: 'Supplier ledger', STOCK_ITEM: 'Stock item', WM_ITEM: 'World Market item', SALES: 'Sales invoice', RECEIPT: 'Receipt', PURCHASE: 'Supplier bill', SUPPLIER_PAYMENT: 'Supplier payment',
  CREDIT_NOTE: 'Credit note', CN_REFUND: 'Refund on a credit note', STOCK_TRANSFER: 'Godown transfer', STOCK_DOC: 'Stock adjustment or write-off', PETTY_CASH: 'Petty cash', CASH_TO_MD: 'Cash to the MD', CONTRA: 'Contra',
};

export const STATE_LABEL: Record<TallyJobState, string> = { QUEUED: 'Queued', HELD: 'Held', SENDING: 'Sending', SYNCED: 'In Tally', VERIFIED: 'Verified', FAILED: 'Failed', DLQ: 'Needs a person', DRIFT: 'Differs', SUPERSEDED: 'Replaced', RESOLVED: 'Resolved with a note', WITHDRAWN: 'Withdrawn: cancelled before it was sent' };
export const STATES: TallyJobState[] = ['QUEUED', 'HELD', 'SENDING', 'SYNCED', 'VERIFIED', 'FAILED', 'DLQ', 'DRIFT', 'SUPERSEDED', 'RESOLVED', 'WITHDRAWN'];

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
  TALLY_STOPPED_ON_IT: 'Tally stopped while it worked on this document. It is never sent again by itself: check the document and Tally first, then Retry, or enter it in Tally by hand and resolve this with a note.',
  CHANGED_IN_TALLY: 'Someone changed this voucher in Tally since the app and Tally last agreed. Settle it under Differences: the app’s change waits until then.',
  VOUCHER_TYPE_UNSAFE: 'Tally could give this voucher another number, or let the number be used twice. Ask accounts to set the number series of its voucher type (Manual, or Automatic with Manual Override, and Prevent Duplicates).',
  IDENTITY_MISMATCH: 'Tally holds another voucher under the id it gave for this one. Check both in Tally, then Retry, or resolve this with a note.',
  EXPORT_SHAPE: 'Tally’s answer did not carry the app’s reference, so nothing in it can be trusted. Tell the developer.',
  WRONG_ACTION: 'Tally did something else than it was asked: it changed a voucher instead of making one, or made one instead of changing one. Look at this document in Tally (its edit log, and whether it is there twice), then Retry: it is looked up first and not sent again if it is there.',
  NOT_APPLIED: 'Tally took the change without an error and did not apply it. Look at the document in Tally, then Retry: it is looked up first and sent again only if it still differs.',
  MASTER_CHANGED: 'Someone changed this ledger or item in Tally since the app last set it. Retry sends the app’s version over what is shown here; Resolve with a note keeps Tally’s.',
  MASTER_DIFFERS: 'Tally holds this ledger or item with other values than were sent. Correct it in Tally and Retry, or Resolve with a note to keep Tally’s.',
  PERIOD_NOT_SHOWN: 'The period open in Tally does not show this date, so whether Tally holds it cannot be seen. Set the period in Tally to the whole financial year (Alt+F2): it goes on by itself.',
  NO_REPLY: 'Tally, or the agent, gave no answer to this several times. Whether Tally holds it is not known: look in Tally first. Retry looks it up before anything is sent.',
  EXPORT_TOO_LARGE: 'Tally’s answer held one object over 5 MB, or could not be cut into parts, so it could not be read back. Check it in Tally, then resolve this with a note, or tell the developer.',
};

export interface TallyChipView {
  label: string;
  tone: 'slate' | 'emerald' | 'amber' | 'rose';
}

/** Confirmed in Tally; Tally stopped just after, and it could not be read again. */
export const NOT_CHECKED_LABEL = 'In Tally, not checked again after a stop';

/** Document → chip word. No values, no names. A replaced job shows nothing. */
export function chipFor(s: TallyJobState, notChecked = false): TallyChipView | null {
  switch (s) {
    case 'QUEUED': case 'HELD': case 'SENDING': return { label: 'Queued', tone: 'slate' };
    case 'SYNCED': case 'VERIFIED': return notChecked ? { label: NOT_CHECKED_LABEL, tone: 'amber' } : { label: 'In Tally', tone: 'emerald' };
    case 'FAILED': case 'DLQ': return { label: 'Failed: see supervisor', tone: 'rose' };
    case 'DRIFT': return { label: 'Differs from Tally: see supervisor', tone: 'amber' };
    case 'RESOLVED': return { label: 'Settled by supervisor', tone: 'slate' };
    case 'SUPERSEDED': return null;
    case 'WITHDRAWN': return { label: 'Cancelled before it reached Tally', tone: 'slate' };
  }
}

export const DIFFERENCE_KIND_LABEL: Record<string, string> = {
  EDITED: 'Edited in Tally', DELETED: 'Missing from Tally', DIRECT: 'Entered only in Tally', SAME_REFERENCE: 'Second voucher with the same reference', IDENTITY_MISMATCH: 'Not recognisably the same voucher',
};

/** What each way of settling a difference does, in plain words (P4 section 7: what a person sees). */
export const CHOICE_TEXT: Record<'resend' | 'accept' | 'resolve' | 'removed' | 'bring-in', Partial<Record<string, string>>> = {
  resend: {
    EDITED: 'Sends the app’s version to Tally. It replaces the version shown here, and only that one: if someone changes the voucher again meanwhile, nothing is sent.',
    DELETED: 'Sends the document to Tally again with the same reference, looked up first.',
  },
  accept: { EDITED: 'Keeps Tally’s version. The document in the app does not change.', DELETED: 'Keeps it out of Tally. The document in the app does not change.' },
  resolve: {
    EDITED: 'Closes this with a note. Tally keeps its version and the document in the app does not change.', DELETED: 'Closes this with a note. Nothing is sent.', DIRECT: 'Closes this with a note. The entry stays only in Tally.',
    SAME_REFERENCE: 'Closes this with a note. The second voucher stays in Tally.', IDENTITY_MISMATCH: 'Closes this with a note. What Tally holds now is kept as this voucher.',
  },
  removed: { DIRECT: 'Records that the entry was deleted in Tally.', SAME_REFERENCE: 'Records that the second voucher was deleted in Tally.' },
  'bring-in': { DIRECT: 'Makes the document in the app, checked first. Nothing is sent to Tally.' },
};

/** "₹1,234.50", Indian grouping. Only for values a tally:view caller already sees. */
export function inr(n: number): string {
  return `₹${n.toLocaleString('en-IN', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
}
