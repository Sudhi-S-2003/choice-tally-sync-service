// The words people see (demo console.ts): kinds, states, what to do about each problem, and the chip.
import type { Standing, TallyErrorCode, TallyJobKind, TallyJobState } from './types';

export const SIMULATED_BANNER = 'Simulated: nothing is sent to a real Tally';
/** Under the download of a range of dates: it holds what Tally has taken and what still waits. */
export const XML_HONESTY = 'The file holds these documents as they were sent to Tally, or will be. Whether Tally took one is in its own state.';
/** What is known of a job's XML, said under it: only what its own state proves. */
export function xmlHonesty(j: { mode: string; state: string; notCheckedSince: Date | null }): string {
  if (j.mode === 'SIMULATED') return 'This connection is a simulation: the XML is what would be sent, and the real Tally has not seen it.';
  if (j.state !== 'SYNCED' && j.state !== 'VERIFIED') return 'This is the XML for Tally. Whether Tally took it is in the state and the history above.';
  return j.notCheckedSince ? 'Tally accepted this XML and stopped soon after: it could not be read again since.' : 'Tally accepted this XML.';
}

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
  REFUSED_BY_CONNECTOR: 'The connector on the Tally PC refused this request. Tell the developer.',
  TALLY_ERROR: 'Tally answered with an error this service cannot read. Tell the developer.',
  VOUCHER_MISSING: 'The voucher is gone from Tally. Re-send it from Differences, or resolve this with a note.',
  WRONG_COMPANY: 'Tally has another company loaded, not the paired one. Open the right company in Tally, then Retry.',
  TALLY_STOPPED_ON_IT: 'Tally stopped while it worked on this document. It is never sent again by itself: check the document and Tally first, then Retry, or enter it in Tally by hand and resolve this with a note.',
  CHANGED_IN_TALLY: 'Someone changed this voucher in Tally since the app and Tally last agreed. Settle it under Differences: the app’s change waits until then.',
  VOUCHER_TYPE_UNSAFE: 'The voucher type numbers by hand (Manual) and lets a number be used twice, so the app’s number could clash. Ask accounts to switch Prevent Duplicates on, or set the type to Automatic so Tally gives the numbers.',
  IDENTITY_MISMATCH: 'Tally holds another voucher under the id it gave for this one. Check both in Tally, then Retry, or resolve this with a note.',
  EXPORT_SHAPE: 'Tally’s answer did not carry the app’s reference, so nothing in it can be trusted. Tell the developer.',
  WRONG_ACTION: 'Tally did something else than it was asked: it changed a voucher instead of making one, or made one instead of changing one. Look at this document in Tally (its edit log, and whether it is there twice), then Retry: it is looked up first and not sent again if it is there.',
  NOT_APPLIED: 'Tally took the change without an error and did not apply it. Look at the document in Tally, then Retry: it is looked up first and sent again only if it still differs.',
  MASTER_CHANGED: 'Someone changed this ledger or item in Tally since the app last set it. Retry sends the app’s version over what is shown here; Resolve with a note keeps Tally’s.',
  MASTER_DIFFERS: 'Tally holds this ledger or item with other values than were sent. Correct it in Tally and Retry, or Resolve with a note to keep Tally’s.',
  MASTER_NAME_TAKEN: 'Tally already has a ledger or item of this name that is not linked to this one by its Tally id, so it is not taken over by its name alone. Check it in Tally: if it is the same party or item, Retry links it; if not, Fix gives this one another name.',
  BILL_NOT_IN_TALLY: 'This is set against a bill Tally may not hold (an opening bill, or an invoice from before the sync start, not seen in any voucher read from Tally). Tally would make it a new bill silently. Check the bill in Tally: if it is there under this name, Retry sends it as it is; if not, correct the allocation in the app.',
  VOUCHER_TYPE_NOT_READ: 'This document’s voucher type is not in the voucher types read from Tally, so whether Tally numbers it itself or takes the app’s number is not known, and it is not sent (a Manual type would otherwise get no number). Check the type in Tally (create it, or correct its name in the mapping); it goes by itself at the next types read, or Retry.',
  PERIOD_NOT_SHOWN: 'The period open in Tally does not show this date, so whether Tally holds it cannot be seen. Set the period in Tally to the whole financial year (Alt+F2): it goes on by itself.',
  NO_REPLY: 'Tally, or the connector, gave no answer to this several times. Whether Tally holds it is not known: look in Tally first. Retry looks it up before anything is sent.',
  EXPORT_TOO_LARGE: 'Tally’s answer held one object over 5 MB, or could not be cut into parts, so it could not be read back. Check it in Tally, then resolve this with a note, or tell the developer.',
  CANCEL_FINAL: 'This voucher was cancelled in Tally, and a cancellation is final: altering it or posting it again would bring it back there. Raise a new document in the app for what is wanted now, and resolve this with a note.',
  CANCEL_NOT_CONFIRMED: 'Tally answered the cancellation without an error, but it does not show the voucher as cancelled. Look at it in Tally: Retry looks it up first and cancels it again only if it is still not cancelled; or cancel it there by hand and Retry.',
  SET_AGAINST: 'Tally holds another voucher set against this one’s bill (a receipt, payment or note typed against it), so it was not cancelled. Undo that in Tally or in the app first, then Retry: it is looked up again before anything is sent. Or resolve this with a note to keep it.',
  TALLY_EXCEPTION: 'Tally answered with a data exception, and may have kept what was sent hidden from its normal reports. Check Tally’s data exceptions (Display More Reports > Exception Reports) and correct or delete it there before trying again; Retry looks it up first.',
  DIRECT_ENTRY_NOT_PROVED: 'This voucher was typed in Tally, and the app could not name it there (it has no number in Tally, or its change could not be written in the form Tally takes). Make the change in Tally by hand, then resolve this with a note.',
  MASTER_RENAMED_IN_TALLY: 'The ledger or item in Tally linked to this one by its Tally id now has another name. Rename it back in Tally, or give this one that name in the app, then Retry. Nothing is renamed by itself.',
  MASTER_NOT_IN_TALLY: 'Tally no longer has the ledger or item this one is linked to by its Tally id: it was deleted there, or made again. Check it in Tally, then Retry: it is looked up by its name, as a ledger or item never linked is.',
  VOUCHER_TYPE_INACTIVE: 'This document’s voucher type is not active in Tally (Activate this voucher type: No), so Tally would refuse it, and it is not sent. Ask accounts to activate the type in Tally, or correct the voucher type in the Tally mapping: it goes by itself after the next read of Tally’s voucher types (each night, or Read Tally’s lists again on the setup).',
};

export interface TallyChipView {
  label: string;
  tone: 'slate' | 'emerald' | 'amber' | 'rose';
  /** It is not in Tally and never goes there, so it gets no number from Tally: shown in place of "Number pending" (0.3.0 part E, T2). */
  notSent?: true;
}

/** A document from before the sync start, with no job. */
export const BEFORE_START_CHIP: TallyChipView = { label: 'Not sent to Tally: before the sync start', tone: 'slate', notSent: true };

/** Confirmed in Tally; Tally stopped just after, and it could not be read again. */
export const NOT_CHECKED_LABEL = 'In Tally, not checked again after a stop';

/**
 * Document → chip word. No values, no names. A replaced job shows nothing. `standing`: where its voucher is in Tally, undefined for a
 * document that never had one there.
 */
export function chipFor(s: TallyJobState, notChecked = false, standing?: Standing): TallyChipView | null {
  if (s === 'SYNCED' || s === 'VERIFIED' || s === 'DRIFT' || s === 'RESOLVED') {
    if (standing === 'REMOVED') return { label: 'Removed in Tally', tone: s === 'DRIFT' ? 'amber' : 'slate' };
    if (standing === 'CANCELLED') return { label: 'Cancelled in Tally', tone: s === 'DRIFT' ? 'amber' : 'slate' };
  }
  switch (s) {
    case 'QUEUED': case 'HELD': case 'SENDING': return { label: 'Queued', tone: 'slate' };
    case 'SYNCED': case 'VERIFIED': return notChecked ? { label: NOT_CHECKED_LABEL, tone: 'amber' } : { label: 'In Tally', tone: 'emerald' };
    case 'FAILED': case 'DLQ': return { label: 'Failed: see supervisor', tone: 'rose' };
    case 'DRIFT': return { label: 'Differs from Tally: see supervisor', tone: 'amber' };
    case 'RESOLVED': return standing ? { label: 'Settled by supervisor', tone: 'slate' } : { label: 'Not sent to Tally', tone: 'slate', notSent: true };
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
  accept: { EDITED: 'Keeps Tally’s version. The document in the app does not change.', DELETED: 'Keeps it out of Tally. The document stays in the app, marked Removed in Tally.' },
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
