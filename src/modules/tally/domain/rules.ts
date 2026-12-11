// The queue's fixed rules (demo outbox.ts, connector.ts): which states are done, which errors retry, how long to wait.
import { BUSINESS_ZONE, wallClock } from '../../../common/utils/date.util';
import type { ProblemSubject, TallyErrorCode, TallyJobKind, TallyJobState, TallyLane } from './types';

/** Something a person must fix before this document can go to Tally. Never blocks the document itself. */
export class TallyProblem extends Error {
  constructor(public code: TallyErrorCode, message: string, public subject: ProblemSubject | null = null, public masterRef: string | null = null) {
    super(message);
  }
}

/** The document cannot be built yet, and is not wrong: a receipt whose invoice does not exist yet. The job waits. */
export class TallyWait extends Error {}

/**
 * Whether Tally numbers this voucher type itself is not known: the type is not in the voucher types read from Tally (0.2.0 step 3-1,
 * D2-51's safest option). The job is held (VOUCHER_TYPE_NOT_READ), using no tries, until the types are read: a Manual type would
 * otherwise land with no number.
 */
export class TypeNotRead extends TallyWait {
  constructor(public voucherType: string) {
    super(`Waits for Tally's voucher types to be read: whether Tally numbers "${voucherType}" itself, or takes the app's number, is not known yet, so it is not sent (a Manual type would otherwise land with no number). It goes by itself once the types are read.`);
  }
}

/**
 * Why a job waits whose voucher type Tally lists as not active (0.2.0 step 5-6, VOUCHER_TYPE_INACTIVE): Tally would refuse the voucher,
 * so it is not sent, and goes by itself once a types read shows the type active again.
 */
export function inactiveTypeText(voucherType: string): string {
  return `Waits: the voucher type "${voucherType}" is not active in Tally (Activate this voucher type: No), so Tally would refuse it. Ask accounts to activate it in Tally, or correct the voucher type in the Tally mapping; it goes by itself after the next read of Tally's voucher types (each night, or Read Tally's lists again on the setup).`;
}

/** The Tally sync screen's warning for a mapped voucher type not active in Tally (0.2.0 step 5-6), with or without a job waiting. */
export const INACTIVE_TYPE_WHY = 'Not active in Tally (Activate this voucher type: No): its documents wait and are not sent. Ask accounts to activate it in Tally, or correct the mapping.';

/** A job in one of these no longer blocks anything waiting for it. */
export const DONE_STATES: TallyJobState[] = ['SYNCED', 'VERIFIED', 'DRIFT', 'RESOLVED', 'SUPERSEDED'];
export const isDone = (state: TallyJobState) => DONE_STATES.includes(state);

/**
 * A number of a series no longer waited for: done, or withdrawn (D-N10: the document was cancelled before its voucher left, so its
 * number never reaches Tally and is never used again). Only the series order reads this: what depends on a withdrawn job (its
 * receipt, say) is not released by it, it waits for a person.
 */
export const SERIES_DONE_STATES: TallyJobState[] = [...DONE_STATES, 'WITHDRAWN'];
export const isSeriesDone = (state: TallyJobState) => SERIES_DONE_STATES.includes(state);

/** A CREATE in one of these, never sent (outcome known, no Tally id, Tally never stopped on it), is withdrawn when its document is cancelled (D-N10). */
export const WITHDRAWABLE_STATES: TallyJobState[] = ['QUEUED', 'HELD', 'FAILED', 'DLQ'];

/** Confirmed by Tally: the latest of these by our own sequence is what the app and Tally last agreed on for a document. */
export const CONFIRMED_STATES: TallyJobState[] = ['SYNCED', 'VERIFIED', 'DRIFT'];

/** Waiting to reach Tally: what the "not yet in Tally" count shows. */
export const PENDING_STATES: TallyJobState[] = ['QUEUED', 'HELD', 'SENDING', 'FAILED', 'DLQ'];

/** A difference still waiting for a person: open, or half brought in (Stage 3). Counted and shown as open. */
export const OPEN_DIFFERENCE_STATES = ['OPEN', 'BRINGING_IN'] as ('OPEN' | 'BRINGING_IN')[];

/** On the needs-a-person list. */
export const PERSON_STATES: TallyJobState[] = ['DLQ', 'FAILED'];

/** Older alterations in these are replaced by a newer one (demo createFor). */
export const SUPERSEDABLE_STATES: TallyJobState[] = ['QUEUED', 'HELD', 'FAILED', 'DLQ'];

/** Tally away: retried with backoff, and the rest of the queue waits without using retries. */
export const DOWN_CODES: TallyErrorCode[] = ['TALLY_DOWN', 'COMPANY_NOT_OPEN', 'NO_REPLY'];
export const isDownCode = (code: string | null | undefined) => !!code && (DOWN_CODES as string[]).includes(code);
/** Away as a whole: what failed only for this goes back in line when Tally is there again. Never a step that got no answer from a Tally that is there */
export const AWAY_CODES: TallyErrorCode[] = ['TALLY_DOWN', 'COMPANY_NOT_OPEN'];

/**
 * A stop, a change found in Tally, or a voucher type not read yet (0.2.0 step 3-1) holds the job itself: nothing releases it but what
 * the code says (a person's step; for the type, the next types read, queue.service.ts typesRead).
 */
export const KEPT_HOLDS: TallyErrorCode[] = ['TALLY_STOPPED_ON_IT', 'CHANGED_IN_TALLY', 'VOUCHER_TYPE_NOT_READ'];

/** A lease that ran out because the connector was gone is looked up and goes on at most this often, then a person (P4 4.2). */
export const MAX_LOST_REPLIES = 2;
/** Two stops of one connector's Tally inside this: nothing is leased and nothing read until a person resumes (P4 4.3). */
export const STOP_WINDOW_MS = 30 * 60 * 1000;
export const STOPS_TO_BREAK = 2;
export const KEEP_STOPS = 5;
/** What was confirmed this long before Tally restarted is read back again before anything new is sent (P4 4.4). */
export const RECHECK_BEFORE_MS = 10 * 60 * 1000;
/** Counters not heard for this long were silent: the first ones after it are treated as a restart. The connector sends them every minute. */
export const SILENCE_MS = 3 * 60 * 1000;

/** A read Tally was away for, or whose answer was an error, is asked again not sooner than this; at once when Tally is back. */
export const READ_PAUSE_MS = 60 * 1000;

/** The connector's word that it can ask for known vouchers beside the one looked up (hello tally.kinds), to see whether the open period shows its date. */
export const WITNESS = 'WITNESS';
/** Known vouchers asked for on each side of a date. */
export const WITNESSES_A_SIDE = 2;
/** The open period does not show a date: looked at again after as long as it has been so, at least this, at most that. */
export const HIDDEN_PAUSE_MS = 60 * 1000;
export const HIDDEN_MAX_PAUSE_MS = 15 * 60 * 1000;
/** Still not shown after this long: the house alert, once. */
export const HIDDEN_ALERT_MS = 30 * 60 * 1000;
/** A change whose voucher was edited between its look-up and its sending is looked up again this often; then it goes on that one comparison. */
export const MAX_MOVED = 3;
/** Fewer known vouchers than this all gone is a deletion, never a restore: the night list says. */
export const FEW_KNOWN = 5;
/** An answer that could not be worked here is tried again this often (a lock or an owner that was busy: the second), then a person. */
export const MAX_FAILURES = 5;
export const MAX_BUSY = 30;
/** Tally, open, gives no change counter for this long: said, and the house alert. */
export const NO_COUNTER_MS = 60 * 60 * 1000;
/** An owner's view not read whole for this many rounds: the house alert. */
export const VIEW_ROUNDS = 5;

/** In office hours, the next scan of Tally not before this many times the last one's length (P4 5.4: 1%). */
export const SCAN_BUDGET = 100;
/** A window of at most this many changes brings whole vouchers (P4 3.6.3). */
export const FULL_WINDOW = 100;
/** Whole vouchers asked for in one read (P4 3.6.3). */
export const BODIES_PER_READ = 50;
/** A voucher type with more rows than this is listed month by month (P4 6.1). */
export const TILE_ROWS = 2_000;

/** The office hours of the Tally PC on the business zone's clock: "09:00-20:00". Outside them a scan is free to run. */
export function officeHours(spec: string | undefined): { from: string; to: string } {
  const m = /^([01]\d|2[0-3]):([0-5]\d)-([01]\d|2[0-3]):([0-5]\d)$/.exec((spec ?? '').trim());
  return m ? { from: `${m[1]}:${m[2]}`, to: `${m[3]}:${m[4]}` } : { from: '09:00', to: '20:00' };
}

export const MAX_ATTEMPTS = 5;
/** 2, 4, 8, 16 seconds (demo connector.ts retryLater: 2^attempts). */
export const backoffSeconds = (attempts: number) => 2 ** attempts;

/** A step not reported within this is a lost reply (connector protocol section 8). */
export const LEASE_SECONDS = 120;
/** The connector's long poll, at most. */
export const MAX_WAIT_SECONDS = 25;
/** A connector counts as connected when it said hello within this. */
export const CONNECTOR_ALIVE_MS = 2 * 60 * 1000;
/** Read requests are leased for this long, from when something of their hand-out last arrived (read-templates.ts handoutMoved). */
export const READ_LEASE_SECONDS = 600;

export const MASTER_KINDS: TallyJobKind[] = ['LEDGER_CUSTOMER', 'LEDGER_SUPPLIER', 'STOCK_ITEM', 'WM_ITEM'];
export const isMaster = (k: TallyJobKind) => MASTER_KINDS.includes(k);
export const laneOf = (k: TallyJobKind): TallyLane => (isMaster(k) ? 'MASTER' : 'VOUCHER');
/** The invoice lane (0.2.0 step 3): sales and credit notes wait for their number from Tally, so they are sent before other work. */
export const INVOICE_KINDS: TallyJobKind[] = ['SALES', 'CREDIT_NOTE'];
/** What every ERP reference starts with (D2-38): it names the source, so it is never taken for Tally's own GUID in REMOTEID. */
export const ERP_REF_PREFIX = 'choice-erp:';

/**
 * The ERP reference of a document or master (D2-38, 0.2.0 step 3): `choice-erp:<company>:<KIND>:<ERP id>`, the owners' views'
 * erp_ref formula exactly. It is the job's ref and, for a voucher, the REMOTEID sent to Tally and read back as $RemoteGUID. One
 * credit note is two vouchers (CREDIT_NOTE and CN_REFUND), so two references.
 */
export const refOf = (companyId: string, kind: TallyJobKind, docId: string) => `${ERP_REF_PREFIX}${companyId}:${kind}:${docId}`;

export const ALL_KINDS: TallyJobKind[] = [
  'LEDGER_CUSTOMER', 'LEDGER_SUPPLIER', 'STOCK_ITEM', 'WM_ITEM', 'SALES', 'RECEIPT', 'PURCHASE', 'SUPPLIER_PAYMENT',
  'CREDIT_NOTE', 'CN_REFUND', 'STOCK_TRANSFER', 'STOCK_DOC', 'PETTY_CASH', 'CASH_TO_MD', 'CONTRA',
];

/**
 * An ERP reference into its parts, or null: one that does not start with `choice-erp:`, names another company than `companyId`
 * (a mix of the two books, D2-2), or an unknown kind. The document id is everything after the kind.
 */
export function parseRef(ref: string, companyId: string): { companyId: string; kind: TallyJobKind; docId: string } | null {
  if (!ref.startsWith(ERP_REF_PREFIX)) return null;
  const rest = ref.slice(ERP_REF_PREFIX.length);
  const a = rest.indexOf(':');
  if (a <= 0 || rest.slice(0, a) !== companyId) return null;
  const b = rest.indexOf(':', a + 1);
  if (b < 0) return null;
  const kind = rest.slice(a + 1, b) as TallyJobKind;
  const docId = rest.slice(b + 1);
  return ALL_KINDS.includes(kind) && docId ? { companyId, kind, docId } : null;
}

/**
 * A parent with no job yet is kept in dependsOn as `wait:<ERP reference>:<label>` until its job exists, then replaced by
 * that job's id. The plan's rule (section 3): a missing parent means held, never sent. The document id holds no colon.
 */
export const WAIT_PREFIX = 'wait:';
export const waitEntry = (ref: string, label: string) => `${WAIT_PREFIX}${ref}:${label}`;
export function parseWait(entry: string, companyId: string): { ref: string; label: string } | null {
  if (!entry.startsWith(WAIT_PREFIX)) return null;
  const rest = entry.slice(WAIT_PREFIX.length);
  const parsed = parseRef(rest, companyId);
  if (!parsed) return null;
  const sep = parsed.docId.indexOf(':');
  if (sep < 0) return { ref: rest, label: rest };
  const docId = parsed.docId.slice(0, sep);
  return { ref: refOf(companyId, parsed.kind, docId), label: parsed.docId.slice(sep + 1) };
}

/**
 * Inside one of the mapping's backup windows ({ from: "22:00", to: "22:30" }, on the business zone's clock). A window may cross
 * midnight. The minutes come from the date module's wallClock (P9): never a fixed offset.
 */
export function inBackupWindow(windows: { from: string; to: string }[], now: Date, zone: string = BUSINESS_ZONE): boolean {
  const m = wallClock(zone, now).minutes;
  const mins = (s: string) => {
    const [h, mm] = s.split(':').map(Number);
    return h * 60 + (mm || 0);
  };
  return windows.some((w) => {
    const a = mins(w.from);
    const b = mins(w.to);
    return a <= b ? m >= a && m < b : m >= a || m < b;
  });
}

/** The number inside a series number: CW-05696/26-27 → 5696, CTL/CN-281/26-27 → 281. */
export function seriesNumber(no: string | null | undefined) {
  const m = /-H?(\d+)(?:\/|$)/.exec(no ?? '');
  return m ? Number(m[1]) : null;
}

/** The financial year suffix of a number: CW-05696/26-27 → 26-27. */
export function seriesFyOf(no: string | null | undefined) {
  const m = /\/([0-9]{2}-[0-9]{2})$/.exec(no ?? '');
  return m ? m[1] : null;
}
