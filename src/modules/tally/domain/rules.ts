// The queue's fixed rules (demo outbox.ts, connector.ts): which states are done, which errors retry, how long to wait.
import type { ProblemSubject, TallyErrorCode, TallyJobKind, TallyJobState, TallyLane } from './types';

/** Something a person must fix before this document can go to Tally. Never blocks the document itself. */
export class TallyProblem extends Error {
  constructor(public code: TallyErrorCode, message: string, public subject: ProblemSubject | null = null) {
    super(message);
  }
}

/** The document cannot be built yet, and is not wrong: a receipt whose invoice does not exist yet. The job waits. */
export class TallyWait extends Error {}

/** A job in one of these no longer blocks anything waiting for it. */
export const DONE_STATES: TallyJobState[] = ['SYNCED', 'VERIFIED', 'DRIFT', 'RESOLVED', 'SUPERSEDED'];
export const isDone = (state: TallyJobState) => DONE_STATES.includes(state);

/** Waiting to reach Tally: what the "not yet in Tally" count shows. */
export const PENDING_STATES: TallyJobState[] = ['QUEUED', 'HELD', 'SENDING', 'FAILED', 'DLQ'];
export const isPending = (state: TallyJobState) => PENDING_STATES.includes(state);

/** A difference still waiting for a person: open, or half brought in (Stage 3). Counted and shown as open. */
export const OPEN_DIFFERENCE_STATES = ['OPEN', 'BRINGING_IN'] as ('OPEN' | 'BRINGING_IN')[];

/** On the needs-a-person list. */
export const PERSON_STATES: TallyJobState[] = ['DLQ', 'FAILED'];

/** Older alterations in these are replaced by a newer one (demo createFor). */
export const SUPERSEDABLE_STATES: TallyJobState[] = ['QUEUED', 'HELD', 'FAILED', 'DLQ'];

/** Tally away: retried with backoff, and the rest of the queue waits without using retries. */
export const DOWN_CODES: TallyErrorCode[] = ['TALLY_DOWN', 'COMPANY_NOT_OPEN', 'NO_REPLY'];
export const isDownCode = (code: string | null | undefined) => !!code && (DOWN_CODES as string[]).includes(code);

/** Pre-flight: never reaches Tally. */
export const PREFLIGHT_CODES: TallyErrorCode[] = ['NO_TALLY_NAME', 'UNKNOWN_UNIT', 'AMOUNT_MISMATCH', 'BUILD_FAILED'];

export const MAX_ATTEMPTS = 5;
/** 2, 4, 8, 16 seconds (demo connector.ts retryLater: 2^attempts). */
export const backoffSeconds = (attempts: number) => 2 ** attempts;

/** A step not reported within this is a lost reply (agent protocol section 8). */
export const LEASE_SECONDS = 120;
/** The agent's long poll, at most. */
export const MAX_WAIT_SECONDS = 25;
/** An agent counts as connected when it said hello within this. */
export const AGENT_ALIVE_MS = 2 * 60 * 1000;
/** Read requests are leased for this long. */
export const READ_LEASE_SECONDS = 600;

export const MASTER_KINDS: TallyJobKind[] = ['LEDGER_CUSTOMER', 'LEDGER_SUPPLIER', 'STOCK_ITEM', 'WM_ITEM'];
export const isMaster = (k: TallyJobKind) => MASTER_KINDS.includes(k);
export const laneOf = (k: TallyJobKind): TallyLane => (isMaster(k) ? 'MASTER' : 'VOUCHER');
export const refOf = (kind: TallyJobKind, docId: string) => `${kind}:${docId}`;

export const ALL_KINDS: TallyJobKind[] = [
  'LEDGER_CUSTOMER', 'LEDGER_SUPPLIER', 'STOCK_ITEM', 'WM_ITEM', 'SALES', 'RECEIPT', 'PURCHASE', 'SUPPLIER_PAYMENT',
  'CREDIT_NOTE', 'CN_REFUND', 'STOCK_TRANSFER', 'STOCK_DOC', 'PETTY_CASH', 'CASH_TO_MD', 'CONTRA',
];

/** `<KIND>:<id>` into its parts, or null when the kind is unknown. */
export function parseRef(ref: string): { kind: TallyJobKind; docId: string } | null {
  const i = ref.indexOf(':');
  if (i <= 0) return null;
  const kind = ref.slice(0, i) as TallyJobKind;
  const docId = ref.slice(i + 1);
  return ALL_KINDS.includes(kind) && docId ? { kind, docId } : null;
}

/**
 * A parent with no job yet is kept in dependsOn as `wait:<KIND>:<docId>:<label>` until its job exists, then replaced by
 * that job's id. The plan's rule (section 3): a missing parent means held, never sent.
 */
export const WAIT_PREFIX = 'wait:';
export const waitEntry = (ref: string, label: string) => `${WAIT_PREFIX}${ref}:${label}`;
export function parseWait(entry: string): { ref: string; label: string } | null {
  if (!entry.startsWith(WAIT_PREFIX)) return null;
  const rest = entry.slice(WAIT_PREFIX.length);
  const parsed = parseRef(rest);
  if (!parsed) return null;
  const sep = parsed.docId.indexOf(':');
  if (sep < 0) return { ref: rest, label: rest };
  const docId = parsed.docId.slice(0, sep);
  return { ref: `${parsed.kind}:${docId}`, label: parsed.docId.slice(sep + 1) };
}

/** Indian business date (YYYY-MM-DD) of an instant. */
export const istDate = (d: Date = new Date()) => new Date(d.getTime() + 330 * 60_000).toISOString().slice(0, 10);

/** Minutes after midnight, Indian time. */
export const istMinutes = (d: Date = new Date()) => {
  const t = new Date(d.getTime() + 330 * 60_000);
  return t.getUTCHours() * 60 + t.getUTCMinutes();
};

/** Inside one of the mapping's backup windows ({ from: "22:00", to: "22:30" }, Indian time). A window may cross midnight. */
export function inBackupWindow(windows: { from: string; to: string }[], now: Date): boolean {
  const m = istMinutes(now);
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
