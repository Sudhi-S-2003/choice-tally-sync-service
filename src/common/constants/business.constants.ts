/**
 * Choice ERP tally-sync constants. Labels shown to people live in modules/tally/domain/labels.ts, Tally's names per
 * company in modules/tally/domain/mapping.ts.
 *
 * The business zone (BUSINESS_TIME_ZONE, an IANA name) is read and checked by common/utils/date.util.ts, never here.
 */

export const COMPANIES = ['CTL', 'FS'];
export const DEFAULT_COMPANY = 'CTL';

export const ERROR_CODES = {
  INVALID_COMPANY: 'INVALID_COMPANY',
  INVALID_ID: 'INVALID_ID',
  DOWNSTREAM_UNAVAILABLE: 'DOWNSTREAM_UNAVAILABLE',
  VALIDATION_FAILED: 'VALIDATION_FAILED',
  TOO_MANY_REFS: 'TOO_MANY_REFS',
  INVALID_REF: 'INVALID_REF',
  TALLY_JOB_NOT_FOUND: 'TALLY_JOB_NOT_FOUND',
  TALLY_DIFFERENCE_NOT_FOUND: 'TALLY_DIFFERENCE_NOT_FOUND',
  BANK_NOT_FOUND: 'BANK_NOT_FOUND',
  SERIES_NOT_FOUND: 'SERIES_NOT_FOUND',
  CONNECTION_NOT_FOUND: 'CONNECTION_NOT_FOUND',
  INVALID_STATE: 'INVALID_STATE',
  NAME_REQUIRED: 'NAME_REQUIRED',
  NOTE_REQUIRED: 'NOTE_REQUIRED',
  DATE: 'DATE',
  DATE_RANGE: 'DATE_RANGE',
  INVALID_MODE: 'INVALID_MODE',
  CLIENT_REQUIRED: 'CLIENT_REQUIRED',
  INVALID_CLIENT_ID: 'INVALID_CLIENT_ID',
  NOTHING_TO_MAP: 'NOTHING_TO_MAP',
  NOT_IN_TALLY: 'NOT_IN_TALLY',
  NOT_A_BANK: 'NOT_A_BANK',
  NO_XML: 'NO_XML',
  NOTHING: 'NOTHING',
  ALREADY_SETTLED: 'ALREADY_SETTLED',
  NO_DOCUMENT: 'NO_DOCUMENT',
  NO_VOUCHER: 'NO_VOUCHER',
  NIGHTLY_RUNNING: 'NIGHTLY_RUNNING',
  SERIES_NOT_HIGHER: 'SERIES_NOT_HIGHER',
  CONNECTION_EXISTS: 'CONNECTION_EXISTS',
  RANGE_TOO_LARGE: 'RANGE_TOO_LARGE',
  TALLY_QUEUE_NOT_EMPTY: 'TALLY_QUEUE_NOT_EMPTY',
  TALLY_COMPANY_CONFIRM: 'TALLY_COMPANY_CONFIRM',
  NAME_FIX_NOT_FOUND: 'NAME_FIX_NOT_FOUND',
  PULL_CURSOR_NOT_FOUND: 'PULL_CURSOR_NOT_FOUND',
  NOT_PARKED: 'NOT_PARKED',
  NOT_HELD: 'NOT_HELD',
  RESTORE_NOT_READ: 'RESTORE_NOT_READ',
  DIFFERENCE_CHANGED: 'DIFFERENCE_CHANGED',
  // The agent's (agent protocol section 2)
  NOT_PAIRED: 'NOT_PAIRED',
  LEASE_LOST: 'LEASE_LOST',
  STALE_ATTEMPT: 'STALE_ATTEMPT',
  MODE_MISMATCH: 'MODE_MISMATCH',
  AGENT_TOO_OLD: 'AGENT_TOO_OLD',
  TOO_MANY_REQUESTS: 'TOO_MANY_REQUESTS',
  CHECKSUM_MISMATCH: 'CHECKSUM_MISMATCH',
} as const;

/** Chips take at most this many refs (README decision 19). */
export const MAX_CHIP_REFS = 100;
/** Notes are 1 to 500 characters (README decision 20). */
export const MAX_NOTE_LENGTH = 500;
/** An XML download covers at most this many days, and this many vouchers (more is 422 RANGE_TOO_LARGE, never a cut file). */
export const MAX_XML_RANGE_DAYS = 366;
export const MAX_XML_JOBS = 5000;
/** The download writes this many payloads per statement, waiting for the client between batches. */
export const XML_BATCH = 500;
/** A download waits at most this long for a client that stopped reading (no `drain`), then cuts it (as analytics' exports). */
export const XML_DRAIN_TIMEOUT_MS = 30_000;
