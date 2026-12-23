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
  PARTY_NOT_FOUND: 'PARTY_NOT_FOUND',
  LEDGER_SENT_BEFORE: 'LEDGER_SENT_BEFORE',
  PULL_CURSOR_NOT_FOUND: 'PULL_CURSOR_NOT_FOUND',
  NOT_PARKED: 'NOT_PARKED',
  // 0.2.0 step 5-4: a read template's kind not known; turned back on while it is not suspect
  READ_TEMPLATE_NOT_FOUND: 'READ_TEMPLATE_NOT_FOUND',
  NOT_SUSPECT: 'NOT_SUSPECT',
  NOT_HELD: 'NOT_HELD',
  RESTORE_NOT_READ: 'RESTORE_NOT_READ',
  DIFFERENCE_CHANGED: 'DIFFERENCE_CHANGED',
  // 0.2.0 step 4-4: a number gap not of this company (Look again)
  NUMBER_GAP_NOT_FOUND: 'NUMBER_GAP_NOT_FOUND',
  // 0.2.0 piece 12: another active connection holds that Tally company (name or GUID); the sync start's floor
  TALLY_COMPANY_TAKEN: 'TALLY_COMPANY_TAKEN',
  SYNC_START_FLOOR: 'SYNC_START_FLOOR',
  // 0.2.0 step 3-4: the pairing's external app, read from auth's v_tally_external_apps (unknown or not a Tally connector,
  // disabled, or not allowed this book)
  EXTERNAL_APP_NOT_FOUND: 'EXTERNAL_APP_NOT_FOUND',
  EXTERNAL_APP_DISABLED: 'EXTERNAL_APP_DISABLED',
  EXTERNAL_APP_COMPANY_NOT_ALLOWED: 'EXTERNAL_APP_COMPANY_NOT_ALLOWED',
  // The connector's (connector protocol section 2)
  // 0.2.0 piece 12: the paired company is loaded with another GUID than the one learned; a second live copy of the connector
  COMPANY_GUID_CHANGED: 'COMPANY_GUID_CHANGED',
  CONNECTOR_DUPLICATE: 'CONNECTOR_DUPLICATE',
  WRONG_COMPANY: 'WRONG_COMPANY',
  NOT_PAIRED: 'NOT_PAIRED',
  LEASE_LOST: 'LEASE_LOST',
  STALE_ATTEMPT: 'STALE_ATTEMPT',
  MODE_MISMATCH: 'MODE_MISMATCH',
  CONNECTOR_TOO_OLD: 'CONNECTOR_TOO_OLD',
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

/** Topics this service publishes on through its outbox (0.2.0 piece 13a: the outcomes of a voucher's Cancel or Alter, contract 1b). */
export const KAFKA_TOPICS = {
  TALLY_SYNC_EVENTS: 'tally-sync-events',
} as const;

/** The outcome events on tally-sync-events (0.2.0 piece 13a, contract 1b): header eventType and value.eventType. */
export const TALLY_OUTCOME_EVENTS = {
  VOUCHER_CANCELLED: 'choice.tally.voucher_cancelled',
  VOUCHER_ALTERED: 'choice.tally.voucher_altered',
  VOUCHER_REFUSED: 'choice.tally.voucher_refused',
} as const;

/**
 * 0.2.0 step 3 (TALLY-NUMBERS-AND-IDS section 4): a voucher CREATE read back from Tally, with the number and ids Tally gave it, on
 * tally-sync-events once per job. Not an outcome: the owners that only read the outcomes ignore it (their OUTCOMES sets); step 4's
 * owners fill their nullable numbers from it.
 */
export const TALLY_NUMBER_EVENTS = {
  VOUCHER_NUMBERED: 'choice.tally.voucher_numbered',
} as const;

/** Where a document's voucher stands in Tally when a person changed that there: cancelled, deleted, or there again. */
export const TALLY_STANDING_EVENTS = {
  VOUCHER_STANDING: 'choice.tally.voucher_standing',
} as const;

/**
 * 0.2.0 3-2 (masters by GUID): a ledger or stock item of ours linked to Tally's master by its GUID, on tally-sync-events once per new
 * link or changed GUID (never on a name or MasterID refresh). Not an outcome: the owners ignore an eventType they do not know.
 */
export const TALLY_MASTER_EVENTS = {
  MASTER_LINKED: 'choice.tally.master_linked',
} as const;
