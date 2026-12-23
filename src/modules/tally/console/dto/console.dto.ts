import { Transform } from 'class-transformer';
import { IsBoolean, IsIn, IsInt, IsObject, IsOptional, IsString, IsUUID, Matches, Max, MaxLength, Min, MinLength, ValidateIf } from 'class-validator';
import { BusinessDate, CsvIn, NO_CONTROL_CHARS, SAFE_ID, SearchText } from '../../../../common/dto/list-query';
import { VERSION_FILTERS } from '../../connector/connector-version';

const trimmed = () => Transform(({ value }) => (typeof value === 'string' ? value.trim() : value));

export class ChipsQueryDto {
  @IsOptional()
  @IsString()
  @MaxLength(10_000)
  refs?: string;
}

export class SearchQueryDto {
  @IsOptional()
  @trimmed()
  @IsString()
  @MaxLength(100)
  @Matches(NO_CONTROL_CHARS, { message: 'q contains invalid characters' })
  q?: string;

  /** Document dates, both included: the jobs are then newest document first */
  @BusinessDate()
  from?: string;

  @BusinessDate()
  to?: string;

  @IsOptional()
  @IsString()
  @MaxLength(512)
  @Matches(/^[A-Za-z0-9_-]+$/, { message: 'cursor is not valid' })
  cursor?: string;

  @IsOptional()
  @Transform(({ value }) => (typeof value === 'string' && /^\d+$/.test(value) ? Number(value) : value))
  @IsInt()
  @Min(1)
  @Max(100)
  limit?: number;
}

const JOB_KINDS = ['LEDGER_CUSTOMER', 'LEDGER_SUPPLIER', 'STOCK_ITEM', 'WM_ITEM', 'SALES', 'RECEIPT', 'PURCHASE', 'SUPPLIER_PAYMENT', 'CREDIT_NOTE', 'CN_REFUND', 'STOCK_TRANSFER', 'STOCK_DOC', 'PETTY_CASH', 'CASH_TO_MD', 'CONTRA'] as const;
const JOB_STATES = ['QUEUED', 'HELD', 'SENDING', 'SYNCED', 'VERIFIED', 'FAILED', 'DLQ', 'DRIFT', 'SUPERSEDED', 'RESOLVED', 'WITHDRAWN'] as const;
const DIFFERENCE_STATES = ['OPEN', 'BRINGING_IN', 'RESENT', 'ACCEPTED', 'BROUGHT_IN', 'RESOLVED'] as const;
const DIFFERENCE_KINDS = ['EDITED', 'DIRECT', 'DELETED', 'SAME_REFERENCE', 'IDENTITY_MISMATCH'] as const;
const FOUND_BY = ['READ', 'NIGHTLY', 'READ_BACK', 'LOOKUP', 'RECHECK', 'RESTORE'] as const;
const NAME_FIX_KINDS = ['CUSTOMER', 'SUPPLIER', 'ITEM', 'WM_ITEM', 'BANK', 'HEAD', 'LEDGER_SETTING', 'LEDGER_NAME', 'ITEM_NAME'] as const;

const PARTY_KINDS = ['CUSTOMER', 'SUPPLIER'] as const;

/** Keyset lists (AGENT.md §3.3): `cursor` from the previous page's nextCursor, `limit` 1 to 100 (default 25). No page numbers. */
export class CursorListDto {
  @IsOptional()
  @IsString()
  @MaxLength(512)
  @Matches(/^[A-Za-z0-9_-]+$/, { message: 'cursor is not valid' })
  cursor?: string;

  @IsOptional()
  @Transform(({ value }) => (typeof value === 'string' && /^\d+$/.test(value) ? Number(value) : value))
  @IsInt()
  @Min(1)
  @Max(100)
  limit?: number;
}

/** The lists with dates: business days, both included (GET /tally/nightly: of the run, at). */
export class DatedListDto extends CursorListDto {
  @BusinessDate()
  from?: string;

  @BusinessDate()
  to?: string;
}

/** from and to are document dates: the jobs are then newest document first. */
export class JobsListQueryDto extends DatedListDto {
  @CsvIn(JOB_STATES)
  state?: string[];

  @IsOptional()
  @IsIn(['MASTER', 'VOUCHER'])
  lane?: string;

  @CsvIn(JOB_KINDS)
  kind?: string[];

  /** One of the console's own lists, in its order, where the console's first page ends: state, lane and kind are then not used. */
  @IsOptional()
  @IsIn(['needs-person', 'queue', 'recent', 'not-checked', 'numbers-waiting'])
  view?: 'needs-person' | 'queue' | 'recent' | 'not-checked' | 'numbers-waiting';
}

export class NameFixesListQueryDto extends CursorListDto {
  @CsvIn(NAME_FIX_KINDS)
  kind?: string[];

  /** true: only the ones this service noted when it made a master; false: only a person's. */
  @IsOptional()
  @Transform(({ value }) => (value === 'true' ? true : value === 'false' ? false : value))
  @IsBoolean()
  automatic?: boolean;

  @SearchText()
  search?: string;
}

/** GET /tally/connector/versions (0.3.0). */
export class ConnectorVersionsQueryDto extends CursorListDto {
  @SearchText()
  search?: string;

  @IsOptional()
  @IsIn(VERSION_FILTERS)
  show?: (typeof VERSION_FILTERS)[number];
}

/** GET /tally/missing-ledgers (0.3.0 part E): one kind of party at a time, customers when not said. */
export class MissingLedgersQueryDto extends CursorListDto {
  @IsOptional()
  @IsIn(PARTY_KINDS)
  kind?: (typeof PARTY_KINDS)[number];
}

/** The party of a missing ledger, in the path. */
export class MissingLedgerParamsDto {
  @IsIn(PARTY_KINDS)
  kind!: (typeof PARTY_KINDS)[number];

  @IsUUID()
  id!: string;
}

export class NameFixDto {
  @trimmed()
  @IsString()
  @MinLength(1)
  @MaxLength(200)
  @Matches(NO_CONTROL_CHARS, { message: 'tallyName contains invalid characters' })
  tallyName!: string;
}

/** from and to: when it was found (foundAt). */
export class DifferencesListQueryDto extends DatedListDto {
  @CsvIn(DIFFERENCE_STATES)
  state?: string[];

  @CsvIn(DIFFERENCE_KINDS)
  kind?: string[];

  /** RESTORE: sent and not in Tally now, after a backup was restored there. */
  @IsOptional()
  @IsIn(FOUND_BY)
  foundBy?: string;

  /** STATUTORY: an IRN, an e-way bill number, or the voucher number Tally gave a sale or credit note (0.2.0 step 4-1), that differs. */
  @IsOptional()
  @IsIn(['STATUTORY'])
  cause?: string;
}

export class XmlQueryDto {
  @IsOptional()
  @IsString()
  @MaxLength(64)
  @Matches(SAFE_ID, { message: 'jobId contains invalid characters' })
  jobId?: string;

  @IsOptional()
  @IsString()
  @MaxLength(10)
  from?: string;

  @IsOptional()
  @IsString()
  @MaxLength(10)
  to?: string;
}

export class PauseDto {
  @IsBoolean()
  paused!: boolean;

  /** Why (0.2.0 step 3-5, D2-56): required for a pause and a resume alike, kept in the audit. Empty or missing is NOTE_REQUIRED, from the service. */
  @IsOptional()
  @IsString()
  @MaxLength(2000)
  @Matches(NO_CONTROL_CHARS, { message: 'note contains invalid characters' })
  note?: string;
}

/** Empty or missing is NAME_REQUIRED, from the service, not a validation failure. */
export class FixDto {
  @IsOptional()
  @IsString()
  @MaxLength(200)
  @Matches(NO_CONTROL_CHARS, { message: 'name contains invalid characters' })
  name?: string;
}

/** 1 to 500 characters after trimming (README decision 20); empty or missing is NOTE_REQUIRED, from the service. */
export class NoteDto {
  @IsOptional()
  @IsString()
  @MaxLength(2000)
  @Matches(NO_CONTROL_CHARS, { message: 'note contains invalid characters' })
  note?: string;
}

/** The version of Tally's entry the person was shown (GET /tally/differences `version`): one changed since is refused, 409 DIFFERENCE_CHANGED. */
export class SeenDto {
  @IsOptional()
  @IsString()
  @Matches(/^[0-9a-f]{16}$/, { message: 'seen must be the version the difference was shown with' })
  seen?: string;
}

export class SettleDto extends NoteDto {
  @IsOptional()
  @IsString()
  @Matches(/^[0-9a-f]{16}$/, { message: 'seen must be the version the difference was shown with' })
  seen?: string;
}

export class SyncStartDto {
  @IsOptional()
  @IsString()
  @MaxLength(10)
  date?: string;

  // Required when the start moves back (0.2.0 piece 12): why, kept in the audit
  @IsOptional()
  @IsString()
  @MaxLength(2000)
  @Matches(NO_CONTROL_CHARS, { message: 'note contains invalid characters' })
  note?: string;
}

/** GET /tally/sync-start/preview?date=YYYY-MM-DD (0.2.0 piece 12). */
export class SyncStartPreviewQueryDto {
  @IsString()
  @MaxLength(10)
  date!: string;
}

export class TenderBankDto {
  @IsOptional()
  @ValidateIf((_o, v) => v !== null)
  @IsString()
  @MaxLength(64)
  @Matches(SAFE_ID, { message: 'bankId contains invalid characters' })
  bankId?: string | null;
}

/** A partial TallyMapping. Each object's names are checked by the service. */
export class MappingEditDto {
  @IsOptional() @IsObject() voucherTypes?: Record<string, string>;
  @IsOptional() @IsObject() ledgers?: Record<string, string>;
  @IsOptional() @IsString() @MaxLength(100) batch?: string;
  @IsOptional() @IsString() @MaxLength(100) godown?: string;
  @IsOptional() @IsString() @MaxLength(20) wmPrefix?: string;
  @IsOptional() @IsString() @MaxLength(100) wmStockGroup?: string;
  @IsOptional() @IsObject() priceUdf?: { tag?: string; index?: number };
  @IsOptional() @IsString() @MaxLength(100) debtorsGroup?: string;
  @IsOptional() @IsString() @MaxLength(100) creditorsGroup?: string;
  /** A person's units: { name as Tally holds it, decimals, erp: the ERP unit when the names differ }. Replaces their earlier ones; units read from Tally stay */
  @IsOptional() units?: { name: string; decimals: number; erp?: string | null }[];
  @IsOptional() backupWindows?: { from: string; to: string }[];
  @IsOptional() @IsBoolean() sendSalesCancel?: boolean;
  /** What a voucher type does whose number series can renumber or repeat (P4 4.8) */
  @IsOptional() @IsIn(['OFF', 'WARN', 'HOLD']) typeCheck?: 'OFF' | 'WARN' | 'HOLD';
  /** The company in Tally vouchers post to: moves where they go, so the name is repeated in confirmTallyCompany */
  @IsOptional() @IsString() @MaxLength(200) @Matches(NO_CONTROL_CHARS, { message: 'tallyCompany contains invalid characters' }) tallyCompany?: string;
  @IsOptional() @IsString() @MaxLength(200) confirmTallyCompany?: string;
}

export class SeriesExpectedDto {
  @IsString()
  @MaxLength(10)
  @Matches(/^[A-Z]{1,5}$/, { message: 'seriesKey must be a series key such as CW or CN' })
  seriesKey!: string;

  @IsString()
  @Matches(/^\d{2}-\d{2}$/, { message: 'fy must look like 26-27' })
  fy!: string;

  @IsInt()
  @Min(1)
  @Max(99_999_999)
  next!: number;

  @IsOptional()
  @IsString()
  @MaxLength(2000)
  note?: string;
}

/** Tally's own id of a company (its GUID). A company's name typed in its place would never match, and nothing would be sent. */
const TALLY_COMPANY_ID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;

export class CreateConnectionDto {
  @IsOptional()
  @ValidateIf((_o, v) => v !== null)
  @IsString()
  @MaxLength(100)
  clientId?: string | null;

  @IsOptional()
  @IsString()
  @MaxLength(200)
  @Matches(NO_CONTROL_CHARS, { message: 'tallyCompanyName contains invalid characters' })
  tallyCompanyName?: string;

  @IsOptional()
  @ValidateIf((_o, v) => v !== null && v !== '')
  @trimmed()
  @Matches(TALLY_COMPANY_ID, { message: 'Tally’s id of the company looks like fdf6aa3e-1111-2222-3333-0d4092966cd1. It is not the company’s name. Leave it empty: the connector learns it.' })
  tallyCompanyGuid?: string | null;

  @IsOptional()
  @IsIn(['SIMULATED', 'REAL'])
  mode?: 'SIMULATED' | 'REAL';

  @IsOptional()
  @IsString()
  @MaxLength(10)
  syncStart?: string;
}

export class ConnectionModeDto {
  @IsIn(['SIMULATED', 'REAL'])
  mode!: 'SIMULATED' | 'REAL';

  @IsOptional()
  @IsString()
  @MaxLength(10)
  syncStart?: string;
}

/** GET /tally/setup (0.2.0 step 3-4): before pairing, the external app chosen on the setup's first step (its id, a UUID). */
export class SetupQueryDto {
  @IsOptional()
  @IsString()
  @MaxLength(100)
  clientId?: string;
}

/** POST /tally/ledger-balances (0.2.0 step 5-5): one ledger's balance read from Tally, by its name as Tally holds it. */
export class LedgerBalanceDto {
  @trimmed()
  @IsString()
  @MinLength(1)
  @MaxLength(200)
  @Matches(NO_CONTROL_CHARS, { message: 'ledger contains invalid characters' })
  ledger!: string;
}

/** GET /tally/ledger-balances: by ledger name, keyset pages; `differs` keeps those whose Tally balance and the app's differ. */
export class LedgerBalancesQueryDto extends CursorListDto {
  @IsOptional()
  @Transform(({ value }) => (value === 'true' ? true : value === 'false' ? false : value))
  @IsBoolean()
  differs?: boolean;

  @SearchText()
  search?: string;
}

/** POST /tally/setup/check: `full` asks for the whole master list instead of the setup's names one by one (0.2.0 step 5-5). */
export class SetupCheckDto {
  @IsOptional()
  @IsBoolean()
  full?: boolean;
}
