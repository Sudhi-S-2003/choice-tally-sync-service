import { Transform } from 'class-transformer';
import { IsBoolean, IsIn, IsInt, IsObject, IsOptional, IsString, Matches, Max, MaxLength, Min, ValidateIf } from 'class-validator';
import { CsvIn, NO_CONTROL_CHARS, SAFE_ID } from '../../../../common/dto/list-query';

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
}

const JOB_KINDS = ['LEDGER_CUSTOMER', 'LEDGER_SUPPLIER', 'STOCK_ITEM', 'WM_ITEM', 'SALES', 'RECEIPT', 'PURCHASE', 'SUPPLIER_PAYMENT', 'CREDIT_NOTE', 'CN_REFUND', 'STOCK_TRANSFER', 'STOCK_DOC', 'PETTY_CASH', 'CASH_TO_MD', 'CONTRA'] as const;
const JOB_STATES = ['QUEUED', 'HELD', 'SENDING', 'SYNCED', 'VERIFIED', 'FAILED', 'DLQ', 'DRIFT', 'SUPERSEDED', 'RESOLVED'] as const;
const DIFFERENCE_STATES = ['OPEN', 'BRINGING_IN', 'RESENT', 'ACCEPTED', 'BROUGHT_IN', 'RESOLVED'] as const;
const DIFFERENCE_KINDS = ['EDITED', 'DIRECT', 'DELETED'] as const;

/** Keyset lists (AGENT.md §3.3): `cursor` from the previous page's nextCursor, `limit` 1 to 100 (default 25). No page numbers. */
class CursorListDto {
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

export class JobsListQueryDto extends CursorListDto {
  @CsvIn(JOB_STATES)
  state?: string[];

  @IsOptional()
  @IsIn(['MASTER', 'VOUCHER'])
  lane?: string;

  @CsvIn(JOB_KINDS)
  kind?: string[];
}

export class DifferencesListQueryDto extends CursorListDto {
  @CsvIn(DIFFERENCE_STATES)
  state?: string[];

  @CsvIn(DIFFERENCE_KINDS)
  kind?: string[];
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

export class SyncStartDto {
  @IsOptional()
  @IsString()
  @MaxLength(10)
  date?: string;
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
  @IsOptional() @IsObject() priceUdf?: { tag?: string; index?: number; lulu?: string };
  @IsOptional() @IsString() @MaxLength(100) debtorsGroup?: string;
  @IsOptional() @IsString() @MaxLength(100) creditorsGroup?: string;
  /** A person's units: { name as Tally holds it, decimals, erp: the ERP unit when the names differ }. Replaces their earlier ones; units read from Tally stay */
  @IsOptional() units?: { name: string; decimals: number; erp?: string | null }[];
  @IsOptional() backupWindows?: { from: string; to: string }[];
  @IsOptional() @IsBoolean() sendSalesCancel?: boolean;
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
  @ValidateIf((_o, v) => v !== null)
  @IsString()
  @MaxLength(100)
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
