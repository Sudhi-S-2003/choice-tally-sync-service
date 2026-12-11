import { applyDecorators } from '@nestjs/common';
import { Type } from 'class-transformer';
import { ArrayMaxSize, IsArray, IsBoolean, IsDefined, IsIn, IsInt, IsObject, IsOptional, IsString, Matches, Max, MaxLength, Min, MinLength, ValidateBy, ValidateIf, ValidateNested } from 'class-validator';
import { SAFE_ID } from '../../../../common/dto/list-query';
import { CIRCUIT_STATES, CircuitState } from '../../domain/connector-state';

/** At most 5 MB of Tally's XML in one body (connector protocol sections 5 and 10). */
export const MAX_XML_CHARS = 5 * 1024 * 1024;

/** A UUID of any version, as the connector makes its instance id (crypto.randomUUID). */
export const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/** An instant as the connector writes it (new Date().toISOString()). */
const INSTANT = /^\d{4}-\d{2}-\d{2}T[\d:.]+(Z|[+-]\d{2}:\d{2})$/;

/** A key that must be sent, null allowed: with @IsDefined after it a missing key fails (undefined is not null). */
const Nullable = () => ValidateIf((_o, v) => v !== null);

/** What the connector reports for one step (connector protocol section 5). */
export const STEP_OUTCOMES = ['REPLIED', 'EXPORTED', 'TALLY_DOWN', 'COMPANY_NOT_OPEN', 'NO_REPLY', 'TALLY_STOPPED', 'REFUSED_BY_CONNECTOR', 'BACKUP_WINDOW', 'WRONG_COMPANY', 'EXPORT_TOO_LARGE', 'MOVED'] as const;

/** An upload's error that asks for a smaller export (connector protocol section 10). */
export const EXPORT_TOO_LARGE = 'EXPORT_TOO_LARGE';

/** A change counter of Tally's: a whole number, null when Tally did not give it. */
const Counter = () => applyDecorators(IsOptional(), ValidateIf((_o, v) => v !== null), IsInt(), Min(0), Max(Number.MAX_SAFE_INTEGER));

export class HelloCompanyDto {
  @IsString() @MaxLength(200) name!: string;
  @IsOptional() @ValidateIf((_o, v) => v !== null) @IsString() @MaxLength(100) guid?: string | null;
  @IsBoolean() open!: boolean;
  @Counter() altVchId?: number | null;
  @Counter() altMstId?: number | null;
}

/** Why Tally is not answering as it should (0.2.0 3-2): kept apart from its version, which is only ever the real one. */
export const TALLY_TROUBLES = ['NOT_RUNNING', 'NOT_ANSWERING', 'SLOW'] as const;
export type TallyTrouble = (typeof TALLY_TROUBLES)[number];

export class TallyTroubleDto {
  @IsIn(TALLY_TROUBLES) code!: TallyTrouble;
  // How slow, in whole seconds: set for SLOW only, null for the others
  @ValidateBy({
    name: 'troubleSeconds',
    validator: {
      validate: (v: unknown, a) => ((a?.object as TallyTroubleDto | undefined)?.code === 'SLOW' ? Number.isInteger(v) && (v as number) >= 1 && (v as number) <= 86_400 : v === null),
      defaultMessage: () => 'seconds must be a whole number from 1 to 86400 for SLOW, and null otherwise',
    },
  })
  seconds!: number | null;
  @IsString() @MinLength(1) @MaxLength(100) text!: string;
}

/** The connector's circuit toward Tally (0.2.0 3-3): CLOSED, OPEN (only the company list probes it) or HALF_OPEN (slow start). */
export class CircuitDto {
  @IsIn(CIRCUIT_STATES) state!: CircuitState;
  // When this state began; null for CLOSED, an instant for the others
  @Nullable() @IsDefined() @IsString() @MaxLength(40) @Matches(INSTANT, { message: 'since must be an instant such as 2026-11-24T10:00:00.000Z' }) since!: string | null;
}

export class HelloTallyDto {
  // Null while Tally is down and the product is unknown: no job is leased until a hello names it
  @IsOptional() @IsIn(['FAKE', 'TALLYPRIME']) product?: 'FAKE' | 'TALLYPRIME' | null;
  // Tally's real version only, absent or null when it is not known; why Tally does not answer is in trouble
  @IsOptional() @Nullable() @IsString() @MaxLength(50) version?: string | null;
  // Required key: null when Tally answers as it should
  @Nullable() @IsDefined() @IsObject() @ValidateNested() @Type(() => TallyTroubleDto) trouble!: TallyTroubleDto | null;
  // The connector's circuit toward Tally (0.2.0 3-3): required
  @IsDefined() @IsObject() @ValidateNested() @Type(() => CircuitDto) circuit!: CircuitDto;
  @IsBoolean() reachable!: boolean;
  @IsOptional() @IsBoolean() backup?: boolean;
  @IsArray() @ArrayMaxSize(50) @ValidateNested({ each: true }) @Type(() => HelloCompanyDto) companies!: HelloCompanyDto[];
  // The request kinds that are on at the connector (connector protocol section 3): no other is asked of it
  @IsOptional() @IsArray() @ArrayMaxSize(50) @IsString({ each: true }) @Matches(/^[A-Z_]{1,60}$/, { each: true, message: 'kinds must be request kinds' }) kinds?: string[];
  // The connector's local watch (P4 3.5): sizes and times of Tally's own files and process, never a line of them. Only short plain
  // values are kept of it (connector.service.ts watchOf)
  @IsOptional() @ValidateIf((_o, v) => v !== null) @IsObject() watch?: Record<string, unknown> | null;
}

export class CountersCompanyDto {
  @IsIn(['CTL', 'FS']) companyId!: string;
  @Counter() altVchId?: number | null;
  @Counter() altMstId?: number | null;
  @IsBoolean() open!: boolean;
}

/** The connector's journal as the service sees it (0.2.0 3-3): steps it holds not yet reported, and since when the oldest waits. */
export class PendingDto {
  @IsInt() @Min(0) @Max(1000) pending!: number;
  // When the oldest of them was taken; null when none is pending
  @Nullable() @IsDefined() @IsString() @MaxLength(40) @Matches(INSTANT, { message: 'oldestPendingAt must be an instant such as 2026-11-24T10:00:00.000Z' }) oldestPendingAt!: string | null;
}

/** Tally's change counters, sent only when one moved, or every 60 s (P4 3.1). */
export class CountersDto {
  @IsString() @MaxLength(40) @Matches(INSTANT, { message: 'at must be an instant such as 2026-11-24T10:00:00.000Z' }) at!: string;
  @IsArray() @ArrayMaxSize(2) @ValidateNested({ each: true }) @Type(() => CountersCompanyDto) companies!: CountersCompanyDto[];
  // The connector's journal and circuit, as at this report (0.2.0 3-3): required, as in the hello
  @IsDefined() @IsObject() @ValidateNested() @Type(() => PendingDto) journal!: PendingDto;
  @IsDefined() @IsObject() @ValidateNested() @Type(() => CircuitDto) circuit!: CircuitDto;
}

/** What the connector saw when Tally stopped (P4 3.2). The error's class only, never the rest of the line: it can hold a ledger's name. */
export class EvidenceDto {
  @IsBoolean() processRestarted!: boolean;
  @IsBoolean() errorLogGrew!: boolean;
  @IsOptional() @ValidateIf((_o, v) => v !== null) @IsString() @MaxLength(120) errorLine?: string | null;
}

/** A step's result Tally answered but the connector could not report to this service (0.2.0 3-2): named until it is reported. */
export class ReportFailingDto {
  @IsString() @Matches(UUID, { message: 'jobId must be a UUID' }) jobId!: string;
  @IsIn(['IMPORT', 'LOOKUP', 'READ_BACK']) step!: 'IMPORT' | 'LOOKUP' | 'READ_BACK';
  @IsInt() @Min(1) @Max(Number.MAX_SAFE_INTEGER) tries!: number;
  @IsString() @MaxLength(40) @Matches(INSTANT, { message: 'since must be an instant such as 2026-11-24T10:00:00.000Z' }) since!: string;
  // The last refusal's HTTP status and error code; null when no answer came at all
  @Nullable() @IsDefined() @IsInt() @Min(100) @Max(599) status!: number | null;
  @Nullable() @IsDefined() @IsString() @MaxLength(60) code!: string | null;
}

export class JournalDto extends PendingDto {
  @IsOptional() @Nullable() @IsObject() inFlight?: { jobId?: string; attemptId?: string; step?: string; state?: string } | null;
  // Required key: null when every result was reported
  @Nullable() @IsDefined() @IsObject() @ValidateNested() @Type(() => ReportFailingDto) reportFailing!: ReportFailingDto | null;
}

export class HelloDto {
  @IsString() @MaxLength(20) @Matches(/^\d+\.\d+\.\d+$/, { message: 'connectorVersion must look like 0.2.0' }) connectorVersion!: string;
  @IsOptional() @IsString() @MaxLength(100) machine?: string;
  @IsOptional() @IsString() @MaxLength(40) clock?: string;
  // @ValidateNested alone skips a missing value, so without @IsDefined a hello with no tally block reached the service and
  // failed there with 500 (API test, 11 Nov 2026). It is required, as the protocol says
  @IsDefined() @IsObject() @ValidateNested() @Type(() => HelloTallyDto) tally!: HelloTallyDto;
  @IsDefined() @IsObject() @ValidateNested() @Type(() => JournalDto) journal!: JournalDto;
  // New at every start of the connector's process, and the one it took over from on this PC (its data folder; null on its first
  // start): a second live copy for the same connection is refused (CONNECTOR_DUPLICATE). Both required from 0.2.0 3-2
  @IsString() @Matches(UUID, { message: 'instanceId must be a UUID' }) instanceId!: string;
  @Nullable() @IsDefined() @IsString() @Matches(UUID, { message: 'previousInstanceId must be a UUID' }) previousInstanceId!: string | null;
}

export class LeaseDto {
  @IsArray() @ArrayMaxSize(2) @IsIn(['CTL', 'FS'], { each: true }) companies!: string[];
  @IsOptional() @IsInt() @Min(0) @Max(25) waitSeconds?: number;
}

export class ResultDto {
  @IsString() @MaxLength(64) @Matches(SAFE_ID, { message: 'attemptId contains invalid characters' }) attemptId!: string;
  @IsIn(['LOOKUP', 'IMPORT', 'READ_BACK']) step!: 'LOOKUP' | 'IMPORT' | 'READ_BACK';
  @IsIn(STEP_OUTCOMES) outcome!: (typeof STEP_OUTCOMES)[number];
  @IsOptional() @IsInt() @Min(0) @Max(3_600_000) ms?: number;
  @IsOptional() @ValidateIf((_o, v) => v !== null) @IsString() @MaxLength(MAX_XML_CHARS) tallyReply?: string | null;
  @IsOptional() @ValidateIf((_o, v) => v !== null) @IsString() @MaxLength(MAX_XML_CHARS) exportXml?: string | null;
  @IsOptional() @ValidateIf((_o, v) => v !== null) @IsString() @MaxLength(2000) connectorError?: string | null;
  // Tally's change counter (of vouchers for a voucher, of masters for a ledger or item) in the company list asked straight before this request
  @Counter() counter?: number | null;
  @IsOptional() @ValidateIf((_o, v) => v !== null) @IsObject() @ValidateNested() @Type(() => EvidenceDto) evidence?: EvidenceDto | null;
  // The Tally company the connector named in the request (SVCURRENTCOMPANY); always compared with the connection's. Required from 0.2.0 3-2
  @IsString() @MaxLength(200) company!: string;
}

export class ReadRequestsQueryDto {
  @IsOptional() @IsString() @MaxLength(20) companies?: string;
  @IsOptional() @Type(() => Number) @IsInt() @Min(1) @Max(20) limit?: number;
}

export class UploadDto {
  @IsString() @MaxLength(64) @Matches(SAFE_ID, { message: 'requestId contains invalid characters' }) requestId!: string;
  // The exportId the read request was leased with: every part of one run names it (connector protocol section 10)
  @IsOptional() @IsString() @MaxLength(64) @Matches(SAFE_ID, { message: 'exportId contains invalid characters' }) exportId?: string;
  @IsInt() @Min(1) @Max(10_000) part!: number;
  // Null until the last part: an export is cut as it arrives, so its total is known only at the end (P4 3.6.2)
  @IsOptional() @ValidateIf((_o, v) => v !== null) @IsInt() @Min(1) @Max(10_000) parts?: number | null;
  @IsOptional() @IsBoolean() last?: boolean;
  // Tally's own time for the export, on the last part: what the scan budget is counted from
  @IsOptional() @ValidateIf((_o, v) => v !== null) @IsInt() @Min(0) @Max(86_400_000) ms?: number | null;
  @IsOptional() @IsString() @Matches(/^[0-9a-f]{64}$/i, { message: 'sha256 must be 64 hex characters' }) sha256?: string;
  @IsOptional() @IsString() @MaxLength(MAX_XML_CHARS) xml?: string;
  // EXPORT_TOO_LARGE, one object over 5 MB or an answer that could not be cut (alone, or followed by ': ' and plain words) asks for a smaller export; anything else fails the request
  @IsOptional() @IsString() @MaxLength(200) error?: string;
  // The Tally company the connector named in the export (SVCURRENTCOMPANY); always compared with the connection's. Required from 0.2.0 3-2
  @IsString() @MaxLength(200) company!: string;
}
