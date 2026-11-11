import { Type } from 'class-transformer';
import { ArrayMaxSize, IsArray, IsBoolean, IsDefined, IsIn, IsInt, IsObject, IsOptional, IsString, Matches, Max, MaxLength, Min, ValidateIf, ValidateNested } from 'class-validator';
import { SAFE_ID } from '../../../../common/dto/list-query';

/** At most 5 MB of Tally's XML in one body (agent protocol sections 5 and 10). */
export const MAX_XML_CHARS = 5 * 1024 * 1024;

/** What the agent reports for one step (agent protocol section 5). */
export const STEP_OUTCOMES = ['REPLIED', 'EXPORTED', 'TALLY_DOWN', 'COMPANY_NOT_OPEN', 'NO_REPLY', 'REFUSED_BY_AGENT', 'BACKUP_WINDOW', 'WRONG_COMPANY', 'EXPORT_TOO_LARGE'] as const;

/** An upload's error that asks for a smaller export (agent protocol section 10). */
export const EXPORT_TOO_LARGE = 'EXPORT_TOO_LARGE';

export class HelloCompanyDto {
  @IsString() @MaxLength(200) name!: string;
  @IsOptional() @ValidateIf((_o, v) => v !== null) @IsString() @MaxLength(100) guid?: string | null;
  @IsBoolean() open!: boolean;
}

export class HelloTallyDto {
  // Null while Tally is down and the product is unknown: no job is leased until a hello names it
  @IsOptional() @IsIn(['FAKE', 'TALLYPRIME']) product?: 'FAKE' | 'TALLYPRIME' | null;
  @IsOptional() @IsString() @MaxLength(50) version?: string;
  @IsBoolean() reachable!: boolean;
  @IsOptional() @IsBoolean() backup?: boolean;
  @IsArray() @ArrayMaxSize(50) @ValidateNested({ each: true }) @Type(() => HelloCompanyDto) companies!: HelloCompanyDto[];
}

export class HelloDto {
  @IsString() @MaxLength(20) @Matches(/^\d+\.\d+\.\d+$/, { message: 'agentVersion must look like 1.0.0' }) agentVersion!: string;
  @IsOptional() @IsString() @MaxLength(100) machine?: string;
  @IsOptional() @IsString() @MaxLength(40) clock?: string;
  // @ValidateNested alone skips a missing value, so without @IsDefined a hello with no tally block reached the service and
  // failed there with 500 (API test, 11 Nov 2026). It is required, as the protocol says
  @IsDefined() @IsObject() @ValidateNested() @Type(() => HelloTallyDto) tally!: HelloTallyDto;
  @IsOptional() @IsObject() journal?: { inFlight?: { jobId?: string; attemptId?: string; step?: string; state?: string } | null };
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
  @IsOptional() @ValidateIf((_o, v) => v !== null) @IsString() @MaxLength(2000) agentError?: string | null;
}

export class ReadRequestsQueryDto {
  @IsOptional() @IsString() @MaxLength(20) companies?: string;
  @IsOptional() @Type(() => Number) @IsInt() @Min(1) @Max(20) limit?: number;
}

export class UploadDto {
  @IsString() @MaxLength(64) @Matches(SAFE_ID, { message: 'requestId contains invalid characters' }) requestId!: string;
  // The exportId the read request was leased with: every part of one run names it (agent protocol section 10)
  @IsOptional() @IsString() @MaxLength(64) @Matches(SAFE_ID, { message: 'exportId contains invalid characters' }) exportId?: string;
  @IsInt() @Min(1) @Max(10_000) part!: number;
  @IsInt() @Min(1) @Max(10_000) parts!: number;
  @IsOptional() @IsString() @Matches(/^[0-9a-f]{64}$/i, { message: 'sha256 must be 64 hex characters' }) sha256?: string;
  @IsOptional() @IsString() @MaxLength(MAX_XML_CHARS) xml?: string;
  // EXPORT_TOO_LARGE (alone, or followed by ': ' and plain words) asks for a smaller export; anything else fails the request
  @IsOptional() @IsString() @MaxLength(200) error?: string;
}
