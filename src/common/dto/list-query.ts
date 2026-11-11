import { applyDecorators, BadRequestException } from '@nestjs/common';
import { Transform } from 'class-transformer';
import { ArrayMaxSize, IsArray, IsIn, IsOptional, IsString, Matches, MaxLength } from 'class-validator';
import { businessDayRange } from '../utils/date.util';

/**
 * Building blocks for list endpoints (AGENT.md §3.9). Query values only ever reach the database as
 * bound parameters; these also stop the inputs that bind safely but still misbehave.
 */

// A NUL byte makes PostgreSQL reject the statement, turning a bad filter into a 500
export const NO_CONTROL_CHARS = /^[^\x00-\x1F\x7F]*$/;
export const SAFE_ID = /^[A-Za-z0-9._:-]+$/;
const ISO_DATE = /^\d{4}-\d{2}-\d{2}$/;

export const MAX_SEARCH_LENGTH = 100;
export const MAX_FILTER_VALUES = 20;

const trimmed = () => Transform(({ value }) => (typeof value === 'string' ? value.trim() : value));

/** Free-text search: trimmed, bounded, printable. */
export const SearchText = () =>
  applyDecorators(
    IsOptional(),
    trimmed(),
    IsString(),
    MaxLength(MAX_SEARCH_LENGTH),
    Matches(NO_CONTROL_CHARS, { message: 'search contains invalid characters' }),
  );

/** Relational filter id. Ids are not all UUIDs (cust-002), so the shape is checked, not the format. */
export const FilterId = () =>
  applyDecorators(
    IsOptional(),
    IsString(),
    MaxLength(64),
    Matches(SAFE_ID, { message: 'id contains invalid characters' }),
  );

/** YYYY-MM-DD business date that is also a real calendar date. */
export const BusinessDate = () =>
  applyDecorators(
    IsOptional(),
    Matches(ISO_DATE, { message: 'date must be YYYY-MM-DD' }),
    Transform(({ value }) => {
      if (typeof value !== 'string' || !ISO_DATE.test(value)) return value;
      const parsed = new Date(`${value}T00:00:00.000Z`);
      return !Number.isNaN(parsed.getTime()) && parsed.toISOString().startsWith(value) ? value : 'invalid-date';
    }),
  );

/** Comma-separated (or repeated) values, each checked against the allowlist. Produces string[]. */
export const CsvIn = (allowed: readonly string[]) =>
  applyDecorators(
    IsOptional(),
    Transform(({ value }) => {
      const raw = Array.isArray(value) ? value : [value];
      return raw.flatMap((v) => String(v).split(',')).map((v) => v.trim()).filter(Boolean);
    }),
    IsArray(),
    ArrayMaxSize(MAX_FILTER_VALUES),
    IsIn([...allowed], { each: true }),
  );

/** Sort column: only allowlisted, indexed columns may ever reach orderBy. */
export const SortBy = (allowed: readonly string[]) => applyDecorators(IsOptional(), IsIn([...allowed]));

export const SortOrder = () => applyDecorators(IsOptional(), IsIn(['asc', 'desc']));

/**
 * Escapes LIKE wildcards. Prisma binds `contains` as a parameter, but % and _ inside the value are
 * still wildcards: searching "%" would match, and page through, every row.
 */
export function escapeLike(term: string): string {
  return term.replace(/[\\%_]/g, (c) => `\\${c}`);
}

/**
 * Case-insensitive contains across columns; undefined when there is no search term.
 */
export function searchAcross(term: string | undefined, columns: string[]) {
  if (!term) return undefined;
  const contains = escapeLike(term);
  return columns.map((column) => ({ [column]: { contains, mode: 'insensitive' as const } }));
}

/**
 * Inclusive business-date range as a half-open instant range, so the whole of `to` is included.
 */
export function dateRange(from?: string, to?: string): { gte?: Date; lt?: Date } | undefined {
  if (!from && !to) return undefined;
  if (from && to && from > to) {
    throw new BadRequestException({ error: 'INVALID_DATE_RANGE', message: 'from must be on or before to' });
  }
  return {
    ...(from ? { gte: businessDayRange(from).start } : {}),
    ...(to ? { lt: businessDayRange(to).end } : {}),
  };
}

/**
 * Stable ordering: `sortBy` comes from an @IsIn allowlist, and id breaks ties so pages never overlap.
 */
export function orderByStable(sortBy: string, sortOrder: 'asc' | 'desc' = 'desc') {
  return [{ [sortBy]: sortOrder }, { id: 'asc' as const }];
}
