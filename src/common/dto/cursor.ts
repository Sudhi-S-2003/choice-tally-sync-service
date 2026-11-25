import { BadRequestException } from '@nestjs/common';

/**
 * Keyset pagination for large lists. The cursor is opaque to the client, and carries the last row's sort value and id,
 * and the sort it was made for. It holds no secret and grants nothing: the query still applies the caller's own scope,
 * so a forged cursor can only move the caller's position in lists they may already read.
 *
 * Use orderByKeyset and keysetWhere together, with the same field, direction and nullability: the order breaks ties by
 * id in the same direction as the sort, and a nullable column always puts nulls last, so the where clause can continue
 * from any position without repeating or skipping a row.
 */
export interface CursorPosition {
  /** The sort column's value on the last row, as text or number. Dates as ISO strings. Null when that column is null. */
  value: string | number | null;
  id: string;
}

const MAX_CURSOR_LENGTH = 512;

const invalid = (message: string) => new BadRequestException({ error: 'INVALID_CURSOR', message });

export function encodeCursor(position: CursorPosition, sortBy: string, sortOrder: 'asc' | 'desc'): string {
  return Buffer.from(JSON.stringify({ v: position.value, i: position.id, s: sortBy, o: sortOrder }), 'utf8').toString('base64url');
}

/** Refuses a malformed cursor, or one made for another sort, because its position would mean nothing in this order. */
export function decodeCursor(cursor: string, sortBy: string, sortOrder: 'asc' | 'desc'): CursorPosition {
  if (cursor.length > MAX_CURSOR_LENGTH || !/^[A-Za-z0-9_-]+$/.test(cursor)) throw invalid('The cursor is not valid');
  let parsed: { v?: unknown; i?: unknown; s?: unknown; o?: unknown };
  try {
    parsed = JSON.parse(Buffer.from(cursor, 'base64url').toString('utf8'));
  } catch {
    throw invalid('The cursor is not valid');
  }
  const value = parsed?.v;
  if (typeof parsed?.i !== 'string' || !parsed.i || !(value === null || typeof value === 'string' || typeof value === 'number')) {
    throw invalid('The cursor is not valid');
  }
  if (parsed.s !== sortBy || parsed.o !== sortOrder) throw invalid('This cursor was made for a different sort order');
  return { value, id: parsed.i };
}

/**
 * The order for a keyset list: the sort field, then id in the same direction. A nullable field puts nulls last in both
 * directions, so they form one block at the end that keysetWhere can walk through by id.
 */
export function orderByKeyset(field: string, sortOrder: 'asc' | 'desc', nullable = false): Record<string, unknown>[] {
  return [{ [field]: nullable ? { sort: sortOrder, nulls: 'last' } : sortOrder }, { id: sortOrder }];
}

/**
 * The where clause that continues after a position, for a query ordered by orderByKeyset(field, sortOrder, nullable).
 * Rows sharing the sort value are separated by id, so nothing repeats or goes missing between pages, even as new rows
 * arrive. Convert the value with `cast` when the column is a date or a decimal.
 *  - A non-null position: rows past the value, and rows with the same value past the id. The value's own bound is stated
 *    beside the OR, which implies it: PostgreSQL starts an index scan at a plain bound, but not at an OR, which it only
 *    filters by. Without the bound a deep page read every row before it (428,000 for one page of 51, PostgreSQL 18,
 *    24 Nov 2026).
 *  - A non-null position on a nullable column: the same, so the null rows are NOT in it. They come after the last of
 *    these, so the caller continues with keysetNulls when its page is not full (pageOrCursor does).
 *  - A null position (nullable only): the remaining null rows, past the id.
 */
export function keysetWhere(
  field: string,
  position: CursorPosition,
  sortOrder: 'asc' | 'desc',
  cast: (value: string | number) => unknown = (v) => v,
  nullable = false,
): Record<string, unknown> {
  const op = sortOrder === 'desc' ? 'lt' : 'gt';
  if (position.value === null) {
    if (!nullable) throw invalid('The cursor is not valid');
    return { [field]: null, id: { [op]: position.id } };
  }
  const value = cast(position.value);
  return {
    [field]: { [sortOrder === 'desc' ? 'lte' : 'gte']: value },
    OR: [{ [field]: { [op]: value } }, { [field]: value, id: { [op]: position.id } }],
  };
}

/** The null block of a nullable column: what follows the last row with a value (nulls come last in both directions). */
export const keysetNulls = (field: string): Record<string, unknown> => ({ [field]: null });

/**
 * Turns limit + 1 fetched rows into a page: ask for one more than the limit, so the end is known without a COUNT.
 * totalItems is null on the cursor path, because counting a large table would cost what the cursor saves.
 */
export function cursorPage<T extends { id: string }>(
  rows: T[],
  limit: number,
  sortBy: string,
  sortOrder: 'asc' | 'desc',
  valueOf: (row: T) => string | number | null,
) {
  const items = rows.slice(0, limit);
  const last = items[items.length - 1];
  const nextCursor = rows.length > limit && last ? encodeCursor({ value: valueOf(last), id: last.id }, sortBy, sortOrder) : null;
  return { items, pagination: { limit, totalItems: null as number | null }, nextCursor };
}
