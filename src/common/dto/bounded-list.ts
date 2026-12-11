import { BadRequestException } from '@nestjs/common';
import { cursorPage, CursorPosition, decodeCursor, keysetNulls, keysetWhere, orderByKeyset } from './cursor';
import { buildPaginatedResponse, PaginationMeta } from './pagination.dto';

/**
 * Lists of tables that grow without limit (the paging audit, 24 Nov 2026). Every such list is read here, so each page costs the
 * same whatever its depth and whatever the table holds:
 *  - `cursor` is the way through the list. A page is read as exact index ranges, one statement each: the rows with the last row's
 *    own sort value and an id past its, the rows past that value, and, when the column may be null, the null rows. Together they
 *    are the row comparison (sort, id) past (value, id), which Prisma cannot write. An OR of them is only a filter to PostgreSQL,
 *    and one bound (cursor.ts keysetWhere) still reads every row that shares the value: a day's bills, an import's due date. No
 *    page repeats or skips a row.
 *  - `page` is the first pages only: a page that would skip more than MAX_SKIP rows is 400 USE_CURSOR. Each also carries
 *    nextCursor, so a reader goes on from any of them.
 *  - The total is counted on the first page only, and up to COUNT_CAP. Past it totalItems is COUNT_CAP and totalCapped says "at
 *    least". A later page counts nothing: it says the exact total when it shows the end, else "at least" the rows seen so far. The
 *    cursor path has no total (totalItems null).
 *  - A filter on several values of one column (status IN ...) is given as branches, one per value: each is read as its own index
 *    range of at most the page's keys, and one statement over those ids orders and pages them (merged, below). An IN on a column
 *    before the sort column has every matching row read and sorted.
 */
export const MAX_SKIP = 1_000;
export const COUNT_CAP = 1_000;
/** The longest list of ids or numbers one statement may carry; longer ones go in chunks (inChunks). */
export const MAX_BINDS = 1_000;
// Branches are read a few at a time, so one request never takes the whole connection pool
const BRANCHES_AT_ONCE = 8;
/** The most ids a page of several branches gathers (branches × keys each); a deeper numbered page is 400 USE_CURSOR. */
export const MAX_CANDIDATES = 5_000;

/** A request for one page of a list: the DTO's page and limit, and its cursor when it has one. */
export interface ListQuery {
  page: number;
  limit: number;
  skip: number;
  cursor?: string;
}

export interface ListSpec {
  /** The model field the list sorts on, from the DTO's @SortBy allowlist; (the filters, this, id) is an index. */
  sortBy: string;
  sortOrder: 'asc' | 'desc';
  /** The column may be null: nulls come last in both directions. */
  nullable?: boolean;
  /** The column is a date or an instant: the cursor carries it as an ISO string. */
  date?: boolean;
  /**
   * A column before the sort in its index that a branch holds to IS NULL. PostgreSQL takes `x = 1` as one value of the order, but
   * not `x IS NULL`: the branch's rows come in order only when the order names the column too. Its index has it ascending and the
   * sort descending, so it goes the other way from the sort.
   */
  leading?: string;
}

export interface FindArgs<W> {
  where: W;
  orderBy: Record<string, unknown>[];
  skip?: number;
  take: number;
}

/** Counted in the list's own order, so the count reads the index the page reads and stops at `take`. */
export interface CountArgs<W> {
  where: W;
  orderBy: Record<string, unknown>[];
  take: number;
}

/** The numbered envelope as it always was, with totalCapped: totalItems is then "at least" that many. */
export interface BoundedMeta extends PaginationMeta {
  totalCapped: boolean;
}

export type ListPagination = BoundedMeta | { limit: number; totalItems: number | null };

/** For a filter on several values of one column: one where fragment per value (they share no row), and their keys. */
export interface Branches<W> {
  each: W[];
  /** The ids of a range (select: { id }), at most `take`: the page is then read by those ids, ordered and cut in the database. */
  keys: (args: FindArgs<W>) => Promise<{ id: string }[]>;
}

export interface ListResult<T> {
  rows: T[];
  pagination: ListPagination;
  nextCursor: string | null;
}


/** 400 USE_CURSOR when a numbered page lies deeper than the first MAX_SKIP rows. */
export function assertShallow(query: Pick<ListQuery, 'skip'>): void {
  if (query.skip > MAX_SKIP) {
    throw new BadRequestException({
      error: 'USE_CURSOR',
      message: `Pages reach the first ${MAX_SKIP + 1} rows or so of this list: follow nextCursor for the rows after them, or narrow the filters.`,
      details: { maxSkip: MAX_SKIP },
    });
  }
}

/**
 * The total of a numbered page, of which limit + 1 rows were asked for: exact without a count when the page shows the end. Only
 * the first page counts, and up to COUNT_CAP (a page past the end too: its total is at most the rows it skipped).
 */
export async function boundedTotal(query: ListQuery, fetched: number, countUpTo: (take: number) => Promise<number>): Promise<{ total: number; capped: boolean }> {
  if (fetched > 0 || query.skip === 0) {
    if (fetched <= query.limit) return { total: query.skip + fetched, capped: false };
    if (query.skip > 0) return { total: query.skip + fetched, capped: true };
  }
  const counted = await countUpTo(COUNT_CAP + 1);
  return { total: Math.min(counted, COUNT_CAP), capped: counted > COUNT_CAP };
}

/** The numbered envelope of a page. */
export function boundedMeta(query: ListQuery, { total, capped }: { total: number; capped: boolean }): BoundedMeta {
  return { ...buildPaginatedResponse([], total, query.page, query.limit).pagination, totalCapped: capped };
}

/** The same work for each chunk of at most `size` values, in turn, so no statement carries more binds than that. */
export async function inChunks<V, R>(values: readonly V[], work: (chunk: V[]) => Promise<R[]>, size = MAX_BINDS): Promise<R[]> {
  const out: R[] = [];
  for (let i = 0; i < values.length; i += size) out.push(...(await work(values.slice(i, i + size))));
  return out;
}

const toCursorValue = (value: unknown): string | number | null => {
  if (value === null || value === undefined) return null;
  if (value instanceof Date) return value.toISOString();
  return typeof value === 'number' ? value : String(value);
};

const sortValue = (row: { id: string }, sortBy: string) => (row as unknown as Record<string, unknown>)[sortBy];

/** A position's value for the column: a cursor is the caller's, so what is not a date or a text there is 400, not 500. */
function positionValue(position: CursorPosition, spec: Pick<ListSpec, 'date'>): Date | string | number {
  const value = position.value as string | number;
  if (spec.date) {
    const date = new Date(value);
    if (typeof value === 'string' && !Number.isNaN(date.getTime())) return date;
    throw new BadRequestException({ error: 'INVALID_CURSOR', message: 'The cursor is not valid' });
  }
  return value;
}

/** The exact ranges after a position, each on its own index range: read in turn they give the rows past (value, id). */
function rangesAfter(spec: ListSpec, position: CursorPosition): Record<string, unknown>[] {
  const { sortBy, sortOrder } = spec;
  // The null rows past the id; refused (400 INVALID_CURSOR) on a column that is never null
  if (position.value === null) return [keysetWhere(sortBy, position, sortOrder, undefined, spec.nullable ?? false)];
  const op = sortOrder === 'desc' ? 'lt' : 'gt';
  const value = positionValue(position, spec);
  return [{ [sortBy]: value, id: { [op]: position.id } }, { [sortBy]: { [op]: value } }, ...(spec.nullable ? [keysetNulls(sortBy)] : [])];
}

const orderOf = (spec: ListSpec): Record<string, unknown>[] => [
  ...(spec.leading ? [{ [spec.leading]: spec.sortOrder === 'desc' ? 'asc' : 'desc' }] : []),
  ...orderByKeyset(spec.sortBy, spec.sortOrder, spec.nullable ?? false),
];

/**
 * The next batch of a loop over a growing table, after the last row of the one before (null: from the start). The same exact
 * ranges as a page of boundedList; a batch shorter than `take` is the last.
 */
export async function nextBatch<T extends { id: string }, W>(
  spec: ListSpec,
  where: W,
  after: T | null,
  take: number,
  find: (args: FindArgs<W>) => Promise<T[]>,
): Promise<T[]> {
  const orderBy = orderOf(spec);
  if (!after) return find({ where, orderBy, take });
  const rows: T[] = [];
  for (const range of rangesAfter(spec, { value: toCursorValue(sortValue(after, spec.sortBy)), id: after.id })) {
    if (rows.length < take) rows.push(...(await find({ where: { AND: [where, range] } as unknown as W, orderBy, take: take - rows.length })));
  }
  return rows;
}

/** One page of a list of a growing table, by cursor or by number: see the top of this file. */
export async function boundedList<T extends { id: string }, W>(
  query: ListQuery,
  spec: ListSpec,
  where: W,
  find: (args: FindArgs<W>) => Promise<T[]>,
  count: (args: CountArgs<W>) => Promise<number>,
  branches?: Branches<W>,
): Promise<ListResult<T>> {
  const { sortBy, sortOrder } = spec;
  const orderBy = orderOf(spec);
  // The ids gathered from several branches are ordered by the list alone: a branch's leading column (held to one value or null
  // in that branch) orders only within the branch, and across branches it would put a whole branch before another
  const mergedOrder = orderByKeyset(sortBy, sortOrder, spec.nullable ?? false);
  const take = query.limit + 1;
  const all = (...clauses: unknown[]) => ({ AND: [where, ...clauses] }) as unknown as W;

  // One branch is a plain filter. Of several, each is read as its own index range (below)
  const only = branches?.each.length === 1 ? branches.each[0] : null;
  const each = branches && branches.each.length > 1 ? branches.each : null;
  const scope = only ? all(only) : where;
  const perBranch = async <R>(read: (branch: W) => Promise<R>): Promise<R[]> => inChunks(each!, (some) => Promise.all(some.map(read)), BRANCHES_AT_ONCE);
  /**
   * Several branches (owner, 1 Dec 2026: bounded at any size, ordered and paged by the database). Each branch reads at most
   * skip + n keys of its own index range in SQL (ORDER BY, LIMIT). The first skip + n rows of the whole filter are among them, so
   * one statement over those ids, never more than branches × (skip + n), orders and pages them (ORDER BY, OFFSET, LIMIT). Here
   * the ids are only gathered: nothing is sorted, filtered, reversed or cut in memory, and memory follows the page, never the
   * number of matching rows.
   */
  const merged = async (range: Record<string, unknown> | null, n: number, skip = 0): Promise<T[]> => {
    if (each!.length * (skip + n) > MAX_CANDIDATES) throw tooDeep();
    const keys = (await perBranch((b) => branches!.keys({ where: range ? all(b, range) : all(b), orderBy, take: skip + n }))).flat();
    if (keys.length === 0) return [];
    return find({ where: { id: { in: keys.map((k) => k.id) } } as unknown as W, orderBy: mergedOrder, skip, take: n });
  };
  const read = (range: Record<string, unknown>, n: number) =>
    each ? merged(range, n) : find({ where: { AND: [scope, range] } as unknown as W, orderBy, take: n });
  const pageOf = (rows: T[]) => cursorPage(rows, query.limit, sortBy, sortOrder, (row) => toCursorValue(sortValue(row, sortBy)));

  if (query.cursor !== undefined) {
    // The exact ranges after the position, in order: each is read whole in the database, and they follow one another
    const rows: T[] = [];
    for (const range of rangesAfter(spec, decodeCursor(query.cursor, sortBy, sortOrder))) {
      if (rows.length < take) rows.push(...(await read(range, take - rows.length)));
    }
    const page = pageOf(rows);
    return { rows: page.items, pagination: page.pagination, nextCursor: page.nextCursor };
  }

  assertShallow(query);
  const rows = each ? await merged(null, take, query.skip) : await find({ where: scope, orderBy, skip: query.skip, take });
  const total = await boundedTotal(query, rows.length, async (n) => {
    if (!each) return count({ where: scope, orderBy, take: n });
    return (await perBranch((b) => count({ where: all(b), orderBy, take: n }))).reduce((sum, c) => sum + c, 0);
  });
  const page = pageOf(rows);
  return { rows: page.items, pagination: boundedMeta(query, total), nextCursor: page.nextCursor };
}

/** 400 USE_CURSOR: a numbered page so deep, on so many branches, that its candidates would pass MAX_CANDIDATES. */
const tooDeep = () =>
  new BadRequestException({
    error: 'USE_CURSOR',
    message: 'This page lies too deep for the filters chosen: follow nextCursor from an earlier page, or narrow the filters.',
    details: { maxCandidates: MAX_CANDIDATES },
  });
