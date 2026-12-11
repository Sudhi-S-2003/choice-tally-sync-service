import { BadRequestException } from '@nestjs/common';
import { Prisma } from '@prisma/client';
import { fromDbDate, parseInstant } from '../utils/date.util';
import { assertShallow, boundedMeta, COUNT_CAP, ListQuery, ListResult } from './bounded-list';
import { decodeCursor, encodeCursor } from './cursor';
import { escapeLike } from './list-query';

/**
 * A search over a table that grows, newest (or oldest) first (0.2.0 step 5-17, LISTS-AND-QUERIES Q18 to Q21; the house's way, as
 * notification's search-list.ts and analytics' activity-search.ts). A word is found two ways, and neither alone has a bound:
 *  - along the list's own index, keeping the rows that hold it: fast while they are many, and the whole table when they are old;
 *  - by the columns' trigram indexes, then put in order: fast while they are few, and every match when they are many.
 * PostgreSQL picks by how many it expects and takes no account of where they lie, so both are read here, each to a fixed depth:
 *  1. the first SEARCH_WINDOW rows of the list as filtered: the answer when they hold the page, or when the filters (dates, a type,
 *     a status) leave no more rows than that;
 *  2. else the trigram indexes, when the text is in at most SEARCH_HITS rows: all of them, filtered and put in order;
 *  3. else the text is common, and lies behind a run of rows without it: the first SEARCH_FAR rows;
 *  4. else 400 SEARCH_TOO_BROAD: dates, a filter or more of the text finds it.
 * The second runs with a statement timeout, so reading the postings of a common word ends too.
 */
export const SEARCH_WINDOW = 5_000;
export const SEARCH_HITS = 10_000;
export const SEARCH_FAR = 50_000;
/** Of each range, when the filters name several values: the first rows of the list are among the first of each. */
export const SEARCH_WINDOW_EACH = 1_000;
export const SEARCH_FAR_EACH = 5_000;

export interface SearchSpec {
  /** The sort column and its order; (the filters, the column, id) is an index. */
  sortBy: string;
  sortOrder: 'asc' | 'desc';
  /** An instant (timestamptz) or a date column. A date one is never null in the rows the scope keeps. */
  sortType: 'instant' | 'date';
  /** The table, and the columns searched (any of them holds the text), each with a trigram index of its own. Names in the code. */
  table: string;
  columns: string[];
  /** The columns the conditions name: all the trigram read needs of a row, besides its id, its sort column and the text. */
  filters: string[];
}

/** The conditions that are given, joined: none of them is ever empty. */
export function conditions(given: (Prisma.Sql | undefined | null | '' | false)[]): Prisma.Sql {
  const kept = given.filter((c): c is Prisma.Sql => !!c);
  return kept.length ? Prisma.join(kept, ' AND ') : Prisma.sql`TRUE`;
}

/** An instant range on a column of t; undefined with no dates. */
export function instantRange(column: string, range: { gte?: Date; lt?: Date } | undefined): Prisma.Sql | undefined {
  if (!range?.gte && !range?.lt) return undefined;
  const at = Prisma.raw(`t."${column}"`);
  return conditions([range.gte && Prisma.sql`${at} >= ${range.gte.toISOString()}::timestamptz`, range.lt && Prisma.sql`${at} < ${range.lt.toISOString()}::timestamptz`]);
}

/** A date range (both ends included) on a date column of t; undefined with no dates. */
export function dayRangeSql(column: string, range: { gte?: Date; lte?: Date } | undefined): Prisma.Sql | undefined {
  if (!range?.gte && !range?.lte) return undefined;
  const on = Prisma.raw(`t."${column}"`);
  const day = (d: Date) => fromDbDate(d); // a @db.Date value: its day as stored (UTC midnight)
  return conditions([range.gte && Prisma.sql`${on} >= ${day(range.gte)}::date`, range.lte && Prisma.sql`${on} <= ${day(range.lte)}::date`]);
}

interface Found {
  /** Rows of the list looked at: fewer than the window is all there are. */
  examined: number;
  found: number;
  ids: string[] | null;
}

type Db = Pick<Prisma.TransactionClient, '$queryRaw'> & { $transaction<R>(run: (tx: Prisma.TransactionClient) => Promise<R>): Promise<R> };

const tooBroad = () =>
  new BadRequestException({
    error: 'SEARCH_TOO_BROAD',
    message: 'Too many rows match this search to look through them all: search for more of the text, or choose dates or another filter.',
    details: { matches: SEARCH_HITS },
  });

/** PostgreSQL stopped the statement: its timeout. */
const timedOut = (err: any): boolean => err?.meta?.code === '57014' || /57014|statement timeout/i.test(String(err?.message ?? ''));

/** Where a cursor is, or null with none: the sort column's value (an instant, or a date at midnight UTC) and the row's id. */
function positionOf(query: ListQuery, spec: SearchSpec): { at: Date; id: string } | null {
  if (query.cursor === undefined) return null;
  const { value, id } = decodeCursor(query.cursor, spec.sortBy, spec.sortOrder);
  try {
    return { at: parseInstant(value), id };
  } catch {
    throw new BadRequestException({ error: 'INVALID_CURSOR', message: 'The cursor is not valid' });
  }
}

/**
 * One page of the rows where one of the columns contains the term, by cursor or by number, as boundedList answers it. `scope` and
 * each of `ranges` are conditions on the table as t; the ranges share no row. `rowsOf` reads the rows of the page's ids.
 */
export async function searchList<T extends { id: string }>(db: Db, query: ListQuery, spec: SearchSpec, term: string, scope: Prisma.Sql, ranges: Prisma.Sql[], rowsOf: (ids: string[]) => Promise<T[]>): Promise<ListResult<T>> {
  const position = positionOf(query, spec);
  if (!position) assertShallow(query);
  // A numbered page (at most MAX_SKIP deep) is a slice of the first skip + take matches found, never an offset into the table
  const skip = position ? 0 : query.skip;
  const take = query.limit + 1;
  const like = `%${escapeLike(term)}%`;
  const at = Prisma.raw(`t."${spec.sortBy}"`);
  const table = Prisma.raw(`"${spec.table}"`);
  const way = Prisma.raw(spec.sortOrder === 'desc' ? 'DESC' : 'ASC');
  // A date column's index keeps its empty dates last (none are in the rows the scope keeps): the same order, so the index serves it
  const lastNulls = Prisma.raw(spec.sortType === 'date' ? ' NULLS LAST' : '');
  const textColumns = spec.columns.map((c) => Prisma.raw(`t."${c}"`));
  const holds = (cols: Prisma.Sql[]) => Prisma.sql`(${Prisma.join(cols.map((c) => Prisma.sql`${c} ILIKE ${like}`), ' OR ')})`;
  const seen = spec.columns.map((c, n) => Prisma.raw(`w${n}`));
  // (at, id) is the tail of the list's index, so the position is where its scan starts
  const value = position ? (spec.sortType === 'date' ? Prisma.sql`${fromDbDate(position.at)}::date` : Prisma.sql`${position.at.toISOString()}::timestamptz`) : null;
  const past = position ? Prisma.sql` AND (${at}, t.id) ${Prisma.raw(spec.sortOrder === 'desc' ? '<' : '>')} (${value}, ${position.id}::uuid)` : Prisma.empty;

  // The first rows of the list, and what they hold. Past a full window there may be more matches: the total is then "at least" these
  const look = async (window: number): Promise<ListResult<T> | null> => {
    const picked = Prisma.join(
      textColumns.map((c, n) => Prisma.sql`${c} AS ${seen[n]}`),
      ', ',
    );
    const first = (range: Prisma.Sql) => Prisma.sql`(SELECT t.id, ${at} AS at, ${picked} FROM ${table} t WHERE ${scope}${range}${past} ORDER BY ${at} ${way}${lastNulls}, t.id ${way} LIMIT ${window}::int)`;
    const each = ranges.length ? ranges.map((range) => first(Prisma.sql` AND ${range}`)) : [first(Prisma.empty)];
    const [near] = await db.$queryRaw<Found[]>`
      WITH looked AS MATERIALIZED (SELECT * FROM (${Prisma.join(each, ' UNION ALL ')}) AS first ORDER BY at ${way}, id ${way} LIMIT ${window}::int),
           hits AS MATERIALIZED (SELECT id, at FROM looked WHERE ${holds(seen)})
      SELECT (SELECT count(*)::int FROM looked) AS examined, (SELECT count(*)::int FROM hits) AS found,
             (ARRAY(SELECT id FROM hits ORDER BY at ${way}, id ${way} LIMIT ${skip + take}::int))[${skip + 1}::int:${skip + take}::int] AS ids`;
    return near.found >= skip + take || near.examined < window ? answer(near.ids ?? [], near.found, near.examined < window) : null;
  };
  const several = ranges.length > 1;
  const near = await look(several ? SEARCH_WINDOW_EACH : SEARCH_WINDOW);
  if (near) return near;

  // Any of the ranges: they share no row, so each match is counted once
  const columns = Prisma.raw([...new Set(['id', spec.sortBy, ...spec.filters])].map((name) => `t."${name}"`).join(', '));
  const anyRange = ranges.length ? Prisma.sql` AND (${Prisma.join(ranges.map((r) => Prisma.sql`(${r})`), ' OR ')})` : Prisma.empty;
  const all = await db
    .$transaction(async (tx) => {
      // Only the trigram indexes may find them: guessing the matches many, the planner would read the table instead
      await tx.$executeRaw`SET LOCAL enable_seqscan = off`;
      await tx.$executeRaw`SET LOCAL statement_timeout = '3s'`;
      const [row] = await tx.$queryRaw<Found[]>`
        WITH t AS MATERIALIZED (SELECT ${columns} FROM ${table} AS t WHERE ${holds(textColumns)} LIMIT ${SEARCH_HITS + 1}::int),
             hits AS MATERIALIZED (SELECT t.id, ${at} AS at FROM t WHERE ${scope}${anyRange}${past})
        SELECT (SELECT count(*)::int FROM t) AS examined, (SELECT count(*)::int FROM hits) AS found,
               (ARRAY(SELECT id FROM hits ORDER BY at ${way}, id ${way} LIMIT ${skip + take}::int))[${skip + 1}::int:${skip + take}::int] AS ids`;
      return row;
    })
    .catch((err) => {
      if (timedOut(err)) return null;
      throw err;
    });
  if (all && all.examined <= SEARCH_HITS) return answer(all.ids ?? [], all.found, true);
  const far = await look(several ? SEARCH_FAR_EACH : SEARCH_FAR);
  if (far) return far;
  throw tooBroad();

  async function answer(ids: string[], found: number, whole: boolean): Promise<ListResult<T>> {
    const shown = ids.slice(0, query.limit);
    const byId = new Map((shown.length ? await rowsOf(shown) : []).map((row) => [row.id, row]));
    const rows = shown.flatMap((id) => byId.get(id) ?? []);
    const last = rows[rows.length - 1];
    const lastAt = last && (last as unknown as Record<string, Date>)[spec.sortBy].toISOString();
    const nextCursor = ids.length > query.limit && last ? encodeCursor({ value: lastAt, id: last.id }, spec.sortBy, spec.sortOrder) : null;
    if (position) return { rows, pagination: { limit: query.limit, totalItems: null }, nextCursor };
    return { rows, pagination: boundedMeta(query, { total: Math.min(found, COUNT_CAP), capped: !whole || found > COUNT_CAP }), nextCursor };
  }
}
