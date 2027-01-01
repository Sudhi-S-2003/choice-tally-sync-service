import { BadRequestException } from '@nestjs/common';
import { Prisma } from '@prisma/client';
import { escapeLike } from '../../../common/dto/list-query';
import { KIND_LABEL } from '../domain/labels';
import type { TallyJobKind, TallyMode } from '../domain/types';

/** A company's jobs, newest first: by seq, or with document dates by (docDate, seq). `before` is the last row already read. */
export interface JobRange {
  companyId: string;
  mode: TallyMode;
  from?: string;
  to?: string;
  before: { docDate?: string; seq: bigint };
}

export const datedRange = (r: Pick<JobRange, 'from' | 'to'>): boolean => !!(r.from || r.to);

/** The range as one bound of the index's whole key: [companyId, mode, seq], or [companyId, mode, docDate, seq] with dates. */
export function jobBounds(r: JobRange): Prisma.Sql {
  if (!datedRange(r)) {
    return Prisma.sql`(t."companyId", t.mode, t.seq) < (${r.companyId}, ${r.mode}::"TallyMode", ${r.before.seq}::bigint) AND (t."companyId", t.mode) >= (${r.companyId}, ${r.mode}::"TallyMode")`;
  }
  return Prisma.sql`(t."companyId", t.mode, t."docDate", t.seq) < (${r.companyId}, ${r.mode}::"TallyMode", ${r.before.docDate ?? r.to ?? 'infinity'}::date, ${r.before.seq}::bigint)
       AND (t."companyId", t.mode, t."docDate") >= (${r.companyId}, ${r.mode}::"TallyMode", ${r.from ?? '-infinity'}::date)`;
}

export const jobOrder = (r: Pick<JobRange, 'from' | 'to'>): Prisma.Sql =>
  datedRange(r) ? Prisma.sql`t."companyId" DESC, t.mode DESC, t."docDate" DESC, t.seq DESC` : Prisma.sql`t."companyId" DESC, t.mode DESC, t.seq DESC`;

/**
 * Jobs with every word in their numbers (the app's and the one Tally gave), party, reference or kind's label, newest first: the ids of the first `take`. As
 * notification's searchList, each way of finding them is read to a fixed depth:
 *  1. the first SEARCH_WINDOW jobs of the range: the answer when they hold the page, or are all there are;
 *  2. else by the indexes, for the word that finds fewest (one that names no kind, the longest): the trigram ones on the numbers,
 *     the party and the reference, and the jobs of the kinds it names, when neither brings more than SEARCH_HITS;
 *  3. else the first SEARCH_FAR jobs;
 *  4. else 400 SEARCH_TOO_BROAD: document dates or another word find them.
 * Words all under three letters have no trigram: they are looked for in the kinds' names only.
 */
export const SEARCH_WINDOW = 5_000;
export const SEARCH_HITS = 10_000;
export const SEARCH_FAR = 50_000;

interface Found {
  examined: number;
  found: number;
  ids: string[] | null;
}

type Db = Pick<Prisma.TransactionClient, '$queryRaw'> & { $transaction<R>(run: (tx: Prisma.TransactionClient) => Promise<R>): Promise<R> };

const KINDS = Object.keys(KIND_LABEL) as TallyJobKind[];
/** A job's kind's label, in SQL: from the code, never from a request. */
const LABEL = Prisma.raw(`CASE t.kind::text ${KINDS.map((k) => `WHEN '${k}' THEN '${KIND_LABEL[k].replace(/'/g, "''")}'`).join(' ')} ELSE '' END`);
const named = (word: string): TallyJobKind[] => KINDS.filter((k) => KIND_LABEL[k].toLowerCase().includes(word));
const longestOf = (words: string[]): string | undefined => [...words].sort((a, b) => b.length - a.length)[0];
/** PostgreSQL stopped the statement: its timeout. */
const timedOut = (err: any): boolean => err?.meta?.code === '57014' || /57014|statement timeout/i.test(String(err?.message ?? ''));

export async function searchJobIds(db: Db, range: JobRange, words: string[], take: number, depth = { window: SEARCH_WINDOW, hits: SEARCH_HITS, far: SEARCH_FAR }): Promise<string[]> {
  const long = words.filter((w) => w.length >= 3);
  const word = longestOf(long.filter((w) => !named(w).length)) ?? longestOf(long) ?? words.find((w) => named(w).length);
  if (!word) return [];
  const kinds = named(word);
  const bounds = jobBounds(range);
  const order = datedRange(range) ? Prisma.sql`"docDate" DESC, seq DESC` : Prisma.sql`seq DESC`;
  const columns = Prisma.sql`t.id, t."companyId", t.mode, t.kind, t."docDate", t.seq,
               t."docNo" || ' ' || COALESCE(t."tallyNumber", '') || ' ' || COALESCE(t."voucherNo", '') || ' ' || COALESCE(t.party, '') || ' ' || t.ref || ' ' || ${LABEL} AS words`;
  const said = Prisma.join(words.map((w) => Prisma.sql`t.words ILIKE ${`%${escapeLike(w)}%`}`), ' AND ');
  const hit = word.length >= 3 ? said : Prisma.sql`t.kind::text = ANY(${kinds}::text[]) AND ${said}`;

  const look = async (window: number): Promise<string[] | null> => {
    const [near] = await db.$queryRaw<Found[]>`/* search-window */
      WITH looked AS MATERIALIZED (SELECT ${columns} FROM tally_jobs t WHERE ${bounds} ORDER BY ${jobOrder(range)} LIMIT ${window}::int),
           hits AS MATERIALIZED (SELECT t.id, t."docDate", t.seq FROM looked t WHERE ${hit})
      SELECT (SELECT count(*)::int FROM looked) AS examined, (SELECT count(*)::int FROM hits) AS found,
             ARRAY(SELECT id FROM hits ORDER BY ${order} LIMIT ${take}::int) AS ids`;
    return near.found >= take || near.examined < window ? (near.ids ?? []) : null;
  };
  const near = await look(depth.window);
  if (near) return near;

  const like = `%${escapeLike(word)}%`;
  const ways = [
    ...(word.length >= 3 ? [Prisma.sql`(SELECT ${columns} FROM tally_jobs t WHERE t."docNo" ILIKE ${like} OR t."tallyNumber" ILIKE ${like} OR t."voucherNo" ILIKE ${like} OR t.party ILIKE ${like} OR t.ref ILIKE ${like} LIMIT ${depth.hits + 1}::int)`] : []),
    ...(kinds.length
      ? [Prisma.sql`(SELECT ${columns} FROM tally_jobs t WHERE t."companyId" = ${range.companyId} AND t.mode = ${range.mode}::"TallyMode" AND t.kind = ANY(${kinds}::text[]::"TallyJobKind"[]) LIMIT ${depth.hits + 1}::int)`]
      : []),
  ];
  const all = await db
    .$transaction(async (tx) => {
      // Only the indexes may find them: guessing the matches many, the planner would read the table instead
      await tx.$queryRaw`SELECT set_config('enable_seqscan', 'off', true), set_config('statement_timeout', '3s', true)`;
      const [row] = await tx.$queryRaw<(Found & { most: number })[]>`/* search-indexes */
        WITH read AS MATERIALIZED (${Prisma.join(ways.map((way, n) => Prisma.sql`SELECT ${n}::int AS way, w.* FROM ${way} w`), ' UNION ALL ')}),
             hits AS MATERIALIZED (SELECT DISTINCT t.id, t."docDate", t.seq FROM read t WHERE ${bounds} AND ${hit})
        SELECT COALESCE((SELECT max(n)::int FROM (SELECT count(*) AS n FROM read GROUP BY way) c), 0) AS most,
               (SELECT count(*)::int FROM hits) AS found, 0 AS examined,
               ARRAY(SELECT id FROM hits ORDER BY ${order} LIMIT ${take}::int) AS ids`;
      return row;
    })
    .catch((err) => {
      if (timedOut(err)) return null;
      throw err;
    });
  if (all && all.most <= depth.hits) return all.ids ?? [];
  const far = await look(depth.far);
  if (far) return far;
  throw new BadRequestException({
    error: 'SEARCH_TOO_BROAD',
    message: 'Too many jobs match this search to look through them all: search for more of the text, or choose document dates.',
    details: { matches: depth.hits },
  });
}
