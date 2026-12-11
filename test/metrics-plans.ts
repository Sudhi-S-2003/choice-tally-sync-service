/**
 * The database reads of GET /metrics (0.2.0 step 5-19), each on its index: the route's gauges read once through a Prisma client that
 * logs its statements, then every statement named `/* metrics: <name> *\/` planned with EXPLAIN in a rolled-back transaction with
 * sequential and bitmap scans off and each named table's other indexes dropped (the primary key and the constraints' indexes stay):
 * the plan must read each table by one of the indexes named for it, with no sequential scan of it, and every index named must serve.
 * A partial index whose predicate is the whole filter is read whole (no index condition), as the claim indexes are. The same file in
 * every service of step 5-19b.
 */
import * as assert from 'assert';
import { PrismaClient } from '@prisma/client';
import { Client } from 'pg';

/** Per statement name, the indexes each table it reads may use. */
export type MetricsPlans = Record<string, Record<string, string[]>>;
type Check = (name: string, run: () => Promise<void>) => Promise<void>;

/** Prisma prints its parameters as a JSON array, but for dates: those are bare. */
const parseParams = (text: string): unknown[] => JSON.parse(text.replace(/(?<=[[,])(\d{4}-\d{2}-\d{2}(?:[ T][^,\]]*)?)(?=[,\]])/g, '"$1"'));
const bind = (params: unknown[]) => params.map((p) => (Array.isArray(p) || p === null ? p : String(p)));
const plain = (url: string) => {
  const u = new URL(url);
  u.search = '';
  return u.toString();
};

interface Facts {
  scans: { table: string; index: string }[];
  seq: string[];
  text: string;
}

function walk(node: any, facts: Facts, tableOf: Map<string, string>): void {
  if (node['Index Name']) facts.scans.push({ table: node['Relation Name'] ?? tableOf.get(node['Index Name']) ?? '', index: node['Index Name'] });
  if (node['Node Type'] === 'Seq Scan') facts.seq.push(node['Relation Name']);
  for (const child of node.Plans ?? []) walk(child, facts, tableOf);
}

async function planOf(db: Client, sql: string, params: unknown[], only: Record<string, string[]>): Promise<Facts> {
  await db.query('BEGIN');
  try {
    for (const [table, indexes] of Object.entries(only)) {
      const { rows } = await db.query(
        `SELECT c.relname FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
          WHERE i.indrelid = $1::regclass AND NOT i.indisprimary AND NOT EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conindid = i.indexrelid)
            AND c.relname <> ALL($2::text[])`,
        [table, indexes],
      );
      for (const r of rows) await db.query(`DROP INDEX "${r.relname}"`);
    }
    for (const setting of ['enable_seqscan = off', 'enable_bitmapscan = off', 'random_page_cost = 1']) await db.query(`SET LOCAL ${setting}`);
    const tableOf = new Map<string, string>(
      (await db.query(`SELECT c.relname AS index, t.relname AS table FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_class t ON t.oid = i.indrelid`)).rows.map((r: any) => [r.index, r.table]),
    );
    const json = await db.query(`EXPLAIN (FORMAT JSON) ${sql}`, bind(params));
    const text = await db.query(`EXPLAIN (COSTS OFF) ${sql}`, bind(params));
    const facts: Facts = { scans: [], seq: [], text: text.rows.map((r: any) => r['QUERY PLAN']).join('\n') };
    walk(json.rows[0]['QUERY PLAN'][0].Plan, facts, tableOf);
    return facts;
  } finally {
    await db.query('ROLLBACK');
  }
}

/**
 * Reads the gauges once with `collect` (given a logging Prisma client of `url`) and plans each named statement as `plans` says.
 * Every statement the scrape sent must carry a name (unless `unnamedAllowed`, for a route whose older reads are planned elsewhere).
 * Answers the text the gauges render, for the caller's own checks of the figures.
 */
export async function metricsPlanChecks(
  url: string,
  collect: (prisma: PrismaClient) => Promise<{ render(): string }>,
  plans: MetricsPlans,
  check: Check,
  unnamedAllowed = false,
): Promise<string> {
  const logged: { sql: string; params: string }[] = [];
  const prisma = new PrismaClient({ datasources: { db: { url } }, log: [{ emit: 'event', level: 'query' }] });
  (prisma as any).$on('query', (e: { query: string; params: string }) => logged.push({ sql: e.query, params: e.params }));
  const db = new Client({ connectionString: plain(url) });
  await db.connect();
  let text = '';
  try {
    text = (await collect(prisma)).render();
    // Prisma reports a query after answering it
    await new Promise((r) => setTimeout(r, 50));
    const reads = logged.filter((s) => /^\s*(\/\*[\s\S]*?\*\/\s*)?(SELECT|WITH)\b/i.test(s.sql));
    await check(`metrics: every read of the scrape is named${unnamedAllowed ? ' (the new ones)' : ''}, and no figure failed`, async () => {
      const unnamed = reads.filter((s) => !/\/\* metrics: [^*]+ \*\//.test(s.sql));
      if (!unnamedAllowed) assert.deepStrictEqual(unnamed.map((s) => s.sql.slice(0, 120)), [], 'statements without a name');
      assert.match(text, /_metrics_read_errors 0$/m, 'a figure failed');
    });
    for (const [name, tables] of Object.entries(plans)) {
      await check(`metrics: ${name}: ${Object.entries(tables).map(([t, i]) => `${t} by ${i.join(' and ')}`).join('; ')}`, async () => {
        const mine = reads.filter((s) => s.sql.includes(`/* metrics: ${name} */`));
        assert.ok(mine.length > 0, `no statement /* metrics: ${name} */`);
        const seen = new Set<string>();
        for (const s of mine) {
          const facts = await planOf(db, s.sql, parseParams(s.params), tables);
          for (const [table, indexes] of Object.entries(tables)) {
            const scans = facts.scans.filter((x) => x.table === table);
            const wrong = scans.filter((x) => !indexes.includes(x.index)).map((x) => x.index);
            assert.ok(scans.length && !wrong.length && !facts.seq.includes(table), `${table} expected by ${indexes.join(' or ')}, the plan uses ${[...scans.map((x) => x.index), ...(facts.seq.includes(table) ? ['a sequential scan'] : [])].join(', ') || 'nothing'}\n${facts.text}`);
            for (const x of scans) seen.add(x.index);
          }
        }
        const unused = Object.values(tables).flat().filter((i) => !seen.has(i));
        assert.deepStrictEqual(unused, [], `named and not read`);
      });
    }
  } finally {
    await prisma.$disconnect();
    await db.end();
  }
  return text;
}
