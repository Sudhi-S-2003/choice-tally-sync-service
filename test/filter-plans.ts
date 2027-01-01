/**
 * The list filters of 25 Nov 2026 on a few rows: runs the real service method, captures each statement Prisma sends, and EXPLAINs it
 * with the same values and sequential scans off. On a few rows every index of a table costs the same, so each is shown to be usable
 * by itself: the EXPLAIN is of a transaction in which the table has no other index, rolled back. The same file in every service that
 * has it. The database is a throwaway, made from the one init migration: its name starts with choice_test_.
 */
import * as assert from 'assert';
import { PrismaClient } from '@prisma/client';
import { Client } from 'pg';

export interface Sent {
  sql: string;
  params: unknown[];
}

export class FilterPlans {
  readonly prisma: PrismaClient;
  readonly pg: Client;
  private sent: { sql: string; params: string }[] = [];
  private failed = 0;
  private passed = 0;
  private n = 0;

  constructor() {
    const url = process.env.LIST_FILTERS_DATABASE_URL ?? '';
    if (!/\/choice_test_\w+(\?|$)/.test(url)) throw new Error('Set LIST_FILTERS_DATABASE_URL to a throwaway database whose name starts with choice_test_');
    this.prisma = new PrismaClient({ datasources: { db: { url } }, log: [{ emit: 'event', level: 'query' }] });
    (this.prisma as any).$on('query', (e: any) => this.sent.push({ sql: e.query, params: e.params }));
    this.pg = new Client({ connectionString: url });
  }

  async open(): Promise<void> {
    await this.pg.connect();
    await this.pg.query(`SET session_replication_role = replica; SET enable_seqscan = off; SET enable_sort = off; SET timezone = 'UTC'`);
  }

  /** Inserts the rows; a column they leave out gets a value of its type when it must have one. Foreign keys are not checked. */
  async seed(table: string, rows: Record<string, unknown>[]): Promise<void> {
    const { rows: columns } = await this.pg.query(
      `SELECT column_name AS name, data_type AS type, udt_name AS udt, (SELECT enumlabel FROM pg_enum e JOIN pg_type t ON t.oid = e.enumtypid WHERE t.typname = udt_name ORDER BY enumsortorder LIMIT 1) AS label
         FROM information_schema.columns WHERE table_name = $1 AND table_schema = 'public' AND is_nullable = 'NO' AND column_default IS NULL`,
      [table],
    );
    for (const row of rows) {
      this.n += 1;
      const filled: Record<string, unknown> = {};
      for (const c of columns) {
        filled[c.name] = c.label ?? (c.type === 'ARRAY' ? [] : /json/.test(c.type) ? '{}' : /int|numeric|double/.test(c.type) ? 1 : c.type === 'boolean' ? false : /timestamp/.test(c.type) ? new Date().toISOString() : c.type === 'date' ? '2026-11-20' : c.type === 'uuid' ? `00000000-0000-7000-8000-${String(this.n).padStart(12, '0')}` : `${c.name}-${this.n}`);
      }
      const values = { ...filled, ...row };
      const names = Object.keys(values);
      await this.pg.query(`INSERT INTO "${table}" (${names.map((k) => `"${k}"`).join(', ')}) VALUES (${names.map((_, i) => `$${i + 1}`).join(', ')})`, names.map((k) => values[k]));
    }
  }

  /** The method's answer, and the reads it sent. */
  async of<R>(run: () => Promise<R>): Promise<{ result: R; sent: Sent[] }> {
    this.sent = [];
    const result = await run();
    await new Promise((r) => setTimeout(r, 30)); // Prisma reports a query after answering it
    const reads = this.sent.filter((x) => /^\s*(\/\*.*?\*\/\s*)?(SELECT|WITH|\()/i.test(x.sql) && !/set_config/.test(x.sql));
    // A JSON array, but for dates, which are bare, and bigints, which JSON cannot hold
    return { result, sent: reads.map((s) => ({ sql: s.sql, params: JSON.parse(s.params.replace(/(?<=[[,])(\d{4}-\d{2}-\d{2}(?:[ T][^,\]"]*)?|\d{16,})(?=[,\]])/g, '"$1"')) })) };
  }

  /** One of the reads can use the index, with the filter's column in its condition when `cond` says which; `others` of the table are kept. */
  async uses(sent: Sent[], index: string, cond?: RegExp, others: string[] = []): Promise<void> {
    const plans: string[] = [];
    await this.pg.query('BEGIN');
    try {
      const { rows } = await this.pg.query(
        `SELECT c.relname AS name, i.indrelid::regclass::text AS of, i.indisprimary AS key FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
          WHERE i.indrelid = (SELECT indrelid FROM pg_index WHERE indexrelid = $1::regclass) AND c.relname <> ALL ($2)`,
        [`"${index}"`, [index, ...others]],
      );
      for (const r of rows) await this.pg.query(r.key ? `ALTER TABLE ${r.of} DROP CONSTRAINT "${r.name}" CASCADE` : `DROP INDEX "${r.name}"`);
      for (const s of sent) plans.push((await this.pg.query(`EXPLAIN ${s.sql}`, s.params)).rows.map((r: any) => r['QUERY PLAN']).join('\n'));
    } finally {
      await this.pg.query('ROLLBACK');
    }
    const lines = plans.join('\n--\n').split('\n');
    const conds = lines.flatMap((line, at) => (line.includes(index) ? [lines.slice(at, at + 3).find((l) => /Index Cond/.test(l))?.trim() ?? ''] : []));
    assert.ok(conds.length, `${index} is not read:\n${lines.join('\n')}`);
    const found = cond ? conds.find((c) => cond.test(c)) : conds[0];
    assert.ok(found !== undefined, `${index}: ${cond} is not in its condition: ${conds.join(' | ')}`);
    console.log(`     EXPLAIN ${index}: ${found}`);
  }

  async check(name: string, fn: () => Promise<void>): Promise<void> {
    try {
      await fn();
      this.passed += 1;
      console.log(`ok   ${name}`);
    } catch (err: any) {
      this.failed += 1;
      console.log(`FAIL ${name}: ${err?.response ? JSON.stringify(err.response) : (err?.stack ?? err)}`);
    }
  }

  async end(): Promise<void> {
    await this.prisma.$disconnect();
    await this.pg.end();
    console.log(`${this.passed} of ${this.passed + this.failed} checks passed`);
    process.exit(this.failed ? 1 : 0);
  }
}

/** One request, as a list's DTO gives it. */
export const ask = (over: object = {}): any => ({ page: 1, limit: 25, skip: 0, ...over });

/** The refusal's code. */
export async function refused(run: () => unknown, code: string): Promise<void> {
  await assert.rejects(async () => run(), (e: any) => e?.getResponse?.().error === code || String(e?.message).includes(code));
}
