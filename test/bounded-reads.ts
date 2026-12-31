// P4-BUILD-CONTRACT section 8: every read of this service returns at most a fixed number of rows. Lists every findMany, groupBy and
// raw statement in src, and every read of an owner's view, and fails on one with no limit of its own. No database needed.
// 0.2.0 step 2a-1: a count reads only a bounded number of rows too. A Prisma count (or an aggregate with _count) needs its take,
// and in SQL every COUNT( must read FROM a subquery with a LIMIT, or FROM a WITH query whose body has one (or reads only such a
// WITH query); an uncapped COUNT is unbounded whatever LIMIT the rest of the statement has. A findMany or count given bounded-list's
// arguments (a spread of them inside a nextBatch or boundedList callback) takes its take from there.
import { readdirSync, readFileSync, statSync } from 'fs';
import { join, relative } from 'path';
import * as ts from 'typescript';

const SRC = join(__dirname, '..', 'src');

/** Reads with no LIMIT whose rows are fixed by what they are: file, a piece of the read, and why. Each must still be found. */
const FIXED: [string, RegExp, string][] = [
  ['sources/owner-reader.service.ts', /FROM v_tally_(customers|suppliers|items|sales) WHERE company_id = \$1 AND \w+ = ANY/, 'masters or sales by id: at most 500 ids a statement, one row an id (sales by their order: one row an invoice, one a godown at most)'],
  ['sources/owner-reader.service.ts', /FROM v_tally_\w*balances WHERE company_id = \$1 AND (supplier_id|customer_id) = ANY/, 'balances by id: at most 500 ids a statement, one row an id'],
  ['sources/owner-reader.service.ts', /FROM v_tally_item_quantities WHERE company_id = \$1 AND item_id = ANY/, 'quantities by item: at most 500 items a statement, one row a godown (a company has some tens)'],
  ['sources/owner-reader.service.ts', /FROM v_(tally|stock|analytics|credit)\w* WHERE (company_id = \$1 AND )?(doc_id|order_id|inspection_id|credit_note_id) = ANY/, 'the lines of at most 500 documents a statement: a document has its own lines'],
  ['sources/owner-reader.service.ts', /SELECT MIN\(series_no\)/, 'one aggregate row: the lowest number of a series, the first entry of its index'],
  ['console/job-search.ts', /\/\* search-indexes \*\//, 'its counts read the WITH query read, a UNION ALL of the ways, each its own subquery with LIMIT depth.hits + 1'],
  ['queue/queue.service.ts', /tallyNameOverride\.count\(\{ where: \{ companyId \} \}\)|tallyMasterName\.count\(\{ where: \{ companyId \} \}\)/, "the context stamp: the only sign a name fix or a master name was deleted (nothing marks a delete), so it is exact; one index-only count of a company's rows, while the scan holds the lock"],
  ['reads/reads.service.ts', /tallyListingRow\.count\(\{ where: \{ requestId: r\.id \} \}\)/, "the rows one export listed (its own parts, written by this read alone), exact: it decides a month split (TILE_ROWS) and is the night's voucher figure"],
  ['pull/day-totals.service.ts', /\/\* (day-jobs|key-sums|type-differences|dirty-day) \*\//, 'has its LIMIT'],
  ['infrastructure/messaging/outbox-relay.service.ts', /UPDATE outbox_events/, 'a batch of 50 (the house relay)'],
  ['common/dto/search-list.ts', /^SET LOCAL (enable_seqscan = off|statement_timeout = '3s')/, 'a setting of the search transaction (0.2.0 step 5-17): no rows'],
  ['infrastructure/metrics/gauge-reads.ts', /^SET LOCAL statement_timeout = '2s'/, 'a setting of a GET /metrics read (0.2.0 step 5-19b): no rows'],
];

interface Found { file: string; line: number; text: string; bounded: boolean; why: string }
const found: Found[] = [];
const usedFixed = new Set<number>();

function files(dir: string): string[] {
  return readdirSync(dir).flatMap((f) => {
    const p = join(dir, f);
    return statSync(p).isDirectory() ? files(p) : p.endsWith('.ts') ? [p] : [];
  });
}

function fixed(file: string, text: string): string | null {
  for (let i = 0; i < FIXED.length; i++) {
    const [f, re, why] = FIXED[i];
    if (file.endsWith(f) && re.test(text)) {
      usedFixed.add(i);
      return why;
    }
  }
  return null;
}

/** The text inside the parenthesis that opens at `open`, and the index after its close. */
function balanced(s: string, open: number): { body: string; end: number } {
  let depth = 0;
  for (let i = open; i < s.length; i++) {
    if (s[i] === '(') depth++;
    else if (s[i] === ')' && --depth === 0) return { body: s.slice(open + 1, i), end: i + 1 };
  }
  return { body: s.slice(open + 1), end: s.length };
}

/** A WITH query of the statement whose rows are bounded: its body has a LIMIT, or it reads FROM only another such WITH query. */
function boundedWith(s: string, name: string, seen = new Set<string>()): boolean {
  if (seen.has(name)) return false;
  seen.add(name);
  const m = new RegExp(`(?:WITH|,)\\s*"?${name}"?\\s+AS\\s+(?:NOT\\s+)?(?:MATERIALIZED\\s+)?\\(`, 'i').exec(s);
  if (!m) return false;
  const { body } = balanced(s, m.index + m[0].length - 1);
  if (/\bLIMIT\b/i.test(body)) return true;
  const from = /^\s*SELECT\b[\s\S]*?\bFROM\s+"?(\w+)"?(?:\s+\w+)?\s*(?:WHERE\b[\s\S]*)?$/i.exec(body);
  return !!from && !/\bJOIN\b/i.test(body) && boundedWith(s, from[1], seen);
}

/** Each COUNT( of a statement that reads more than a bounded number of rows: what it reads FROM, else null when all are bounded. */
export function uncappedCount(sql: string): string | null {
  const s = sql.replace(/\s+/g, ' ');
  // Each close parenthesis's open one: leaving a parenthesis that is only an expression, (COUNT(*) FILTER (...))::int, stays in
  // the same SELECT; leaving a subquery's ends it
  const openOf = new Map<number, number>();
  const opens: number[] = [];
  for (let i = 0; i < s.length; i++) {
    if (s[i] === '(') opens.push(i);
    else if (s[i] === ')' && opens.length) openOf.set(i, opens.pop()!);
  }
  const subquery = (open: number | undefined) => open !== undefined && /^\s*(SELECT|WITH)\b/i.test(s.slice(open + 1, open + 12));
  for (const m of s.matchAll(/\bCOUNT\s*\(/gi)) {
    let at = balanced(s, m.index! + m[0].length - 1).end;
    // The FROM of the SELECT the COUNT is in: the next one at its own depth
    let depth = 0;
    let from = -1;
    for (; at < s.length; at++) {
      if (s[at] === '(') depth++;
      else if (s[at] === ')' && --depth < 0) {
        if (subquery(openOf.get(at))) break;
        depth = 0;
      } else if (depth === 0 && /^FROM\b/i.test(s.slice(at, at + 5)) && /\W/.test(s[at - 1] ?? ' ')) {
        from = at + 4;
        break;
      }
    }
    if (from < 0) return `${m[0]}...) with no FROM`;
    const rest = s.slice(from).trimStart();
    if (rest.startsWith('(')) {
      if (!/\bLIMIT\b/i.test(balanced(rest, 0).body)) return `COUNT FROM a subquery with no LIMIT`;
      continue;
    }
    const name = /^"?(\w+)"?/.exec(rest)?.[1] ?? rest.slice(0, 30);
    if (!boundedWith(s, name)) return `COUNT FROM ${name}, not a subquery or WITH query with a LIMIT`;
  }
  return null;
}

/** SQL that returns a fixed number of rows: a LIMIT, an aggregate, an EXISTS look, or a write. Never with an uncapped COUNT. */
function sqlBounded(sql: string): string | null {
  const s = sql.replace(/\s+/g, ' ');
  if (uncappedCount(s)) return null;
  if (/\bLIMIT\b/i.test(s)) return 'LIMIT';
  if (/^\s*(\/\*[^*]*\*\/)?\s*SELECT (1`?$|set_config|1 AS ok FROM pg_advisory|pg_try_advisory|AVG\(|EXISTS)/i.test(s)) return 'one row';
  if (/^\s*(\/\*[^*]*\*\/)?\s*(INSERT|UPDATE|DELETE)/i.test(s) && !/RETURNING/i.test(s)) return 'a write';
  return null;
}

/** Inside the find or count callback given to bounded-list's nextBatch or boundedList: its arguments carry the take. */
function inListCallback(node: ts.Node): boolean {
  for (let n = node.parent; n; n = n.parent) {
    if ((ts.isArrowFunction(n) || ts.isFunctionExpression(n)) && n.parent && ts.isCallExpression(n.parent) && /^(nextBatch|boundedList)$/.test(n.parent.expression.getText())) return true;
  }
  return false;
}

// The rule itself: what an uncapped COUNT is
const probes: [string, boolean][] = [
  ['SELECT COUNT(*)::int AS n FROM v WHERE a = $1', false],
  ['SELECT COUNT(*) FROM t WHERE a = 1 ORDER BY b LIMIT 10', false],
  ['SELECT count(*)::int FROM (SELECT 1 FROM t WHERE a = 1 LIMIT 1000) x', true],
  ['WITH page AS (SELECT * FROM t ORDER BY id LIMIT 100) SELECT MAX(id), COUNT(*)::int AS n FROM page', true],
  ['WITH a AS MATERIALIZED (SELECT * FROM t LIMIT 5), b AS MATERIALIZED (SELECT id FROM a t WHERE x) SELECT (SELECT count(*) FROM b) AS n', true],
  ['WITH a AS (SELECT * FROM t) SELECT count(*) FROM a', false],
  ['SELECT s.state, (SELECT COUNT(*)::int FROM (SELECT t.seq FROM t LIMIT s.cap) x) AS n FROM unnest($1) AS s(state)', true],
  ['SELECT (COUNT(*) FILTER (WHERE y.ms < 5))::int AS w FROM (SELECT ms FROM t ORDER BY at DESC LIMIT 100) y', true],
  ['SELECT (COUNT(*) FILTER (WHERE y.ms < 5))::int AS w FROM t y', false],
];
for (const [sql, ok] of probes) {
  if (!uncappedCount(sql) !== ok) {
    found.push({ file: 'test/bounded-reads.ts', line: 0, text: `the rule misjudges: ${sql}`, bounded: false, why: '' });
  }
}

for (const path of files(SRC)) {
  if (path.endsWith('job-runner.ts')) continue; // the shared runner is proved by its own suite
  const file = relative(SRC, path).replace(/\\/g, '/');
  const text = readFileSync(path, 'utf8');
  const source = ts.createSourceFile(path, text, ts.ScriptTarget.Latest, true);
  const add = (node: ts.Node, shown: string, why: string | null) => found.push({ file, line: source.getLineAndCharacterOfPosition(node.getStart()).line + 1, text: shown.replace(/\s+/g, ' ').slice(0, 150), bounded: !!why, why: why ?? '' });
  const visit = (node: ts.Node) => {
    if (ts.isCallExpression(node) && ts.isPropertyAccessExpression(node.expression)) {
      const name = node.expression.name.text;
      if (name === 'findMany' || name === 'groupBy' || name === 'count' || (name === 'aggregate' && /_count/.test(node.getText(source)))) {
        const arg = node.arguments[0];
        const props = arg && ts.isObjectLiteralExpression(arg) ? arg.properties.map((p) => (p.name ? p.name.getText(source) : '')) : [];
        const fromList = arg && ts.isObjectLiteralExpression(arg) && arg.properties.some((p) => ts.isSpreadAssignment(p) && /\bargs\b/.test(p.expression.getText(source))) && inListCallback(node);
        // A Prisma read of a model (prisma.x, db.x, tx.x): not some other count
        if (name !== 'count' || /\.(prisma|db|tx)\.\w+\.count$|^(db|tx|this\.prisma)\.\w+\.count$/.test(node.expression.getText(source))) {
          add(node, node.getText(source), props.includes('take') ? 'take' : fromList ? "bounded-list's take" : fixed(file, node.getText(source)));
        }
      }
      const call = node.getText(source);
      if ((name === 'query' || name === 'byIds') && /this\.(readers\.query|byIds)/.test(call.slice(0, 40))) {
        const sql = node.arguments.map((a) => a.getText(source)).find((a) => /SELECT/.test(a));
        if (sql) add(node, sql, sqlBounded(sql.replace(/^[`'"]/, '').replace(/\$\{PAGE\}|\$\{ID_CHUNK\}/g, '500')) ?? fixed(file, sql));
      }
    }
    if (ts.isTaggedTemplateExpression(node) && /\$(queryRaw|executeRaw)/.test(node.tag.getText(source))) {
      const sql = node.template.getText(source).replace(/^`/, '');
      add(node, sql, sqlBounded(sql) ?? fixed(file, sql));
    }
    ts.forEachChild(node, visit);
  };
  visit(source);
}

const bad = found.filter((f) => !f.bounded);
if (process.env.LIST) for (const f of found) console.log(`${f.bounded ? 'ok  ' : 'BAD '} ${f.file}:${f.line}  [${f.why}]  ${f.text}`);
for (const f of bad) console.log(`FAIL  ${f.file}:${f.line} can return more than a fixed number of rows: ${f.text}`);
const unused = FIXED.filter((_f, i) => !usedFixed.has(i)).filter((f) => !/has its LIMIT|house relay/.test(f[2]));
for (const u of unused) console.log(`FAIL  an exception is no longer needed: ${u[0]} ${u[1]}`);
// Offsets never page anything that grows. bounded-list.ts (byte-identical in every service) has boundedList's numbered pages, at
// most MAX_SKIP rows deep; this service calls only its nextBatch, cursor ranges with no offset: a call of boundedList fails here
for (const path of files(SRC).filter((f) => !f.endsWith('bounded-list.ts'))) {
  if (/\bboundedList\(/.test(readFileSync(path, 'utf8'))) {
    bad.push({ file: relative(SRC, path), line: 0, text: 'boundedList', bounded: false, why: '' });
    console.log(`FAIL  ${relative(SRC, path)} calls boundedList: its numbered pages skip rows; this service pages by cursor (nextBatch)`);
  }
}
for (const path of files(SRC).filter((f) => !f.endsWith('job-runner.ts') && !f.endsWith('bounded-list.ts'))) {
  if (/\bskip:\s*[A-Za-z0-9]/.test(readFileSync(path, 'utf8').replace(/skipDuplicates/g, '')) || /\bOFFSET\b/.test(readFileSync(path, 'utf8'))) {
    bad.push({ file: relative(SRC, path), line: 0, text: 'OFFSET or skip', bounded: false, why: '' });
    console.log(`FAIL  ${relative(SRC, path)} pages by offset`);
  }
}
console.log(`${found.length - bad.length} of ${found.length} reads checked passed: each returns at most a fixed number of rows`.replace('reads checked', 'checks'));
process.exitCode = bad.length || unused.length ? 1 : 0;
