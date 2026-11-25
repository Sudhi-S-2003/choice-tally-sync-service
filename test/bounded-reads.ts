// P4-BUILD-CONTRACT section 8: every read of this service returns at most a fixed number of rows. Lists every findMany, groupBy and
// raw statement in src, and every read of an owner's view, and fails on one with no limit of its own. No database needed.
import { readdirSync, readFileSync, statSync } from 'fs';
import { join, relative } from 'path';
import * as ts from 'typescript';

const SRC = join(__dirname, '..', 'src');

/** Reads with no LIMIT whose rows are fixed by what they are: file, a piece of the read, and why. Each must still be found. */
const FIXED: [string, RegExp, string][] = [
  ['sources/owner-reader.service.ts', /SELECT \* FROM \$\{s\.view\} WHERE company_id = \$1 AND \$\{s\.idCol\} = ANY/, 'headers by id: at most 500 ids a statement (byIds), one row an id'],
  ['sources/owner-reader.service.ts', /FROM v_tally_(customers|suppliers|items|sales) WHERE company_id = \$1 AND \w+ = ANY/, 'masters or sales by id: at most 500 ids a statement, one row an id'],
  ['sources/owner-reader.service.ts', /FROM v_tally_\w*balances WHERE company_id = \$1 AND supplier_id = ANY/, 'balances by id: at most 500 ids a statement, one row an id'],
  ['sources/owner-reader.service.ts', /FROM v_tally_item_quantities WHERE company_id = \$1 AND item_id = ANY/, 'quantities by item: at most 500 items a statement, one row a godown (a company has some tens)'],
  ['sources/owner-reader.service.ts', /FROM v_(tally|stock|analytics|credit)\w* WHERE (company_id = \$1 AND )?(doc_id|order_id|inspection_id|credit_note_id) = ANY/, 'the lines of at most 500 documents a statement: a document has its own lines'],
  ['sources/owner-reader.service.ts', /SELECT MIN\(series_no\)|SELECT COUNT\(\*\)/, 'one aggregate row'],
  ['pull/day-totals.service.ts', /\/\* (day-jobs|key-sums|type-differences|dirty-day) \*\//, 'has its LIMIT'],
  ['infrastructure/messaging/outbox-relay.service.ts', /UPDATE outbox_events/, 'a batch of 50 (the house relay)'],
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

/** SQL that returns a fixed number of rows: a LIMIT, an aggregate, an EXISTS look, or a write. */
function sqlBounded(sql: string): string | null {
  const s = sql.replace(/\s+/g, ' ');
  if (/\bLIMIT\b/i.test(s)) return 'LIMIT';
  if (/^\s*(\/\*[^*]*\*\/)?\s*SELECT (1`?$|set_config|1 AS ok FROM pg_advisory|pg_try_advisory|AVG\(|EXISTS)/i.test(s)) return 'one row';
  if (/^\s*(\/\*[^*]*\*\/)?\s*(INSERT|UPDATE|DELETE)/i.test(s) && !/RETURNING/i.test(s)) return 'a write';
  return null;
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
      if (name === 'findMany' || name === 'groupBy') {
        const arg = node.arguments[0];
        const props = arg && ts.isObjectLiteralExpression(arg) ? arg.properties.map((p) => (p.name ? p.name.getText(source) : '')) : [];
        add(node, node.getText(source), props.includes('take') ? 'take' : fixed(file, node.getText(source)));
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
// Offsets never page anything that grows
for (const path of files(SRC).filter((f) => !f.endsWith('job-runner.ts'))) {
  if (/\bskip:\s*[A-Za-z0-9]/.test(readFileSync(path, 'utf8').replace(/skipDuplicates/g, '')) || /\bOFFSET\b/.test(readFileSync(path, 'utf8'))) {
    bad.push({ file: relative(SRC, path), line: 0, text: 'OFFSET or skip', bounded: false, why: '' });
    console.log(`FAIL  ${relative(SRC, path)} pages by offset`);
  }
}
console.log(`${found.length - bad.length} of ${found.length} reads checked passed: each returns at most a fixed number of rows`.replace('reads checked', 'checks'));
process.exitCode = bad.length || unused.length ? 1 : 0;
