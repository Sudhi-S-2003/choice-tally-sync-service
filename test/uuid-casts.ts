/**
 * D2-22b: every value bound next to a uuid column in raw SQL carries its cast. Prisma sends a bound string as text, and
 * PostgreSQL has no uuid = text operator, so `id = ${id}` fails at run time ("operator does not exist") where the
 * suites that need no database never look. This reads every raw SQL template in src (Prisma's $queryRaw and $executeRaw,
 * Prisma.sql, and the $1 placeholders of the *Unsafe calls) and finds a value compared with, set into or listed against a
 * uuid column (the columns schema.prisma marks @db.Uuid) without `::uuid` (or `::uuid[]` for a list).
 * The same file in every service.
 *   npx ts-node test/uuid-casts.ts   (npm run test:uuid-casts; also in test:exercise)
 */
import * as fs from 'fs';
import * as path from 'path';
import * as ts from 'typescript';

const ROOT = path.join(__dirname, '..');

/** The uuid columns by table, and every column name with the types it has across tables. */
export function uuidColumns(schemaText: string): { byTable: Map<string, Set<string>>; kinds: Map<string, Set<'uuid' | 'other'>> } {
  const byTable = new Map<string, Set<string>>();
  const kinds = new Map<string, Set<'uuid' | 'other'>>();
  const models: { table: string; cols: [string, boolean][] }[] = [];
  let cur: { table: string; cols: [string, boolean][] } | null = null;
  for (const raw of schemaText.replace(/\r/g, '').split('\n')) {
    const line = raw.replace(/\/\/.*$/, '');
    let m: RegExpExecArray | null;
    if ((m = /^model (\w+) \{/.exec(line))) { cur = { table: m[1], cols: [] }; models.push(cur); continue; }
    if (/^\}/.test(line)) { cur = null; continue; }
    if (!cur) continue;
    if ((m = /@@map\("([^"]+)"\)/.exec(line))) { cur.table = m[1]; continue; }
    if ((m = /^\s+(\w+)\s+([A-Z]\w*)(\[\]|\?)?(\s.*)?$/.exec(line))) {
      const attrs = m[4] ?? '';
      if (/@relation\(/.test(attrs) && !/fields:/.test(attrs)) continue;
      if (/^[A-Z]/.test(m[2]) && !['String', 'Int', 'BigInt', 'Boolean', 'DateTime', 'Decimal', 'Json', 'Float', 'Bytes'].includes(m[2]) && !/@db\./.test(attrs)) continue;
      const col = /@map\("([^"]+)"\)/.exec(attrs)?.[1] ?? m[1];
      cur.cols.push([col, /@db\.Uuid/.test(attrs)]);
    }
  }
  for (const { table, cols } of models) {
    for (const [col, isUuid] of cols) {
      if (isUuid) (byTable.get(table) ?? byTable.set(table, new Set()).get(table)!).add(col);
      (kinds.get(col) ?? kinds.set(col, new Set()).get(col)!).add(isUuid ? 'uuid' : 'other');
    }
  }
  return { byTable, kinds };
}

/** One missing cast. edit (offsets in the file) mends it, used by --fix only when the column is uuid in every table. */
export interface Finding { file: string; line: number; column: string; text: string; sure: boolean; edit?: { at: number; del: number; insert: string } }

/** The cast that goes right after a bound value: `::uuid`, or `::uuid[]` inside ANY(…); a `::text` already there is replaced. */
function castEdit(at: number, before: string, after: string): { at: number; del: number; insert: string } {
  const list = /(ANY|ALL)\s*\(\s*$/i.test(before);
  const old = /^\s*::\s*text(\[\])?/i.exec(after);
  return { at, del: old ? old[0].length : 0, insert: list || old?.[1] ? '::uuid[]' : '::uuid' };
}

const RAW_TAG = /(\$queryRaw|\$executeRaw|Prisma\.sql|\bsql)$/;
// A column, an operator, and the place where the bound value goes: "col" = ${…}, t.col IN (${…}), col = ANY(${…}), col > ${…}
const BEFORE = /(?:^|[^\w"])(?:\w+\.)?"?([A-Za-z_]\w*)"?\s*(=|<>|!=|<=|>=|<|>|\bIN\s*\(|=\s*ANY\s*\(|<>\s*ALL\s*\()\s*$/i;
// The same with the value first: ${…} = "col"
const AFTER = /^\s*(=|<>|!=|<=|>=|<|>)\s*(?:\w+\.)?"?([A-Za-z_]\w*)"?/;
const HAS_CAST = /^\s*::\s*uuid(\[\])?/i;

export function findMissingCasts(files: string[], schemaText: string): Finding[] {
  const { byTable, kinds } = uuidColumns(schemaText);
  const isUuid = (c: string) => kinds.get(c)?.has('uuid') ?? false;
  const sure = (c: string) => isUuid(c) && !kinds.get(c)!.has('other');
  const out: Finding[] = [];
  for (const file of files) {
    const src = fs.readFileSync(file, 'utf8');
    const sf = ts.createSourceFile(file, src, ts.ScriptTarget.Latest, true);
    const rel = path.relative(ROOT, file).split(path.sep).join('/');
    const at = (pos: number) => sf.getLineAndCharacterOfPosition(pos).line + 1;
    const visit = (n: ts.Node) => {
      if (ts.isTaggedTemplateExpression(n) && RAW_TAG.test(n.tag.getText(sf)) && ts.isTemplateExpression(n.template)) {
        const t = n.template;
        const parts = [t.head.text, ...t.templateSpans.map((s) => s.literal.text)];
        // INSERT INTO table (cols) VALUES (…): a value is matched to its column by position
        const joined = parts.map((p, i) => (i < t.templateSpans.length ? `${p}\u0000${i}\u0000` : p)).join('');
        const ins = /INSERT\s+INTO\s+"?(\w+)"?\s*\(([^)]*)\)\s*VALUES\s*\(/i.exec(joined);
        if (ins) {
          const cols = ins[2].split(',').map((c) => c.trim().replace(/"/g, ''));
          let depth = 0, cur = '';
          const values: string[] = [];
          for (const ch of joined.slice(ins.index + ins[0].length)) {
            if (ch === '(') depth++;
            if (ch === ')' && depth-- === 0) { values.push(cur); break; }
            if (ch === ',' && depth === 0) { values.push(cur); cur = ''; continue; }
            cur += ch;
          }
          const table = byTable.get(ins[1]);
          values.forEach((v, k) => {
            const m = /^\s*\u0000(\d+)\u0000\s*$/.exec(v);
            if (m && table?.has(cols[k])) {
              const span = t.templateSpans[Number(m[1])];
              out.push({ file: rel, line: at(span.expression.getStart(sf)), column: cols[k], text: `INSERT INTO ${ins[1]} (… ${cols[k]} …) VALUES (… \${${span.expression.getText(sf)}} …)`, sure: true, edit: castEdit(span.literal.getStart(sf) + 1, '', parts[Number(m[1]) + 1]) });
            }
          });
        }
        // INSERT INTO table (cols) SELECT a, ${x}, … FROM …: a bound value in the select list, matched to its column by position
        const insS = /INSERT\s+INTO\s+"?(\w+)"?\s*\(([^)]*)\)\s*SELECT\s/i.exec(joined);
        if (insS) {
          const cols = insS[2].split(',').map((c) => c.trim().replace(/"/g, ''));
          const table = byTable.get(insS[1]);
          let depth = 0, cur = '';
          const values: string[] = [];
          const rest = joined.slice(insS.index + insS[0].length);
          for (let k = 0; k < rest.length; k++) {
            const ch = rest[k];
            if (ch === '(') depth++;
            if (ch === ')') depth--;
            if (depth === 0 && /^\s+FROM\s/i.test(rest.slice(k))) { values.push(cur); break; }
            if (ch === ',' && depth === 0) { values.push(cur); cur = ''; continue; }
            cur += ch;
          }
          values.forEach((v, k) => {
            const m = /^\s*\u0000(\d+)\u0000\s*$/.exec(v);
            if (m && table?.has(cols[k])) {
              const span = t.templateSpans[Number(m[1])];
              out.push({ file: rel, line: at(span.expression.getStart(sf)), column: cols[k], text: `INSERT INTO ${insS[1]} (… ${cols[k]} …) SELECT … \${${span.expression.getText(sf)}} …`, sure: true, edit: castEdit(span.literal.getStart(sf) + 1, '', parts[Number(m[1]) + 1]) });
            }
          });
        }
        // A row comparison, (t."at", t.id) < (${at}::timestamptz, ${id}): a bound value matched to its column by position (a
        // keyset's cursor; the column-first rules below never see it, which let two cursors through in 0.2.0 piece 3c)
        for (const rc of joined.matchAll(/\(([^()]*)\)\s*(?:<=|>=|<>|!=|<|>|=)\s*\(([^()]*)\)/g)) {
          const left = rc[1].split(',');
          const right = rc[2].split(',');
          if (left.length < 2 || left.length !== right.length) continue;
          left.forEach((l, k) => {
            const col = /^\s*(?:\w+\.)?"?([A-Za-z_]\w*)"?\s*$/.exec(l)?.[1];
            const m = /^\s*\u0000(\d+)\u0000\s*(::\s*text\s*)?$/i.exec(right[k]);
            if (!col || !m || !isUuid(col)) return;
            const span = t.templateSpans[Number(m[1])];
            const expr = span.expression.getText(sf);
            if (/^Prisma\.(sql|raw|empty)\b/.test(expr) || /\bsql`/.test(expr)) return;
            out.push({ file: rel, line: at(span.expression.getStart(sf)), column: col, text: `(… ${col} …) compared with (… \${${expr}} …)`, sure: sure(col), edit: castEdit(span.literal.getStart(sf) + 1, '', parts[Number(m[1]) + 1]) });
          });
        }
        t.templateSpans.forEach((span, i) => {
          const before = parts[i];
          const after = parts[i + 1];
          if (HAS_CAST.test(after)) return;
          // ${alias}."col" or ${table}.col: an identifier fragment, not a bound value
          if (/^[."]/.test(after)) return;
          const expr = span.expression.getText(sf);
          // A nested Prisma.sql or Prisma.join fragment is checked where it is written, unless it is a list for IN (…)
          const b = BEFORE.exec(before);
          const a = AFTER.exec(after);
          const col = b?.[1] ?? a?.[2];
          if (!col || !isUuid(col)) return;
          if (/^Prisma\.(sql|raw|empty)\b/.test(expr) || /\bsql`/.test(expr)) return;
          out.push({ file: rel, line: at(span.expression.getStart(sf)), column: col, text: `${before.slice(-40).replace(/\s+/g, ' ')}\${${expr}}${after.slice(0, 20).replace(/\s+/g, ' ')}`, sure: sure(col) && !/IN\s*\($/i.test(before.trimEnd()), edit: castEdit(span.literal.getStart(sf) + 1, before, after) });
        });
      }
      // The *Unsafe calls: "col = $1" in a string
      // (or either side of `cond ? 'sql a' : 'sql b'`)
      const literal = (e: ts.Expression | undefined): e is ts.StringLiteral | ts.NoSubstitutionTemplateLiteral => !!e && (ts.isStringLiteral(e) || ts.isNoSubstitutionTemplateLiteral(e));
      const first = ts.isCallExpression(n) && /\$(queryRaw|executeRaw)Unsafe$/.test(n.expression.getText(sf)) ? n.arguments[0] : undefined;
      const sqlArgs = literal(first) ? [first] : first && ts.isConditionalExpression(first) ? [first.whenTrue, first.whenFalse].filter(literal) : [];
      for (const arg of sqlArgs) {
        const sql = arg.text;
        const exact = arg.getText(sf).slice(1, -1) === sql; // no escapes: an offset in the text is an offset in the file
        // INSERT INTO table (cols) VALUES ($1, …): a placeholder matched to its column by position
        const insU = /INSERT\s+INTO\s+"?(\w+)"?\s*\(([^)]*)\)\s*VALUES\s*\(/i.exec(sql);
        if (insU) {
          const cols = insU[2].split(',').map((c) => c.trim().replace(/"/g, ''));
          const table = byTable.get(insU[1]);
          let depth = 0, cur = '', pos = insU.index + insU[0].length, start = pos;
          const values: { text: string; at: number }[] = [];
          for (; pos < sql.length; pos++) {
            const ch = sql[pos];
            if (ch === '(') depth++;
            if (ch === ')' && depth-- === 0) { values.push({ text: cur, at: start }); break; }
            if (ch === ',' && depth === 0) { values.push({ text: cur, at: start }); cur = ''; start = pos + 1; continue; }
            cur += ch;
          }
          values.forEach((v, k) => {
            const m = /^(\s*)(\$\d+)\s*$/.exec(v.text);
            if (m && table?.has(cols[k])) {
              out.push({ file: rel, line: at(n.getStart(sf)), column: cols[k], text: `INSERT INTO ${insU[1]} (… ${cols[k]} …) VALUES (… ${m[2]} …)`, sure: exact, edit: exact ? { at: arg.getStart(sf) + 1 + v.at + m[1].length + m[2].length, del: 0, insert: '::uuid' } : undefined });
            }
          });
        }
        for (const m of sql.matchAll(/(?:\w+\.)?"?([A-Za-z_]\w*)"?\s*(?:=|<>|!=|<=|>=|<|>|=\s*ANY\s*\()\s*(\$\d+)(?!\s*::\s*uuid)/gi)) {
          if (!isUuid(m[1])) continue;
          const end = m.index! + m[0].length;
          out.push({ file: rel, line: at(n.getStart(sf)), column: m[1], text: m[0], sure: sure(m[1]) && exact, edit: exact ? castEdit(arg.getStart(sf) + 1 + end, m[0].slice(0, -m[2].length), sql.slice(end)) : undefined });
        }
      }
      ts.forEachChild(n, visit);
    };
    visit(sf);
  }
  return out;
}

function sourceFiles(dir: string): string[] {
  return fs.readdirSync(dir, { withFileTypes: true }).flatMap((e) => {
    const p = path.join(dir, e.name);
    return e.isDirectory() ? sourceFiles(p) : /\.ts$/.test(e.name) && !/\.d\.ts$/.test(e.name) ? [p] : [];
  });
}

if (require.main === module) {
  const schema = fs.readFileSync(path.join(ROOT, 'prisma', 'schema.prisma'), 'utf8');
  const files = sourceFiles(path.join(ROOT, 'src'));
  if (process.argv.includes('--fix')) {
    // Run by a person, who then reads the diff: only casts on a column that is uuid in every table, from the bottom of each file
    const found = findMissingCasts(files, schema);
    const byFile = new Map<string, Finding[]>();
    for (const f of found) if (f.sure && f.edit) (byFile.get(f.file) ?? byFile.set(f.file, []).get(f.file)!).push(f);
    for (const [rel, list] of byFile) {
      const abs = path.join(ROOT, rel);
      let src = fs.readFileSync(abs, 'utf8');
      const edits = [...new Map(list.map((f) => [f.edit!.at, f.edit!])).values()].sort((a, b) => b.at - a.at);
      for (const e of edits) src = src.slice(0, e.at) + e.insert + src.slice(e.at + e.del);
      fs.writeFileSync(abs, src);
      console.log(`fixed ${edits.length} in ${rel}`);
    }
    const left = found.filter((f) => !(f.sure && f.edit));
    for (const f of left) console.log(`BY HAND ${f.file}:${f.line} ${f.column}: ${f.text}`);
    console.log(`${found.length - left.length} fixed, ${left.length} by hand`);
    process.exit(0);
  }
  const results: [string, boolean, string?][] = [];
  const check = (name: string, fn: () => void) => {
    try { fn(); results.push([name, true]); } catch (e: any) { results.push([name, false, e?.message]); }
  };
  check('every value bound next to a uuid column in raw SQL carries ::uuid', () => {
    const missing = findMissingCasts(files, schema);
    if (missing.length) throw new Error(missing.map((f) => `${f.file}:${f.line} ${f.column}: ${f.text}`).join('\n      '));
  });
  // A statement built in code (analytics' SqlParams: p.add(value, 'text') writes $n::text) casts an id as uuid, never text:
  // every view's id column is uuid since D2-22b. companyId is a code, and stays text
  check('a built statement never casts an id as text (p.add(…Id, \'text\'))', () => {
    const asText = /\.add\(\s*([^,()]*?\b(?!companyId\b)[A-Za-z_.[\]0-9]*(?:Id|Ids|\.id)\b[^,()]*?)\s*,\s*'text(?:\[\])?'\s*\)/g;
    const bad: string[] = [];
    for (const f of files) {
      const text = fs.readFileSync(f, 'utf8');
      for (const m of text.matchAll(asText)) if (!/companyId/.test(m[1])) bad.push(`${path.relative(process.cwd(), f)}:${text.slice(0, m.index).split('\n').length} ${m[0]}`);
    }
    if (bad.length) throw new Error(bad.join('\n      '));
  });
  check('the check finds what it must, and leaves a cast or a text column alone', () => {
    const tmp = path.join(require('os').tmpdir(), `uuid-casts-${process.pid}.ts`);
    const demoSchema = 'model A {\n  id String @id @db.Uuid\n  code String\n  parentId String? @db.Uuid\n  @@map("a")\n}\n';
    fs.writeFileSync(tmp, [
      'db.$queryRaw`SELECT 1 FROM a WHERE id = ${x}`;',             // missing
      'db.$queryRaw`SELECT 1 FROM a WHERE a."parentId" IN (${Prisma.join(xs)})`;', // missing (a list)
      'db.$queryRaw`SELECT 1 FROM a WHERE id = ANY(${xs}::uuid[])`;', // fine
      'db.$queryRaw`SELECT 1 FROM a WHERE id = ${x}::uuid AND code = ${c}`;', // fine
      'db.$queryRawUnsafe(\'SELECT 1 FROM a WHERE id = $1\', x);',   // missing
      'db.$executeRaw`INSERT INTO a (id, code, "parentId") VALUES (${x}, ${c}, ${p}::uuid)`;', // missing for id only
      'db.$executeRaw`INSERT INTO a ("parentId", code) SELECT ${x}, code FROM a WHERE id = ${y}::uuid`;', // missing for parentId
      'db.$executeRawUnsafe(k ? \'UPDATE a SET code = $2 WHERE id = $1\' : \'UPDATE a SET code = $2 WHERE id = $1::uuid\', x, c);', // missing in the first only
      'db.$queryRaw`SELECT 1 FROM a WHERE (code, id) < (${c}, ${x})`;', // missing (a keyset's row comparison)
      'db.$queryRaw`SELECT 1 FROM a WHERE (a.code, a.id) > (${c}, ${x}::text)`;', // missing (cast as text)
      'db.$queryRaw`SELECT 1 FROM a WHERE (code, id) > (${c}, ${x}::uuid)`;', // fine
    ].join('\n'));
    try {
      const got = findMissingCasts([tmp], demoSchema).map((f) => `${f.line}:${f.column}`);
      if (got.join() !== '1:id,2:parentId,5:id,6:id,7:parentId,8:id,9:id,10:id') throw new Error(`found ${got.join()}`);
    } finally {
      fs.unlinkSync(tmp);
    }
  });
  check('a value that is not a UUID is the caller\'s 400 INVALID_ID; a missing cast stays a fault of ours', () => {
    // The error shapes Prisma 5.22 raised on PostgreSQL 18 (probe of 30 Nov 2026)
    const { isInvalidUuid } = require('../src/common/filters/http-exception.filter');
    const cases: [unknown, boolean][] = [
      [{ code: 'P2023', meta: { modelName: 'T', message: 'Error creating UUID, invalid character' } }, true],
      [{ code: 'P2010', meta: { code: '22P02', message: 'ERROR: invalid input syntax for type uuid: "nope"' } }, true],
      [{ code: 'P2010', meta: { code: '42883', message: 'ERROR: operator does not exist: uuid = text' } }, false],
      [{ code: 'P2010', meta: { code: '22P02', message: 'ERROR: invalid input syntax for type integer: "x"' } }, false],
      [new Error('anything'), false],
      [null, false],
    ];
    for (const [e, want] of cases) if (isInvalidUuid(e) !== want) throw new Error(`isInvalidUuid(${JSON.stringify(e)}) should be ${want}`);
  });
  // A read pool answers no rows for an id that is not a uuid ("system", ""), as text ids did; any other failure still fails
  const { isUuid, noRowForNonUuid } = require('../src/common/utils/uuidv7.util');
  const refusing = (err: unknown) => ({ query: async () => { throw err; } });
  const pooled = (async () => {
    if (!isUuid('0199a8f2-6c1e-7a3b-8f00-1234567890ab') || isUuid('system') || isUuid('') || isUuid(null)) throw new Error('isUuid is wrong');
    const quiet = { warn: () => undefined };
    const none = await noRowForNonUuid(refusing({ code: '22P02', message: 'invalid input syntax for type uuid: "system"' }), quiet).query('SELECT 1');
    if (none.rows.length !== 0) throw new Error('a value that is not a uuid should read as no row');
    for (const err of [{ code: '22P02', message: 'invalid input syntax for type integer: "x"' }, { code: '42883', message: 'operator does not exist: uuid = text' }, new Error('down')]) {
      const failed = await noRowForNonUuid(refusing(err), quiet).query('SELECT 1').then(() => false, () => true);
      if (!failed) throw new Error(`${JSON.stringify(err)} should still fail`);
    }
    const ok = await noRowForNonUuid({ query: async () => ({ rows: [{ n: 1 }] }) }, quiet).query('SELECT 1');
    if (ok.rows[0].n !== 1) throw new Error('a read that works should answer its rows');
  })().then(() => results.push(['a read pool reads an id that is not a uuid as no row, and fails on anything else', true]), (e: any) => results.push(['a read pool reads an id that is not a uuid as no row, and fails on anything else', false, e?.message]));
  void pooled.then(() => {
    for (const [name, ok, detail] of results) console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${detail ? `\n      ${detail}` : ''}`);
    const passed = results.filter(([, ok]) => ok).length;
    console.log(`\n${passed} of ${results.length} checks passed`);
    process.exitCode = passed === results.length ? 0 : 1;
  });
}
