/**
 * P9, the date and time standard (choice-doc plans/DATES-AND-TIME.md section 12): the date module against every case of the shared
 * case file test/fixtures/dates.golden.json (byte-identical in every service and the web), the start-up check of BUSINESS_TIME_ZONE,
 * the same answers whatever the process zone, and a scan of src for the patterns the standard bans (the services have no ESLint).
 * No database, Redis or Kafka. `npm run test:zones` runs it under the five process zones of section 8.
 *
 *   npx ts-node test/dates-exercise.ts
 */
import * as assert from 'assert';
import { createHash } from 'crypto';
import { readdirSync, readFileSync, statSync } from 'fs';
import { join, relative } from 'path';
import { spawnSync } from 'child_process';
import { HttpException } from '@nestjs/common';
import * as dates from '../src/common/utils/date.util';
import { financialYearOf as financialYearStartOf } from '../src/common/utils/financial-year.util';
import { businessDayStart } from '../src/modules/tally/console/console-actions.service';
import { NightlyService } from '../src/modules/tally/console/nightly.service';
import { monthsBetween } from '../src/modules/tally/domain/reconcile';
import { inBackupWindow } from '../src/modules/tally/domain/rules';
import { ScanService } from '../src/modules/tally/queue/scan.service';
import { OwnerReaderService } from '../src/modules/tally/sources/owner-reader.service';
import { FakeReaders } from './fakes';

const results: [string, boolean, string?][] = [];
async function check(name: string, run: () => void | Promise<void>) {
  try {
    await run();
    results.push([name, true]);
  } catch (err: any) {
    results.push([name, false, err?.message ?? String(err)]);
  }
}

const ROOT = process.cwd();
const GOLDEN_PATH = join(ROOT, 'test', 'fixtures', 'dates.golden.json');
const goldenBytes = readFileSync(GOLDEN_PATH);
const golden = JSON.parse(goldenBytes.toString('utf8'));
/** The case file's SHA-256: every copy (each service, the web) must hash to this. */
const GOLDEN_SHA256 = 'f97e786d8f210315b5e278b51272ffb29bbd3a26ba537310c6043b4abd30ac25';
const ZONES = ['UTC', 'Asia/Kolkata', 'America/Los_Angeles', 'Pacific/Kiritimati', 'Pacific/Pago_Pago'];
const iso = (d: Date | undefined | null) => (d ? d.toISOString() : null);

/** A 400 with this error code, as the module answers a malformed date or range. */
function refuses400(run: () => unknown, code: string) {
  try {
    run();
  } catch (err: any) {
    assert.ok(err instanceof HttpException, `expected an HTTP refusal, got ${err?.message}`);
    assert.strictEqual(err.getStatus(), 400);
    assert.strictEqual((err.getResponse() as any).error, code);
    return;
  }
  throw new Error(`expected 400 ${code}`);
}

/** Runs `work` with process.env.TZ set to each zone in turn: Node reads TZ again when it changes. */
function inEachProcessZone(work: (zone: string) => void) {
  const start = process.env.TZ;
  try {
    for (const zone of ZONES) {
      process.env.TZ = zone;
      work(zone);
    }
  } finally {
    if (start === undefined) delete process.env.TZ;
    else process.env.TZ = start;
  }
}

// ---------------------------------------------------------------------------------------------------------------------------
// The scan: patterns the standard bans in service code (section 6), with comments taken out first
// ---------------------------------------------------------------------------------------------------------------------------

const BANNED: { name: string; pattern: RegExp }[] = [
  { name: "an instant's UTC date: toISOString().slice(0, 10)", pattern: /\.toISOString\(\)\s*\.(slice|substring|substr)\(\s*0\s*,\s*10\s*\)/ },
  { name: "an instant's UTC date: toISOString().split('T')", pattern: /\.toISOString\(\)\s*\.split\(\s*['"]T['"]\s*\)/ },
  { name: 'new Date() read as today', pattern: /new Date\(\s*\)\s*\.(get[A-Z]\w*|toLocale\w*|toDateString)\(/ },
  { name: "the machine's zone: a local getter", pattern: /\.get(FullYear|Month|Date|Day|Hours|Minutes|Seconds|Milliseconds)\(\)/ },
  { name: "the machine's zone: getTimezoneOffset", pattern: /getTimezoneOffset\(/ },
  // toLocaleString itself is left alone: amounts and counts use it ('en-IN' grouping). A Date's toLocaleString is not told
  // apart from a number's here; the formats live in the module
  { name: 'a date or time locale format outside the date module', pattern: /\.toLocale(Date|Time)String\(/ },
  { name: 'the old offset setting', pattern: /BUSINESS_TIMEZONE_OFFSET_MINUTES|BUSINESS_TZ_OFFSET|\bOFFSET_MS\b/ },
  { name: 'a fixed +05:30 offset', pattern: /[+-]05:?30\b/ },
  { name: '330 used as an offset', pattern: /\b330\b/ },
  { name: 'IST midnight or noon written in UTC (T18:30, T06:30)', pattern: /T(18|06|6):30/ },
  { name: "new Date('YYYY-MM-DD'): a date parsed as UTC midnight", pattern: /new Date\(\s*(['"`])\d{4}-\d{2}-\d{2}\1\s*\)/ },
  { name: 'Date.parse', pattern: /\bDate\.parse\(/ },
  { name: "'Asia/Kolkata' written outside the date module", pattern: /Asia\/Kolkata/ },
];

/** Where a rule does not apply yet, and why. Each entry must still match something, or it is removed. */
const ALLOWED: { file: string; name: string; why: string }[] = [
  { file: 'src/common/utils/date.util.ts', name: "'Asia/Kolkata' written outside the date module", why: 'the default of BUSINESS_TIME_ZONE' },
  // 0.2.0 step 5-1: the shared helper of briefs 5-1 and 5-2, copied byte for byte (md5-identical across services, never edited): it
  // turns an instant into the India calendar day by adding 5:30 to the UTC day itself, and reads a Prisma @db.Date as its UTC day
  { file: 'src/common/utils/financial-year.util.ts', name: "an instant's UTC date: toISOString().slice(0, 10)", why: 'the shared financial-year helper (brief-5), kept identical' },
  { file: 'src/common/utils/financial-year.util.ts', name: '330 used as an offset', why: 'the shared financial-year helper (brief-5), kept identical' },
];

/** The code of a TypeScript file with its comments blanked (line numbers kept). */
function codeOf(text: string): string {
  const noBlocks = text.replace(/\/\*[\s\S]*?\*\//g, (m) => m.replace(/[^\n]/g, ' '));
  return noBlocks
    .split('\n')
    .map((line) => line.replace(/(^|[^:'"`\\])\/\/.*$/, '$1'))
    .join('\n');
}

function scanText(text: string): { name: string; line: number; text: string }[] {
  const found: { name: string; line: number; text: string }[] = [];
  codeOf(text)
    .split('\n')
    .forEach((line, i) => {
      for (const rule of BANNED) if (rule.pattern.test(line)) found.push({ name: rule.name, line: i + 1, text: line.trim() });
    });
  return found;
}

function sourceFiles(dir: string): string[] {
  return readdirSync(dir).flatMap((name) => {
    const path = join(dir, name);
    return statSync(path).isDirectory() ? sourceFiles(path) : name.endsWith('.ts') ? [path] : [];
  });
}

async function main() {
  console.log(`Process time zone: ${process.env.TZ ?? '(not set)'}; business zone: ${dates.BUSINESS_ZONE}`);

  await check('the case file is plain JSON with LF line endings, its sections in order, and the bytes every copy must have', () => {
    assert.ok(!goldenBytes.includes(13), 'no carriage return');
    assert.strictEqual(goldenBytes[goldenBytes.length - 1], 10, 'ends with a newline');
    assert.deepStrictEqual(Object.keys(golden), [
      'about', 'version', 'businessDateOf', 'businessToday', 'startOfBusinessDay', 'dayRange', 'dayRangeErrors', 'daysBetween', 'addDays', 'addMonths',
      'weekStart', 'monthStart', 'financialYearOf', 'wallClock', 'formatBusinessDate', 'formatInstant', 'isRealDate', 'parseInstant', 'dbDate', 'timeZones',
    ]);
    assert.strictEqual(golden.version, 1);
    assert.strictEqual(createHash('sha256').update(goldenBytes).digest('hex'), GOLDEN_SHA256, 'the file differs from the shared copy');
  });

  await check('BUSINESS_ZONE is BUSINESS_TIME_ZONE, Asia/Kolkata when unset', () => {
    assert.strictEqual(process.env.BUSINESS_TIME_ZONE ?? 'Asia/Kolkata', 'Asia/Kolkata', 'run the cases with the default zone');
    assert.strictEqual(dates.BUSINESS_ZONE, 'Asia/Kolkata');
  });

  await check('businessDateOf: every instant of the file in UTC, Asia/Kolkata and America/New_York, given as a Date, a string or a Temporal.Instant', () => {
    for (const c of golden.businessDateOf) {
      for (const [zone, date] of Object.entries(c.dates)) {
        assert.strictEqual(dates.businessDateOf(c.instant, zone), date, `${c.instant} in ${zone} (${c.note})`);
        const moment = dates.parseInstant(c.instant);
        assert.strictEqual(dates.businessDateOf(moment, zone), date, `${c.instant} as a Date in ${zone}`);
        assert.strictEqual(dates.businessDateOf(Temporal.Instant.fromEpochMilliseconds(moment.getTime()), zone), date, `${c.instant} as a Temporal.Instant in ${zone}`);
      }
      assert.strictEqual(dates.businessDateOf(c.instant), c.dates['Asia/Kolkata'], `${c.instant} in the business zone`);
    }
  });

  await check('businessToday, startOfBusinessDay and wallClock: every case', () => {
    for (const c of golden.businessToday) assert.strictEqual(dates.businessToday(c.zone, c.now), c.date, `${c.now} in ${c.zone}`);
    for (const c of golden.startOfBusinessDay) assert.strictEqual(dates.startOfBusinessDay(c.date, c.zone).toISOString(), c.instant, `${c.date} in ${c.zone}`);
    for (const c of golden.wallClock) assert.deepStrictEqual(dates.wallClock(c.zone, c.now), { date: c.date, minutes: c.minutes }, `${c.now} in ${c.zone}`);
    // Today now, as one moment shared by the caller
    const now = new Date();
    assert.strictEqual(dates.businessToday(undefined, now), dates.businessDateOf(now));
  });

  await check('dayRange: inclusive dates as a half-open range of instants, a 23- and a 25-hour day, open ends; 400 for a backwards or malformed range', () => {
    for (const c of golden.dayRange) {
      const range = dates.dayRange(c.from ?? undefined, c.to ?? undefined, c.zone);
      assert.deepStrictEqual({ gte: iso(range.gte), lt: iso(range.lt) }, { gte: c.gte, lt: c.lt }, c.note);
      assert.deepStrictEqual(Object.keys(range).sort(), [...(c.gte ? ['gte'] : []), ...(c.lt ? ['lt'] : [])].sort(), `${c.note}: only the ends given`);
    }
    for (const c of golden.dayRangeErrors) refuses400(() => dates.dayRange(c.from ?? undefined, c.to ?? undefined), c.error);
  });

  await check('calendar arithmetic and periods: daysBetween, addDays, addMonths (month ends), weekStart (Monday), monthStart, financialYearOf', () => {
    for (const c of golden.daysBetween) assert.strictEqual(dates.daysBetween(c.from, c.to), c.days, `${c.from} to ${c.to}`);
    for (const c of golden.addDays) assert.strictEqual(dates.addDays(c.date, c.days), c.result, `${c.date} + ${c.days} days`);
    for (const c of golden.addMonths) assert.strictEqual(dates.addMonths(c.date, c.months), c.result, `${c.date} + ${c.months} months`);
    for (const c of golden.weekStart) assert.strictEqual(dates.weekStart(c.date), c.result, `${c.date}: ${c.note}`);
    for (const c of golden.monthStart) assert.strictEqual(dates.monthStart(c.date), c.result, c.date);
    for (const c of golden.financialYearOf) assert.deepStrictEqual(dates.financialYearOf(c.date), { label: c.label, start: c.start, end: c.end }, c.date);
  });

  await check('formats: "22 Nov 2026" and "22 Nov 2026, 3:35 pm", month names from a fixed table (Sep, not the locale data\'s Sept)', () => {
    for (const c of golden.formatBusinessDate) assert.strictEqual(dates.formatBusinessDate(c.date), c.text, c.date);
    for (const c of golden.formatInstant) assert.strictEqual(dates.formatInstant(c.instant, c.zone), c.text, `${c.instant} in ${c.zone}`);
    assert.strictEqual(dates.formatInstant('2026-11-22T10:05:00.000Z'), '22 Nov 2026, 3:35 pm', 'the business zone by default');
  });

  await check('strict parsing: YYYY-MM-DD real dates only; RFC 3339 instants with their offset only; anything else 400 INVALID_DATE', () => {
    for (const s of golden.isRealDate.valid) {
      assert.strictEqual(dates.isRealDate(s), true, s);
      assert.strictEqual(dates.parseBusinessDate(s), s);
    }
    for (const s of golden.isRealDate.invalid) {
      assert.strictEqual(dates.isRealDate(s), false, JSON.stringify(s));
      refuses400(() => dates.parseBusinessDate(s), 'INVALID_DATE');
    }
    for (const bad of [null, undefined, 20261122, new Date()]) assert.strictEqual(dates.isRealDate(bad), false, String(bad));
    for (const c of golden.parseInstant.valid) assert.strictEqual(dates.parseInstant(c.input).toISOString(), c.instant, c.input);
    for (const s of golden.parseInstant.invalid) refuses400(() => dates.parseInstant(s), 'INVALID_DATE');
  });

  await check('the Prisma edge: toDbDate is UTC midnight of the day, fromDbDate reads it back (and takes YYYY-MM-DD text as it is); null stays null', () => {
    for (const c of golden.dbDate) {
      assert.strictEqual(dates.toDbDate(c.date).toISOString(), c.db);
      assert.strictEqual(dates.fromDbDate(new Date(dates.toDbDate(c.date).getTime())), c.date);
      assert.strictEqual(dates.fromDbDate(c.date), c.date);
    }
    assert.strictEqual(dates.fromDbDate(null), null);
    assert.strictEqual(dates.fromDbDate(undefined), null);
  });

  await check('time zones: IANA names only, decided by Temporal; offsets, abbreviations and unknown names refused', () => {
    for (const zone of golden.timeZones.valid) assert.strictEqual(dates.isTimeZone(zone), true, zone);
    for (const zone of golden.timeZones.invalid) assert.strictEqual(dates.isTimeZone(zone), false, JSON.stringify(zone));
    // Why Temporal decides: Intl's list leaves out the business zone's own name and UTC
    // (Intl.supportedValuesOf is ES2022; the services compile for ES2021)
    const listed: string[] = (Intl as any).supportedValuesOf('timeZone');
    assert.ok(!listed.includes('Asia/Kolkata') && listed.includes('Asia/Calcutta'), 'Intl lists CLDR names (Asia/Calcutta)');
  });

  await check('BUSINESS_TIME_ZONE at start-up: an IANA name is taken (spelled as Temporal spells it); an offset, an abbreviation or an unknown name stops the service', () => {
    const startWith = (zone: string | undefined) => {
      const env: NodeJS.ProcessEnv = { ...process.env, TS_NODE_TRANSPILE_ONLY: 'true' };
      if (zone === undefined) delete env.BUSINESS_TIME_ZONE;
      else env.BUSINESS_TIME_ZONE = zone;
      return spawnSync(process.execPath, ['-r', 'ts-node/register', '-e', "console.log(require('./src/common/utils/date.util').BUSINESS_ZONE)"], { cwd: ROOT, env, encoding: 'utf8' });
    };
    for (const [zone, expected] of [[undefined, 'Asia/Kolkata'], ['', 'Asia/Kolkata'], ['America/New_York', 'America/New_York'], ['asia/kolkata', 'Asia/Kolkata'], ['UTC', 'UTC']] as const) {
      const run = startWith(zone);
      assert.strictEqual(run.status, 0, `${zone}: ${run.stderr}`);
      assert.strictEqual(run.stdout.trim(), expected, String(zone));
    }
    for (const zone of ['IST', '+05:30', '330', 'Nowhere/City']) {
      const run = startWith(zone);
      assert.notStrictEqual(run.status, 0, `${zone} must not start`);
      assert.match(run.stderr, new RegExp(`BUSINESS_TIME_ZONE "${zone.replace('+', '\\+')}" is not an IANA time zone name such as Asia/Kolkata: the service does not start`));
    }
  });

  await check('the same answers in every process zone: the module never reads the machine\'s zone', () => {
    const answers = () =>
      JSON.stringify([
        golden.businessDateOf.map((c: any) => dates.businessDateOf(c.instant, 'Asia/Kolkata')),
        golden.startOfBusinessDay.map((c: any) => dates.startOfBusinessDay(c.date, c.zone).toISOString()),
        golden.formatInstant.map((c: any) => dates.formatInstant(c.instant, c.zone)),
        golden.wallClock.map((c: any) => dates.wallClock(c.zone, c.now)),
        dates.toDbDate('2026-11-22').toISOString(),
        dates.fromDbDate(new Date(Date.UTC(2026, 10, 22))),
      ]);
    const first = answers();
    inEachProcessZone((zone) => assert.strictEqual(answers(), first, zone));
  });

  await check('tally\'s own extras on the module (B8, rules.ts istDate and istMinutes gone): backup windows on the business zone\'s clock, a sync start\'s first instant, the days an export covers', () => {
    inEachProcessZone((zone) => {
      const windows = [{ from: '22:00', to: '22:30' }];
      assert.strictEqual(inBackupWindow(windows, new Date('2026-11-22T16:29:59.000Z')), false, `${zone}: 21:59 IST`);
      assert.strictEqual(inBackupWindow(windows, new Date('2026-11-22T16:30:00.000Z')), true, `${zone}: 22:00 IST`);
      assert.strictEqual(inBackupWindow(windows, new Date('2026-11-22T17:00:00.000Z')), false, `${zone}: 22:30 IST, the end is not in it`);
      const overMidnight = [{ from: '23:50', to: '00:10' }];
      assert.strictEqual(inBackupWindow(overMidnight, new Date('2026-11-22T18:25:00.000Z')), true, `${zone}: 23:55 IST`);
      assert.strictEqual(inBackupWindow(overMidnight, new Date('2026-11-22T18:35:00.000Z')), true, `${zone}: 00:05 IST, the next day`);
      assert.strictEqual(inBackupWindow(overMidnight, new Date('2026-11-22T18:45:00.000Z')), false, `${zone}: 00:15 IST`);
      // Another zone's clock, daylight saving included: 22:15 EDT on 1 Nov 2026 before the clocks go back is 02:15Z
      assert.strictEqual(inBackupWindow(windows, new Date('2026-11-01T02:15:00.000Z'), 'America/New_York'), true, `${zone}: 22:15 EDT`);

      assert.strictEqual(businessDayStart('2026-11-22')?.toISOString(), '2026-11-21T18:30:00.000Z', `${zone}: midnight IST`);
      assert.strictEqual(businessDayStart('2028-02-29')?.toISOString(), '2028-02-28T18:30:00.000Z', `${zone}: a leap day`);
      for (const bad of [undefined, '', '2026-02-30', '22/11/2026', '2026-11-22T00:00:00Z']) assert.strictEqual(businessDayStart(bad), null, `${zone}: ${bad}`);
    });
    assert.deepStrictEqual(monthsBetween('2026-02-27', '2026-04-01'), ['2026-02', '2026-03', '2026-04']);
    assert.deepStrictEqual(monthsBetween('2026-12-31', '2027-01-01'), ['2026-12', '2027-01'], 'across the year');
    assert.deepStrictEqual(monthsBetween('2026-11-24', '2026-11-24'), ['2026-11'], 'one day is one month');
    assert.strictEqual(monthsBetween('2000-01-01', '2027-12-31').length, 120, 'at most 120');
    for (const bad of [['2026-02-30', '2026-03-01'], ['2026-03-01', '22-11-2026'], ['2026-04-01', '2026-03-01']]) assert.deepStrictEqual(monthsBetween(bad[0], bad[1]), [], JSON.stringify(bad));
  });

  await check('a series\' lowest number since the sync start: invoice_date (a DATE since P9) against the sync start\'s business date, across the IST midnight', async () => {
    const calls: { sql: string; params: unknown[] }[] = [];
    const fake = new FakeReaders();
    // Invoices of the CW series: one on 21 Nov, two on 22 Nov, as compliance's view gives them (dates as YYYY-MM-DD text)
    fake.add('v_tally_invoice_documents',
      { company_id: 'CTL', series_key: 'CW', fy: '26-27', series_no: 5, invoice_date: '2026-11-21', invoiced_at: new Date('2026-11-21T18:20:00.000Z') },
      { company_id: 'CTL', series_key: 'CW', fy: '26-27', series_no: 6, invoice_date: '2026-11-22', invoiced_at: new Date('2026-11-21T18:40:00.000Z') },
      { company_id: 'CTL', series_key: 'CW', fy: '26-27', series_no: 7, invoice_date: '2026-11-22', invoiced_at: new Date('2026-11-22T06:30:00.000Z') },
    );
    const readers: any = { query: (owner: string, sql: string, params: unknown[]) => (calls.push({ sql, params }), fake.query(owner, sql, params)) };
    const owners = new OwnerReaderService(readers);
    const startTz = process.env.TZ;
    try {
      for (const zone of ZONES) {
        process.env.TZ = zone;
        calls.length = 0;
        // A sync start late on 21 Nov IST: that day's later invoice counts
        assert.strictEqual(await owners.lowestIssued('CTL', 'CW', '26-27', new Date('2026-11-21T18:10:00.000Z')), 5, `${zone}: 23:40 IST on 21 Nov`);
        // Midnight IST is 22 Nov: only the 22 Nov invoice
        assert.strictEqual(await owners.lowestIssued('CTL', 'CW', '26-27', new Date('2026-11-21T18:30:00.000Z')), 6, `${zone}: 00:00 IST on 22 Nov`);
        // 08:30 IST on 22 Nov, after UTC midnight: what was issued on 22 Nov from then on, not the one of 00:10
        assert.strictEqual(await owners.lowestIssued('CTL', 'CW', '26-27', new Date('2026-11-22T03:00:00.000Z')), 7, `${zone}: 08:30 IST on 22 Nov`);
        assert.deepStrictEqual(calls.map((c) => c.params[3]), ['2026-11-21', '2026-11-22', '2026-11-22'], `${zone}: the bound is the business date`);
        assert.ok(calls.every((c) => c.sql.includes('invoice_date >= $4::date AND invoiced_at >= $5::timestamptz')), calls[0].sql);
      }
    } finally {
      if (startTz === undefined) delete process.env.TZ;
      else process.env.TZ = startTz;
    }
  });

  await check('tally\'s timed work on the business zone\'s clock (B8): the 02:30 sweep (scan.service), and the nightly check once per business day from that day\'s first instant (nightly.service)', async () => {
    // The scan's round: which companies sweep, and under which day's tag. run() is replaced so nothing is read
    const scanAt = async (now: string, scheduledDoneDay: string | null = null) => {
      const runs: { kind: string; tag?: string }[] = [];
      const prisma: any = {
        tallyConnection: { findMany: async () => [{ companyId: 'CTL', mode: 'SIMULATED' }] },
        tallyScanState: { findUnique: async () => (scheduledDoneDay ? { scheduledDoneDay, sweepNow: false } : null) },
      };
      const scan = new ScanService({ get: (_key: string, fallback: string) => fallback } as any, prisma, {} as any, {} as any, { expire: async () => undefined } as any, { sweep: async () => undefined, schedule: async () => undefined } as any, { flush: async () => undefined } as any, {} as any) as any;
      scan.run = async (_conn: unknown, kind: string, _now: Date, opts: { tag?: string }) => (runs.push({ kind, tag: opts.tag }), false);
      await scan.tick(new Date(now));
      return runs;
    };
    const startTz = process.env.TZ;
    try {
      for (const zone of ZONES) {
        process.env.TZ = zone;
        assert.deepStrictEqual(await scanAt('2026-11-21T20:59:59.000Z'), [{ kind: 'SCAN', tag: undefined }], `${zone}: 02:29 IST, before the sweep`);
        assert.deepStrictEqual(await scanAt('2026-11-21T21:00:00.000Z'), [{ kind: 'SWEEP', tag: '2026-11-22' }], `${zone}: 02:30 IST, the day's sweep, tagged with the Indian date`);
        assert.deepStrictEqual(await scanAt('2026-11-22T18:29:00.000Z'), [{ kind: 'SWEEP', tag: '2026-11-22' }], `${zone}: 23:59 IST, still that day's sweep until it is done`);
        assert.deepStrictEqual(await scanAt('2026-11-22T18:29:00.000Z', '2026-11-22'), [{ kind: 'SCAN', tag: undefined }], `${zone}: done for the day`);
        assert.deepStrictEqual(await scanAt('2026-11-22T18:30:00.000Z', '2026-11-22'), [{ kind: 'SCAN', tag: undefined }], `${zone}: 00:00 IST, a new day, not yet 02:30`);
      }
    } finally {
      if (startTz === undefined) delete process.env.TZ;
      else process.env.TZ = startTz;
    }

    // The scheduled nightly check counts the runs since the business day began: the start of today on the business zone's clock
    const since: string[] = [];
    const db: any = { $queryRaw: async () => [{ locked: true }], tallyNightlyRun: { findFirst: async (q: any) => (since.push(q.where.at.gte.toISOString()), { id: 'r' }) } };
    const none = {} as any;
    const nightly = new NightlyService({ $transaction: async (fn: (d: any) => unknown) => fn(db) } as any, none, none, none, none, none, none, none, none, none, { get: (_k: string, d?: string) => d } as any);
    assert.strictEqual(await nightly.startScheduled({ companyId: 'CTL' } as any, new Date('2026-11-21T18:45:00.000Z')), null, 'already ran today');
    assert.strictEqual(await nightly.startScheduled({ companyId: 'CTL' } as any, new Date('2026-11-21T18:15:00.000Z')), null);
    assert.deepStrictEqual(since, ['2026-11-21T18:30:00.000Z', '2026-11-20T18:30:00.000Z'], '00:15 IST on 22 Nov counts from midnight IST on 22 Nov; 23:45 IST on 21 Nov from midnight on 21 Nov');
  });

  await check('the scan: no banned date pattern in src, apart from the listed exceptions, each still needed', () => {
    // The scanner catches what it must, and leaves comments and plain instants alone
    const caught = (snippet: string) => scanText(snippet).map((f) => f.name);
    for (const [snippet, rule] of [
      ['const d = at.toISOString().slice(0, 10);', BANNED[0].name],
      ["const d = at.toISOString().split('T')[0];", BANNED[1].name],
      ['const y = new Date().getFullYear();', BANNED[2].name],
      ['const h = when.getHours();', BANNED[3].name],
      ['const o = new Date().getTimezoneOffset();', BANNED[4].name],
      ["const s = when.toLocaleDateString('en-IN');", BANNED[5].name],
      ['const m = Number(process.env.BUSINESS_TIMEZONE_OFFSET_MINUTES);', BANNED[6].name],
      ["const at = `${d}T00:00:00+05:30`;", BANNED[7].name],
      ['const ms = 330 * 60 * 1000;', BANNED[8].name],
      ["const noon = `${d}T06:30:00.000Z`;", BANNED[9].name],
      ["const d = new Date('2026-11-22');", BANNED[10].name],
      ["const t = Date.parse(s);", BANNED[11].name],
      ["const z = 'Asia/Kolkata';", BANNED[12].name],
    ] as const) {
      assert.ok(caught(snippet).includes(rule), `${snippet} -> ${rule}`);
    }
    assert.deepStrictEqual(caught('// toISOString().slice(0, 10) in a comment\nconst at = new Date(); /* T06:30 */ const url = "https://x.example/a";'), []);
    assert.deepStrictEqual(caught('createdAt: new Date().toISOString(),'), [], 'an instant is fine');

    const findings = sourceFiles(join(ROOT, 'src')).flatMap((path) => {
      const file = relative(ROOT, path).replace(/\\/g, '/');
      return scanText(readFileSync(path, 'utf8')).map((f) => ({ file, ...f }));
    });
    const allowed = (f: { file: string; name: string }) => ALLOWED.some((a) => a.file === f.file && a.name === f.name);
    const banned = findings.filter((f) => !allowed(f));
    assert.deepStrictEqual(banned.map((f) => `${f.file}:${f.line} ${f.name}: ${f.text}`), []);
    for (const a of ALLOWED) assert.ok(findings.some((f) => f.file === a.file && f.name === a.name), `the exception for ${a.file} (${a.name}) is no longer needed: remove it`);
  });

  await check('0.2.0 step 5-1: financialYearOf (financial-year.util.ts) gives the start year: 31 Mar, 1 Apr, a date value and 00:10 IST on 1 Apr', () => {
    assert.strictEqual(financialYearStartOf('2027-03-31'), 2026, '31 March: the old year');
    assert.strictEqual(financialYearStartOf('2027-04-01'), 2027, '1 April: the new year');
    // A `date` column's value as Prisma gives it (midnight UTC of its day): its calendar day
    assert.strictEqual(financialYearStartOf(dates.toDbDate('2027-03-31')), 2026, 'a date value of 31 March');
    assert.strictEqual(financialYearStartOf(dates.toDbDate('2027-04-01')), 2027, 'a date value of 1 April');
    // A timestamp: its India calendar day. 00:10 IST on 1 April is 18:40 UTC on 31 March
    assert.strictEqual(financialYearStartOf(new Date(Date.UTC(2027, 2, 31, 18, 40))), 2027, '00:10 IST on 1 April');
    assert.strictEqual(financialYearStartOf(new Date(Date.UTC(2027, 2, 31, 18, 20))), 2026, '23:50 IST on 31 March');
    assert.strictEqual(financialYearStartOf('2027-03-31T18:40:00.000Z'), 2027, 'an RFC 3339 instant');
    assert.throws(() => financialYearStartOf('not a date'), /not a date/);
  });

  for (const [name, ok, detail] of results) console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${detail ? `\n      ${detail}` : ''}`);
  const passed = results.filter(([, ok]) => ok).length;
  console.log(`\n${passed} of ${results.length} checks passed`);
  process.exitCode = passed === results.length ? 0 : 1;
}

void main();
