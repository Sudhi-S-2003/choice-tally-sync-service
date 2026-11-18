// In-memory stand-ins for test/exercise.ts: Prisma (only what this service calls), the owners' contract views, and Redis.
// Not a database: enough of each to drive the real services. Never connects to anything.
import { Prisma } from '@prisma/client';
import { randomUUID } from 'crypto';

type Row = Record<string, any>;

const MODEL_DEFAULTS: Record<string, () => Row> = {
  tallyJob: () => ({
    dependsOn: [], payloadXml: '', state: 'QUEUED', attempts: 0, outcomeUnknown: false, origin: 'APP', sendNow: false, heldReason: null, nextAttemptAt: null,
    errorCode: null, errorText: null, problem: null, tallyMasterId: null, tallyAlterId: null, tallyGuid: null, compareTo: null, step: null, leasedBy: null,
    attemptId: null, leasedAt: null, leaseExpiresAt: null, syncedAt: null, verifiedAt: null, party: null, seriesKey: null, seriesFy: null, seriesNo: null,
    voucherType: null, remoteId: null,
  }),
  tallyConnection: () => ({
    clientId: null, tallyCompanyGuid: null, mode: 'SIMULATED', status: 'ACTIVE', paused: false, readWatermark: BigInt(0), agentVersion: null, agentProduct: null,
    lastHelloAt: null, tallyReachable: false, companyOpen: false, wrongCompany: false, backup: false, lastSendAt: null, lastReadAt: null, disabledBy: null, disabledAt: null,
  }),
  tallyMapping: () => ({ batch: 'Primary Batch', godown: 'Main Location', wmPrefix: 'WM-', wmStockGroup: 'WOLRD MARKET', debtorsGroup: 'Sundry Debtors', creditorsGroup: 'Sundry Creditors for Purchases', units: [], backupWindows: [], sendSalesCancel: false, updatedBy: null }),
  tallyAttempt: () => ({ code: null, by: null, step: null, attemptId: null, clientId: null, ms: null }),
  tallyDifference: () => ({ state: 'OPEN', refusedReason: null, bringIn: null, bringInUntil: null, note: null, appEffect: null, settledBy: null, settledAt: null, jobRef: null, docNo: null, number: null, party: null }),
  tallyReadRequest: () => ({ state: 'PENDING', runId: null, leasedBy: null, leasedAt: null, doneAt: null, error: null }),
  tallyNightlyRun: () => ({ verified: 0, newDifferences: 0, unsent: [], clean: false, failedReason: null, finishedAt: null }),
  tallyVoucherLink: () => ({ cancelled: false, deleted: false, guid: null, remoteId: null, ref: null, number: null }),
  tallyNameOverride: () => ({ jobId: null }),
  tallyAuditLog: () => ({ actorRole: null, refs: null }),
  tallyUpload: () => ({ body: null, parsedAt: null, error: null }),
  seriesExpected: () => ({ updatedBy: null }),
  tallyMasterBaseline: () => ({}),
  tallyMasterName: () => ({ parent: null, decimals: null }),
  tallyScanState: () => ({ leaseToken: null, leaseUntil: null, sweepDay: null, sweepFrom: null, sweepKind: null, sweepAfterAt: null, sweepAfterId: null, sweepDoneAt: null, sweepNow: false, scheduledDoneDay: null }),
};

/** The primary key of each model, for findUnique and upsert. */
const KEYS: Record<string, string[]> = {
  tallyMapping: ['companyId'],
  seriesExpected: ['companyId', 'mode', 'seriesKey', 'fy'],
  tallyMasterBaseline: ['companyId', 'ref'],
  tallyMasterName: ['companyId', 'type', 'name'],
  tallyNameOverride: ['companyId', 'subjectKind', 'subjectId'],
  tallyVoucherLink: ['companyId', 'mode', 'masterId'],
  tallyUpload: ['requestId', 'part'],
  tallyScanState: ['companyId', 'mode'],
};

const clean = (v: any): any => (v === Prisma.DbNull || v === Prisma.JsonNull ? null : v);

function cmp(a: any, b: any): number {
  if (typeof a === 'bigint' || typeof b === 'bigint') return Number(BigInt(a ?? 0) - BigInt(b ?? 0));
  if (a instanceof Date || b instanceof Date) return (a?.getTime?.() ?? 0) - (b?.getTime?.() ?? 0);
  if (a == null && b == null) return 0;
  if (a == null) return -1;
  if (b == null) return 1;
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Enum order where the database sorts by declaration order. */
const ENUM_ORDER: Record<string, string[]> = { lane: ['MASTER', 'VOUCHER'] };
const order = (field: string, v: any) => (ENUM_ORDER[field] ? ENUM_ORDER[field].indexOf(v) : v);

function flatWhere(where: Row): Row {
  const out: Row = {};
  for (const [k, v] of Object.entries(where ?? {})) {
    if (k.includes('_') && v && typeof v === 'object' && !Array.isArray(v) && !(v instanceof Date)) Object.assign(out, v);
    else out[k] = v;
  }
  return out;
}

function matches(row: Row, where: Row | undefined): boolean {
  if (!where) return true;
  for (const [k, cond] of Object.entries(flatWhere(where))) {
    if (k === 'OR') {
      if (!(cond as Row[]).some((c) => matches(row, c))) return false;
      continue;
    }
    if (k === 'NOT') {
      if ((Array.isArray(cond) ? cond : [cond]).some((c: Row) => matches(row, c))) return false;
      continue;
    }
    if (k === 'AND') {
      if (!(cond as Row[]).every((c) => matches(row, c))) return false;
      continue;
    }
    const v = row[k];
    if (cond !== null && typeof cond === 'object' && !(cond instanceof Date) && !Array.isArray(cond) && typeof cond !== 'bigint') {
      const c = cond as Row;
      if ('in' in c && !c.in.some((x: any) => cmp(x, v) === 0)) return false;
      if ('notIn' in c && c.notIn.some((x: any) => cmp(x, v) === 0)) return false;
      if ('not' in c && (c.not === null ? v == null : cmp(c.not, v) === 0)) return false;
      if ('lt' in c && !(v != null && cmp(v, c.lt) < 0)) return false;
      if ('lte' in c && !(v != null && cmp(v, c.lte) <= 0)) return false;
      if ('gt' in c && !(v != null && cmp(v, c.gt) > 0)) return false;
      if ('gte' in c && !(v != null && cmp(v, c.gte) >= 0)) return false;
      if ('contains' in c) {
        const hay = String(v ?? '');
        if (c.mode === 'insensitive' ? !hay.toLowerCase().includes(String(c.contains).toLowerCase()) : !hay.includes(c.contains)) return false;
      }
      if ('equals' in c && cmp(c.equals, v) !== 0) return false;
      continue;
    }
    if (cond === null ? v != null : cmp(cond, v) !== 0) return false;
  }
  return true;
}

function sortRows(rows: Row[], orderBy: any): Row[] {
  if (!orderBy) return rows;
  const list: Row[] = Array.isArray(orderBy) ? orderBy : [orderBy];
  return [...rows].sort((a, b) => {
    for (const o of list) {
      const [f, dir] = Object.entries(o)[0] as [string, string];
      const d = cmp(order(f, a[f]), order(f, b[f]));
      if (d) return dir === 'desc' ? -d : d;
    }
    return 0;
  });
}

const pick = (row: Row, select?: Row) => (select ? Object.fromEntries(Object.keys(select).map((k) => [k, row[k]])) : { ...row });

class FakeModel {
  rows: Row[] = [];
  constructor(private readonly name: string, private readonly db: FakePrisma) {}

  private key(where: Row): Row {
    const f = flatWhere(where);
    if ('id' in f) return { id: f.id };
    const keys = KEYS[this.name] ?? ['id'];
    return Object.fromEntries(keys.map((k) => [k, f[k]]));
  }

  /**
   * A new row's unique key, as the database checks it on insert. Never the row's own fresh id (key() would pick that, and no
   * row would ever clash): the model's unique columns, so a second row with the same key is P2002, or skipped by skipDuplicates.
   */
  private clashes(row: Row): boolean {
    const keys = KEYS[this.name];
    if (!keys) return false;
    return this.rows.some((x) => keys.every((k) => cmp(x[k], row[k]) === 0));
  }

  async findMany(args: Row = {}) {
    let rows = sortRows(this.rows.filter((r) => matches(r, args.where)), args.orderBy);
    if (args.skip) rows = rows.slice(args.skip);
    if (args.take) rows = rows.slice(0, args.take);
    return rows.map((r) => pick(r, args.select));
  }
  async findFirst(args: Row = {}) {
    return (await this.findMany({ ...args, take: 1 }))[0] ?? null;
  }
  async findUnique(args: Row) {
    const k = this.key(args.where);
    const r = this.rows.find((x) => matches(x, k));
    return r ? pick(r, args.select) : null;
  }
  async count(args: Row = {}) {
    return this.rows.filter((r) => matches(r, args.where)).length;
  }
  private make(data: Row): Row {
    const now = new Date();
    const row: Row = { ...(MODEL_DEFAULTS[this.name]?.() ?? {}), id: randomUUID(), createdAt: now, updatedAt: now, at: data.at ?? now, foundAt: now, recordedAt: now, receivedAt: now };
    for (const [k, v] of Object.entries(data)) row[k] = clean(v);
    if (this.name === 'tallyJob') row.seq = BigInt(++this.db.seq);
    return row;
  }
  async create(args: Row) {
    const row = this.make(args.data);
    if (this.clashes(row)) throw new Prisma.PrismaClientKnownRequestError('Unique constraint', { code: 'P2002', clientVersion: 'fake' });
    this.rows.push(row);
    return { ...row };
  }
  async createMany(args: Row) {
    let count = 0;
    for (const d of args.data as Row[]) {
      const row = this.make(d);
      if (this.clashes(row)) {
        if (args.skipDuplicates) continue;
        throw new Prisma.PrismaClientKnownRequestError('Unique constraint', { code: 'P2002', clientVersion: 'fake' });
      }
      this.rows.push(row);
      count++;
    }
    return { count };
  }
  private apply(row: Row, data: Row) {
    for (const [k, v] of Object.entries(data)) if (v !== undefined) row[k] = clean(v);
    row.updatedAt = new Date();
  }
  async update(args: Row) {
    const r = this.rows.find((x) => matches(x, this.key(args.where)));
    if (!r) throw new Error(`${this.name}.update: no row`);
    this.apply(r, args.data);
    return { ...r };
  }
  async updateMany(args: Row) {
    const rows = this.rows.filter((r) => matches(r, args.where));
    for (const r of rows) this.apply(r, args.data);
    return { count: rows.length };
  }
  async upsert(args: Row) {
    const r = this.rows.find((x) => matches(x, this.key(args.where)));
    if (r) {
      this.apply(r, args.update);
      return { ...r };
    }
    return this.create({ data: args.create });
  }
  async deleteMany(args: Row = {}) {
    const before = this.rows.length;
    this.rows = this.rows.filter((r) => !matches(r, args.where));
    return { count: before - this.rows.length };
  }
  async groupBy(args: Row) {
    const groups = new Map<string, Row>();
    for (const r of this.rows.filter((x) => matches(x, args.where))) {
      const k = JSON.stringify(args.by.map((b: string) => r[b]));
      const g = groups.get(k) ?? { ...Object.fromEntries(args.by.map((b: string) => [b, r[b]])), _count: { _all: 0 }, _min: {}, _max: {} };
      g._count._all++;
      for (const f of Object.keys(args._min ?? {})) if (r[f] != null && (g._min[f] == null || cmp(r[f], g._min[f]) < 0)) g._min[f] = r[f];
      for (const f of Object.keys(args._max ?? {})) if (r[f] != null && (g._max[f] == null || cmp(r[f], g._max[f]) > 0)) g._max[f] = r[f];
      groups.set(k, g);
    }
    return [...groups.values()];
  }
}

export class FakePrisma {
  seq = 0;
  readonly tallyJob = new FakeModel('tallyJob', this);
  readonly tallyAttempt = new FakeModel('tallyAttempt', this);
  readonly tallyConnection = new FakeModel('tallyConnection', this);
  readonly tallyMapping = new FakeModel('tallyMapping', this);
  readonly tallyNameOverride = new FakeModel('tallyNameOverride', this);
  readonly tallyMasterBaseline = new FakeModel('tallyMasterBaseline', this);
  readonly tallyMasterName = new FakeModel('tallyMasterName', this);
  readonly tallyVoucherLink = new FakeModel('tallyVoucherLink', this);
  readonly tallyDifference = new FakeModel('tallyDifference', this);
  readonly tallyNightlyRun = new FakeModel('tallyNightlyRun', this);
  readonly seriesExpected = new FakeModel('seriesExpected', this);
  readonly tallyReadRequest = new FakeModel('tallyReadRequest', this);
  readonly tallyUpload = new FakeModel('tallyUpload', this);
  readonly tallyAuditLog = new FakeModel('tallyAuditLog', this);
  readonly tallyScanState = new FakeModel('tallyScanState', this);
  /** Each transaction the code opened, for the cases that check what runs under the company's lock. */
  transactions = 0;

  async $transaction<T>(fn: (db: FakePrisma) => Promise<T>): Promise<T> {
    this.transactions++;
    return fn(this);
  }
  /** The advisory lock always succeeds here, and the console's average delay is unknown. */
  async $queryRaw(strings: TemplateStringsArray): Promise<Row[]> {
    const sql = strings.join('?');
    if (/advisory/.test(sql)) return [{ locked: true, ok: 1 }];
    return [{ ms: null }];
  }
}

// ---------------------------------------------------------------------------
// The owners' contract views
// ---------------------------------------------------------------------------

/** Enough of each statement OwnerReaderService sends to answer it from rows held per view. */
export class FakeReaders {
  readonly views = new Map<string, Row[]>();
  down = new Set<string>();

  set(view: string, rows: Row[]) {
    this.views.set(view, rows);
  }
  add(view: string, ...rows: Row[]) {
    this.views.set(view, [...(this.views.get(view) ?? []), ...rows]);
  }

  async query(owner: string, sql: string, params: unknown[] = []): Promise<Row[]> {
    if (this.down.has(owner)) throw new Error(`${owner} is down`);
    const view = /FROM\s+(\w+)/.exec(sql)![1];
    let rows = [...(this.views.get(view) ?? [])];
    const p = (n: string) => params[Number(n) - 1];
    for (const m of sql.matchAll(/(\w+) = \$(\d)(?!::)/g)) rows = rows.filter((r) => r[m[1]] === p(m[2]));
    for (const m of sql.matchAll(/(\w+) = ANY\(\$(\d)/g)) rows = rows.filter((r) => (p(m[2]) as unknown[]).includes(r[m[1]]));
    for (const m of sql.matchAll(/(?<!\()\bat >= \$(\d)::timestamp/g)) rows = rows.filter((r) => r.at && r.at >= new Date(p(m[1]) as string));
    for (const m of sql.matchAll(/\bat < \$(\d)::timestamp/g)) rows = rows.filter((r) => r.at && r.at < new Date(p(m[1]) as string));
    for (const m of sql.matchAll(/invoice_date >= \$(\d)::timestamp/g)) rows = rows.filter((r) => r.invoice_date && r.invoice_date >= new Date(p(m[1]) as string));
    const keyset = /\(at, (\w+)\) > \(\$(\d)::timestamp, \$(\d)::text\)/.exec(sql);
    if (keyset) {
      const at = new Date(p(keyset[2]) as string);
      const id = p(keyset[3]) as string;
      rows = rows.filter((r) => r.at && (r.at > at || (r.at.getTime() === at.getTime() && r[keyset[1]] > id)));
      rows.sort((a, b) => a.at - b.at || String(a[keyset[1]]).localeCompare(b[keyset[1]]));
    }
    const after = /AND (\w+) > \$(\d) ORDER/.exec(sql);
    if (after) rows = rows.filter((r) => r[after[1]] > (p(after[2]) as string)).sort((a, b) => String(a[after[1]]).localeCompare(b[after[1]]));
    if (/tally_group_pending IS NOT NULL/.test(sql)) rows = rows.filter((r) => r.tally_group_pending);
    if (/doc_type = 'INV'/.test(sql)) rows = rows.filter((r) => r.doc_type === 'INV');
    if (/doc_no IS NOT NULL/.test(sql)) rows = rows.filter((r) => r.doc_no);
    if (/AND ready/.test(sql)) rows = rows.filter((r) => r.ready);
    const between = /series_no BETWEEN \$(\d) AND \$(\d)/.exec(sql);
    if (between) rows = rows.filter((r) => r.series_no >= (p(between[1]) as number) && r.series_no <= (p(between[2]) as number)).sort((a, b) => a.series_no - b.series_no);
    if (/MIN\(series_no\)/.test(sql)) return [{ n: rows.length ? Math.min(...rows.map((r) => r.series_no)) : null }];
    if (/COUNT\(\*\)/.test(sql)) return [{ n: rows.length }];
    const limit = /LIMIT (\d+)/.exec(sql);
    return limit ? rows.slice(0, Number(limit[1])) : rows;
  }
}

/** Redis: get, set, and the agent's counter. `down` makes every call fail, as an outage does. */
export class FakeRedis {
  readonly store = new Map<string, string>();
  /** Seconds left on a key, where a case sets it; else a whole hour for a key that exists. */
  readonly ttls = new Map<string, number>();
  down = false;
  async get(key: string) {
    if (this.down) throw new Error('ECONNREFUSED');
    return this.store.get(key) ?? null;
  }
  async set(key: string, value: string) {
    if (this.down) throw new Error('ECONNREFUSED');
    this.store.set(key, value);
    return 'OK';
  }
  async incrWithTtl(key: string) {
    if (this.down) throw new Error('ECONNREFUSED');
    const n = Number(this.store.get(key) ?? 0) + 1;
    this.store.set(key, String(n));
    return n;
  }
  async ttl(key: string) {
    if (this.down) throw new Error('ECONNREFUSED');
    return this.ttls.get(key) ?? (this.store.has(key) ? 3600 : -2);
  }
}
