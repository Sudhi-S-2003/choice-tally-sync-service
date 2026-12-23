// npm run test:real-connector: the whole protocol with the real Tally connector (its own process, built from its own repository), its fake
// Tally, and this service as it runs (src/main.ts over HTTP, with its guards, validation, scan and timers) on PostgreSQL 18 and Redis.
// Played here: auth-staff-service's enrolment and token routes, the owners' views, and the person at the console (a second instance
// of the services on the same database). Nothing here reaches a real Tally.
//   SYNC_TEST_ADMIN_URL   an admin address of a throwaway PostgreSQL used for nothing else
//   TEST_REDIS            host:port of a throwaway Redis
//   CONNECTOR_ROOT        the connector's repository (with its node_modules), read only
import { ChildProcess, execFileSync, spawn } from 'child_process';
import { createPublicKey, generateKeyPairSync, KeyObject, randomUUID } from 'crypto';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'fs';
import { createServer, Server } from 'http';
import { gunzipSync } from 'zlib';
import { connect, createServer as createNetServer, Socket } from 'net';
import * as jwt from 'jsonwebtoken';
import { join } from 'path';
import { clientOf, dropDatabases, makeDatabase, urlOf } from './db';
import { FakeReaders } from './fakes';
import { addSale, ADMIN, configOf, customer, DAY, ist, ownerViews, services } from './harness';
import { GROWS_WITH_BOOKS } from '../src/modules/tally/pull/read-templates';
import { KNOWN_LATEST_CONNECTOR_VERSION } from '../src/modules/tally/connector/connector-version';
import { CONNECTOR_VERSIONS } from '../src/modules/tally/connector/connector-versions';
import { refOf } from '../src/modules/tally/domain/rules';
import { seedId } from '../prisma/seed-ids';
const tid = (name: string): string => seedId(`test:${name}`);

const CONNECTOR_ROOT = process.env.CONNECTOR_ROOT ?? join(__dirname, '..', '..', '..', 'choice-tally-connector');
const BUILT = '/tmp/choice-connector';
const PORT = 4988;
const AUTH_PORT = 4989;
/** The connector reaches the service through this pass-through, so a test can take the service away and back (0.2.0 step 3-5: a restart) */
const PROXY_PORT = 4987;
const CLIENT_ID = '0190a6b2-0000-7000-8000-0123456789ab';
const CODE = 'TEST-CODE-0001';
const CTL = 'CHOICE TRADE LINKS';
const FS = 'FOOD SOLUTIONS';

let passed = 0;
const failures: string[] = [];
function expect(cond: unknown, what: string) {
  if (cond) passed++;
  else {
    failures.push(what);
    console.log(`      FAIL ${what}`);
  }
}
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until<T>(what: string, fn: () => Promise<T> | T, ms = 60_000): Promise<T | null> {
  const end = Date.now() + ms;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > end) {
      failures.push(`waited ${ms / 1000} s for: ${what}`);
      console.log(`      FAIL waited ${ms / 1000} s for: ${what}`);
      return null;
    }
    await sleep(150);
  }
}

/** auth-staff-service's two routes the connector calls: enrolment with a one-time code, and tokens for a signed assertion. */
class AuthStub {
  key: KeyObject | null = null;
  kid = '';
  tokens = 0;
  enrolls = 0;
  private server?: Server;
  constructor(private readonly privatePem: string, private readonly tokenKid: string, private readonly onToken: () => Promise<void>) {}

  async start() {
    this.server = createServer((req, res) => {
      const sent: Buffer[] = [];
      req.on('data', (c) => sent.push(c));
      req.on('end', async () => {
        const bytes = Buffer.concat(sent);
        const body = (req.headers['content-encoding'] === 'gzip' ? gunzipSync(bytes) : bytes).toString('utf8');
        const send = (status: number, data: unknown) => {
          res.writeHead(status, { 'content-type': 'application/json' });
          res.end(JSON.stringify(data));
        };
        if (req.url === '/auth/external-clients/enroll') {
          const b = JSON.parse(body);
          if (b.clientId !== CLIENT_ID || b.enrollmentCode !== CODE) return send(403, { success: false, error: { code: 'BAD_CODE', message: 'no' } });
          this.enrolls++;
          this.key = createPublicKey({ key: b.publicKey, format: 'jwk' });
          this.kid = b.publicKey.kid;
          return send(200, { success: true, data: { clientId: CLIENT_ID, status: 'ACTIVE', permissions: ['tally_connector:jobs', 'tally_connector:upload', 'tally_connector:status'] } });
        }
        if (req.url === '/auth/token') {
          try {
            const a = new URLSearchParams(body).get('client_assertion')!;
            jwt.verify(a, this.key!, { algorithms: ['ES256'], issuer: CLIENT_ID, subject: CLIENT_ID });
          } catch (e) {
            return send(401, { success: false, error: { code: 'ASSERTION_INVALID', message: (e as Error).message } });
          }
          await this.onToken();
          this.tokens++;
          const token = jwt.sign(
            { token_use: 'external', permissions: ['tally_connector:jobs', 'tally_connector:upload', 'tally_connector:status'], companies: ['CTL', 'FS'], client_type: 'TALLY_CONNECTOR' },
            this.privatePem,
            { algorithm: 'RS256', keyid: this.tokenKid, issuer: 'auth-staff-service', audience: 'choice-external', subject: `ext:${CLIENT_ID}`, expiresIn: 3600, jwtid: randomUUID() },
          );
          return send(200, { access_token: token, token_type: 'Bearer', expires_in: 3600 });
        }
        send(404, { success: false, error: { code: 'NOT_FOUND', message: req.url } });
      });
    });
    await new Promise<void>((r) => this.server!.listen(AUTH_PORT, '127.0.0.1', r));
  }
  stop() {
    this.server?.close();
  }
}

(async () => {
  console.log('building the connector from its repository');
  mkdirSync(BUILT, { recursive: true });
  execFileSync(process.execPath, [require.resolve('typescript/bin/tsc'), '-p', join(CONNECTOR_ROOT, 'tsconfig.build.json'), '--outDir', BUILT, '--typeRoots', join(CONNECTOR_ROOT, 'node_modules', '@types')], { stdio: 'inherit' });
  const MAIN = join(BUILT, 'src', 'main.js');
  const version = execFileSync(process.execPath, [MAIN, '--version']).toString().trim();
  // eslint-disable-next-line @typescript-eslint/no-require-imports
  const { FakeTallyServer } = require(join(BUILT, 'tools', 'fake-tally', 'server.js'));
  // 0.2.0 step 5-4: the connector's heavy list (isHeavyRead: a read whose cost grows with the books) and this service's lists that grow with
  // the books (always HEAVY in the read templates) are one list
  // eslint-disable-next-line @typescript-eslint/no-require-imports
  const { HEAVY_KINDS } = require(join(BUILT, 'src', 'common', 'constants', 'export-kinds.constant.js'));
  expect([...HEAVY_KINDS].sort().join() === [...GROWS_WITH_BOOKS].sort().join(), `the connector's heavy kinds are the grows-with-the-books kinds (${[...HEAVY_KINDS].join(', ')})`);
  // 0.2.0 part 5-8c: this service's CONNECTOR_VERSIONS holds the connector's package.json version, and the connector's CHANGELOG.md has
  // the same releases, in the same order (newest first), with the same release day ("not released yet" for null) and the same lines
  const pkgVersion = JSON.parse(readFileSync(join(CONNECTOR_ROOT, 'package.json'), 'utf8')).version;
  expect(CONNECTOR_VERSIONS.some((r) => r.version === pkgVersion) && version === pkgVersion, `CONNECTOR_VERSIONS holds the connector's package.json version ${pkgVersion} (--version says ${version})`);
  const changelog = readFileSync(join(CONNECTOR_ROOT, 'CHANGELOG.md'), 'utf8').replace(/\r/g, '');
  const logged = [...changelog.matchAll(/^## (\S+) \(([^)]+)\)\n([\s\S]*?)(?=^## |(?![\s\S]))/gm)].map((m) => {
    const kind = /^(Required|Optional) update\. Works with Choice ERP (\S+) or later\.$/m.exec(m[3]);
    return {
      version: m[1],
      released: m[2] === 'not released yet' ? null : m[2],
      required: kind ? kind[1] === 'Required' : null,
      erpVersion: kind?.[2] ?? null,
      lines: m[3].split('\n').filter((l) => l.startsWith('- ')).map((l) => l.slice(2).trim()),
    };
  });
  expect(logged.map((e) => e.version).join() === CONNECTOR_VERSIONS.map((r) => r.version).join(), `the connector's CHANGELOG lists the releases of CONNECTOR_VERSIONS (${logged.map((e) => e.version).join(', ')})`);
  for (const r of CONNECTOR_VERSIONS) {
    const e = logged.find((x) => x.version === r.version);
    expect(e?.released === r.released, `${r.version}: the same release day in both (${e?.released ?? 'none'}, ${r.released})`);
    expect(e?.required === r.required && e?.erpVersion === r.erpVersion, `${r.version}: required or optional, and the ERP release, the same in both`);
    expect(!!e && e.lines.join('\n') === r.changes.join('\n'), `${r.version}: the same lines of what changed in both`);
  }

  const name = await makeDatabase(`connector_${process.pid}`);
  const user = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const external = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const pem = (k: KeyObject, type: 'spki' | 'pkcs8') => (k.export({ type, format: 'pem' } as any) as string).replace(/\n/g, '\\n');
  const [redisHost, redisPort] = (process.env.TEST_REDIS ?? 'localhost:6379').split(':');
  Object.assign(process.env, {
    NODE_ENV: 'production', PORT: String(PORT), TALLY_DATABASE_URL: urlOf(name), TALLY_DATABASE_DIRECT_URL: urlOf(name), REDIS_HOST: redisHost, REDIS_PORT: redisPort, REDIS_KEY_ENV: 'test',
    JWT_PUBLIC_KEY: pem(user.publicKey, 'spki'), EXTERNAL_JWT_PUBLIC_KEY: pem(external.publicKey, 'spki'), COOKIE_SECRET: randomUUID() + randomUUID(), OUTBOX_RELAY_ENABLED: 'false',
    TALLY_SCAN_EVERY_MS: '2000', MIN_CONNECTOR_VERSION: '0.2.0', TALLY_OFFICE_HOURS: '00:00-23:59', TRUST_PROXY_HOPS: '0', CORS_ALLOWED_ORIGINS: '', LOG_LEVEL: 'warn',
  });

  // The owners' views are played; nothing is published
  const readers = new FakeReaders();
  for (const c of ['CTL', 'FS']) ownerViews(readers, c);
  const { ContractReadersService } = await import('../src/infrastructure/readers/contract-readers.service');
  (ContractReadersService.prototype as any).query = (owner: string, sql: string, params: unknown[]) => readers.query(owner, sql, params);
  const { KafkaProducerService } = await import('../src/infrastructure/messaging/kafka-producer.service');
  (KafkaProducerService.prototype as any).onModuleInit = async () => undefined;
  const { keyId } = await import('../src/common/utils/jwt-keys.util');
  const { REDIS_KEYS } = await import('../src/common/constants/redis-keys.constant');
  const Redis = (await import('ioredis')).default;
  const redis = new Redis({ host: redisHost, port: Number(redisPort) });
  const calls = async () => Number((await redis.get(REDIS_KEYS.connectorRateLimit(CLIENT_ID))) ?? 0);

  const auth = new AuthStub(external.privateKey.export({ type: 'pkcs8', format: 'pem' }) as string, keyId(external.publicKey), async () => void (await redis.set(REDIS_KEYS.externalClient(CLIENT_ID), '0')));
  await auth.start();
  await import('../src/main');
  await until('the service to listen', async () => (await fetch(`http://127.0.0.1:${PORT}/health`).then((r) => r.status < 500, () => false)), 90_000);

  // The person at the console: a second instance on the same database
  const person = services(clientOf(name, 4), readers, configOf({ TALLY_OFFICE_HOURS: '00:00-23:59' }));
  const db = person.prisma;
  const fake = new FakeTallyServer({ dbFile: join('/tmp', `fake-${process.pid}.sqlite`), companies: [CTL, FS], port: 0, adminPort: 0 });
  await fake.start();
  await fake.admin_('numbering', { method: 'Manual', preventDuplicates: true });
  // Step 3-1: tally-sync sends its number only on a type Tally lists as Manual (or None); real Tally lists every type (T0, 6 Dec 2026),
  // this fake only those set up or used, so the types sent here are set up: Manual, duplicates prevented, the app keeps its number
  for (const [company, types] of [[CTL, ['Sales (I) Institutions', 'Sales (R) Retail', 'Credit Note', 'Receipt', 'Purchase', 'Payment', 'Contra', 'Stock Journal']], [FS, ['Sales ( I ) Instituitions', 'Sales (R) Retailers', 'Credit Note', 'Receipt', 'Purchase', 'Payment', 'Contra']]] as const)
    for (const voucherType of types) await fake.admin_('numbering', { company, voucherType, method: 'Manual', preventDuplicates: true });
  await fake.admin_('closed-company', { hangs: false });
  // What the company has always held: a list that has some of the names is checked against for all of them
  const ledgers = ['Hotel Sea Pearl', 'GST SALES', 'CGST', 'SGST', 'IGST', 'ROUNDED OFF', 'Trade Discount', 'CARRIAGE OUTWARDS', 'HDFC BANK', 'CASH IN HAND - OFFICE', 'CASH TAKEN BY MD'];
  await fake.admin_('seed-masters', { company: CTL, masters: [...ledgers.map((name) => ({ type: 'LEDGER', name, parent: 'Sundry Debtors' })), { type: 'STOCKITEM', name: 'Sugar 1kg', parent: 'CHOICE' }] });
  const asked = (kind?: string) => fake.books.requests().filter((r: any) => (!kind || r.kind === kind) && r.kind !== 'LIST_COMPANIES');
  const holding = (ref: string, company = CTL) => fake.books.vouchers(company).filter((v: any) => !v.deleted && v.remoteId === ref);

  // The service as the connector sees it, through a plain TCP pass-through: down, every open connection is cut and new ones are
  // refused, as while a pod restarts; the database and everything in it stay, as they do across a restart (0.2.0 step 3-5, D2-56)
  let serviceUp = true;
  const open = new Set<Socket>();
  const proxy = createNetServer((client) => {
    if (!serviceUp) return void client.destroy();
    const upstream = connect(PORT, '127.0.0.1');
    open.add(client);
    open.add(upstream);
    const end = () => {
      client.destroy();
      upstream.destroy();
      open.delete(client);
      open.delete(upstream);
    };
    client.on('error', end).on('close', end);
    upstream.on('error', end).on('close', end);
    client.pipe(upstream);
    upstream.pipe(client);
  });
  await new Promise<void>((r) => proxy.listen(PROXY_PORT, '127.0.0.1', r));
  const serviceGoes = () => {
    serviceUp = false;
    for (const s of open) s.destroy();
    open.clear();
  };

  const dir = join('/tmp', `connector-${process.pid}`);
  mkdirSync(dir, { recursive: true });
  const configFile = join(dir, 'config.json');
  writeFileSync(configFile, JSON.stringify({
    serverBaseUrl: `http://127.0.0.1:${PROXY_PORT}`, authBaseUrl: `http://127.0.0.1:${AUTH_PORT}`, tallyUrl: `http://127.0.0.1:${fake.port}`, companies: { CTL, FS }, dataDir: join(dir, 'data'), secretStore: 'auto', dpapiScope: 'CurrentUser',
    // 0.2.0 3-2: only what a person may set stays in timeouts and gate; the short timings this run needs go in testTimings
    timeouts: { tallyMs: 20_000 }, gate: { restMs: 0, maxRestMs: 1000 }, log: { debug: false, bodies: false, stdout: true },
    testTimings: { serverMs: 10_000, longPollSeconds: 3, helloSeconds: 2, readsSeconds: 2, companyCacheSeconds: 1, tokenMinGapSeconds: 0, slowListMs: 500, slowStartRequests: 0, slowStartRestMs: 0 },
  }));
  const output: string[] = [];
  const node = (args: string[]): ChildProcess => {
    const child = spawn(process.execPath, [MAIN, ...args], { cwd: dir, stdio: ['pipe', 'pipe', 'pipe'] });
    child.stdout!.on('data', (d) => output.push(String(d)));
    child.stderr!.on('data', (d) => output.push(String(d)));
    return child;
  };
  const exited = (c: ChildProcess) => new Promise<number | null>((r) => (c.exitCode !== null ? r(c.exitCode) : c.once('exit', (code) => r(code))));
  let connector: ChildProcess | null = null;
  const start = () => (connector = node(['run', '--config', configFile]));
  const kill = async () => {
    if (!connector || connector.exitCode !== null) return;
    const done = exited(connector);
    connector.kill('SIGKILL');
    await done;
  };
  const job = (ref: string) => db.tallyJob.findFirst({ where: { ref, state: { not: 'SUPERSEDED' } }, orderBy: { seq: 'desc' } });
  // Three sales of one series waiting: the first in line, the two after it held behind it (the series posts in number order), no try used
  const inLine = async (xs: { ref: string }[]) => (await Promise.all(xs.map((x) => job(x.ref)))).map((x: any) => `${x?.state}/${x?.attempts}`).join() === 'QUEUED/0,HELD/0,HELD/0';
  const synced = (ref: string, what: string, action = 'CREATE', ms = 60_000) => until(what, async () => { const j = await job(ref); return j?.state === 'SYNCED' && j.action === action ? j : null; }, ms);
  const conn = (c = 'CTL') => db.tallyConnection.findFirst({ where: { companyId: c, status: 'ACTIVE' } });
  const diffs = (where: any) => db.tallyDifference.findMany({ where: { companyId: 'CTL', ...where } });
  const part = async (title: string, fn: () => Promise<void>) => {
    const before = failures.length;
    const t0 = Date.now();
    try {
      await fn();
    } catch (e: any) {
      failures.push(`${title}: threw ${e?.response?.error ?? ''} ${e?.message ?? e}`);
      console.log(`      FAIL threw ${e?.response?.error ?? ''} ${e?.message ?? e}`);
    }
    console.log(`${failures.length === before ? 'PASS' : 'FAIL'}  ${title} (${Date.now() - t0} ms)`);
  };

  await part(`enrolment, pairing, the first hello and counters (connector ${version})`, async () => {
    const enroll = node(['enroll', '--config', configFile, '--client-id', CLIENT_ID, '--code', CODE]);
    expect((await exited(enroll)) === 0 && !!auth.key, 'enrolled with the one-time code');
    for (const c of ['CTL', 'FS']) {
      await person.admin.create(c, ADMIN, { clientId: CLIENT_ID, mode: 'SIMULATED', syncStart: ist(new Date(Date.now() - DAY)) } as any);
      await db.tallyMapping.update({ where: { companyId: c }, data: { units: [{ name: 'Kg', decimals: 3 }], tenderBanks: { UPI: `bank-${c}`, BANK: `bank-${c}`, CARD: `bank-${c}`, CHEQUE: `bank-${c}` } } });
    }
    start();
    await until('a hello', async () => (await conn())?.lastHelloAt && (await conn())?.companyOpen);
    const c = await conn();
    expect(c.connectorVersion === version && c.connectorProduct === 'FAKE' && c.tallyReachable && c.companyOpen, 'the hello is taken: version, product, company open');
    // D2-53: the connector's first version is 0.2.0, and the service's floor (MIN_CONNECTOR_VERSION 0.2.0) lets it work
    expect(version === CONNECTOR_VERSIONS[0].version, `the connector built from its repository is the newest of the list (it says ${version})`);
    const status = await until('the connector to write what the hello answered', () => {
      const f = join(dir, 'data', 'status.json');
      const s = existsSync(f) ? JSON.parse(readFileSync(f, 'utf8')) : null;
      return s?.server ? s : null;
    }, 30_000);
    expect(status?.server?.minConnectorVersion === '0.2.0' && status?.tooOld === false, `the hello's minConnectorVersion is read, and 0.2.0 is not too old (${JSON.stringify({ server: status?.server?.minConnectorVersion, tooOld: status?.tooOld })})`);
    await until('the counters', async () => (await conn())?.vchCounter != null && (await conn('FS'))?.vchCounter != null, 30_000);
    expect(Number((await conn()).vchCounter) === fake.books.changeCounters(CTL).altVchId, 'the counters are Tally’s');
    // The names and the types asked at pairing are read and uploaded
    await until('the names and types to be read', async () => (await db.tallyReadRequest.count({ where: { runId: null, state: { in: ['PENDING', 'LEASED'] } } })) === 0 && (await db.tallyReadRequest.count({ where: { runId: null, stagedAt: { not: null }, state: 'DONE' } })) >= 2, 60_000);
    expect((await db.tallyReadRequest.count({ where: { state: 'FAILED' } })) === 0, 'no read failed');
  });

  // 0.2.0 part 5-8c: the Connections tab's version line and history, over HTTP with a person's token (its session in Redis), as the web asks
  await part('GET /tally/connector/versions: your connector, latest, required, the history; tally:manage only', async () => {
    const asPerson = async (permissions: string[] | null, company = 'CTL') => {
      const sessionId = randomUUID();
      const userId = randomUUID();
      await redis.set(REDIS_KEYS.session(userId, sessionId), '1', 'EX', 600);
      const token = jwt.sign({ token_use: 'access', sessionId, permissions: permissions ?? [], companies: ['CTL', 'FS'] }, user.privateKey.export({ type: 'pkcs8', format: 'pem' }) as string, { algorithm: 'RS256', keyid: keyId(user.publicKey), issuer: 'auth-staff-service', audience: 'choice-erp', subject: userId, expiresIn: 600 });
      const res = await fetch(`http://127.0.0.1:${PORT}/tally/connector/versions`, { headers: { ...(permissions ? { authorization: `Bearer ${token}` } : {}), 'x-company-id': company } });
      return { status: res.status, body: (await res.json().catch(() => null)) as any };
    };
    const ok = await asPerson(['tally:manage']);
    const v = ok.body?.data ?? ok.body;
    expect(ok.status === 200 && v?.paired === true && v?.yours === version && v?.latest === KNOWN_LATEST_CONNECTOR_VERSION && v?.minimum === '0.2.0', `200: your connector ${version}, latest, required (${ok.status} ${JSON.stringify({ ...v, versions: v?.versions?.length })})`);
    expect(Array.isArray(v?.versions) && v.versions.map((r: any) => r.version).join() === CONNECTOR_VERSIONS.slice(0, 10).map((r) => r.version).join() && v.versions.every((r: any) => Array.isArray(r.changes) && typeof r.newerThanYours === 'boolean'), 'the history, newest first, each with its lines and whether it is newer than yours');
    expect(v?.update?.state === 'CURRENT' && v?.newer === 0, 'the newest connector is up to date: nothing newer');
    expect((await asPerson(['tally:view'])).status === 403, 'tally:view alone is refused (403)');
    expect((await asPerson(null)).status === 401, 'no token: 401');
  });

  // The customer id is tid(key) since D2-22b, so the job ref is choice-erp:CTL:LEDGER_CUSTOMER:<that uuid>, never the key
  const newCustomer = customer('c-new', 'Hotel New Wave', new Date(), 'CTL');
  readers.add('v_tally_customers', newCustomer);
  const s1 = addSale(readers, 'CTL', 1);
  await part('push: a create with its masters, read back', async () => {
    await synced(`choice-erp:CTL:LEDGER_CUSTOMER:${newCustomer.customer_id}`, 'the new ledger in Tally');
    await synced(s1.ref, 'the sale in Tally');
    const j = await job(s1.ref);
    // Step 3-1: the sale's type is Manual in Tally, so the app's number is sent and kept; the read-back stores it on the job (voucher.numbered)
    expect(holding(s1.ref).length === 1 && holding(s1.ref)[0].parsed.number === s1.docNo && j.tallyNumber === s1.docNo, `one voucher, our number (kept on the job: ${j.tallyNumber}), our reference`);
    expect(Number(j.tallyMasterId) === holding(s1.ref)[0].masterId, 'Tally’s id is kept');
    const kinds = asked().map((r: any) => r.kind);
    expect(kinds.filter((k: string) => k === 'IMPORT_MASTERS').length > 0 && kinds.indexOf('EXPORT_MASTER_BY_NAME') < kinds.indexOf('IMPORT_MASTERS'), 'each ledger and item was looked up before it was made');
    expect((await db.tallyJob.count({ where: { lane: 'MASTER', state: { not: 'SYNCED' } } })) === 0, 'and read back as it was sent');
    expect((await db.tallyVoucherLink.count({ where: { ref: s1.ref } })) === 1, 'linked');
  });

  await part('push: an alteration that adds the IRN only is compared, then sent', async () => {
    const before = holding(s1.ref)[0].alterId;
    const at = asked().length;
    const row = readers.views.get('v_tally_invoice_documents')!.find((r) => r.order_id === s1.id)!;
    Object.assign(row, { irn: 'IRN-1', ack_no: '1', einvoice_status: 'GENERATED', key: '|IRN-1|' });
    const done = await until('the alteration to be read back', async () => { const j = await job(s1.ref); return j?.action === 'ALTER' && ['SYNCED', 'DRIFT', 'DLQ'].includes(j.state) ? j : null; });
    // Whether Tally keeps and shows the IRN is not proved (E28). One whose answer does not carry it is never confirmed
    const carries = (await db.tallyVoucherLink.findFirst({ where: { ref: s1.ref } }))?.irn === 'IRN-1';
    console.log(`        this Tally ${carries ? 'keeps and shows' : 'does not show'} the IRN: ${done?.state}`);
    if (carries) expect(done?.state === 'SYNCED', 'the IRN read back: confirmed');
    else {
      const [d] = await diffs({ kind: 'EDITED', state: 'OPEN' });
      expect(done?.state === 'DRIFT' && d?.cause === 'STATUTORY' && (d.statutory as any[]).some((x) => x.field === 'irn' && x.app === 'IRN-1' && x.tally === null), `the IRN not shown: a difference of its own cause, not confirmed (${done?.state})`);
      if (d) await person.differences.accept('CTL', ADMIN, d.id, 'This Tally does not keep it');
    }
    const kinds = asked().slice(at).map((r: any) => r.kind);
    // Looked up before it was sent: through its party's ledger since 0.2.0 step 7-1c (the real connector sends that read)
    expect(kinds[0] === 'EXPORT_VOUCHER_BY_LEDGER' && kinds.indexOf('IMPORT_VOUCHERS') > 0, `looked up through its party's ledger before it was sent (${kinds.join()})`);
    expect(holding(s1.ref).length === 1 && holding(s1.ref)[0].alterId > before, 'it was sent, and altered that voucher');
  });

  const s2 = addSale(readers, 'CTL', 2);
  await part('push: a cancellation', async () => {
    await synced(s2.ref, 'the sale in Tally');
    // A Tally that drops the IRN without a word: never confirmed, a difference of its own cause
    await fake.admin_('drop-statutory', { on: true });
    const doc = readers.views.get('v_tally_invoice_documents')!.find((r) => r.order_id === s2.id)!;
    Object.assign(doc, { irn: 'IRN-2', ack_no: '2', einvoice_status: 'GENERATED', key: '|IRN-2|' });
    await until('the IRN that was dropped', async () => (await job(s2.ref))?.action === 'ALTER' && (await job(s2.ref))?.state === 'DRIFT');
    const [d] = await diffs({ kind: 'EDITED', state: 'OPEN', jobRef: s2.ref });
    expect(d?.cause === 'STATUTORY' && (d.statutory as any[]).some((x) => x.field === 'irn' && x.app === 'IRN-2' && x.tally === null), 'the IRN is named, with what the app has and what Tally shows');
    await fake.admin_('drop-statutory', { on: false });
    if (d) await person.differences.accept('CTL', ADMIN, d.id, 'Looked');
    await db.tallyMapping.update({ where: { companyId: 'CTL' }, data: { sendSalesCancel: true } });
    readers.views.get('v_tally_sales')!.find((r) => r.doc_id === s2.id)!.cancelled = true;
    await synced(s2.ref, 'the cancellation', 'CANCEL');
    expect(holding(s2.ref).length === 1 && holding(s2.ref)[0].cancelled, 'cancelled in Tally');
  });

  await part('the connector is killed between the send and the answer: looked up, never sent twice', async () => {
    const at = asked('IMPORT_VOUCHERS').length;
    await fake.admin_('delay-next-reply', { ms: 4000 });
    const s = addSale(readers, 'CTL', 3);
    await until('the import to reach Tally', () => asked('IMPORT_VOUCHERS').length > at);
    await kill();
    expect(holding(s.ref).length === 1, 'Tally has it; nobody heard');
    start();
    await synced(s.ref, 'it to be confirmed after the restart', 'CREATE', 90_000);
    expect(holding(s.ref).length === 1 && asked('IMPORT_VOUCHERS').length === at + 1, 'once in Tally, sent once');
  });

  await part('an empty answer (no reply): looked up, never sent twice', async () => {
    const at = asked('IMPORT_VOUCHERS').length;
    await fake.admin_('empty-next-reply', {});
    const s = addSale(readers, 'CTL', 4);
    await synced(s.ref, 'it to be confirmed', 'CREATE', 90_000);
    expect(holding(s.ref).length === 1 && asked('IMPORT_VOUCHERS').length === at + 1, 'once in Tally, sent once');
  });

  await part('pull: an entry made only in Tally, and an edit of one of ours, by the counter and one window', async () => {
    const at = asked('EXPORT_ALTERED_WINDOW').length;
    const direct: any = await fake.admin_('direct', { company: CTL, kind: 'CONTRA', number: 'D-1' });
    await until('the entry made in Tally', async () => (await diffs({ kind: 'DIRECT', state: 'OPEN' })).length === 1);
    const [d] = await diffs({ kind: 'DIRECT' });
    expect(d?.number === direct.number, 'it is that entry');
    await fake.admin_('edit', { masterId: holding(s1.ref)[0].masterId });
    await until('the edit', async () => (await diffs({ kind: 'EDITED', state: 'OPEN' })).length === 1);
    expect(asked('EXPORT_ALTERED_WINDOW').length > at, 'read by windows of the change counter');
    expect((await db.tallyPendingEffect.count({})) > 0, 'with their effects');
    const read = asked().length;
    await sleep(6000);
    expect(asked().length === read, 'nothing more is asked of Tally while nothing changes');
  });

  await part('a company closed with a look-up read waiting: no loop, and it is made when the company is open again', async () => {
    await fake.admin_('company-loaded', { company: CTL, loaded: false });
    await until('the hello to say so', async () => !(await conn()).companyOpen);
    const ids = [holding(s1.ref)[0].masterId];
    const c = await conn();
    const r = await person.requests.ask(db, c, { kind: 'EXPORT_VOUCHERS_BY_MASTERIDS', params: { ids }, reason: 'RECHECK', priority: 'LOOK_UP', inBudget: true });
    await sleep(4000);
    const at = await calls();
    await sleep(12_000);
    const n = (await calls()) - at;
    console.log(`        ${n} calls in 12 s`);
    expect(n <= 20, `the connector does not loop (${n} calls in 12 s; hello and reads every 2 s, a poll every 3 s)`);
    expect((await db.tallyReadRequest.findUnique({ where: { id: r.id } })).attempts === 0, 'no try is counted');
    await fake.admin_('company-loaded', { company: CTL, loaded: true });
    await until('the read to be made', async () => (await db.tallyReadRequest.findUnique({ where: { id: r.id } })).stagedAt, 30_000);
    expect((await db.tallyReadRequest.findUnique({ where: { id: r.id } })).state === 'DONE', 'made');
  });

  const poison = addSale(readers, 'CTL', 5);
  await part('a poison voucher: Tally stops on it twice; sent once, never by itself again; the breaker stops everything until a person resumes', async () => {
    await fake.admin_('stop-on', { what: [poison.ref], saved: false }); // its REMOTEID is the ERP reference since step 3-1
    await until('Tally to stop on it', async () => (await job(poison.ref))?.errorCode === 'TALLY_STOPPED_ON_IT');
    expect((await job(poison.ref)).state === 'HELD' && holding(poison.ref).length === 0, 'held');
    await fake.admin_('restart', {});
    await until('its look-up, and a person', async () => (await job(poison.ref))?.state === 'DLQ');
    expect(asked('IMPORT_VOUCHERS').filter((r: any) => r.outcome === 'STOPPED').length === 1, 'sent once');
    await fake.admin_('stop-on', { what: [], saved: false });
    const next = addSale(readers, 'CTL', 6);
    // Held behind its series until a person has settled the number before it
    await person.actions.resolve('CTL', ADMIN, (await job(poison.ref)).id, 'Entered by hand');
    await synced(next.ref, 'the next document goes on');
    // A second stop inside half an hour, on a read this time
    await fake.admin_('stop-next-read', {});
    await fake.admin_('direct', { company: CTL, kind: 'CONTRA', number: 'D-2' });
    await until('the breaker', async () => !!(await conn()).breakerAt);
    await fake.admin_('restart', {});
    await until('Tally to be heard again', async () => (await conn()).tallyReachable, 30_000);
    const c = await conn();
    await person.requests.ask(db, c, { kind: 'EXPORT_VOUCHERS_BY_MASTERIDS', params: { ids: [holding(s1.ref)[0].masterId] }, reason: 'RECHECK', priority: 'LOOK_UP', inBudget: true });
    const waits = addSale(readers, 'CTL', 7);
    await until('a job waiting', async () => (await job(waits.ref))?.state === 'QUEUED');
    await sleep(2000);
    const at = await calls();
    const sent = asked().length;
    await sleep(12_000);
    const n = (await calls()) - at;
    console.log(`        ${n} calls in 12 s with the breaker on`);
    expect(n <= 20, `the connector does not loop (${n} calls in 12 s)`);
    expect(asked().length === sent && (await job(waits.ref)).state === 'QUEUED', 'nothing is sent or read');
    await person.admin.resume('CTL', ADMIN, (await conn()).id, 'Looked at Tally');
    expect(!(await conn('FS')).breakerAt, 'one resume is enough for both companies: it is one Tally');
    await synced(waits.ref, 'sending goes on after the resume');
  });

  await part('the night check with the real connector', async () => {
    // What a person left parked by the stop is resumed
    for (const cur of await db.tallyPullCursor.findMany({ where: { parkedAt: { not: null } } })) await person.admin.resumePull(cur.companyId, ADMIN, cur.id, 'Tally restarted');
    // 0.2.0 step 5-4: the read that stopped Tally marked its kind suspect, and none of it is sent until a person turns it back on
    const suspects = await db.tallyReadTemplate.findMany({ where: { suspect: true } });
    expect(suspects.length >= 1 && suspects.every((t: any) => /stopped/.test(t.suspectReason ?? '')), `the stopped read's kind is suspect (${suspects.map((t: any) => t.kind).join(', ')})`);
    for (const t of suspects) await person.admin.releaseReadTemplate('CTL', ADMIN, t.kind, 'Tally restarted');
    const run: any = await person.nightly.start('CTL', ADMIN);
    const done = await until('the night check', async () => { const r = await db.tallyNightlyRun.findUnique({ where: { id: run.runId } }); return r && r.state !== 'WAITING_FOR_TALLY' ? r : null; }, 120_000);
    expect(done?.state === 'DONE', `done (${done?.state} ${done?.failedReason ?? ''})`);
    expect((await diffs({ kind: 'DELETED' })).length === 0, 'nothing is called deleted');
    expect((await diffs({ kind: 'DIRECT', state: 'OPEN' })).length === 2, 'the entry of the stopped read is found too');
  });

  await part('a backup restored in Tally: sending stops, everything is listed, what is missing is sent again once', async () => {
    await fake.admin_('save-backup', { company: CTL });
    const lost = [8, 9].map((n) => addSale(readers, 'CTL', n));
    for (const s of lost) await synced(s.ref, `${s.docNo} in Tally`);
    await fake.admin_('restore-backup', { company: CTL });
    expect(lost.every((s) => holding(s.ref).length === 0), 'Tally lost them');
    // The second list below what is known says so; the connector sends an unmoved counter once a minute
    await until('the counter to be seen gone back', async () => (await conn()).epoch === 1, 150_000);
    expect((await conn()).heldCode === 'TALLY_WENT_BACK', 'held');
    const run = await until('everything to be listed', async () => db.tallyNightlyRun.findFirst({ where: { companyId: 'CTL', epoch: 1, state: { not: 'WAITING_FOR_TALLY' } } }), 120_000);
    expect(run?.state === 'DONE', `listed (${run?.state} ${run?.failedReason ?? ''})`);
    const missing = await diffs({ kind: 'DELETED', foundBy: 'RESTORE', state: 'OPEN' });
    expect(missing.length === 2 && lost.every((s) => missing.some((m: any) => m.docNo === s.docNo)), `the two sent since the backup (${missing.map((m: any) => m.docNo).join()})`);
    await person.admin.release('CTL', ADMIN, (await conn()).id, 'Looked at the list');
    for (const m of missing) await person.differences.resend('CTL', ADMIN, m.id);
    for (const s of lost) await synced(s.ref, `${s.docNo} in Tally again`);
    expect(lost.every((s) => holding(s.ref).length === 1), 'once each');
  });

  // 0.2.0 step 3-5 (D2-56): stop, restart, update and pause lose nothing, with this service as it runs and the real connector
  await part('3-5 a graceful stop mid-send (SIGTERM): the job in hand is finished and reported, nothing new is taken; restarted with the same data folder: no new enrolment, the same instance line, the queue in date order', async () => {
    const identity = readFileSync(join(dir, 'data', 'identity.json'), 'utf8');
    const enrolled = auth.enrolls;
    const before = (await conn())?.connectorInstance;
    const at = asked('IMPORT_VOUCHERS').length;
    await fake.admin_('delay-next-reply', { ms: 5000 });
    const s = addSale(readers, 'CTL', 10);
    await until('the import to reach Tally', () => asked('IMPORT_VOUCHERS').length > at);
    const stopping = connector!;
    const gone = exited(stopping);
    stopping.kill('SIGTERM');
    // Documents keep coming while it stops, oldest first
    const base = Date.now() - 30 * 60_000;
    const later = [11, 12, 13].map((n, i) => addSale(readers, 'CTL', n, { at: new Date(base + i * 60_000) }));
    await sleep(2000);
    expect(stopping.exitCode === null && stopping.signalCode === null, 'still waiting for Tally’s answer, never cut off');
    expect((await gone) === 0, 'it ended by itself once the job in hand was done');
    const j = await job(s.ref);
    expect(j?.state === 'SYNCED' && holding(s.ref).length === 1, `the job in hand was reported, read back and confirmed before it ended (${j?.state})`);
    expect(asked('IMPORT_VOUCHERS').length === at + 1 && later.every((x) => holding(x.ref).length === 0), 'nothing new was taken');
    await until('the three to wait in line', () => inLine(later));
    start();
    for (const x of later) await synced(x.ref, `${x.docNo} after the restart`);
    const ids = later.map((x) => holding(x.ref)[0]?.masterId ?? 0);
    expect(ids[0] > 0 && ids[0] < ids[1] && ids[1] < ids[2] && asked('IMPORT_VOUCHERS').length === at + 4, `sent in date order, once each (${ids.join()})`);
    expect(auth.enrolls === enrolled && readFileSync(join(dir, 'data', 'identity.json'), 'utf8') === identity, 'no new enrolment: the same key and identity');
    const c = await conn();
    expect(!!before && !!c?.connectorInstance && c.connectorInstance !== before && !/CONNECTOR_DUPLICATE/.test(output.join('')), 'a new process on the same instance line (previousInstanceId): taken over at once, never refused as a second copy');
  });

  await part('3-5 this service restarts while the connector holds a lease: within the lease the late report is taken; past it the job is looked up, never sent twice', async () => {
    let at = asked('IMPORT_VOUCHERS').length;
    await fake.admin_('delay-next-reply', { ms: 4000 });
    const a = addSale(readers, 'CTL', 14);
    await until('the import to reach Tally', () => asked('IMPORT_VOUCHERS').length > at);
    serviceGoes();
    await sleep(6000);
    expect(holding(a.ref).length === 1 && (await job(a.ref))?.state === 'SENDING', 'Tally has it; the service has not heard');
    serviceUp = true;
    await synced(a.ref, 'confirmed once the service is back', 'CREATE', 90_000);
    expect(asked('IMPORT_VOUCHERS').length === at + 1 && holding(a.ref).length === 1, 'within the lease: the late report taken, sent once');

    at = asked('IMPORT_VOUCHERS').length;
    await fake.admin_('delay-next-reply', { ms: 4000 });
    const b = addSale(readers, 'CTL', 15);
    await until('the import to reach Tally', () => asked('IMPORT_VOUCHERS').length > at);
    serviceGoes();
    // A restart longer than the lease: the new pod's sweep (every lease and scan runs it) puts the job back in line, outcome unknown
    await db.tallyJob.updateMany({ where: { ref: b.ref, state: 'SENDING' }, data: { leaseExpiresAt: new Date(Date.now() - 1000) } });
    await person.queue.expireLeases(db, new Date());
    const back = await job(b.ref);
    expect(back?.state === 'QUEUED' && back.outcomeUnknown === true, 'past the lease: back in line, to be looked up');
    await sleep(5000);
    serviceUp = true;
    await synced(b.ref, 'confirmed after a look-up', 'CREATE', 90_000);
    const tries = await db.tallyAttempt.findMany({ where: { jobId: back!.id }, orderBy: { at: 'asc' } });
    expect(asked('IMPORT_VOUCHERS').length === at + 1 && holding(b.ref).length === 1, 'never sent twice: one voucher');
    expect(tries.some((t: any) => t.step === 'LOOKUP'), `retaken by a look-up (${tries.map((t: any) => `${t.step}:${t.code ?? t.outcome}`).join(' ')})`);
  });

  await part('3-5 pause and resume per company, each with a reason: CTL paused takes nothing while FS carries on; resumed, CTL goes on in date order', async () => {
    await fake.admin_('seed-masters', { company: FS, masters: [...ledgers.map((name) => ({ type: 'LEDGER', name, parent: 'Sundry Debtors' })), { type: 'STOCKITEM', name: 'Sugar 1kg', parent: 'CHOICE' }] });
    await person.actions.pause('CTL', ADMIN, true, 'Month-end check in Tally');
    const base = Date.now() - 20 * 60_000;
    const ctl = [16, 17, 18].map((n, i) => addSale(readers, 'CTL', n, { at: new Date(base + i * 60_000) }));
    const fsSale = addSale(readers, 'FS', 1);
    const fsDone = await until('FS’s sale in its Tally', () => db.tallyJob.findFirst({ where: { ref: fsSale.ref, state: 'SYNCED' } }), 90_000);
    expect(!!fsDone && holding(fsSale.ref, FS).length === 1, 'FS carries on while CTL is paused');
    await until('CTL’s three to wait in line', () => inLine(ctl));
    await sleep(4000);
    expect(ctl.every((x) => holding(x.ref).length === 0) && (await inLine(ctl)), 'nothing of CTL was leased');
    await person.actions.pause('CTL', ADMIN, false, 'Checked in Tally, carry on');
    for (const x of ctl) await synced(x.ref, `${x.docNo} after the resume`);
    const ids = ctl.map((x) => holding(x.ref)[0]?.masterId ?? 0);
    expect(ids[0] > 0 && ids[0] < ids[1] && ids[1] < ids[2], `resumed in date order (${ids.join()})`);
    const audit = await db.tallyAuditLog.findMany({ where: { companyId: 'CTL', action: 'TALLY_PAUSED' }, orderBy: [{ createdAt: 'asc' }, { id: 'asc' }] });
    expect(audit.length === 2 && audit[0].detail.includes('Month-end check in Tally') && audit[1].detail.includes('Checked in Tally, carry on'), 'the pause and the resume audited with their reasons');
  });

  // 0.2.0 step 4-4: the opening-bills read at cut-over, with the real connector's fixed read template and its fake Tally's bills
  await part('4-4 the opening-bills read: asked by a person once, heavy and not made in office hours; let into the budget, the real connector reads it and the open bills are stored', async () => {
    await fake.admin_('opening-bills', { company: CTL, bills: [{ ledger: 'Hotel Sea Pearl', name: 'OB-RC-1', date: '2025-03-31', amount: -500 }, { ledger: 'Hotel Sea Pearl', name: 'OB-RC-PAID', amount: 0 }] });
    await until('the connector to name the read in its hello', async () => (await conn())?.connectorKinds.includes('EXPORT_OPEN_BILLS'), 30_000);
    const asked1: any = await person.openingBills.ask('CTL', ADMIN);
    const again: any = await person.openingBills.ask('CTL', ADMIN);
    expect(asked1.asked && !again.asked && again.run.id === asked1.run.id, 'asked once; asked again, the same run');
    // Office hours all day in this run: a heavy read outside the budget waits
    await sleep(5000);
    expect(asked('EXPORT_OPEN_BILLS').length === 0, 'not made in office hours');
    // As the end of office hours would: let into the budget by hand
    await db.tallyReadRequest.updateMany({ where: { kind: 'EXPORT_OPEN_BILLS', state: 'PENDING' }, data: { inBudget: true } });
    const run: any = await until('the opening bills to be read', async () => { const r = await db.tallyOpeningBillRun.findUnique({ where: { id: asked1.run.id } }); return r && r.state !== 'WAITING' ? r : null; }, 90_000);
    expect(run?.state === 'DONE', `read (${run?.state} ${run?.error ?? ''})`);
    const ob = await db.tallyOpeningBill.findFirst({ where: { companyId: 'CTL', name: 'OB-RC-1' } });
    expect(!!ob && ob.ledger === 'Hotel Sea Pearl' && Number(ob.closing) === -500 && ob.billDate?.toISOString().slice(0, 10) === '2025-03-31', `the opening bill as Tally holds it (${JSON.stringify(ob && [ob.ledger, Number(ob.closing)])})`);
    expect(!(await db.tallyOpeningBill.findFirst({ where: { companyId: 'CTL', name: 'OB-RC-PAID' } })), 'a bill with nothing left is not read');
    expect(asked('EXPORT_OPEN_BILLS').length === 1 && asked('EXPORT_OPEN_BILLS')[0].outcome === 'OK', 'Tally was asked once, read only');
  });

  // 0.2.0 step 4-4: a voucher typed in Tally and brought in, then changed and cancelled by the app in the direct-entry form, through the
  // real connector's allow list and its fake Tally (which answers as the local Tally did on 7 Dec 2026)
  await part('4-4 a voucher typed in Tally, brought in, altered and cancelled in the direct-entry form: found by its Tally id, never by a reference; one voucher, no reference given', async () => {
    const at = asked().length;
    const date = ist(new Date(Date.now() - 2 * 60 * 60 * 1000));
    const typed: any = await fake.admin_('direct', { company: CTL, kind: 'SALE', voucher: { voucherType: 'Sales (R) Retail', number: 'T-44', date, party: 'Hotel Sea Pearl', narration: 'Entered in Tally', stock: [], ledgers: [{ ledger: 'Hotel Sea Pearl', amount: -110.25, party: true, bills: [] }, { ledger: 'GST SALES', amount: 110.25, party: false, bills: [] }] } });
    await until('the entry typed in Tally to be read', async () => (await db.tallyVoucherLink.findFirst({ where: { companyId: 'CTL', masterId: BigInt(typed.masterId) } })) != null, 60_000);
    // Brought in: the owner's sale carries the Tally voucher it came from and keeps its number
    const s = addSale(readers, 'CTL', 44, { at: new Date(Date.now() - 2 * 60 * 60 * 1000) });
    Object.assign(readers.views.get('v_tally_sales')!.find((r) => r.doc_id === s.id)!, { doc_no: 'T-44', tally_master_id: typed.masterId, tally_brought_in_by: ADMIN.id });
    Object.assign(readers.views.get('v_tally_invoice_documents')!.find((r) => r.order_id === s.id)!, { doc_no: 'T-44' });
    const anchor: any = await until('the brought-in sale to be linked', async () => { const j = await job(s.ref); return j?.action === 'CREATE' ? j : null; }, 60_000);
    expect(anchor?.state === 'SYNCED' && anchor.broughtIn, `linked, never sent (${anchor?.state})`);
    const mine = () => fake.books.vouchers(CTL).filter((v: any) => !v.deleted && v.parsed.number === 'T-44');
    // The app's change: its invoice got an IRN
    Object.assign(readers.views.get('v_tally_invoice_documents')!.find((r) => r.order_id === s.id)!, { irn: 'IRN-44', ack_no: '44', einvoice_status: 'GENERATED', key: '|IRN-44|' });
    const altered: any = await until('the change to be read back', async () => { const j = await job(s.ref); return j?.action === 'ALTER' && ['SYNCED', 'DRIFT', 'DLQ', 'HELD'].includes(j.state) ? j : null; }, 90_000);
    const carries = (await db.tallyVoucherLink.findFirst({ where: { masterId: BigInt(typed.masterId) } }))?.irn === 'IRN-44';
    expect(altered?.state === 'SYNCED' || (altered?.state === 'DRIFT' && !carries), `sent in the direct-entry form and read back (${altered?.state} ${altered?.errorCode ?? ''} ${altered?.errorText ?? ''})`);
    expect(altered?.payloadXml.includes('TAGNAME="Voucher Number" TAGVALUE="T-44"') && !altered.payloadXml.includes('REMOTEID'), 'named by its number tag, with no reference');
    expect(mine().length === 1 && mine()[0].masterId === typed.masterId && !mine()[0].remoteId && mine()[0].alterId > typed.alterId, 'Tally’s own entry changed: one voucher, still with no reference');
    if (altered?.state === 'DRIFT') {
      const [d] = await diffs({ kind: 'EDITED', state: 'OPEN', jobRef: s.ref });
      if (d) await person.differences.accept('CTL', ADMIN, d.id, 'This Tally does not keep it');
    }
    // The cancellation, in the same form with its fields; done only when the read-back shows it cancelled
    readers.views.get('v_tally_sales')!.find((r) => r.doc_id === s.id)!.cancelled = true;
    await synced(s.ref, 'the cancellation', 'CANCEL', 90_000);
    expect(mine().length === 1 && mine()[0].cancelled, 'cancelled in Tally, the same voucher');
    const kinds = asked().slice(at).map((r: any) => `${r.kind}:${r.outcome}`);
    expect(!kinds.some((k: string) => k.startsWith('EXPORT_VOUCHER_BY_REMOTEID')) && kinds.filter((k: string) => k.startsWith('IMPORT_VOUCHERS')).length === 2 && !kinds.some((k: string) => k.endsWith(':REJECTED')), `never asked by a reference; two imports, none refused (${kinds.join(' ')})`);
  });

  // 0.2.0 step 5-5: the light reads, each through the real connector's fixed read template and its fake Tally
  await part('5-5 the light reads: a ledger made and renamed in Tally read by change number; the setup\'s names one by one; one ledger\'s balance; a stock journal read back by its voucher type', async () => {
    const LIGHT = ['EXPORT_MASTERS_ALTERED', 'EXPORT_MASTER_BY_NAME', 'EXPORT_LEDGER_BALANCE', 'EXPORT_VOUCHER_BY_TYPE'];
    await until('the connector to name the light reads in its hello', async () => { const c = await conn(); return !!c && LIGHT.every((k) => c.connectorKinds.includes(k)); }, 30_000);
    const at = asked().length;
    const named = (name: string) => db.tallyMasterName.findUnique({ where: { companyId_type_name: { companyId: 'CTL', type: 'LEDGER', name } } });
    // Masters by change number (EXPORT_MASTERS_ALTERED), type by type, when the counters say the master counter moved
    await fake.admin_('seed-masters', { company: CTL, masters: [{ type: 'LEDGER', name: 'ZZ Typed In Tally 55', parent: 'Sundry Creditors' }] });
    const made: any = await until('the ledger made in Tally to be read by change number', () => named('ZZ Typed In Tally 55'), 90_000);
    expect(!!made?.guid && made.parent === 'Sundry Creditors', `its name, group and Tally id (${made?.guid})`);
    await fake.admin_('rename', { company: CTL, from: 'ZZ Typed In Tally 55', to: 'ZZ Typed In Tally 55 B' });
    const renamed: any = await until('the rename to be read', async () => ((await named('ZZ Typed In Tally 55')) ? null : named('ZZ Typed In Tally 55 B')), 90_000);
    expect(!!renamed && renamed.guid === made?.guid, 'renamed in Tally: the old name gone, the new one with the same Tally id');
    // The setup's names, one EXPORT_MASTER_BY_NAME each
    const check: any = await person.setup.check('CTL', ADMIN);
    expect(check.asked.names > 0 && !check.asked.full, `the setup asked ${check.asked.names} names one by one, not the whole list`);
    await until('the setup\'s names to be read', async () => !(await person.requests.namesWaiting(db, (await conn())!)), 90_000);
    const byName = await db.tallyReadRequest.findMany({ where: { companyId: 'CTL', kind: 'EXPORT_MASTER_BY_NAME' } });
    expect(byName.length === check.asked.names && byName.every((r: any) => r.state === 'DONE' && !!r.stagedAt && !r.error), `each read and staged (${byName.map((r: any) => r.state).join()})`);
    // One ledger's balance (EXPORT_LEDGER_BALANCE): the customer owes on its opening bill and its sales on account, a debit
    const b: any = await person.ledgerBalances.ask('CTL', ADMIN, 'Hotel Sea Pearl');
    expect(b.asked, 'asked');
    const row: any = await until('the balance to be read', async () => { const r = await db.tallyLedgerBalance.findFirst({ where: { companyId: 'CTL', ledger: 'Hotel Sea Pearl' } }); return r?.readAt ? r : null; }, 90_000);
    expect(row?.found && row.closing != null && Number(row.closing) < 0, `found, a debit in Tally's sign (${row?.closing})`);
    // A stock journal (no party): its read-back by its voucher type's index, no MasterID filter
    const sd = tid('sd-rc-55');
    readers.set('v_tally_stock_docs', [{ company_id: 'CTL', doc_id: sd, doc_no: 'ADJ-RC-55', kind: 'ADJUSTMENT', source: 'MANUAL', reason: 'SHORT_FOUND', note: null, godown_id: tid('gdn-chk'), at: new Date(Date.now() - 60 * 60 * 1000), ready: true, key: '' }]);
    readers.set('v_analytics_stock_doc_lines', [{ line_id: tid('sd-rc-55-l'), doc_id: sd, item_id: tid('item-CTL'), qty: -1, tally_stock_item: null }]);
    readers.set('v_stock_doc_cost', [{ line_id: tid('sd-rc-55-l'), doc_id: sd, value: -12.5 }]);
    const stockRef = refOf('CTL', 'STOCK_DOC', sd);
    const stock: any = await synced(stockRef, 'the stock journal read back', 'CREATE', 90_000);
    if (!stock) {
      const j: any = await job(stockRef);
      console.log(`      the stock journal's job: ${JSON.stringify(j && { state: j.state, step: j.step, errorCode: j.errorCode, errorText: j.errorText, heldReason: j.heldReason, voucherType: j.voucherType, lookupBy: j.lookupBy })}`);
    }
    expect(stock?.party === null, 'no party');
    const kinds = asked().slice(at).map((r: any) => `${r.kind}:${r.outcome}`);
    const afterImport = kinds.slice(kinds.lastIndexOf('IMPORT_VOUCHERS:OK') + 1);
    expect(kinds.includes('EXPORT_MASTERS_ALTERED:OK') && !kinds.some((k: string) => k.startsWith('EXPORT_MASTERS:')), `masters by change number, never the whole list (${[...new Set(kinds)].join(' ')})`);
    expect(afterImport[0] === 'EXPORT_VOUCHER_BY_TYPE:OK' && !afterImport.some((k: string) => /BY_MASTERIDS?:/.test(k)), `read back by its type (${afterImport.join(' ')})`);
    expect(kinds.includes('EXPORT_LEDGER_BALANCE:OK') && kinds.includes('EXPORT_MASTER_BY_NAME:OK'), 'the balance and the names read by the real templates');
  });

  await part('over the whole run', async () => {
    const all = fake.books.vouchers(CTL).filter((v: any) => !v.deleted && v.remoteId);
    const refs = all.map((v: any) => v.remoteId);
    expect(new Set(refs).size === refs.length, 'no reference twice in Tally');
    expect((await db.tallyOwnChange.count({ where: { alterId: { gte: BigInt(700_000) } } })) === 0, 'no master’s change number is taken for a voucher’s');
    expect(asked().filter((r: any) => r.outcome === 'REJECTED').length === 0, 'nothing was refused by Tally');
    expect(!output.join('').includes('REFUSED_BY_CONNECTOR') && !/refused by the allow list/.test(output.join('')), 'the connector’s allow list refused nothing of ours');
    expect(!/VALIDATION_FAILED|HTTP 400|status":400/.test(output.join('')), 'this service refused no body of the connector’s');
  });

  await kill();
  await fake.stop();
  proxy.close();
  serviceGoes();
  auth.stop();
  redis.disconnect();
  if (failures.length) console.log(`\nthe connector’s last lines:\n${output.join('').split('\n').slice(-40).join('\n').slice(-6000)}`);
  console.log(`\n${passed} checks passed, ${failures.length} failed`);
  for (const f of failures) console.log(`  FAIL ${f}`);
  await dropDatabases().catch(() => undefined);
  process.exit(failures.length ? 1 : 0);
})().catch(async (err) => {
  console.error(err);
  await dropDatabases().catch(() => undefined);
  process.exit(1);
});
