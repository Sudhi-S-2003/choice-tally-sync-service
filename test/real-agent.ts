// npm run test:real-agent: the whole protocol with the real Tally agent (its own process, built from its own repository), its fake
// Tally, and this service as it runs (src/main.ts over HTTP, with its guards, validation, scan and timers) on PostgreSQL 18 and Redis.
// Played here: auth-staff-service's enrolment and token routes, the owners' views, and the person at the console (a second instance
// of the services on the same database). Nothing here reaches a real Tally.
//   SYNC_TEST_ADMIN_URL   an admin address of a throwaway PostgreSQL used for nothing else
//   TEST_REDIS            host:port of a throwaway Redis
//   AGENT_ROOT            the agent's repository (with its node_modules), read only
import { ChildProcess, execFileSync, spawn } from 'child_process';
import { createPublicKey, generateKeyPairSync, KeyObject, randomUUID } from 'crypto';
import { mkdirSync, writeFileSync } from 'fs';
import { createServer, Server } from 'http';
import * as jwt from 'jsonwebtoken';
import { join } from 'path';
import { clientOf, dropDatabases, makeDatabase, urlOf } from './db';
import { FakeReaders } from './fakes';
import { addSale, ADMIN, configOf, customer, DAY, ist, ownerViews, services } from './harness';

const AGENT_ROOT = process.env.AGENT_ROOT ?? join(__dirname, '..', '..', '..', 'choice-tally-connector');
const BUILT = '/tmp/choice-agent';
const PORT = 4988;
const AUTH_PORT = 4989;
const CLIENT_ID = 'ext_0123456789abcdef';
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

/** auth-staff-service's two routes the agent calls: enrolment with a one-time code, and tokens for a signed assertion. */
class AuthStub {
  key: KeyObject | null = null;
  kid = '';
  tokens = 0;
  private server?: Server;
  constructor(private readonly privatePem: string, private readonly tokenKid: string, private readonly onToken: () => Promise<void>) {}

  async start() {
    this.server = createServer((req, res) => {
      let body = '';
      req.on('data', (c) => (body += c));
      req.on('end', async () => {
        const send = (status: number, data: unknown) => {
          res.writeHead(status, { 'content-type': 'application/json' });
          res.end(JSON.stringify(data));
        };
        if (req.url === '/auth/external-clients/enroll') {
          const b = JSON.parse(body);
          if (b.clientId !== CLIENT_ID || b.enrollmentCode !== CODE) return send(403, { success: false, error: { code: 'BAD_CODE', message: 'no' } });
          this.key = createPublicKey({ key: b.publicKey, format: 'jwk' });
          this.kid = b.publicKey.kid;
          return send(200, { success: true, data: { clientId: CLIENT_ID, status: 'ACTIVE', permissions: ['tally_agent:jobs', 'tally_agent:upload', 'tally_agent:status'] } });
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
            { token_use: 'external', permissions: ['tally_agent:jobs', 'tally_agent:upload', 'tally_agent:status'], companies: ['CTL', 'FS'], client_type: 'TALLY_CONNECTOR' },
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
  console.log('building the agent from its repository');
  mkdirSync(BUILT, { recursive: true });
  execFileSync(process.execPath, [require.resolve('typescript/bin/tsc'), '-p', join(AGENT_ROOT, 'tsconfig.build.json'), '--outDir', BUILT, '--typeRoots', join(AGENT_ROOT, 'node_modules', '@types')], { stdio: 'inherit' });
  const MAIN = join(BUILT, 'src', 'main.js');
  const version = execFileSync(process.execPath, [MAIN, '--version']).toString().trim();
  // eslint-disable-next-line @typescript-eslint/no-require-imports
  const { FakeTallyServer } = require(join(BUILT, 'tools', 'fake-tally', 'server.js'));

  const name = await makeDatabase(`agent_${process.pid}`);
  const user = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const external = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const pem = (k: KeyObject, type: 'spki' | 'pkcs8') => (k.export({ type, format: 'pem' } as any) as string).replace(/\n/g, '\\n');
  const [redisHost, redisPort] = (process.env.TEST_REDIS ?? 'localhost:6379').split(':');
  Object.assign(process.env, {
    NODE_ENV: 'production', PORT: String(PORT), TALLY_DATABASE_URL: urlOf(name), TALLY_DATABASE_DIRECT_URL: urlOf(name), REDIS_HOST: redisHost, REDIS_PORT: redisPort, REDIS_KEY_ENV: 'test',
    JWT_PUBLIC_KEY: pem(user.publicKey, 'spki'), EXTERNAL_JWT_PUBLIC_KEY: pem(external.publicKey, 'spki'), COOKIE_SECRET: randomUUID() + randomUUID(), OUTBOX_RELAY_ENABLED: 'false',
    TALLY_SCAN_EVERY_MS: '2000', MIN_AGENT_VERSION: '1.1.0', TALLY_OFFICE_HOURS: '00:00-23:59', TRUST_PROXY_HOPS: '0', CORS_ALLOWED_ORIGINS: '', LOG_LEVEL: 'warn',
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
  const calls = async () => Number((await redis.get(REDIS_KEYS.agentRateLimit(CLIENT_ID))) ?? 0);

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
  await fake.admin_('closed-company', { hangs: false });
  // What the company has always held: a list that has some of the names is checked against for all of them
  const ledgers = ['Hotel Sea Pearl', 'GST SALES', 'CGST', 'SGST', 'IGST', 'ROUNDED OFF', 'Trade Discount', 'CARRIAGE OUTWARDS', 'HDFC BANK', 'CASH IN HAND - OFFICE', 'CASH TAKEN BY MD'];
  await fake.admin_('seed-masters', { company: CTL, masters: [...ledgers.map((name) => ({ type: 'LEDGER', name, parent: 'Sundry Debtors' })), { type: 'STOCKITEM', name: 'Sugar 1kg', parent: 'CHOICE' }] });
  const asked = (kind?: string) => fake.books.requests().filter((r: any) => (!kind || r.kind === kind) && r.kind !== 'LIST_COMPANIES');
  const holding = (ref: string) => fake.books.vouchers(CTL).filter((v: any) => !v.deleted && v.remoteId === ref);

  const dir = join('/tmp', `agent-${process.pid}`);
  mkdirSync(dir, { recursive: true });
  const configFile = join(dir, 'config.json');
  writeFileSync(configFile, JSON.stringify({
    serverBaseUrl: `http://127.0.0.1:${PORT}`, authBaseUrl: `http://127.0.0.1:${AUTH_PORT}`, tallyUrl: `http://127.0.0.1:${fake.port}`, companies: { CTL, FS }, dataDir: join(dir, 'data'), secretStore: 'auto', dpapiScope: 'CurrentUser',
    timeouts: { tallyMs: 20_000, serverMs: 10_000, longPollSeconds: 3, helloSeconds: 2, readsSeconds: 2, companyCacheSeconds: 1, tokenMinGapSeconds: 0 },
    gate: { restMs: 0, maxRestMs: 1000, slowListMs: 500, slowStartRequests: 0, slowStartRestMs: 0 }, log: { debug: false, bodies: false, stdout: true },
  }));
  const output: string[] = [];
  const node = (args: string[]): ChildProcess => {
    const child = spawn(process.execPath, [MAIN, ...args], { cwd: dir, stdio: ['pipe', 'pipe', 'pipe'] });
    child.stdout!.on('data', (d) => output.push(String(d)));
    child.stderr!.on('data', (d) => output.push(String(d)));
    return child;
  };
  const exited = (c: ChildProcess) => new Promise<number | null>((r) => (c.exitCode !== null ? r(c.exitCode) : c.once('exit', (code) => r(code))));
  let agent: ChildProcess | null = null;
  const start = () => (agent = node(['run', '--config', configFile]));
  const kill = async () => {
    if (!agent || agent.exitCode !== null) return;
    const done = exited(agent);
    agent.kill('SIGKILL');
    await done;
  };
  const job = (ref: string) => db.tallyJob.findFirst({ where: { ref, state: { not: 'SUPERSEDED' } }, orderBy: { seq: 'desc' } });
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

  await part(`enrolment, pairing, the first hello and counters (agent ${version})`, async () => {
    const enroll = node(['enroll', '--config', configFile, '--client-id', CLIENT_ID, '--code', CODE]);
    expect((await exited(enroll)) === 0 && !!auth.key, 'enrolled with the one-time code');
    for (const c of ['CTL', 'FS']) {
      await person.admin.create(c, ADMIN, { clientId: CLIENT_ID, mode: 'SIMULATED', syncStart: ist(new Date(Date.now() - DAY)) } as any);
      await db.tallyMapping.update({ where: { companyId: c }, data: { units: [{ name: 'Kg', decimals: 3 }], tenderBanks: { UPI: `bank-${c}`, BANK: `bank-${c}`, CARD: `bank-${c}`, CHEQUE: `bank-${c}` } } });
    }
    start();
    await until('a hello', async () => (await conn())?.lastHelloAt && (await conn())?.companyOpen);
    const c = await conn();
    expect(c.agentVersion === version && c.agentProduct === 'FAKE' && c.tallyReachable && c.companyOpen, 'the hello is taken: version, product, company open');
    await until('the counters', async () => (await conn())?.vchCounter != null && (await conn('FS'))?.vchCounter != null, 30_000);
    expect(Number((await conn()).vchCounter) === fake.books.changeCounters(CTL).altVchId, 'the counters are Tally’s');
    // The names and the types asked at pairing are read and uploaded
    await until('the names and types to be read', async () => (await db.tallyReadRequest.count({ where: { runId: null, state: { in: ['PENDING', 'LEASED'] } } })) === 0 && (await db.tallyReadRequest.count({ where: { runId: null, stagedAt: { not: null }, state: 'DONE' } })) >= 2, 60_000);
    expect((await db.tallyReadRequest.count({ where: { state: 'FAILED' } })) === 0, 'no read failed');
  });

  readers.add('v_tally_customers', customer('c-new', 'Hotel New Wave', new Date(), 'CTL'));
  const s1 = addSale(readers, 'CTL', 1);
  await part('push: a create with its masters, read back', async () => {
    await synced('LEDGER_CUSTOMER:c-new', 'the new ledger in Tally');
    await synced(s1.ref, 'the sale in Tally');
    expect(holding(s1.id).length === 1 && holding(s1.id)[0].parsed.number === s1.docNo, 'one voucher, our number, our reference');
    const j = await job(s1.ref);
    expect(Number(j.tallyMasterId) === holding(s1.id)[0].masterId, 'Tally’s id is kept');
    const kinds = asked().map((r: any) => r.kind);
    expect(kinds.filter((k: string) => k === 'IMPORT_MASTERS').length > 0 && kinds.indexOf('EXPORT_MASTER_BY_NAME') < kinds.indexOf('IMPORT_MASTERS'), 'each ledger and item was looked up before it was made');
    expect((await db.tallyJob.count({ where: { lane: 'MASTER', state: { not: 'SYNCED' } } })) === 0, 'and read back as it was sent');
    expect((await db.tallyVoucherLink.count({ where: { ref: s1.ref } })) === 1, 'linked');
  });

  await part('push: an alteration that adds the IRN only is compared, then sent', async () => {
    const before = holding(s1.id)[0].alterId;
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
    expect(kinds.indexOf('EXPORT_VOUCHER_BY_REMOTEID') >= 0 && kinds.indexOf('EXPORT_VOUCHER_BY_REMOTEID') < kinds.indexOf('IMPORT_VOUCHERS'), `looked up before it was sent (${kinds.join()})`);
    expect(holding(s1.id).length === 1 && holding(s1.id)[0].alterId > before, 'it was sent, and altered that voucher');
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
    expect(holding(s2.id).length === 1 && holding(s2.id)[0].cancelled, 'cancelled in Tally');
  });

  await part('the agent is killed between the send and the answer: looked up, never sent twice', async () => {
    const at = asked('IMPORT_VOUCHERS').length;
    await fake.admin_('delay-next-reply', { ms: 4000 });
    const s = addSale(readers, 'CTL', 3);
    await until('the import to reach Tally', () => asked('IMPORT_VOUCHERS').length > at);
    await kill();
    expect(holding(s.id).length === 1, 'Tally has it; nobody heard');
    start();
    await synced(s.ref, 'it to be confirmed after the restart', 'CREATE', 90_000);
    expect(holding(s.id).length === 1 && asked('IMPORT_VOUCHERS').length === at + 1, 'once in Tally, sent once');
  });

  await part('an empty answer (no reply): looked up, never sent twice', async () => {
    const at = asked('IMPORT_VOUCHERS').length;
    await fake.admin_('empty-next-reply', {});
    const s = addSale(readers, 'CTL', 4);
    await synced(s.ref, 'it to be confirmed', 'CREATE', 90_000);
    expect(holding(s.id).length === 1 && asked('IMPORT_VOUCHERS').length === at + 1, 'once in Tally, sent once');
  });

  await part('pull: an entry made only in Tally, and an edit of one of ours, by the counter and one window', async () => {
    const at = asked('EXPORT_ALTERED_WINDOW').length;
    const direct: any = await fake.admin_('direct', { company: CTL, kind: 'CONTRA', number: 'D-1' });
    await until('the entry made in Tally', async () => (await diffs({ kind: 'DIRECT', state: 'OPEN' })).length === 1);
    const [d] = await diffs({ kind: 'DIRECT' });
    expect(d?.number === direct.number, 'it is that entry');
    await fake.admin_('edit', { masterId: holding(s1.id)[0].masterId });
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
    const ids = [holding(s1.id)[0].masterId];
    const c = await conn();
    const r = await person.requests.ask(db, c, { kind: 'EXPORT_VOUCHERS_BY_MASTERIDS', params: { ids }, reason: 'RECHECK', priority: 'LOOK_UP', inBudget: true });
    await sleep(4000);
    const at = await calls();
    await sleep(12_000);
    const n = (await calls()) - at;
    console.log(`        ${n} calls in 12 s`);
    expect(n <= 20, `the agent does not loop (${n} calls in 12 s; hello and reads every 2 s, a poll every 3 s)`);
    expect((await db.tallyReadRequest.findUnique({ where: { id: r.id } })).attempts === 0, 'no try is counted');
    await fake.admin_('company-loaded', { company: CTL, loaded: true });
    await until('the read to be made', async () => (await db.tallyReadRequest.findUnique({ where: { id: r.id } })).stagedAt, 30_000);
    expect((await db.tallyReadRequest.findUnique({ where: { id: r.id } })).state === 'DONE', 'made');
  });

  const poison = addSale(readers, 'CTL', 5);
  await part('a poison voucher: Tally stops on it twice; sent once, never by itself again; the breaker stops everything until a person resumes', async () => {
    await fake.admin_('stop-on', { what: [poison.id], saved: false });
    await until('Tally to stop on it', async () => (await job(poison.ref))?.errorCode === 'TALLY_STOPPED_ON_IT');
    expect((await job(poison.ref)).state === 'HELD' && holding(poison.id).length === 0, 'held');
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
    await person.requests.ask(db, c, { kind: 'EXPORT_VOUCHERS_BY_MASTERIDS', params: { ids: [holding(s1.id)[0].masterId] }, reason: 'RECHECK', priority: 'LOOK_UP', inBudget: true });
    const waits = addSale(readers, 'CTL', 7);
    await until('a job waiting', async () => (await job(waits.ref))?.state === 'QUEUED');
    await sleep(2000);
    const at = await calls();
    const sent = asked().length;
    await sleep(12_000);
    const n = (await calls()) - at;
    console.log(`        ${n} calls in 12 s with the breaker on`);
    expect(n <= 20, `the agent does not loop (${n} calls in 12 s)`);
    expect(asked().length === sent && (await job(waits.ref)).state === 'QUEUED', 'nothing is sent or read');
    await person.admin.resume('CTL', ADMIN, (await conn()).id, 'Looked at Tally');
    expect(!(await conn('FS')).breakerAt, 'one resume is enough for both companies: it is one Tally');
    await synced(waits.ref, 'sending goes on after the resume');
  });

  await part('the night check with the real agent', async () => {
    // What a person left parked by the stop is resumed
    for (const cur of await db.tallyPullCursor.findMany({ where: { parkedAt: { not: null } } })) await person.admin.resumePull(cur.companyId, ADMIN, cur.id);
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
    expect(lost.every((s) => holding(s.id).length === 0), 'Tally lost them');
    // The second list below what is known says so; the agent sends an unmoved counter once a minute
    await until('the counter to be seen gone back', async () => (await conn()).epoch === 1, 150_000);
    expect((await conn()).heldCode === 'TALLY_WENT_BACK', 'held');
    const run = await until('everything to be listed', async () => db.tallyNightlyRun.findFirst({ where: { companyId: 'CTL', epoch: 1, state: { not: 'WAITING_FOR_TALLY' } } }), 120_000);
    expect(run?.state === 'DONE', `listed (${run?.state} ${run?.failedReason ?? ''})`);
    const missing = await diffs({ kind: 'DELETED', foundBy: 'RESTORE', state: 'OPEN' });
    expect(missing.length === 2 && lost.every((s) => missing.some((m: any) => m.docNo === s.docNo)), `the two sent since the backup (${missing.map((m: any) => m.docNo).join()})`);
    await person.admin.release('CTL', ADMIN, (await conn()).id, 'Looked at the list');
    for (const m of missing) await person.differences.resend('CTL', ADMIN, m.id);
    for (const s of lost) await synced(s.ref, `${s.docNo} in Tally again`);
    expect(lost.every((s) => holding(s.id).length === 1), 'once each');
  });

  await part('over the whole run', async () => {
    const all = fake.books.vouchers(CTL).filter((v: any) => !v.deleted && v.remoteId);
    const refs = all.map((v: any) => v.remoteId);
    expect(new Set(refs).size === refs.length, 'no reference twice in Tally');
    expect((await db.tallyOwnChange.count({ where: { alterId: { gte: BigInt(700_000) } } })) === 0, 'no master’s change number is taken for a voucher’s');
    expect(asked().filter((r: any) => r.outcome === 'REJECTED').length === 0, 'nothing was refused by Tally');
    expect(!output.join('').includes('REFUSED_BY_AGENT') && !/refused by the allow list/.test(output.join('')), 'the agent’s allow list refused nothing of ours');
    expect(!/VALIDATION_FAILED|HTTP 400|status":400/.test(output.join('')), 'this service refused no body of the agent’s');
  });

  await kill();
  await fake.stop();
  auth.stop();
  redis.disconnect();
  if (failures.length) console.log(`\nthe agent’s last lines:\n${output.join('').split('\n').slice(-40).join('\n').slice(-6000)}`);
  console.log(`\n${passed} checks passed, ${failures.length} failed`);
  for (const f of failures) console.log(`  FAIL ${f}`);
  await dropDatabases().catch(() => undefined);
  process.exit(failures.length ? 1 : 0);
})().catch(async (err) => {
  console.error(err);
  await dropDatabases().catch(() => undefined);
  process.exit(1);
});
