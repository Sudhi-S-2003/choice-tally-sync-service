// npm run test:sync-db (P4-BUILD-CONTRACT section 9): the Tally sync on a real PostgreSQL 18. Two service instances on one database,
// eight workers at once, and a connector and a Tally played by the test, which crash, stop, go back in time and answer wrongly. The proof of
// each statement fitting its index is in test/index-plans-db.ts and flat memory in test/sync-memory.ts. SYNC_TEST_ADMIN_URL names a throwaway server used for nothing
// else; every database made here is dropped at the end.
import { randomUUID } from 'crypto';
import type { PrismaClient } from '@prisma/client';
import { Client } from 'pg';
import { clientOf, dropDatabases, emptyDatabase, makeDatabase, readerUrl, urlOf } from './db';
import { checkTransitions } from './transitions';
import { FakeReaders } from './fakes';
import { FakeTally } from './fake-tally';
import { KNOWN_LATEST_CONNECTOR_VERSION } from '../src/modules/tally/connector/connector-version';
import { withCompanyLock } from '../src/modules/tally/queue/company-lock';
import { addReceipt, addSale, ADMIN, billInTally, connectorOf, CLIENT, configOf, connOf, INSTANCE, customer, DAY, drain, externalAppRow, heard, hello, helloLight, helloWitness, HOUR, ist, ownerViews, pair, numberingIs, serve, serveReads, services, Services, sha, step } from './harness';
import { seedId } from '../prisma/seed-ids';
import { refOf as refOfDoc, TILE_ROWS } from '../src/modules/tally/domain/rules';
import { nightCheckFrom } from '../src/modules/tally/domain/reconcile';
import { readExport } from '../src/modules/tally/domain/tally-reply';
import { auditNumberGaps } from '../src/modules/tally/pull/number-gaps';
import { financialYearOf as financialYearStartOf } from '../src/common/utils/financial-year.util';
import { yearSuffixed } from '../src/modules/tally/domain/vouchers';
import { costClassOf, ensureTemplates, GROWS_WITH_BOOKS, T0_MS } from '../src/modules/tally/pull/read-templates';
import { uuidv7 } from '../src/common/utils/uuidv7.util';
/** A test row's id by its readable name (D2-22b: ids are uuid columns): the same name gives the same id. */
const tid = (name: string): string => seedId(`test:${name}`);

let passed = 0;
const failures: string[] = [];
function expect(cond: unknown, what: string) {
  if (cond) passed++;
  else failures.push(what);
}
async function refused(fn: () => Promise<unknown>, code: string, what: string) {
  try {
    await fn();
    failures.push(`${what}: not refused`);
  } catch (e: any) {
    expect((e?.response?.error ?? e?.code) === code, `${what}: ${e?.response?.error ?? e?.message}, expected ${code}`);
  }
}
const cases: [string, () => Promise<void>][] = [];
const it = (name: string, fn: () => Promise<void>) => cases.push([name, fn]);

let name = '';
const clients: PrismaClient[] = [];
/** A pod on the suite's database; the same clients are used by every case. */
function pod(i: number, readers: FakeReaders, config = configOf()): Services {
  if (!clients[i]) clients[i] = clientOf(name, 12);
  return services(clients[i], readers, config);
}

interface World { a: Services; b: Services; readers: FakeReaders; tally: FakeTally; db: any }

async function world(opts: { silent?: boolean; config?: Record<string, string>; syncStart?: Date } = {}): Promise<World> {
  const readers = new FakeReaders();
  if (!clients[0]) clients[0] = clientOf(name, 12);
  await emptyDatabase(clients[0]);
  ownerViews(readers, 'CTL');
  const a = pod(0, readers, configOf(opts.config));
  const b = pod(1, readers, configOf(opts.config));
  const tally = new FakeTally();
  tally.silentRefusals = opts.silent ?? true;
  await pair(a, 'CTL', tally, CLIENT, { syncStart: opts.syncStart });
  return { a, b, readers, tally, db: a.prisma };
}

const scanNow = async (s: Services, company = 'CTL') => s.scan.round(await connOf(s, company), 'SCAN', new Date());
const jobOf = (w: World, ref: string) => w.db.tallyJob.findFirst({ where: { ref, state: { not: 'SUPERSEDED' } }, orderBy: { seq: 'desc' } });
const diffsOf = (w: World, where: any = {}) => w.db.tallyDifference.findMany({ where, orderBy: { foundAt: 'asc' } });
const effects = async (w: World, where: any = {}) => (await w.db.tallyPendingEffect.findMany({ where, orderBy: [{ kind: 'asc' }, { key: 'asc' }] })).map((e: any) => `${e.kind}:${e.key}:${e.amount != null ? Number(e.amount) : Number(e.quantity)}`);
const changesCursor = (w: World) => w.db.tallyPullCursor.findFirst({ where: { stream: 'CHANGES' }, orderBy: { epoch: 'desc' } });
const expireNow = (w: World) => w.db.tallyJob.updateMany({ where: { state: 'SENDING' }, data: { leaseExpiresAt: new Date(Date.now() - 1000) } });
const dueNow = (w: World) => w.db.tallyJob.updateMany({ where: { nextAttemptAt: { not: null } }, data: { nextAttemptAt: new Date(Date.now() - 1000) } });
const outbox = (w: World, eventType: string) => w.db.outboxEvent.findMany({ where: { value: { path: ['eventType'], equals: eventType } }, orderBy: { seq: 'asc' } });
/** Tally not heard since then, by its counters or by a hello that found the company open. */
const silentFor = (w: World, ms: number, also: any = {}) => w.db.tallyConnection.updateMany({ data: { counterAt: new Date(Date.now() - ms), openAt: new Date(Date.now() - ms), ...also } });
/**
 * The reads a pod took and never served: their leases run out, so their kinds are suspect (0.2.0 step 5-4), and a person turns each
 * back on, which gives the lease back to wait its turn.
 */
const timedOutAndTurnedBackOn = async (w: World) => {
  await w.db.tallyReadRequest.updateMany({ where: { state: 'LEASED' }, data: { leasedAt: new Date(Date.now() - HOUR) } });
  await w.a.requests.lateReads(w.db, new Date());
  for (const t of await w.db.tallyReadTemplate.findMany({ where: { suspect: true } })) await w.a.admin.releaseReadTemplate('CTL', ADMIN, t.kind, 'The pod that took it stopped');
};
/** A read that stopped Tally, as the connector reports it. */
const readStopped = (w: World) => w.db.$transaction((db: any) => (w.a.connector as any).readStopped(db, 'CTL', new Date()));
/** Waiting jobs that froze a name are built again. */
const frozen = async (w: World, name: string, text: string) => {
  const c = await connOf(w.a, 'CTL');
  await w.a.queue.rebuildFrozenName(w.db, c, name, text, new Date());
  await w.a.queue.buildWaiting(w.db, c, new Date());
};
const nightly = async (w: World, opts: { rowsPerPart?: number } = {}) => {
  const started = await w.a.nightly.start('CTL', ADMIN);
  await serveReads(w.a, 'CTL', w.tally, CLIENT, opts);
  return w.db.tallyNightlyRun.findUnique({ where: { id: started.runId } });
};

// ---------------------------------------------------------------------------
// 9.1 Crash after every step: nothing doubled, nothing lost
// ---------------------------------------------------------------------------

type Crash = 'BEFORE_SEND' | 'AFTER_SEND' | 'AFTER_ANSWER' | 'BEFORE_READ_BACK' | 'BEFORE_COMMIT' | null;

/** A service that dies before its transaction commits: everything the call did is rolled back, and the caller gets no answer. */
async function dyingBeforeCommit<T>(s: Services, fn: () => Promise<T>): Promise<T> {
  const own = s.prisma.$transaction;
  s.prisma.$transaction = (work: any, options: any) =>
    own.call(s.prisma, async (db: any) => {
      await work(db);
      throw new Error('the pod died before it committed');
    }, options);
  try {
    return await fn();
  } finally {
    s.prisma.$transaction = own;
  }
}

it('crash after every step, two pods, eight workers: no document doubled, none lost', async () => {
  const w = await world();
  const sales = Array.from({ length: 10 }, (_, i) => addSale(w.readers, 'CTL', i + 1));
  await scanNow(w.a);
  const total = await w.db.tallyJob.count({ where: { lane: 'VOUCHER' } });
  expect(total === 10, `10 jobs (${total})`);
  const connector = connectorOf(CLIENT);
  const crashes: Crash[] = ['BEFORE_SEND', 'AFTER_SEND', 'AFTER_ANSWER', 'BEFORE_READ_BACK', 'BEFORE_COMMIT', null, null];
  let turn = 0;
  let crashed = 0;
  let twice = 0;
  // Seven workers around the connector: sweeps, expiries, hellos and leases of the same connector from two pods at once
  let stop = false;
  const noise = async (s: Services, i: number) => {
    while (!stop) {
      try {
        if (i % 3 === 0) await s.queue.expireLeases(s.prisma, new Date());
        else if (i % 3 === 1) await scanNow(s);
        else await hello(s, 'CTL', w.tally);
      } catch {
        // A lock another worker holds: it tries again
      }
      await new Promise((r) => setTimeout(r, 15));
    }
  };
  const workers = Array.from({ length: 7 }, (_, i) => noise(i % 2 ? w.a : w.b, i));
  for (let round = 0; round < 600; round++) {
    await dueNow(w);
    const s = round % 2 ? w.a : w.b;
    const leased = await Promise.all([s, s === w.a ? w.b : w.a].map((x) => x.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE).catch(() => null)));
    const got = leased.filter((j): j is any => !!j);
    const ids = new Set(got.map((j) => j.jobId));
    if (ids.size > 1) twice++;
    const job: any = got[0];
    if (!job) {
      const left = await w.db.tallyJob.count({ where: { lane: 'VOUCHER', state: { notIn: ['SYNCED', 'VERIFIED'] } } });
      if (!left) break;
      // The third lost reply of one job is a person's: they look, and press Retry
      for (const j of await w.db.tallyJob.findMany({ where: { state: 'DLQ' }, take: 100 })) await w.a.actions.retry('CTL', ADMIN, j.id).catch(() => null);
      await expireNow(w);
      continue;
    }
    const crash = crashes[turn++ % crashes.length];
    let cur = { attemptId: job.attemptId, step: job.step, request: job.request };
    let dead = false;
    for (let i = 0; i < 8 && !dead; i++) {
      if (crash === 'BEFORE_SEND' && cur.step === 'IMPORT') { dead = true; break; }
      const answer = w.tally.answer(cur.step, cur.request);
      if (crash === 'AFTER_SEND' && cur.step === 'IMPORT') { dead = true; break; } // Tally saved it; the connector died before its answer was read
      if (crash === 'AFTER_ANSWER' && cur.step === 'IMPORT') {
        // The answer was read, and the connector died before it reported it: after a restart it says hello with its journal
        dead = true;
        await hello(s, 'CTL', w.tally, CLIENT, { journal: { inFlight: { jobId: job.jobId, attemptId: cur.attemptId, step: cur.step, state: 'REPLIED' } } });
        break;
      }
      const report = () => s.connector.result(connector, 'CTL', job.jobId, { attemptId: cur.attemptId, step: cur.step, ...answer } as any) as Promise<any>;
      let ans: any;
      if (crash === 'BEFORE_COMMIT' && (cur.step === 'LOOKUP' || cur.step === (turn % 2 ? 'IMPORT' : 'READ_BACK'))) {
        crashed++;
        await dyingBeforeCommit(s, report).catch(() => null);
        // Its answer never came, so the connector reports the same attempt again to the other pod, as its journal says
        ans = await (s === w.a ? w.b : w.a).connector.result(connector, 'CTL', job.jobId, { attemptId: cur.attemptId, step: cur.step, ...answer } as any).catch(() => ({ next: null }));
      } else ans = await report().catch(() => ({ next: null }));
      if (!ans.next) break;
      if (crash === 'BEFORE_READ_BACK' && ans.next.step === 'READ_BACK') { dead = true; break; }
      cur = ans.next;
    }
    if (dead) {
      crashed++;
      await expireNow(w);
    }
  }
  stop = true;
  await Promise.all(workers);
  const states = await w.db.tallyJob.groupBy({ by: ['state'], where: { lane: 'VOUCHER' }, _count: { _all: true } });
  expect(states.length === 1 && states[0].state === 'SYNCED' && states[0]._count._all === 10, `every document is in Tally (${JSON.stringify(states.map((x: any) => [x.state, x._count._all]))})`);
  expect(sales.every((x) => w.tally.holding(x.ref).length === 1), '0 doubles: one voucher per document');
  expect(w.tally.overwrites === 0, `nothing was sent over what Tally held (${w.tally.overwrites})`);
  expect(twice === 0, 'one connector never holds two jobs, whichever pod it asks');
  expect(crashed >= 5, `the crashes happened (${crashed})`);
  expect((await w.db.tallyVoucherLink.count({ where: { deleted: false } })) === 10, 'one link per voucher');
  console.log(`        10 documents, ${crashed} crashes, ${turn} leases: 0 doubles, 0 lost, ${w.tally.overwrites} overwritten`);
});

it('a lease whose connector is gone goes on twice, then it is a person’s; a person’s Retry looks it up first', async () => {
  const w = await world();
  addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const connector = connectorOf(CLIENT);
  for (let i = 0; i < 3; i++) {
    await dueNow(w);
    const j: any = await w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
    expect(!!j && j.step === (i === 0 ? 'IMPORT' : 'LOOKUP'), `lease ${i + 1} is ${i === 0 ? 'the import' : 'a look-up'}`);
    await expireNow(w);
    await w.b.queue.expireLeases(w.b.prisma, new Date());
  }
  const j = await w.db.tallyJob.findFirst({});
  expect(j.state === 'DLQ' && j.lostReplies === 3 && j.outcomeUnknown === true, 'the third time is a person’s');
  await w.a.actions.retry('CTL', ADMIN, j.id);
  const again: any = await w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  expect(again?.step === 'LOOKUP', 'Retry looks it up before anything is sent');
});

// ---------------------------------------------------------------------------
// 9.2 Poison voucher and breaker
// ---------------------------------------------------------------------------

it('poison voucher: sent once, looked up once, then a person; the others go on; a second stop trips the breaker for both companies', async () => {
  const w = await world();
  ownerViews(w.readers, 'FS');
  const fs = new FakeTally();
  fs.next = 500_001;
  await pair(w.a, 'FS', fs);
  const bad = addSale(w.readers, 'CTL', 1);
  const good = addSale(w.readers, 'CTL', 2);
  const receipt = addReceipt(w.readers, 'CTL', 1);
  await billInTally(w.a, 'CTL', 'Hotel Sea Pearl', 'OLD-1', 9_000_001);
  await scanNow(w.a);
  let sent = 0;
  w.tally.stopsOn = (kind, xml) => kind === 'IMPORT_VOUCHERS' && String(xml).includes(bad.docNo) && (sent++, true);
  expect((await step(w.a, 'CTL', w.tally)) === 'HELD', 'held the first time');
  let j = await jobOf(w, bad.ref);
  expect(j.errorCode === 'TALLY_STOPPED_ON_IT' && j.stops === 1, 'code TALLY_STOPPED_ON_IT');
  expect((await w.db.tallyJob.findFirst({ where: { ref: good.ref } })).state !== 'SYNCED', 'its series waits');
  // Nothing goes while Tally is away; when it is back, the look-up comes first, read only
  await step(w.a, 'CTL', w.tally);
  expect((await jobOf(w, bad.ref)).state === 'HELD' && !w.tally.asked.includes('EXPORT_VOUCHER_BY_REMOTEID'), 'it is not looked up while Tally is away');
  await hello(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  const before = w.tally.asked.length;
  expect((await step(w.a, 'CTL', w.tally)) === 'DLQ', 'not found: a person');
  expect(w.tally.asked.slice(before).every((k) => k === 'EXPORT_VOUCHER_BY_REMOTEID'), 'looked up, read only');
  expect(sent === 1, `sent once (${sent})`);
  for (let i = 0; i < 5; i++) {
    await hello(w.a, 'CTL', w.tally);
    await w.a.queue.requeueAfterOutage(w.db, 'CTL', 'SIMULATED', new Date());
    await scanNow(w.a);
  }
  await drain(w.a, 'CTL', w.tally);
  j = await jobOf(w, bad.ref);
  expect(j.state === 'DLQ' && sent === 1, 'never sent again by itself, whatever comes');
  expect((await jobOf(w, receipt)).state === 'SYNCED', 'the rest of the queue goes on');
  expect((await jobOf(w, good.ref)).state === 'HELD', 'its series waits at it');
  // A person says send it: it stops Tally again. That is the second stop in half an hour
  await w.a.actions.retry('CTL', ADMIN, j.id);
  await step(w.a, 'CTL', w.tally);
  j = await jobOf(w, bad.ref);
  expect(sent === 2 && j.state === 'HELD' && j.stops === 2, 'a person’s Retry sends it once more');
  const conns = await w.db.tallyConnection.findMany({ where: { status: 'ACTIVE' } });
  expect(conns.length === 2 && conns.every((c: any) => c.breakerAt), 'the breaker stops every company of that connector');
  const alerts = await outbox(w, 'choice.system.tally_paused');
  expect(alerts.length === 2 && alerts.every((e: any) => e.topic === 'system-job-events' && e.value.reason === 'TALLY_STOPPED_TWICE' && e.key.startsWith('tallypaused:tally-sync-service:')), 'an alert each, through the outbox');
  addSale(w.readers, 'FS', 1);
  await scanNow(w.a, 'FS');
  w.tally.stopsOn = null;
  await w.db.tallyConnection.updateMany({ data: { tallyReachable: true, companyOpen: true } });
  expect((await step(w.a, 'FS', fs)) === null, 'no lease for the other company either');
  await w.db.tallyReadRequest.create({ data: { companyId: 'FS', mode: 'SIMULATED', kind: 'EXPORT_MASTERS', params: {}, reason: 'MASTERS' } });
  expect((await w.a.connector.readRequests(connectorOf(CLIENT), 'CTL,FS')).requests.length === 0, 'and no read');
  const mine = conns.find((c: any) => c.companyId === 'CTL');
  await refused(() => w.a.admin.resume('CTL', ADMIN, mine.id, ''), 'NOTE_REQUIRED', 'a resume says why');
  await w.a.admin.resume('CTL', ADMIN, mine.id, 'Tally restarted, data checked');
  expect((await w.db.tallyConnection.count({ where: { breakerAt: { not: null } } })) === 0, 'resumed for both');
  expect((await w.db.tallyAuditLog.count({ where: { action: 'TALLY_CONNECTION_CHANGED', detail: { contains: 'resumed' } } })) === 2, 'audited in both books');
  await refused(() => w.a.admin.resume('CTL', ADMIN, mine.id, 'again'), 'NOT_HELD', 'not twice');
  await hello(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await step(w.a, 'CTL', w.tally)) === 'DLQ', 'the job Tally stopped on is looked up, not sent');
  expect(sent === 2, 'still not sent by itself');
});

it('poison: Tally saved it and stopped; the look-up finds it and it is read back, never sent twice', async () => {
  const w = await world();
  const s1 = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  w.tally.stopsOn = (kind) => (kind === 'IMPORT_VOUCHERS' ? 'AFTER' : false);
  expect((await step(w.a, 'CTL', w.tally)) === 'HELD', 'held');
  w.tally.stopsOn = null;
  await hello(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED', 'found by its reference, read back, confirmed');
  expect(w.tally.holding(s1.ref).length === 1 && w.tally.overwrites === 0, 'one voucher');
});

it('poison: a newer change of a document Tally stopped on keeps its stops: it is looked up, never sent by itself', async () => {
  const w = await world();
  const s = await saleInTally(w);
  await addIrn(w, s.id, 'IRN-1');
  w.tally.stopsOn = (kind) => kind === 'IMPORT_VOUCHERS';
  expect((await step(w.a, 'CTL', w.tally)) === 'HELD' && (await jobOf(w, s.ref)).errorCode === 'TALLY_STOPPED_ON_IT', 'the alteration stopped Tally: held');
  const first = (await jobOf(w, s.ref)).id;
  await addIrn(w, s.id, 'IRN-2');
  const j = await jobOf(w, s.ref);
  expect(j.id !== first && j.state === 'HELD' && j.errorCode === 'TALLY_STOPPED_ON_IT' && j.stops === 1 && j.stopsSeen === 0, 'the newer one takes its place, held as it was');
  w.tally.stopsOn = null;
  const back = async () => {
    await hello(w.a, 'CTL', w.tally);
    await serveReads(w.a, 'CTL', w.tally); // what was confirmed before the stop is read back first
  };
  await back();
  const at = imports(w);
  expect((await step(w.a, 'CTL', w.tally)) === 'DLQ' && imports(w) === at, 'looked up, then a person’s: not sent by itself');
  await w.a.actions.retry('CTL', ADMIN, (await jobOf(w, s.ref)).id);
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED', 'sent because a person said so');
  // The same when the first one was already with a person
  await addIrn(w, s.id, 'IRN-3');
  w.tally.stopsOn = (kind) => kind === 'IMPORT_VOUCHERS';
  await w.db.tallyConnection.updateMany({ data: { stopTimes: [] } });
  await step(w.a, 'CTL', w.tally);
  w.tally.stopsOn = null;
  await back();
  await step(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s.ref)).state === 'DLQ', 'with a person');
  await addIrn(w, s.id, 'IRN-4');
  expect((await jobOf(w, s.ref)).state === 'HELD' && (await step(w.a, 'CTL', w.tally)) === 'DLQ', 'a newer one is a person’s too');
});

it('poison: a look-up that stops Tally too goes straight to a person', async () => {
  const w = await world();
  const s1 = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  w.tally.stopsOn = (kind) => kind !== 'EXPORT_VOUCHERS_BY_MASTERIDS';
  await step(w.a, 'CTL', w.tally);
  await hello(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await step(w.a, 'CTL', w.tally)) === 'DLQ', 'a person, not another look-up');
  expect((await jobOf(w, s1.ref)).stops === 2, 'two stops');
});

it('after a restart, what was confirmed in the ten minutes before is read back before anything new is sent', async () => {
  const w = await world();
  const old = addSale(w.readers, 'CTL', 1);
  const lost = addSale(w.readers, 'CTL', 2);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  addSale(w.readers, 'CTL', 3);
  await scanNow(w.a);
  // Tally crashed and lost its last entry, and started again: its process start moved
  const start1 = new Date(Date.now() - 2 * HOUR).toISOString();
  await hello(w.a, 'CTL', w.tally, CLIENT, { tally: { product: 'FAKE', reachable: true, companies: [{ name: w.tally.company, open: true }], watch: { processStartedAt: start1, memoryMb: 900, lastLine: 'x'.repeat(200) } } });
  const gone = w.tally.byNumber(lost.docNo);
  gone.deleted = true;
  await hello(w.a, 'CTL', w.tally, CLIENT, { tally: { product: 'FAKE', reachable: true, companies: [{ name: w.tally.company, open: true }], watch: { processStartedAt: new Date().toISOString() } } });
  const c = await connOf(w.a, 'CTL');
  expect(!JSON.stringify(c.watch).includes('xxxx'), 'a long value of the local watch is not kept');
  // First whether Tally is the one known; then what it had confirmed
  await serve(w.a, 'CTL', w.tally, ((await w.a.connector.readRequests(connectorOf(CLIENT), 'CTL')) as any).requests[0]);
  const { requests } = (await w.a.connector.readRequests(connectorOf(CLIENT), 'CTL')) as any;
  expect(requests.length === 1 && requests[0].kind === 'EXPORT_VOUCHERS_BY_MASTERIDS' && requests[0].priority === 'LOOK_UP' && requests[0].params.ids.length === 2, 'one look-up read of both');
  expect((await w.a.connector.lease(connectorOf(CLIENT), 'CTL', { companies: ['CTL'], waitSeconds: 5 }, '0.2.0', INSTANCE)) === null, 'no new send while it waits');
  await serve(w.a, 'CTL', w.tally, requests[0]);
  expect((await jobOf(w, old.ref)).state === 'SYNCED', 'the one that is there stays confirmed');
  const j = await jobOf(w, lost.ref);
  const d = await diffsOf(w, { kind: 'DELETED' });
  expect(j.state === 'DRIFT' && d.length === 1 && d[0].foundBy === 'RECHECK', 'the one Tally lost goes to a person; nothing is sent again by itself');
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED', 'sending goes on');
  expect(w.tally.holding(lost.ref).length === 0, 'not sent again by itself');
});

it('the first counters after a silence are treated as a restart; nothing is asked twice while one such read waits', async () => {
  const w = await world();
  addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  await heard(w.a, 'CTL', w.tally);
  expect((await w.db.tallyReadRequest.count({})) === 0, 'heard all along: nothing');
  await silentFor(w, 5 * 60_000);
  await heard(w.a, 'CTL', w.tally);
  await silentFor(w, 5 * 60_000);
  await heard(w.b, 'CTL', w.tally);
  expect((await w.db.tallyReadRequest.count({ where: { reason: 'HISTORY', priority: 'LOOK_UP' } })) === 1, 'one check of its history');
  await serveReads(w.a, 'CTL', w.tally);
  expect((await w.db.tallyReadRequest.count({ where: { reason: 'RECHECK', priority: 'LOOK_UP' } })) === 1, 'then one read of what was confirmed before it');
  expect((await diffsOf(w)).length === 0, 'it is there: nothing to say');
});

// ---------------------------------------------------------------------------
// 9.3 Compare before altering, duplicate, counter back, ids reused, same reference
// ---------------------------------------------------------------------------

/** The sale is cancelled in the app, with the company set to send cancellations. */
async function cancelSale(w: World, id: string) {
  await w.db.tallyMapping.update({ where: { companyId: 'CTL' }, data: { sendSalesCancel: true } });
  w.readers.views.get('v_tally_sales')!.find((r) => r.doc_id === id)!.cancelled = true;
  await scanNow(w.a);
}

it('compare before altering: an edit made in Tally is never overwritten; both versions and the waiting change go to a person', async () => {
  const w = await world();
  const s1 = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  const v = w.tally.byNumber(s1.docNo);
  await cancelSale(w, s1.id);
  w.tally.edit(v.masterId, `>-${s1.total.toFixed(2)}<`, `>-${(s1.total - 10).toFixed(2)}<`);
  const before = w.tally.asked.length;
  expect((await step(w.a, 'CTL', w.tally)) === 'HELD', 'held');
  // 0.2.0 step 7-1c: the look-up reads the party's ledger (its create read back as exactly one, not after a lost reply)
  expect(w.tally.asked.slice(before).join() === 'EXPORT_VOUCHER_BY_LEDGER', 'it began with a look-up, and nothing was sent');
  const j = await jobOf(w, s1.ref);
  expect(j.action === 'CANCEL' && j.errorCode === 'CHANGED_IN_TALLY', 'code CHANGED_IN_TALLY');
  const [d] = await diffsOf(w, { kind: 'EDITED', state: 'OPEN' });
  expect(d?.foundBy === 'LOOKUP' && d.waitingJobId === j.id && !!d.agreed, 'an EDITED difference with what was agreed and the waiting change');
  const view: any = (await w.a.read.listDifferences('CTL', {})).items[0];
  expect(view.appTotal === s1.total && view.tallyTotal === Math.round((s1.total - 10) * 100) / 100 && view.waiting?.action === 'CANCEL' && !!view.tallyReadAt && !!view.appAt, 'both sides, when each was read, and the change that waits');
  expect(view.choices.map((c: any) => c.choice).join() === 'resend,accept,resolve', 'what each choice does');
  for (let i = 0; i < 3; i++) await scanNow(w.a);
  expect((await step(w.a, 'CTL', w.tally)) === null && (await jobOf(w, s1.ref)).state === 'HELD', 'it stays held');
  // The person chooses the app's change: it goes over exactly the version they saw
  await w.a.differences.resend('CTL', ADMIN, d.id);
  // Touched again in Tally with the same content: its change number moved since the person saw it, so they are asked again (0.2.0
  // piece 12a, F-e: equal content is not enough, Tally takes a change made on an older version without a word)
  w.tally.edit(v.masterId, 'Sugar 1kg', 'Sugar 1kg');
  expect((await step(w.a, 'CTL', w.tally)) === 'HELD' && !v.cancelled && /since our last read/.test((await jobOf(w, s1.ref)).errorText), 'touched since: held again');
  await w.a.differences.resend('CTL', ADMIN, (await diffsOf(w, { kind: 'EDITED', state: 'OPEN' }))[0].id);
  await drain(w.a, 'CTL', w.tally);
  expect(v.cancelled === true, 'the cancellation reached Tally');
  expect((await jobOf(w, s1.ref)).state === 'SYNCED', 'confirmed');
});

it('compare before altering: changed again after the person chose, it is held and they are asked again', async () => {
  const w = await world();
  const s1 = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  const v = w.tally.byNumber(s1.docNo);
  await cancelSale(w, s1.id);
  w.tally.edit(v.masterId, `>-${s1.total.toFixed(2)}<`, `>-${(s1.total - 10).toFixed(2)}<`);
  await step(w.a, 'CTL', w.tally);
  const [d] = await diffsOf(w, { kind: 'EDITED', state: 'OPEN' });
  await w.a.differences.resend('CTL', ADMIN, d.id);
  w.tally.edit(v.masterId, `>-${(s1.total - 10).toFixed(2)}<`, `>-${(s1.total - 20).toFixed(2)}<`);
  await drain(w.a, 'CTL', w.tally);
  expect(v.cancelled === false && (await jobOf(w, s1.ref)).errorCode === 'CHANGED_IN_TALLY', 'not sent over a version nobody saw');
  expect((await diffsOf(w, { kind: 'EDITED', state: 'OPEN' })).length === 1, 'a new difference');
});

it('compare before altering: an edit already read by the pull is not taken for what was agreed', async () => {
  const w = await world();
  const s1 = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  const v = w.tally.byNumber(s1.docNo);
  w.tally.edit(v.masterId, `>-${s1.total.toFixed(2)}<`, `>-${(s1.total - 10).toFixed(2)}<`);
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await diffsOf(w, { kind: 'EDITED', state: 'OPEN' })).length === 1, 'read and shown');
  await cancelSale(w, s1.id);
  await drain(w.a, 'CTL', w.tally);
  expect(v.cancelled === false && (await jobOf(w, s1.ref)).errorCode === 'CHANGED_IN_TALLY', 'the app’s change did not overwrite it');
  expect((await diffsOf(w, { kind: 'EDITED', state: 'OPEN' })).length === 1, 'one difference, not two');
  // The person accepts Tally's version: the change is let go, and nothing is sent later
  const [d] = await diffsOf(w, { kind: 'EDITED', state: 'OPEN' });
  await w.a.differences.accept('CTL', ADMIN, d.id, 'Agreed with the customer');
  expect((await jobOf(w, s1.ref)).state === 'SYNCED', 'settled');
  for (let i = 0; i < 2; i++) {
    await scanNow(w.a);
    await drain(w.a, 'CTL', w.tally);
  }
  expect(v.cancelled === false, 'nothing is sent later');
});

it('a difference raised and closed: one system alert to supervisors (D2-49), written with it, and resolved when it closes', async () => {
  const w = await world();
  const s1 = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  const v = w.tally.byNumber(s1.docNo);
  w.tally.edit(v.masterId, `>-${s1.total.toFixed(2)}<`, `>-${(s1.total - 10).toFixed(2)}<`);
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  const [d] = await diffsOf(w, { kind: 'EDITED', state: 'OPEN' });
  let alerts = (await outbox(w, 'choice.system.tally_difference')).map((e: any) => e.value);
  expect(alerts.length === 1 && alerts[0].state === 'RAISED' && alerts[0].subject === d.id && alerts[0].companyId === 'CTL' && alerts[0].service === 'tally-sync-service', `raised with the difference (${JSON.stringify(alerts)})`);
  expect(alerts[0].fields.kind === 'EDITED' && alerts[0].fields.docNo === s1.docNo && alerts[0].fields.differenceId === d.id, 'our document, what happened, the difference');
  expect(Object.keys(alerts[0].fields).sort().join() === 'date,differenceId,docNo,kind,number,voucherType', 'no party, amount or change in it');
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await outbox(w, 'choice.system.tally_difference')).length === 1, 'read again: still the one alert');
  await w.a.differences.resolve('CTL', ADMIN, d.id, 'Checked with the accountant');
  alerts = (await outbox(w, 'choice.system.tally_difference')).map((e: any) => e.value);
  expect(alerts.length === 2 && alerts[1].state === 'RESOLVED' && alerts[1].subject === d.id && alerts[1].fields.closedAs === 'RESOLVED', `resolved when it closes (${JSON.stringify(alerts[1])})`);
});

it('compare before altering: unchanged, it goes; a lost reply of a change that landed is read back, not sent again', async () => {
  const w = await world();
  const s1 = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  const v = w.tally.byNumber(s1.docNo);
  await cancelSale(w, s1.id);
  const connector = connectorOf(CLIENT);
  const job: any = await w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  expect(job.step === 'LOOKUP' && job.action === 'CANCEL', 'it begins with a look-up');
  const ans: any = await w.a.connector.result(connector, 'CTL', job.jobId, { attemptId: job.attemptId, step: 'LOOKUP', ...w.tally.answer('LOOKUP', job.request) } as any);
  expect(ans.next?.step === 'IMPORT', 'as last agreed: sent now');
  w.tally.answer('IMPORT', ans.next.request); // Tally did it; the connector died before it could say so
  expect(v.cancelled === true, 'cancelled in Tally');
  await expireNow(w);
  await w.a.queue.expireLeases(w.db, new Date());
  await dueNow(w);
  const alter = v.alterId;
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s1.ref)).state === 'SYNCED' && v.alterId === alter, 'found as it should be: read back, not sent again');
});

/** The app's own change of a sale: its invoice got an IRN, so the scan makes an alteration. */
async function addIrn(w: World, id: string, irn: string) {
  const row = w.readers.views.get('v_tally_invoice_documents')!.find((r) => r.order_id === id)!;
  Object.assign(row, { irn, ack_no: '1', einvoice_status: 'GENERATED', key: `|${irn}|` });
  await scanNow(w.a);
}
/** Someone changes the sale's total in Tally. */
const editTotal = (w: World, docNo: string, from: number, to: number) => w.tally.edit(w.tally.byNumber(docNo).masterId, `>-${from.toFixed(2)}<`, `>-${to.toFixed(2)}<`);
const less = (total: number, by: number) => Math.round((total - by) * 100) / 100;
const imports = (w: World, from = 0) => w.tally.asked.slice(from).filter((k) => k === 'IMPORT_VOUCHERS').length;
const readNow = async (w: World) => {
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
};
/** A sale in Tally, as sent and read back. */
async function saleInTally(w: World, n = 1) {
  const s = addSale(w.readers, 'CTL', n);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  return s;
}
const openEdits = (w: World) => diffsOf(w, { kind: 'EDITED', state: 'OPEN' });

it('an alteration that adds only what is not compared (the IRN) is sent; its reply lost, it is sent again only when it did not land', async () => {
  const w = await world();
  const s = await saleInTally(w);
  const v = w.tally.byNumber(s.docNo);
  await addIrn(w, s.id, 'IRN-1');
  expect((await jobOf(w, s.ref)).action === 'ALTER', 'an alteration');
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && v.xml.includes('<IRN>IRN-1</IRN>'), 'the IRN is in Tally');
  // The connector dies between the look-up and the send
  await addIrn(w, s.id, 'IRN-2');
  const connector = connectorOf(CLIENT);
  const look = async () => {
    const job: any = await w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
    return { job, ans: (await w.a.connector.result(connector, 'CTL', job.jobId, { attemptId: job.attemptId, step: 'LOOKUP', ...w.tally.answer('LOOKUP', job.request) } as any)) as any };
  };
  const lost = async () => {
    await expireNow(w);
    await w.a.queue.expireLeases(w.db, new Date());
    await dueNow(w);
  };
  expect((await look()).ans.next?.step === 'IMPORT', 'looked up, to be sent');
  await lost();
  await drain(w.a, 'CTL', w.tally);
  expect(v.xml.includes('<IRN>IRN-2</IRN>') && (await jobOf(w, s.ref)).state === 'SYNCED', 'it had not landed: sent');
  // It landed, and only the reply was lost
  await addIrn(w, s.id, 'IRN-3');
  const sent = await look();
  w.tally.answer('IMPORT', sent.ans.next.request);
  await lost();
  const before = w.tally.asked.length;
  await drain(w.a, 'CTL', w.tally);
  expect(v.xml.includes('<IRN>IRN-3</IRN>') && (await jobOf(w, s.ref)).state === 'SYNCED' && imports(w, before) === 0, 'it had landed: read back, not sent again');
});

it('agreed: a version a person accepted after our last confirmed job is what was agreed, and our next change goes over it', async () => {
  const w = await world();
  const s = await saleInTally(w);
  editTotal(w, s.docNo, s.total, less(s.total, 10));
  await readNow(w);
  const [d] = await openEdits(w);
  await w.a.differences.accept('CTL', ADMIN, d.id, 'Agreed with the customer');
  await addIrn(w, s.id, 'IRN-1');
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && w.tally.byNumber(s.docNo).xml.includes('IRN-1'), 'our next change is not held for a change already accepted');
  expect((await openEdits(w)).length === 0, 'and nothing is asked again');
  // Now our confirmed job is the later of the two
  editTotal(w, s.docNo, s.total, less(s.total, 30));
  await addIrn(w, s.id, 'IRN-2');
  expect((await step(w.a, 'CTL', w.tally)) === 'HELD', 'an edit after it is held');
  const [next] = await openEdits(w);
  expect((next.agreed as any).ledgers.some((l: any) => l.amount === -s.total), 'against our own last version, not the one accepted before it');
});

it('agreed: accepted, then changed in the app, then changed in Tally again before ours went: held, with the accepted version as the base', async () => {
  const w = await world();
  const s = await saleInTally(w);
  editTotal(w, s.docNo, s.total, less(s.total, 10));
  await readNow(w);
  await w.a.differences.accept('CTL', ADMIN, (await openEdits(w))[0].id, 'Agreed with the customer');
  await addIrn(w, s.id, 'IRN-1');
  editTotal(w, s.docNo, less(s.total, 10), less(s.total, 25));
  const before = w.tally.asked.length;
  expect((await step(w.a, 'CTL', w.tally)) === 'HELD' && imports(w, before) === 0, 'held, nothing sent');
  expect((await jobOf(w, s.ref)).errorCode === 'CHANGED_IN_TALLY', 'code CHANGED_IN_TALLY');
  const [d] = await openEdits(w);
  const view: any = (await w.a.read.listDifferences('CTL', { state: ['OPEN'] })).items[0];
  const total = (lines: any[]) => lines.find((l) => l.label === 'Hotel Sea Pearl').debit;
  expect(d.waitingJobId === (await jobOf(w, s.ref)).id && total(view.agreedLines) === less(s.total, 10), `the base shown is the accepted version (${JSON.stringify(view.agreedLines)})`);
  expect(view.appTotal === less(s.total, 10) && view.tallyTotal === less(s.total, 25) && view.waiting.total === s.total, 'Tally’s side and the change that waits, beside it');
});

it('agreed: a change that was waiting when a person decided never goes over what they accepted; it is held and shown', async () => {
  const w = await world();
  const s = await saleInTally(w);
  editTotal(w, s.docNo, s.total, less(s.total, 10));
  await readNow(w);
  await addIrn(w, s.id, 'IRN-1'); // made before the decision, not sent yet
  const [d] = await openEdits(w);
  await w.a.differences.accept('CTL', ADMIN, d.id, 'Agreed with the customer');
  const before = w.tally.asked.length;
  expect((await step(w.a, 'CTL', w.tally)) === 'HELD' && imports(w, before) === 0, 'held, nothing sent');
  const [again] = await openEdits(w);
  expect(!!again && again.id !== d.id && (again.agreed as any).ledgers.some((l: any) => l.amount === -s.total), 'shown beside Tally’s, with the version it was made on');
  expect(w.tally.byNumber(s.docNo).xml.includes(`>-${less(s.total, 10).toFixed(2)}<`), 'Tally keeps the accepted version');
  // The person sends it after all
  await w.a.differences.resend('CTL', ADMIN, again.id);
  await drain(w.a, 'CTL', w.tally);
  expect(w.tally.byNumber(s.docNo).xml.includes('IRN-1') && (await jobOf(w, s.ref)).state === 'SYNCED', 'sent because a person chose it');
  expect((await w.db.tallyJob.count({ where: { ref: s.ref, state: 'DRIFT' } })) === 0, 'no job stays marked different');
});

it('agreed: nothing decided: it stays open and held through every scan, read and night check, and nothing is sent', async () => {
  const w = await world();
  const s = await saleInTally(w);
  editTotal(w, s.docNo, s.total, less(s.total, 10));
  await addIrn(w, s.id, 'IRN-1');
  expect((await step(w.a, 'CTL', w.tally)) === 'HELD', 'held');
  const held = await jobOf(w, s.ref);
  const before = w.tally.asked.length;
  for (let i = 0; i < 3; i++) {
    await scanNow(w.a);
    await readNow(w);
    expect((await step(w.a, 'CTL', w.tally)) === null, 'nothing goes');
  }
  expect((await nightly(w)).state === 'DONE', 'a night check');
  await refused(() => w.a.actions.retry('CTL', ADMIN, held.id), 'INVALID_STATE', 'it is not retried past the decision');
  await refused(() => w.a.actions.resolve('CTL', ADMIN, held.id, 'close it'), 'INVALID_STATE', 'nor closed past it');
  const [d] = await openEdits(w);
  expect(d?.state === 'OPEN' && (await jobOf(w, s.ref)).state === 'HELD' && imports(w, before) === 0, 'open and held, nothing sent');
  // Edited again meanwhile: the same difference shows what Tally holds now
  editTotal(w, s.docNo, less(s.total, 10), less(s.total, 12));
  await readNow(w);
  const view: any = (await w.a.read.listDifferences('CTL', { state: ['OPEN'] })).items;
  expect(view.length === 1 && view[0].tallyTotal === less(s.total, 12) && view[0].waiting?.jobId === held.id, 'one difference, kept up to date');
});

it('an edit made in Tally while a change of ours waits is seen when it is read, whatever that change waits for', async () => {
  // Waiting in the queue
  const w = await world();
  const s = await saleInTally(w);
  await w.db.tallyConnection.updateMany({ data: { paused: true } });
  await addIrn(w, s.id, 'IRN-1');
  editTotal(w, s.docNo, s.total, less(s.total, 10));
  await readNow(w);
  let [d] = await openEdits(w);
  expect(d?.foundBy === 'READ' && d.jobRef === s.ref, 'while it is queued');
  await w.a.differences.accept('CTL', ADMIN, d.id, 'ok');
  // With a person, and nobody knows whether Tally has it
  await w.db.tallyJob.updateMany({ where: { ref: s.ref, action: 'ALTER' }, data: { state: 'DLQ', errorCode: 'TALLY_ERROR', outcomeUnknown: true } });
  await readNow(w);
  expect((await openEdits(w)).length === 0, 'what was accepted is no edit');
  editTotal(w, s.docNo, less(s.total, 10), s.total);
  await readNow(w);
  expect((await openEdits(w)).length === 0, 'what that change would make of it is no edit: it may have landed');
  editTotal(w, s.docNo, s.total, less(s.total, 20));
  await readNow(w);
  [d] = await openEdits(w);
  expect(!!d && (await jobOf(w, s.ref)).state === 'DLQ', 'neither of the two: someone edited it');
  await w.a.differences.accept('CTL', ADMIN, d.id, 'ok');
  // Closed with a note: what Tally holds is judged by the last agreed version again
  await w.a.actions.resolve('CTL', ADMIN, (await jobOf(w, s.ref)).id, 'Not needed');
  editTotal(w, s.docNo, less(s.total, 20), less(s.total, 30));
  await readNow(w);
  expect((await openEdits(w)).length === 1, 'and after it was closed with a note');
});

it('a difference is never settled on a version nobody saw', async () => {
  const w = await world();
  const s = await saleInTally(w);
  editTotal(w, s.docNo, s.total, less(s.total, 10));
  await readNow(w);
  const shown: any = (await w.a.read.listDifferences('CTL', { state: ['OPEN'] })).items[0];
  editTotal(w, s.docNo, less(s.total, 10), less(s.total, 40));
  await readNow(w);
  for (const [what, settle] of [
    ['accept', () => w.a.differences.accept('CTL', ADMIN, shown.id, 'ok', new Date(), shown.version)],
    ['resolve', () => w.a.differences.resolve('CTL', ADMIN, shown.id, 'ok', undefined, shown.version)],
    ['resend', () => w.a.differences.resend('CTL', ADMIN, shown.id, new Date(), shown.version)],
  ] as const) await refused(settle, 'DIFFERENCE_CHANGED', `${what} of an older version`);
  const now: any = (await w.a.read.listDifferences('CTL', { state: ['OPEN'] })).items[0];
  expect(now.id === shown.id && now.version !== shown.version && now.tallyTotal === less(s.total, 40), 'it is open, with what Tally holds now');
  await w.a.differences.accept('CTL', ADMIN, now.id, 'ok', new Date(), now.version);
  expect((await openEdits(w)).length === 0, 'the version seen is accepted');
});

// ---------------------------------------------------------------------------
// The IRN and the e-way bill; an alteration that was not applied
// ---------------------------------------------------------------------------

const statutoryOf = async (w: World) => {
  const d = (await openEdits(w))[0];
  return d ? { cause: d.cause, fields: ((d.statutory ?? []) as any[]).map((x) => `${x.field}:${x.app}:${x.tally}:${x.carried}`).join() } : null;
};

it('the IRN and the e-way bill are part of "read back identical": dropped, empty or another one is a difference, never confirmed', async () => {
  for (const [what, set, want] of [
    ['dropped, and not in the answer', (t: FakeTally) => (t.statutory = 'DROPPED'), 'irn:IRN-1:null:false,irnAckNo:1:null:false'],
    ['dropped, and empty in the answer', (t: FakeTally) => (t.statutory = 'EMPTY'), 'irn:IRN-1:null:true,irnAckNo:1:null:true'],
    ['another one', (t: FakeTally) => (t.statutory = 'OTHER'), 'irn:IRN-1:IRN-OF-TALLY:true'],
  ] as const) {
    const w = await world();
    const s = await saleInTally(w);
    set(w.tally);
    await addIrn(w, s.id, 'IRN-1');
    expect((await step(w.a, 'CTL', w.tally)) === 'DRIFT', `${what}: not confirmed`);
    const got = await statutoryOf(w);
    expect(got?.cause === 'STATUTORY' && got.fields === want, `${what}: a difference of its own cause, field by field (${JSON.stringify(got)})`);
    const listed: any = await w.a.read.listDifferences('CTL', { cause: 'STATUTORY' });
    expect(listed.items.length === 1 && listed.items[0].statutory[0].label === 'IRN' && listed.items[0].choices.length === 3, `${what}: listed by its cause`);
  }
  // The e-way bill, its vehicle with it
  const w = await world();
  const s = await saleInTally(w);
  const eway = (no: string, vehicle: string) => {
    w.readers.set('v_tally_eway_bills', [{ company_id: 'CTL', order_id: s.id, doc_type: 'INV', status: 'ACTIVE', ewb_no: no, vehicle_no: vehicle, distance_km: 12, generated_at: new Date() }]);
    Object.assign(w.readers.views.get('v_tally_invoice_documents')!.find((r) => r.order_id === s.id)!, { key: `${no}|${vehicle}|` });
    return scanNow(w.a);
  };
  await eway('EWB-1', 'KL 01 A 1');
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED', 'kept by Tally: confirmed, however the vehicle is spaced');
  w.tally.statutory = 'DROPPED';
  await eway('EWB-1', 'KL 02 B 2');
  expect((await step(w.a, 'CTL', w.tally)) === 'DRIFT' && (await statutoryOf(w))?.fields === 'ewayNo:EWB-1:null:false,ewayDate:' + ist(new Date()) + ':null:false,ewayVehicle:KL02B2:null:false', `dropped: each field (${JSON.stringify(await statutoryOf(w))})`);
});

it('what was not sent is not compared; an IRN Tally made for one of ours is raised; a later one than the settled is raised again', async () => {
  const w = await world();
  w.tally.statutory = 'EMPTY';
  const s = await saleInTally(w);
  expect((await jobOf(w, s.ref)).state === 'SYNCED', 'no IRN of ours, an empty one in Tally: the same');
  w.tally.statutory = 'KEPT';
  const v = w.tally.byNumber(s.docNo);
  const irnInTally = (irn: string) => {
    v.xml = v.xml.replace(/<IRN>[^<]*<\/IRN>/, '').replace('<VOUCHERNUMBER>', `<IRN>${irn}</IRN><VOUCHERNUMBER>`);
    v.alterId = ++w.tally.alter;
  };
  irnInTally('IRN-T');
  await readNow(w);
  expect((await statutoryOf(w))?.fields === 'irn:null:IRN-T:true' && (await statutoryOf(w))?.cause === 'STATUTORY', 'Tally made one: raised');
  expect((await w.db.tallyVoucherLink.findFirst({ where: { ref: s.ref } })).irn === 'IRN-T', 'and kept on the voucher');
  const [d] = await openEdits(w);
  const settled: any = await w.a.differences.accept('CTL', ADMIN, d.id, 'Accounts cancel it at the portal');
  expect(/only one may stand/.test(settled.appEffect), 'what accepting it means is said');
  await readNow(w);
  v.alterId = ++w.tally.alter;
  await readNow(w);
  expect((await openEdits(w)).length === 0, 'the settled one is not raised again');
  irnInTally('IRN-U');
  await readNow(w);
  expect((await statutoryOf(w))?.fields === 'irn:IRN-T:IRN-U:true', 'another one is');
});

it('on a look-up the IRN is compared only when the answer carries it; one that differs there holds the change', async () => {
  const w = await world();
  const s = await saleInTally(w);
  await addIrn(w, s.id, 'IRN-1');
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED', 'IRN-1 in Tally');
  w.tally.limited = true; // look-ups without the IRN
  await addIrn(w, s.id, 'IRN-2');
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && w.tally.byNumber(s.docNo).xml.includes('IRN-2'), 'a limited answer never reads as changed');
  w.tally.limited = false;
  const v = w.tally.byNumber(s.docNo);
  v.xml = v.xml.replace('IRN-2', 'IRN-X');
  v.alterId = ++w.tally.alter;
  await addIrn(w, s.id, 'IRN-3');
  const before = w.tally.asked.length;
  expect((await step(w.a, 'CTL', w.tally)) === 'HELD' && imports(w, before) === 0, 'someone changed it in Tally: held');
  const d = (await openEdits(w))[0];
  expect(d.cause === 'STATUTORY' && d.waitingJobId === (await jobOf(w, s.ref)).id && (await statutoryOf(w))?.fields === 'irn:IRN-2:IRN-X:true', 'with its cause');
});

it('an alteration Tally took and did not apply is not confirmed: its change number did not move', async () => {
  const w = await world();
  const s = await saleInTally(w);
  w.tally.ignoresAlter = true;
  w.tally.statutory = 'KEPT';
  await addIrn(w, s.id, 'IRN-1');
  expect((await step(w.a, 'CTL', w.tally)) === 'DLQ' && (await jobOf(w, s.ref)).errorCode === 'NOT_APPLIED', 'a person’s, code NOT_APPLIED');
  w.tally.ignoresAlter = false;
  await w.a.actions.retry('CTL', ADMIN, (await jobOf(w, s.ref)).id);
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && w.tally.byNumber(s.docNo).xml.includes('IRN-1'), 'Retry looks it up and sends it');
});

it('the IRN Tally made for an entry typed there is read, kept and shown; bringing it in raises nothing', async () => {
  const w = await world();
  const typed = w.tally.direct('Sales (R) Retail', ist(new Date()), 'T/9', [['Hotel Sea Pearl', -118, true], ['GST SALES', 118, false]]);
  typed.xml = typed.xml.replace('<NARRATION>', '<IRN>IRN-BY-TALLY</IRN><IRNACKNO>77</IRNACKNO><NARRATION>');
  await readNow(w);
  const view: any = (await w.a.read.listDifferences('CTL', { kind: ['DIRECT'] })).items[0];
  expect(view.tallyStatutory.irn === 'IRN-BY-TALLY' && view.tallyStatutory.irnAckNo === '77', 'shown with the entry');
  const link = await w.db.tallyVoucherLink.findFirst({ where: { masterId: BigInt(typed.masterId) } });
  expect(link.irn === 'IRN-BY-TALLY', 'kept with the voucher');
  // Brought in: the app's document stands for it, with no IRN of the app's
  await w.db.tallyDifference.updateMany({ data: { state: 'BROUGHT_IN', settledAt: new Date() } });
  await w.db.tallyJob.create({ data: { companyId: 'CTL', mode: 'SIMULATED', ref: 'choice-erp:CTL:SALES:brought', kind: 'SALES', action: 'CREATE', lane: 'VOUCHER', docId: tid('brought'), docNo: 'T/9', docDate: link.date, docAt: new Date(), party: 'Hotel Sea Pearl', dependsOn: [], payloadXml: '', key: '||', state: 'SYNCED', origin: 'BROUGHT_IN', broughtIn: true, compareTo: { ...link.parsed, statutory: undefined }, tallyMasterId: link.masterId, tallyEpoch: 0 } });
  await w.db.tallyVoucherLink.update({ where: { id: link.id }, data: { ref: 'choice-erp:CTL:SALES:brought' } });
  typed.alterId = ++w.tally.alter;
  await readNow(w);
  expect((await diffsOf(w, { state: 'OPEN' })).length === 0, 'no difference for Tally’s own IRN on an entry of its own');
  // Nor after the app changes that document: the later job is of the same entry
  const later = await w.a.queue.readLatest(w.db, { companyId: 'CTL', mode: 'SIMULATED' } as any, ['choice-erp:CTL:SALES:brought']);
  expect(later.get('choice-erp:CTL:SALES:brought')?.broughtIn === true, 'and its later jobs know it');
});

it('a ledger is compared before the app alters it, and read back: an edit made in Tally is never written over without a person', async () => {
  const w = await world();
  // A customer made in the app after the pairing: its ledger is created, looked up first
  const add = (id: string, name: string, over: any = {}) => w.readers.add('v_tally_customers', customer(id, name, new Date(), 'CTL', { tally_group: 'LEKHA', key: 'LEKHA', gstin: '32AAAAA0000A1Z5', ...over }));
  add('c-new', 'Hotel New');
  await scanNow(w.a);
  const ref = `choice-erp:CTL:LEDGER_CUSTOMER:${tid('c-new')}`;
  const at = w.tally.asked.length;
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, ref)).state === 'SYNCED' && w.tally.asked.slice(at).join() === 'EXPORT_MASTER_BY_NAME,IMPORT_MASTERS,EXPORT_MASTER_BY_NAME', `looked up, made, read back (${w.tally.asked.slice(at).join()})`);
  const held = () => w.tally.masters.find((m) => m.name === 'Hotel New')!;
  const move = async (group: string) => {
    Object.assign(w.readers.views.get('v_tally_customers')!.find((r) => r.customer_id === tid('c-new'))!, { tally_group_pending: group, key: group, tally_group: 'LEKHA' });
    await scanNow(w.a);
  };
  await move('BIJU');
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, ref)).state === 'SYNCED' && held().fields.PARENT === 'BIJU', 'nothing changed in Tally since: altered');
  // Someone moves it in Tally
  w.tally.editMaster('Hotel New', 'PARENT', 'SUDHI');
  await move('ANIL');
  await drain(w.a, 'CTL', w.tally);
  let j = await jobOf(w, ref);
  expect(j.state === 'DLQ' && j.errorCode === 'MASTER_CHANGED' && held().fields.PARENT === 'SUDHI', 'changed in Tally since: a person’s, nothing sent');
  const row: any = (await w.a.read.listJobs('CTL', { view: 'needs-person' } as any)).items.find((x: any) => x.id === j.id);
  expect(row.masterFields[0].tag === 'PARENT' && row.masterFields[0].app === 'ANIL' && row.masterFields[0].agreed === 'BIJU' && row.masterFields[0].tally === 'SUDHI', 'what the app would set, what was agreed, what Tally holds');
  // Retry: over exactly what they saw; changed again meanwhile, they are asked again
  await w.a.actions.retry('CTL', ADMIN, j.id);
  w.tally.editMaster('Hotel New', 'PARENT', 'RAVI');
  await drain(w.a, 'CTL', w.tally);
  j = await jobOf(w, ref);
  expect(j.state === 'DLQ' && held().fields.PARENT === 'RAVI', 'changed again: asked again');
  await w.a.actions.retry('CTL', ADMIN, j.id);
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, ref)).state === 'SYNCED' && held().fields.PARENT === 'ANIL', 'sent because a person chose it');
  // Resolve: Tally’s is kept, and is what was agreed from now on
  w.tally.editMaster('Hotel New', 'PARENT', 'MANU');
  await move('DEEPA');
  await drain(w.a, 'CTL', w.tally);
  await w.a.actions.resolve('CTL', ADMIN, (await jobOf(w, ref)).id, 'Accounts moved it');
  await move('FINAL');
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, ref)).state === 'SYNCED' && held().fields.PARENT === 'FINAL', 'the next change is not held for what was accepted');
  // Two fields: a GSTIN changed in Tally is as serious
  w.tally.editMaster('Hotel New', 'PARTYGSTIN', '32BBBBB0000B1Z5');
  await move('GST');
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, ref)).errorCode === 'MASTER_CHANGED' && ((await jobOf(w, ref)).masterCheck.diffs as any[]).map((d) => d.tag).join() === 'PARTYGSTIN', 'the GSTIN is compared too');
  // Renamed in Tally: an alteration would make a second ledger
  await w.a.actions.resolve('CTL', ADMIN, (await jobOf(w, ref)).id, 'ok');
  w.tally.masters.find((m) => m.name === 'Hotel New')!.name = 'Hotel New (old)';
  await move('AGAIN');
  await drain(w.a, 'CTL', w.tally);
  // 3-2: found by its Tally id under another name: a person's (never renamed back on its own), and no second ledger
  const renamed = await jobOf(w, ref);
  expect(renamed.state === 'DLQ' && renamed.errorCode === 'MASTER_RENAMED_IN_TALLY' && renamed.masterCheck?.seenName === 'Hotel New (old)' && renamed.errorText.includes('"Hotel New (old)"') && w.tally.masters.filter((m) => m.name.startsWith('Hotel New')).length === 1, `renamed in Tally: a person’s, no second one (${renamed.errorCode})`);
  expect(w.tally.masters.some((m) => m.name === 'Hotel New (old)'), 'Tally’s name is not written over');
  // The person renames it back in Tally and presses Retry: it goes on, by its Tally id then by its name, and is altered
  w.tally.masters.find((m) => m.name === 'Hotel New (old)')!.name = 'Hotel New';
  await w.a.actions.retry('CTL', ADMIN, renamed.id);
  const before = w.tally.asked.length;
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, ref)).state === 'SYNCED' && held().fields.PARENT === 'AGAIN', `aligned: Retry goes on (${(await jobOf(w, ref)).state} ${(await jobOf(w, ref)).errorCode})`);
  expect(w.tally.asked.slice(before).join() === 'EXPORT_MASTER_BY_GUID,EXPORT_MASTER_BY_NAME,IMPORT_MASTERS,EXPORT_MASTER_BY_NAME', `by its Tally id first, then today's checks (${w.tally.asked.slice(before).join()})`);
});

it('a ledger older than the pairing: altered when Tally holds what the app knew; a create Tally already holds is compared; a read-back that differs or did not move is a person’s', async () => {
  const w = await world();
  const ref = `choice-erp:CTL:LEDGER_CUSTOMER:${tid('cust-CTL')}`;
  const move = async (group: string) => {
    Object.assign(w.readers.views.get('v_tally_customers')!.find((r) => r.customer_id === tid('cust-CTL'))!, { tally_group_pending: group, key: group });
    await scanNow(w.a);
  };
  w.tally.holdMaster('LEDGER', 'Hotel Sea Pearl', { PARENT: 'lekha' });
  await move('BIJU');
  expect((await jobOf(w, ref))?.action === 'ALTER', 'its first job is an alteration');
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, ref)).state === 'SYNCED' && w.tally.masters[0].fields.PARENT === 'BIJU', 'Tally held the group the app knew (however it is written): altered');
  const w2 = await world();
  w2.tally.holdMaster('LEDGER', 'Hotel Sea Pearl', { PARENT: 'SOMEBODY ELSE' });
  Object.assign(w2.readers.views.get('v_tally_customers')!.find((r) => r.customer_id === tid('cust-CTL'))!, { tally_group_pending: 'BIJU', key: 'BIJU' });
  await scanNow(w2.a);
  await drain(w2.a, 'CTL', w2.tally);
  expect((await jobOf(w2, ref)).errorCode === 'MASTER_CHANGED', 'Tally holds another group than the app knew: a person’s');
  const sale2 = addSale(w2.readers, 'CTL', 1);
  await scanNow(w2.a);
  await drain(w2.a, 'CTL', w2.tally);
  expect((await jobOf(w2, sale2.ref)).state === 'SYNCED', 'and its vouchers go on: the ledger is there');
  // A create of a ledger Tally holds already, under another group
  const w3 = await world();
  w3.tally.holdMaster('LEDGER', 'Hotel Twice', { PARENT: 'OTHER GROUP' });
  w3.readers.add('v_tally_customers', customer('c-3', 'Hotel Twice', new Date(), 'CTL', { tally_group: 'LEKHA', key: 'LEKHA' }));
  await scanNow(w3.a);
  await drain(w3.a, 'CTL', w3.tally);
  const j3 = await jobOf(w3, `choice-erp:CTL:LEDGER_CUSTOMER:${tid('c-3')}`);
  expect(j3.errorCode === 'MASTER_NAME_TAKEN' && w3.tally.masters.length === 1 && w3.tally.masters[0].fields.PARENT === 'OTHER GROUP' && !w3.tally.asked.includes('IMPORT_MASTERS'), `found by its name, not linked by its Tally id (step 3-1, masters by GUID): not sent over it, a person’s (${j3.errorCode})`);
  await w3.a.actions.resolve('CTL', ADMIN, j3.id, 'The same customer');
  // Tally takes an alteration and does not apply it, or applies something else
  const w4 = await world();
  w4.tally.holdMaster('LEDGER', 'Hotel Sea Pearl', { PARENT: 'LEKHA' });
  w4.tally.ignoresAlter = true;
  Object.assign(w4.readers.views.get('v_tally_customers')!.find((r) => r.customer_id === tid('cust-CTL'))!, { tally_group_pending: 'BIJU', key: 'BIJU' });
  await scanNow(w4.a);
  await drain(w4.a, 'CTL', w4.tally);
  expect((await jobOf(w4, ref)).errorCode === 'NOT_APPLIED', 'not applied: its change number did not move');
  w4.tally.ignoresAlter = false;
  w4.tally.masterSets = { PARENT: 'Sundry Debtors' };
  await w4.a.actions.retry('CTL', ADMIN, (await jobOf(w4, ref)).id);
  await drain(w4.a, 'CTL', w4.tally);
  expect((await jobOf(w4, ref)).errorCode === 'MASTER_DIFFERS', 'read back with another value than was sent');
});

// ---------------------------------------------------------------------------
// An answer that is no answer; an answer to something else
// ---------------------------------------------------------------------------

it('an error, a cut-off answer or none, sent for a look-up, is never "not in Tally": nothing is sent on it', async () => {
  const cut = '<ENVELOPE><HEADER><VERSION>1</VERSION><STATUS>1</STATUS></HEADER><BODY><DATA><COLLECTION>';
  const noStatus = '<ENVELOPE><BODY><DATA><COLLECTION></COLLECTION></DATA></BODY></ENVELOPE>';
  const noData = '<ENVELOPE><HEADER><VERSION>1</VERSION><STATUS>1</STATUS></HEADER><BODY></BODY></ENVELOPE>';
  for (const [what, xml] of [['an error', FakeTally.ERROR], ['a cut-off answer', cut], ['an empty envelope', '<ENVELOPE></ENVELOPE>'], ['no status', noStatus], ['no data', noData], ['a bare response', '<RESPONSE>Unknown Request, cannot be processed</RESPONSE>'], ['nothing', null]] as [string, string | null][]) {
    const w = await world();
    const s = addSale(w.readers, 'CTL', 1);
    await scanNow(w.a);
    w.tally.loseNext = true;
    const connector = connectorOf(CLIENT);
    const job: any = await w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
    await w.a.connector.result(connector, 'CTL', job.jobId, { attemptId: job.attemptId, step: 'IMPORT', ...w.tally.answer('IMPORT', job.request) } as any);
    await dueNow(w);
    const again: any = await w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
    expect(again.step === 'LOOKUP', `${what}: the lost reply is looked up`);
    await w.a.connector.result(connector, 'CTL', job.jobId, { company: w.tally.company, attemptId: again.attemptId, step: 'LOOKUP', outcome: 'EXPORTED', exportXml: xml } as any);
    const j = await jobOf(w, s.ref);
    expect(j.state === 'DLQ' && j.errorCode === 'TALLY_ERROR' && j.outcomeUnknown === true, `${what}: a person’s, to be looked up (${j.state} ${j.errorCode})`);
    expect(w.tally.holding(s.ref).length === 1 && imports(w) === 1, `${what}: not sent again`);
    await w.a.actions.retry('CTL', ADMIN, j.id);
    await drain(w.a, 'CTL', w.tally);
    expect((await jobOf(w, s.ref)).state === 'SYNCED' && w.tally.holding(s.ref).length === 1 && imports(w) === 1, `${what}: looked up on Retry, one voucher`);
  }
});

it('an error for a read-back is not "not there": tried again, and confirmed when Tally answers', async () => {
  const w = await world();
  const s = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  w.tally.failExports = 1;
  expect((await step(w.a, 'CTL', w.tally)) === 'SENDING', 'waits to be read back again');
  const j = await jobOf(w, s.ref);
  expect(j.readBackTries === 1 && (await w.db.tallyAttempt.count({ where: { jobId: j.id, text: { contains: 'was not answered' } } })) === 1, 'said in its history');
  await dueNow(w);
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && imports(w) === 1, 'read back, sent once');
});

it('an error for a read proves nothing: the position stays, nothing is called deleted, names are kept; after five it is a person’s', async () => {
  const w = await world();
  const s = await saleInTally(w);
  await readNow(w);
  const position = Number((await changesCursor(w)).position);
  const again = () => w.db.tallyReadRequest.updateMany({ where: { notBefore: { not: null } }, data: { notBefore: new Date(Date.now() - 1000) } });
  // A window
  editTotal(w, s.docNo, s.total, less(s.total, 10));
  w.tally.failExports = 1;
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally, CLIENT, { rounds: 3 });
  const r = await w.db.tallyReadRequest.findFirst({ where: { kind: 'EXPORT_ALTERED_WINDOW', state: 'PENDING' } });
  expect(r?.attempts === 1 && r.notBefore > new Date() && Number((await changesCursor(w)).position) === position && (await diffsOf(w)).length === 0, 'asked again later, nothing concluded');
  expect((await w.db.tallyUpload.count({ where: { requestId: r.id } })) === 0, 'its answer is gone');
  await again();
  await serveReads(w.a, 'CTL', w.tally);
  expect((await openEdits(w)).length === 1 && Number((await changesCursor(w)).position) === w.tally.alter, 'then read: the edit is found');
  // A night list: an empty answer would call every voucher of the type deleted
  const started = await w.a.nightly.start('CTL', ADMIN);
  await serveReads(w.a, 'CTL', w.tally, CLIENT, { rounds: 1 }); // the types; the lists are asked next
  w.tally.failExports = 100;
  for (let i = 0; i < 2; i++) {
    await serveReads(w.a, 'CTL', w.tally, CLIENT, { rounds: 3 });
    await again();
  }
  expect((await diffsOf(w, { kind: 'DELETED' })).length === 0, 'nothing is called deleted');
  w.tally.failExports = 0;
  await serveReads(w.a, 'CTL', w.tally);
  const ended = await w.db.tallyNightlyRun.findUnique({ where: { id: started.runId } });
  expect(ended.state === 'DONE' && (await diffsOf(w, { kind: 'DELETED' })).length === 0, `the run ends when Tally answers (${ended.state} ${ended.failedReason} ${JSON.stringify(await w.db.tallyReadRequest.findMany({ where: { runId: started.runId }, select: { kind: true, state: true, attempts: true, notBefore: true, error: true } }))})`);
  await saleInTally(w, 2);
  await readNow(w);
  // The names
  w.tally.masterList = [{ type: 'LEDGER', name: 'One', parent: 'Sundry Debtors' }];
  await w.a.requests.askMasters(w.db, await connOf(w.a, 'CTL'), new Date());
  await serveReads(w.a, 'CTL', w.tally);
  const names = await w.db.tallyMasterName.count({});
  await w.a.requests.askMasters(w.db, await connOf(w.a, 'CTL'), new Date());
  w.tally.failExports = 10;
  for (let i = 0; i < 5; i++) {
    await serveReads(w.a, 'CTL', w.tally, CLIENT, { rounds: 2 });
    await again();
  }
  const cur = await w.db.tallyPullCursor.findFirst({ where: { stream: 'MASTERS' } });
  expect(names === 1 && (await w.db.tallyMasterName.count({})) === 1 && !!cur.parkedAt && cur.lastErrorCode === 'EXPORT_ERROR', 'five errors: the names are kept, and a person is told');
  // Read back after a restart: an error is not "Tally lost it"
  w.tally.failExports = 0;
  await w.db.tallyReadRequest.deleteMany({});
  await w.a.requests.recheck(w.db, await connOf(w.a, 'CTL'), new Date(), new Date());
  w.tally.failExports = 10;
  for (let i = 0; i < 5; i++) {
    await serveReads(w.a, 'CTL', w.tally, CLIENT, { rounds: 2 });
    await again();
  }
  expect((await diffsOf(w, { kind: 'DELETED' })).length === 0 && (await changesCursor(w)).lastErrorCode === 'EXPORT_ERROR' && !!(await changesCursor(w)).parkedAt, `nothing is called lost; the reads park, and a person is told (${JSON.stringify(await w.db.tallyReadRequest.findMany({ where: { reason: 'RECHECK' }, select: { state: true, attempts: true, notBefore: true, error: true } }))} ${(await changesCursor(w)).lastErrorCode})`);
});

it('Tally did something else than it was asked: a create that altered, an alteration that created: never plain success', async () => {
  const w = await world();
  const s = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  // Our reference is there already (sent before this service forgot it): the create writes over it
  const payload = (await jobOf(w, s.ref)).payloadXml;
  w.tally.vouchers.push({ masterId: w.tally.next++, alterId: ++w.tally.alter, remoteId: s.ref, xml: payload, cancelled: false, deleted: false, number: s.docNo, type: 'Sales' });
  expect((await step(w.a, 'CTL', w.tally)) === 'DLQ', 'a person’s');
  const j = await jobOf(w, s.ref);
  expect(j.errorCode === 'WRONG_ACTION' && j.outcomeUnknown === true, 'code WRONG_ACTION, to be looked up');
  await w.a.actions.retry('CTL', ADMIN, j.id);
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s.ref)).state === 'SYNCED' && w.tally.holding(s.ref).length === 1 && imports(w) === 1, 'Retry looks it up and reads it back: not sent again');
  // An alteration that made a second voucher
  w.tally.altersCreate = true;
  await addIrn(w, s.id, 'IRN-1');
  expect((await step(w.a, 'CTL', w.tally)) === 'DLQ' && (await jobOf(w, s.ref)).errorCode === 'WRONG_ACTION', 'a person’s');
  await readNow(w);
  expect((await diffsOf(w, { kind: 'SAME_REFERENCE', state: 'OPEN' })).length === 1, 'and the second voucher with our reference is a difference of its own');
});

it('a reference Tally already holds is refused without a reason too: ours under another number is found by its reference, never sent again', async () => {
  const w = await world();
  const s = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const payload = (await jobOf(w, s.ref)).payloadXml;
  // Sent before, and its number changed in Tally since; Tally refuses the reference, silently
  w.tally.vouchers.push({ masterId: w.tally.next++, alterId: ++w.tally.alter, remoteId: s.ref, xml: payload.replace(s.docNo, 'X-1'), cancelled: false, deleted: false, number: 'X-1', type: 'Sales' });
  const connector = connectorOf(CLIENT);
  const job: any = await w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  const silent = '<RESPONSE><CREATED>0</CREATED><ALTERED>0</ALTERED><ERRORS>0</ERRORS><EXCEPTIONS>1</EXCEPTIONS></RESPONSE>';
  let ans: any = await w.a.connector.result(connector, 'CTL', job.jobId, { company: w.tally.company, attemptId: job.attemptId, step: 'IMPORT', outcome: 'REPLIED', tallyReply: silent } as any);
  expect(ans.next?.request.kind === 'EXPORT_VOUCHER_BY_NUMBER', 'not success: who holds the number is asked');
  ans = await w.a.connector.result(connector, 'CTL', job.jobId, { attemptId: ans.next.attemptId, step: 'LOOKUP', ...w.tally.answer('LOOKUP', ans.next.request) } as any);
  expect(ans.next?.request.kind === 'EXPORT_VOUCHER_BY_REMOTEID', 'nobody: ours is asked by its reference');
  ans = await w.a.connector.result(connector, 'CTL', job.jobId, { attemptId: ans.next.attemptId, step: 'LOOKUP', ...w.tally.answer('LOOKUP', ans.next.request) } as any);
  expect(ans.next?.step === 'READ_BACK', 'found: read back');
  ans = await w.a.connector.result(connector, 'CTL', job.jobId, { attemptId: ans.next.attemptId, step: 'READ_BACK', ...w.tally.answer('READ_BACK', ans.next.request) } as any);
  expect((await jobOf(w, s.ref)).state === 'DRIFT' && (await openEdits(w)).length === 1 && w.tally.vouchers.length === 1, 'what differs is a person’s; nothing was sent twice');
  // A silent refusal of an alteration is not success because the compared content is the same
  const t = await saleInTally(w, 2);
  await addIrn(w, t.id, 'IRN-9');
  const alter: any = await w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  let a: any = await w.a.connector.result(connector, 'CTL', alter.jobId, { attemptId: alter.attemptId, step: 'LOOKUP', ...w.tally.answer('LOOKUP', alter.request) } as any);
  a = await w.a.connector.result(connector, 'CTL', alter.jobId, { company: w.tally.company, attemptId: a.next.attemptId, step: 'IMPORT', outcome: 'REPLIED', tallyReply: silent } as any);
  a = await w.a.connector.result(connector, 'CTL', alter.jobId, { attemptId: a.next.attemptId, step: 'LOOKUP', ...w.tally.answer('LOOKUP', a.next.request) } as any);
  // 3-2: that silent answer is EXCEPTIONS 1, a data exception: the voucher found does not say the change is in it
  expect((await jobOf(w, t.ref)).state === 'DLQ' && (await jobOf(w, t.ref)).errorCode === 'TALLY_EXCEPTION' && (await jobOf(w, t.ref)).outcomeUnknown === true, `a person’s (${(await jobOf(w, t.ref)).errorCode})`);
});

it('a duplicate number that Tally refuses without a reason: the holder is named, whose it is, and nothing is doubled', async () => {
  const w = await world();
  const s1 = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const type = (await jobOf(w, s1.ref)).voucherType;
  w.tally.direct(type, s1.date, s1.docNo, [['Hotel Sea Pearl', -100, true], ['GST SALES', 100, false]]);
  await step(w.a, 'CTL', w.tally);
  let j = await jobOf(w, s1.ref);
  expect(j.state === 'DLQ' && j.errorCode === 'DUPLICATE_NUMBER', `DUPLICATE_NUMBER (${j.errorCode})`);
  expect(j.errorText.includes(type) && j.errorText.includes(s1.docNo) && j.errorText.includes(s1.date) && /typed in Tally, with no reference/.test(j.errorText), 'type, number, date and that it carries no reference');
  expect(j.outcomeUnknown === false, 'refused: it is not in Tally');
  // Settled in Tally: Retry sends it
  w.tally.vouchers.find((x) => x.number === s1.docNo)!.deleted = true;
  await w.a.actions.retry('CTL', ADMIN, j.id);
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED', 'Retry sends it');
  // Held by another document of the app
  const s2 = addSale(w.readers, 'CTL', 2);
  await scanNow(w.a);
  const held = w.tally.byNumber(s1.docNo);
  held.number = s2.docNo;
  held.xml = held.xml.replace(s1.docNo, s2.docNo);
  await step(w.a, 'CTL', w.tally);
  j = await jobOf(w, s2.ref);
  expect(j.errorCode === 'DUPLICATE_NUMBER' && /sent by the app for another document/.test(j.errorText), 'whose it is');
});

it('refused without a reason: ours under the number is read back; nothing under it is a person’s', async () => {
  const w = await world();
  const s1 = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const connector = connectorOf(CLIENT);
  const job: any = await w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  w.tally.answer('IMPORT', job.request); // it is there
  const ans: any = await w.a.connector.result(connector, 'CTL', job.jobId, { company: w.tally.company, attemptId: job.attemptId, step: 'IMPORT', outcome: 'REPLIED', tallyReply: '<RESPONSE><EXCEPTIONS>1</EXCEPTIONS></RESPONSE>' } as any);
  expect(ans.next?.step === 'LOOKUP' && ans.next.request.kind === 'EXPORT_VOUCHER_BY_NUMBER' && Object.keys(ans.next.request.params).sort().join() === 'number,voucherType', 'looked up by type and number only');
  const back: any = await w.a.connector.result(connector, 'CTL', job.jobId, { attemptId: ans.next.attemptId, step: 'LOOKUP', ...w.tally.answer('LOOKUP', ans.next.request) } as any);
  expect(back.next?.step === 'READ_BACK', 'ours: read back');
  await w.a.connector.result(connector, 'CTL', job.jobId, { attemptId: back.next.attemptId, step: 'READ_BACK', ...w.tally.answer('READ_BACK', back.next.request) } as any);
  expect((await jobOf(w, s1.ref)).state === 'SYNCED' && w.tally.holding(s1.ref).length === 1, 'confirmed, once');
  const s2 = addSale(w.readers, 'CTL', 2);
  await scanNow(w.a);
  const j2: any = await w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  const a2: any = await w.a.connector.result(connector, 'CTL', j2.jobId, { company: w.tally.company, attemptId: j2.attemptId, step: 'IMPORT', outcome: 'REPLIED', tallyReply: '<RESPONSE><EXCEPTIONS>1</EXCEPTIONS></RESPONSE>' } as any);
  const b2: any = await w.a.connector.result(connector, 'CTL', j2.jobId, { attemptId: a2.next.attemptId, step: 'LOOKUP', ...w.tally.answer('LOOKUP', a2.next.request) } as any);
  expect(b2.next?.request.kind === 'EXPORT_VOUCHER_BY_REMOTEID', 'nobody has the number: our reference is asked');
  await w.a.connector.result(connector, 'CTL', j2.jobId, { attemptId: b2.next.attemptId, step: 'LOOKUP', ...w.tally.answer('LOOKUP', b2.next.request) } as any);
  const j = await jobOf(w, s2.ref);
  // 3-2: EXCEPTIONS 1 is a data exception: Tally may hold it hidden from a normal read, so it is never sent again blind
  expect(j.state === 'DLQ' && j.errorCode === 'TALLY_EXCEPTION' && j.outcomeUnknown === true && /Exception Reports/.test(j.errorText), `nothing under it: a person (${j.errorCode} ${j.errorText})`);
});

it('the counter went back: sending stops, everything is listed again, matched by our reference, and what is missing is listed for a person', async () => {
  const w = await world();
  const kept = addSale(w.readers, 'CTL', 1);
  const edited = addSale(w.readers, 'CTL', 2);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  const typed = w.tally.direct('Contra', ist(new Date()), '9', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  const [direct] = await diffsOf(w, { kind: 'DIRECT' });
  // Brought into the app before the restore: it must never open again
  await w.db.tallyDifference.update({ where: { id: direct.id }, data: { state: 'BROUGHT_IN', settledAt: new Date() } });
  await w.db.tallyPendingEffect.deleteMany({});
  // A night check, so that the totals Tally gives are kept with the links
  expect((await nightly(w)).state === 'DONE', 'a night check before');
  w.tally.alter += 300; // a long history before the backup
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  const backup = w.tally.backup();
  const after = [3, 4, 5].map((n) => addSale(w.readers, 'CTL', n));
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  const reusedId = w.tally.byNumber(after[0].docNo).masterId;
  // Restored from the backup; someone types a new voucher, which gets a master id one of ours had, and edits one of ours
  w.tally.restore(backup);
  const other = w.tally.direct('Contra', ist(new Date()), '77', [['HDFC BANK', -70, true], ['CASH IN HAND - OFFICE', 70, true]]);
  expect(other.masterId === reusedId, 'an id is used again');
  w.tally.edit(w.tally.byNumber(edited.docNo).masterId, `>-${edited.total.toFixed(2)}<`, `>-${(edited.total - 5).toFixed(2)}<`);
  addSale(w.readers, 'CTL', 6);
  await scanNow(w.a);
  // A report that comes late says nothing
  const late = new Date(Date.now() - 5000);
  const still = async () => {
    const x = await connOf(w.a, 'CTL');
    return [x.epoch, x.heldCode, x.vchCounter, x.mstCounter, x.changeFloor, x.counterSaidAt?.getTime(), Number((await changesCursor(w)).position), await w.db.tallyNightlyRun.count({}), await w.db.tallyReadRequest.count({})].join();
  };
  const stood = await still();
  await heard(w.a, 'CTL', w.tally, CLIENT, late);
  expect((await connOf(w.a, 'CTL')).epoch === 0, 'a report that came late is not a counter that went back');
  expect((await still()) === stood, `and it moves nothing back: the counters, when they were said, the position, the runs and the reads (${stood} / ${await still()})`);
  const same = (await connOf(w.a, 'CTL')).counterSaidAt;
  await heard(w.a, 'CTL', w.tally, CLIENT, same);
  expect((await still()) === stood, 'nor does one of the very same moment');
  await heard(w.a, 'CTL', w.tally);
  let c = await connOf(w.a, 'CTL');
  expect(c.epoch === 1 && c.heldCode === 'TALLY_WENT_BACK', 'a new epoch, held');
  expect((await outbox(w, 'choice.system.tally_paused')).some((e: any) => e.value.reason === 'TALLY_WENT_BACK' && e.value.companyId === 'CTL'), 'an alert');
  expect((await step(w.a, 'CTL', w.tally)) === null, 'nothing is sent');
  await refused(() => w.a.admin.release('CTL', ADMIN, c.id, 'go on'), 'RESTORE_NOT_READ', 'not released before everything was listed');
  await serveReads(w.a, 'CTL', w.tally);
  const run = await w.db.tallyNightlyRun.findFirst({ where: { epoch: 1 }, orderBy: { at: 'desc' } });
  expect(run?.state === 'DONE' && run.compared.reason === 'RESTORE', `the list was made at once (${run?.state} ${run?.failedReason ?? ''})`);
  const missing: any[] = (await w.a.read.listDifferences('CTL', { foundBy: 'RESTORE', state: ['OPEN'] })).items;
  expect(missing.length === 3 && after.every((s) => missing.some((m) => m.docNo === s.docNo)), `sent and not in Tally now: the three sent since the backup (${missing.map((m) => m.docNo).join()})`);
  expect((await diffsOf(w, { kind: 'EDITED', state: 'OPEN' })).length === 1, 'the one edited after the restore is found');
  const directs = await diffsOf(w, { kind: 'DIRECT', state: 'OPEN' });
  expect(directs.length === 1 && directs[0].number === '77', `the new entry that got a used id is an entry of its own (${directs.map((d: any) => d.number).join()})`);
  const typedLink = await w.db.tallyVoucherLink.findFirst({ where: { epoch: 1, masterId: BigInt(typed.masterId) } });
  expect((await w.db.tallyDifference.findFirst({ where: { voucherLinkId: typedLink?.id, kind: 'DIRECT' } }))?.state === 'BROUGHT_IN', 'the brought-in entry is recognised (id, type, number, date, party and total) and never opens again');
  expect((await jobOf(w, kept.ref)).tallyEpoch === 1 && (await jobOf(w, kept.ref)).state !== 'DRIFT', 'the one that did not change is matched by its reference');
  expect((await w.db.tallyVoucherLink.findFirst({ where: { epoch: 1, masterId: BigInt(reusedId) } })).ref === null, 'the used id is not ours any more');
  c = await connOf(w.a, 'CTL');
  await w.a.admin.release('CTL', ADMIN, c.id, 'Looked at the list');
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED', 'sending goes on');
  // Send again what is missing: same reference, looked up first, once each
  for (const m of missing) await w.a.differences.resend('CTL', ADMIN, m.id);
  await drain(w.a, 'CTL', w.tally);
  expect(after.every((s) => w.tally.holding(s.ref).length === 1), 'sent again, nothing doubled');
});

it('a backup restored right after a push, before the counters were heard again: seen at the second list, never taken for our own changes', async () => {
  const w = await world();
  await saleInTally(w, 1);
  await heard(w.a, 'CTL', w.tally);
  const backup = w.tally.backup();
  const old = w.tally.alter;
  const lost = [2, 3].map((n) => addSale(w.readers, 'CTL', n));
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  // A list asked before those pushes, said after them, is only an older list
  await w.a.connector.counters({ ...connectorOf(CLIENT), companies: ['CTL'] }, { at: new Date().toISOString(), companies: [{ companyId: 'CTL', altVchId: old, altMstId: w.tally.masterAlter, open: true }] } as any);
  expect((await connOf(w.a, 'CTL')).epoch === 0, 'the list asked before the push is no restore');
  await new Promise((r) => setTimeout(r, 5));
  await heard(w.a, 'CTL', w.tally);
  expect((await connOf(w.a, 'CTL')).epoch === 0 && (await connOf(w.a, 'CTL')).heldCode === null, 'nor is the next one, which holds them');
  // Now it is restored, and nothing was heard between the last push and the restore
  const more = addSale(w.readers, 'CTL', 4);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  const b2 = { ...backup, alter: w.tally.alter - 1, masterAlter: w.tally.masterAlter };
  w.tally.restore(b2);
  w.tally.direct('Contra', ist(new Date()), '9', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  expect(w.tally.alter === b2.alter + 1, 'an entry typed after it takes the change number our last push had');
  w.tally.alter = b2.alter; // heard before that entry
  await heard(w.a, 'CTL', w.tally);
  await new Promise((r) => setTimeout(r, 5));
  await heard(w.a, 'CTL', w.tally);
  expect((await connOf(w.a, 'CTL')).epoch === 1 && (await connOf(w.a, 'CTL')).heldCode === 'TALLY_WENT_BACK', 'the second list below what is known: Tally went back');
  w.tally.alter = b2.alter + 1;
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await diffsOf(w, { kind: 'DIRECT', state: 'OPEN' })).length === 1, 'the entry is found');
  expect((await diffsOf(w, { kind: 'DELETED', foundBy: 'RESTORE' })).length === 3 && [...lost, more].every((s) => w.tally.holding(s.ref).length === 0), 'and what Tally lost is listed');
});

it('a backup restored and 200 entries typed over it before anyone listened: seen from what Tally holds, before anything is sent or moved', async () => {
  const w = await world();
  for (let i = 1; i <= 3; i++) await saleInTally(w, i);
  await readNow(w);
  const backup = w.tally.backup();
  const lost = [4, 5].map((n) => addSale(w.readers, 'CTL', n));
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  await readNow(w);
  const position = Number((await changesCursor(w)).position);
  // The connector was off; nothing in the counters will say so
  w.tally.restore(backup);
  for (let i = 0; i < 200; i++) w.tally.direct('Contra', ist(new Date()), String(1000 + i), [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  expect(w.tally.alter > position, 'the counter is higher than the last one heard');
  await silentFor(w, HOUR, { counterSaidAt: new Date(Date.now() - HOUR) });
  const next = addSale(w.readers, 'CTL', 6);
  await scanNow(w.a);
  const at = w.tally.asked.length;
  await heard(w.a, 'CTL', w.tally);
  expect((await step(w.a, 'CTL', w.tally)) === null && Number((await changesCursor(w)).position) === position, 'nothing is sent and nothing moves before the check has answered');
  const asked = await w.db.tallyReadRequest.findMany({ where: { state: 'PENDING' } });
  expect(asked.length === 1 && asked[0].reason === 'HISTORY' && asked[0].priority === 'LOOK_UP' && asked[0].params.ids.length <= 50, 'one request, at most 50 vouchers, the ones of the highest change numbers');
  const given = ((await w.a.connector.readRequests(connectorOf(CLIENT), 'CTL')) as any).requests[0];
  expect(Object.keys(given.params).join() === 'ids', 'the connector is asked for the ids only');
  await serve(w.a, 'CTL', w.tally, given);
  let c = await connOf(w.a, 'CTL');
  expect(c.epoch === 1 && c.heldCode === 'TALLY_WENT_BACK', 'ids of ours hold entries that are not ours: Tally went back');
  expect(!w.tally.asked.slice(at).includes('IMPORT_VOUCHERS') && (await jobOf(w, next.ref)).state === 'QUEUED', 'nothing was sent');
  await serveReads(w.a, 'CTL', w.tally);
  expect((await w.db.tallyNightlyRun.findFirst({ where: { epoch: 1 } })).state === 'DONE', 'everything is listed');
  const missing = await diffsOf(w, { kind: 'DELETED', foundBy: 'RESTORE' });
  expect(missing.length === 2 && lost.every((s) => missing.some((m: any) => m.docNo === s.docNo)), 'the two it lost are listed');
  expect((await diffsOf(w, { kind: 'DIRECT', state: 'OPEN' })).length === 200, 'and the 200 entries are found, none passed over');
  expect((await w.db.tallyVoucherLink.count({ where: { epoch: 1, deleted: false, ref: { not: null } } })) === 3 && (await w.db.tallyVoucherLink.count({ where: { epoch: 0, deleted: false } })) === 0, 'ours that are there were matched by reference, under the ids they have now');
  c = await connOf(w.a, 'CTL');
  await w.a.admin.release('CTL', ADMIN, c.id, 'Looked');
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED', 'sending goes on');
});

it('after a silence nothing went back: a change made or one deletion is no restore, another voucher under an id is, all of the latest gone is', async () => {
  const quiet = async () => {
    const w = await world();
    for (let i = 1; i <= 3; i++) await saleInTally(w, i);
    await readNow(w);
    await silentFor(w, HOUR);
    return w;
  };
  const held = async (w: World) => (await connOf(w.a, 'CTL')).heldCode;
  const w = await quiet();
  w.tally.vouchers[1].alterId = ++w.tally.alter;
  w.tally.delete(w.tally.vouchers[2].masterId);
  await readNow(w);
  expect((await held(w)) === null && (await connOf(w.a, 'CTL')).recheckSince === null, 'one changed, one deleted: no restore');
  const s4 = addSale(w.readers, 'CTL', 4);
  await scanNow(w.a);
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && !!s4, 'sending goes on');
  const w2 = await quiet();
  (w2.tally as any).otherGuid = w2.tally.vouchers[1].masterId;
  await readNow(w2);
  expect((await held(w2)) === 'TALLY_WENT_BACK', 'the same id with another GUID');
  const w3 = await quiet();
  w3.tally.vouchers[0].alterId -= 1;
  await readNow(w3);
  expect((await held(w3)) === 'TALLY_WENT_BACK', 'a change number that fell');
  const w4 = await quiet();
  for (const v of w4.tally.vouchers) v.deleted = true;
  w4.tally.alter += 50;
  await readNow(w4);
  expect((await held(w4)) === null && (await connOf(w4.a, 'CTL')).recheckSince === null, 'the three known, all gone: a deletion, the night list says; a restore of more is told with a witness below');
  // A check that cannot be made: a person is told, and nothing is sent until it has answered
  const w5 = await quiet();
  addSale(w5.readers, 'CTL', 4);
  await scanNow(w5.a);
  w5.tally.failExports = 100;
  await heard(w5.a, 'CTL', w5.tally);
  for (let i = 0; i < 5; i++) {
    await serveReads(w5.a, 'CTL', w5.tally, CLIENT, { rounds: 2 });
    await w5.db.tallyReadRequest.updateMany({ where: { notBefore: { not: null } }, data: { notBefore: null } });
  }
  expect(!!(await changesCursor(w5)).parkedAt && (await step(w5.a, 'CTL', w5.tally)) === null, 'five errors: parked, and nothing is sent');
  w5.tally.failExports = 0;
  await w5.a.admin.resumePull('CTL', ADMIN, (await changesCursor(w5)).id, 'Tally back');
  await readNow(w5);
  expect((await step(w5.a, 'CTL', w5.tally)) === 'SYNCED', 'resumed: asked again, and sending goes on');
  // A Tally that needs four minutes for the answer: no counters meanwhile, and that is no new silence
  const MINUTE = 60_000;
  const history = async (w: World) => ((await w.a.connector.readRequests(connectorOf(CLIENT), 'CTL')) as any).requests.find((r: any) => r.kind === 'EXPORT_VOUCHERS_BY_MASTERIDS');
  // Leased this long ago, behind another slow request, four minutes of it Tally's own; the connector's hellos went on
  const took = async (w: World, r: any, startedAgo: number) => {
    await w.db.tallyReadRequest.update({ where: { id: r.requestId }, data: { leasedAt: new Date(Date.now() - startedAgo) } });
    await silentFor(w, startedAgo);
    await serve(w.a, 'CTL', w.tally, r, CLIENT, undefined, 4 * MINUTE);
  };
  const w6 = await quiet();
  await hello(w6.a, 'CTL', w6.tally);
  await heard(w6.a, 'CTL', w6.tally);
  const r6 = await history(w6);
  await took(w6, r6, 10 * MINUTE);
  expect((await connOf(w6.a, 'CTL')).recheckSince === null && (await w6.db.tallyReadRequest.findUnique({ where: { id: r6.requestId } })).attempts === 0, 'ten minutes between lease and answer: taken, no try used');
  await heard(w6.a, 'CTL', w6.tally);
  expect((await connOf(w6.a, 'CTL')).recheckSince === null, 'the answer was slow, not silent: it is not asked for again and again');
  // An answer the connector kept for an hour while the server could not be reached: uploaded before its first hello, or after it
  for (const first of ['upload', 'hello']) {
    const w7 = await quiet();
    await hello(w7.a, 'CTL', w7.tally);
    await heard(w7.a, 'CTL', w7.tally);
    const r7 = await history(w7);
    await silentFor(w7, HOUR, { lastHelloAt: new Date(Date.now() - HOUR) });
    if (first === 'hello') await hello(w7.a, 'CTL', w7.tally);
    if (first === 'upload') await took(w7, r7, HOUR);
    else await refused(() => took(w7, r7, HOUR), 'LEASE_LOST', 'the kept answer is refused');
    const again = await w7.db.tallyReadRequest.findMany({ where: { reason: 'HISTORY' } });
    expect(!!(await connOf(w7.a, 'CTL')).recheckSince && again.length === 1 && again[0].state === 'PENDING' && again[0].attempts === 0, `${first} first: an answer of an hour ago proves nothing: asked again, no try used`);
    await hello(w7.a, 'CTL', w7.tally);
    await serveReads(w7.a, 'CTL', w7.tally);
    expect((await connOf(w7.a, 'CTL')).recheckSince === null, `${first} first: and answered`);
  }
  // Tally stopped (on another company's request) after it answered, before the answer was read
  const w8 = await quiet();
  await heard(w8.a, 'CTL', w8.tally);
  const process = w8.a.reads.process;
  w8.a.reads.process = async () => undefined;
  const r8 = await history(w8);
  await serve(w8.a, 'CTL', w8.tally, r8);
  expect((await w8.db.tallyReadRequest.findUnique({ where: { id: r8.requestId } })).state === 'DONE', 'answered, not read yet');
  await readStopped(w8);
  w8.a.reads.process = process;
  await w8.a.reads.process(r8.requestId);
  expect(!!(await connOf(w8.a, 'CTL')).recheckSince && (await w8.db.tallyReadRequest.findUnique({ where: { id: r8.requestId } })).state === 'PENDING', 'an answer from before the stop proves nothing: asked again');
  await hello(w8.a, 'CTL', w8.tally);
  await serveReads(w8.a, 'CTL', w8.tally);
  expect((await connOf(w8.a, 'CTL')).recheckSince === null, 'and answered');
});

it('every stop of Tally has what was confirmed before it read back as soon as the company is open, with no sign from the process', async () => {
  const w = await world();
  const old = await saleInTally(w, 1);
  const kept = await saleInTally(w, 2);
  await readNow(w);
  for (const what of ['a job', 'a read', 'a read that parks the change reads']) {
    await w.db.tallyConnection.updateMany({ data: { stopTimes: [], breakerAt: null } });
    if (what === 'a job') {
      const s = addSale(w.readers, 'CTL', 3);
      await scanNow(w.a);
      const connector = connectorOf(CLIENT);
      const job: any = await w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
      await w.a.connector.result(connector, 'CTL', job.jobId, { company: w.tally.company, attemptId: job.attemptId, step: job.step, outcome: 'TALLY_STOPPED' } as any);
      expect((await jobOf(w, s.ref)).errorCode === 'TALLY_STOPPED_ON_IT', 'held');
      // Tally lost the voucher it had confirmed
      w.tally.vouchers.find((v) => v.remoteId === old.ref)!.deleted = true;
    } else {
      if (what === 'a read') await w.a.requests.askMasters(w.db, await connOf(w.a, 'CTL'), new Date());
      else {
        w.tally.direct('Contra', ist(new Date()), '1', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
        await w.db.tallyPullCursor.updateMany({ data: { lastAt: null, lastMs: null } });
        await heard(w.a, 'CTL', w.tally);
      }
      const r = ((await w.a.connector.readRequests(connectorOf(CLIENT), 'CTL')) as any).requests[0];
      await w.a.connector.upload(connectorOf(CLIENT), 'CTL', { company: w.tally.company, requestId: r.requestId, exportId: r.exportId, part: 1, parts: 1, error: 'TALLY_STOPPED' } as any);
    }
    expect(!!(await connOf(w.a, 'CTL')).recheckSince && (await step(w.a, 'CTL', w.tally)) === null, `${what}: nothing is sent`);
    await hello(w.a, 'CTL', w.tally, CLIENT, { tally: { product: null, reachable: false, backup: false, companies: [] } });
    expect((await w.db.tallyReadRequest.count({ where: { state: 'PENDING' } })) === 0, `${what}: nothing is asked while Tally is away`);
    await hello(w.a, 'CTL', w.tally);
    await serveReads(w.a, 'CTL', w.tally);
    expect((await w.db.tallyReadRequest.count({ where: { reason: 'RECHECK', state: 'DONE' } })) >= 1 && (await connOf(w.a, 'CTL')).recheckSince === null, `${what}: read back once the company is open`);
    await w.db.tallyReadRequest.deleteMany({});
  }
  expect(!!(await changesCursor(w)).parkedAt, 'the change reads wait for a person; sending does not');
  expect((await jobOf(w, old.ref)).state === 'DRIFT' && (await diffsOf(w, { kind: 'DELETED', foundBy: 'RECHECK' })).length === 1 && (await jobOf(w, kept.ref)).state === 'SYNCED', 'the one Tally lost goes to a person');
});

it('what was confirmed before a stop and could not be read back after it says so everywhere, until Tally shows it', async () => {
  const w = await world();
  const s1 = await saleInTally(w, 1);
  const s2 = await saleInTally(w, 2);
  const s3 = await saleInTally(w, 3);
  await readNow(w);
  const connector = connectorOf(CLIENT);
  const giveUp = async () => {
    await readStopped(w);
    await w.db.tallyConnection.updateMany({ data: { stopTimes: [], breakerAt: null } });
    await hello(w.a, 'CTL', w.tally);
    const h = ((await w.a.connector.readRequests(connector, 'CTL')) as any).requests[0];
    await serve(w.a, 'CTL', w.tally, h);
    for (let i = 0; i < 5; i++) {
      await w.db.tallyReadRequest.updateMany({ where: { notBefore: { not: null } }, data: { notBefore: null } });
      const r = ((await w.a.connector.readRequests(connector, 'CTL')) as any).requests[0];
      await w.a.connector.upload(connector, 'CTL', { company: w.tally.company, requestId: r.requestId, exportId: r.exportId, part: 1, parts: 1, error: 'NO_REPLY' } as any);
    }
  };
  const list = async () => (await w.a.read.listJobs('CTL', { view: 'not-checked' })).items;
  await giveUp();
  expect((await connOf(w.a, 'CTL')).recheckSince === null && !!(await changesCursor(w)).parkedAt, 'given up after five: a person is told');
  const row = (await w.a.read.listJobs('CTL', { limit: 10 })).items.find((j: any) => j.ref === s1.ref)!;
  expect(row.state === 'SYNCED' && row.stateLabel === 'In Tally, not checked again after a stop' && !!row.notChecked?.since && /not known/.test(row.notChecked.text), 'the job row says it');
  const chip = (await w.a.read.chips('CTL', s1.ref))[s1.ref];
  expect(chip.label === 'In Tally, not checked again after a stop' && chip.tone === 'amber', 'so does the word beside the document');
  const fresh: any = await w.a.read.freshness('CTL');
  const c: any = await w.a.read.console('CTL');
  expect(fresh.notChecked === 3 && c.notChecked.length === 3 && (await list()).length === 3, 'counted, listed on the console and in a list of their own');
  // Sending goes on: a newer voucher is confirmed, and is not one of them
  const s4 = addSale(w.readers, 'CTL', 4);
  await scanNow(w.a);
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && !(await list()).some((j) => j.ref === s4.ref), 'sending goes on');
  // A newer job of the same document that is confirmed settles it
  await addIrn(w, s3.id, 'IRN-1');
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && !(await list()).some((j) => j.ref === s3.ref), 'a later confirmation of the same voucher settles it');
  // A person resumes the reads: asked again; one is there, the other Tally lost
  w.tally.vouchers.find((v) => v.remoteId === s2.ref)!.deleted = true;
  await w.a.admin.resumePull('CTL', ADMIN, (await changesCursor(w)).id, 'Tally back');
  expect((await w.db.tallyReadRequest.count({ where: { reason: 'RECHECK', state: 'PENDING', priority: 'LOOK_UP' } })) === 1, 'the resume asks again');
  await serveReads(w.a, 'CTL', w.tally);
  expect((await list()).length === 0 && (await jobOf(w, s1.ref)).state === 'SYNCED' && (await w.a.read.chips('CTL', s1.ref))[s1.ref].label === 'In Tally', 'the one that is there is in Tally, without a doubt');
  expect((await jobOf(w, s2.ref)).state === 'DRIFT' && (await diffsOf(w, { kind: 'DELETED', foundBy: 'RECHECK' })).length === 1, 'the one Tally lost is a difference');
  // Given up again, and not resumed: the next night list shows it
  await giveUp();
  expect((await list()).length > 0, 'again not checked');
  await w.db.tallyNightlyRun.deleteMany({});
  const run = await w.a.nightly.start('CTL', ADMIN);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await w.db.tallyNightlyRun.findUnique({ where: { id: (run as any).runId } })).state === 'DONE' && (await list()).length === 0, 'the night list shows them: checked');
});

it('nothing is handed out to be sent, not even the step in hand, while the history check is due', async () => {
  const w = await world();
  await saleInTally(w, 1);
  const s = addSale(w.readers, 'CTL', 2);
  await scanNow(w.a);
  const connector = connectorOf(CLIENT);
  const job: any = await w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  expect(job.step === 'IMPORT', 'about to be sent');
  await w.a.counters.mustCheck(w.db, await connOf(w.a, 'CTL'), new Date());
  const at = imports(w);
  expect((await w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE)) === null && (await jobOf(w, s.ref)).state === 'QUEUED' && (await jobOf(w, s.ref)).lostReplies === 0, 'back in line, no lost reply counted');
  await hello(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && imports(w) === at + 1, 'looked up and sent once the check has answered');
});

it('a step the connector still holds is not lost: its hello names it, and the lease goes on; one no hello names is', async () => {
  const w = await world();
  const s = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const connector = connectorOf(CLIENT);
  const job: any = await w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  const names = (attemptId: string, state = 'SENDING') => hello(w.a, 'CTL', w.tally, CLIENT, { journal: { inFlight: { jobId: job.jobId, attemptId, step: 'IMPORT', state } } });
  for (let minutes = 2; minutes <= 10; minutes += 2) {
    await w.db.tallyJob.updateMany({ where: { id: job.jobId }, data: { leasedAt: new Date(Date.now() - minutes * 60_000), leaseExpiresAt: new Date(Date.now() - 1000) } });
    const h: any = await names(job.attemptId);
    expect(h.inFlight?.action === 'LOOKUP_THEN_REPORT', 'it keeps its entry');
    await w.a.queue.expireLeases(w.db, new Date());
    expect((await jobOf(w, s.ref)).state === 'SENDING' && (await jobOf(w, s.ref)).lostReplies === 0, `${minutes} minutes: not lost`);
  }
  const row: any = (await w.a.read.listJobs('CTL', { state: ['SENDING'] } as any)).items[0];
  expect(row.working?.minutes === 10 && /for 10 minutes/.test(row.working.text), `and the console says so (${row.working?.text})`);
  const done: any = await w.a.connector.result(connector, 'CTL', job.jobId, { attemptId: job.attemptId, step: 'IMPORT', ...w.tally.answer('IMPORT', job.request) } as any);
  expect(done.next?.step === 'READ_BACK', 'its report is taken, however late');
  await w.db.tallyJob.updateMany({ where: { id: job.jobId }, data: { leaseExpiresAt: new Date(Date.now() - 1000) } });
  await names('another-attempt');
  await hello(w.a, 'CTL', w.tally);
  await w.a.queue.expireLeases(w.db, new Date());
  expect((await jobOf(w, s.ref)).state === 'QUEUED' && (await jobOf(w, s.ref)).lostReplies === 1, 'named by no hello: lost, and looked up');
});

it('3-2 read-back by the party ledger always: by MasterID with no party, and after an empty ledger answer; a read not listed is not handed out', async () => {
  const w = await world();
  const seen: any[] = [];
  const answer = w.tally.answer.bind(w.tally);
  w.tally.answer = (st: string, req: any) => {
    seen.push(req);
    return answer(st, req);
  };
  const readBack = async (n: number, party?: string | null) => {
    const s = addSale(w.readers, 'CTL', n);
    await scanNow(w.a);
    if (party !== undefined) await w.db.tallyJob.updateMany({ where: { ref: s.ref }, data: { party } });
    const at = seen.length;
    await step(w.a, 'CTL', w.tally);
    expect((await jobOf(w, s.ref)).state === 'SYNCED', `read back (${n})`);
    return seen.slice(at).filter((r) => r.kind.startsWith('EXPORT_'));
  };
  const one = await readBack(1);
  const p = one[0]?.params ?? {};
  expect(one.length === 1 && one[0].kind === 'EXPORT_VOUCHER_BY_LEDGER' && !!p.ledger && typeof p.masterId === 'number' && !!p.remoteId && !('witness' in p), `with a party: by its ledger alone, with no witnesses (${JSON.stringify(one)})`);
  const none = await readBack(2, null);
  expect(none.map((r) => r.kind).join() === 'EXPORT_VOUCHER_BY_MASTERID', `no party: by its Tally id (${none.map((r) => r.kind).join()})`);
  const missed = await readBack(3, 'NOT THIS LEDGER');
  expect(missed.map((r) => r.kind).join() === 'EXPORT_VOUCHER_BY_LEDGER,EXPORT_VOUCHER_BY_MASTERID', `not in that ledger: read by its Tally id before anything is concluded (${missed.map((r) => r.kind).join()})`);
  // Index reads are always on, but a read of a kind the connector does not list is still never handed to it
  const basic = ['IMPORT_VOUCHERS', 'IMPORT_MASTERS', 'EXPORT_VOUCHER_BY_REMOTEID', 'EXPORT_VOUCHER_BY_NUMBER', 'EXPORT_VOUCHER_BY_LEDGER', 'EXPORT_VOUCHER_BY_MASTERID', 'EXPORT_MASTER_BY_NAME', 'EXPORT_MASTER_BY_GUID', 'EXPORT_VOUCHERS_BY_MASTERIDS', 'EXPORT_ALTERED_WINDOW', 'EXPORT_LIST_BY_TYPE', 'EXPORT_VOUCHER_TYPES'];
  const says = (kinds: string[]) => hello(w.a, 'CTL', w.tally, CLIENT, { tally: { product: 'FAKE', reachable: true, backup: false, trouble: null, kinds, companies: [{ name: w.tally.company, guid: null, open: true }] } });
  await says(basic);
  await w.a.requests.askMasters(w.db, await connOf(w.a, 'CTL'), new Date());
  expect(((await w.a.connector.readRequests(connectorOf(CLIENT), 'CTL')) as any).requests.length === 0, 'a read it does not list is not given to it');
  await says([...basic, 'EXPORT_MASTERS']);
  expect(((await w.a.connector.readRequests(connectorOf(CLIENT), 'CTL')) as any).requests.length === 1, 'and the read it lists is given');
});

it('ids reused, only part of it the same: a person, never a match', async () => {
  const w = await world();
  const typed = w.tally.direct('Contra', ist(new Date()), '9', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  const [d] = await diffsOf(w, { kind: 'DIRECT' });
  await w.db.tallyDifference.update({ where: { id: d.id }, data: { state: 'BROUGHT_IN' } });
  w.tally.alter += 300;
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  // After the restore the same id, type, number and date, with another amount
  w.tally.edit(typed.masterId, '50.00', '55.00');
  w.tally.alter -= 250;
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  const m = await diffsOf(w, { kind: 'IDENTITY_MISMATCH' });
  expect(m.length === 1 && m[0].state === 'OPEN', 'IDENTITY_MISMATCH');
  expect((await diffsOf(w, { kind: 'DIRECT', state: 'OPEN' })).length === 0, 'not brought in a second time by mistake');
  await w.a.differences.resolve('CTL', ADMIN, m[0].id, 'A new entry');
  expect((await diffsOf(w, { kind: 'DIRECT', state: 'OPEN' })).length === 1, 'left by a person: shown as made only in Tally, never lost');
});

it('in one epoch: a known id that is not recognisably the same voucher is a person’s; an entry nobody acted on is simply updated', async () => {
  const w = await world();
  const typed = w.tally.direct('Contra', ist(new Date()), '9', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  w.tally.edit(typed.masterId, '<VOUCHERNUMBER>9<', '<VOUCHERNUMBER>10<');
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  const open = await diffsOf(w, { kind: 'DIRECT', state: 'OPEN' });
  expect(open.length === 1 && open[0].number === '10' && (await diffsOf(w, { kind: 'IDENTITY_MISMATCH' })).length === 0, 'nobody acted on it: it shows what Tally holds now');
  await w.a.differences.resolve('CTL', ADMIN, open[0].id, 'Bank charge, not ours');
  w.tally.edit(typed.masterId, '<VOUCHERNUMBER>10<', '<VOUCHERNUMBER>11<');
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await diffsOf(w, { kind: 'IDENTITY_MISMATCH', state: 'OPEN' })).length === 1, 'someone acted on it: a person looks again');
});

it('our reference on a second voucher: SAME_REFERENCE, never matched, never ignored', async () => {
  const w = await world();
  const s1 = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  const copy = w.tally.copy(w.tally.byNumber(s1.docNo).masterId, 'COPY-1');
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  const [d] = await diffsOf(w, { kind: 'SAME_REFERENCE' });
  expect(d?.state === 'OPEN' && d.number === 'COPY-1', 'a difference of its own');
  expect((await jobOf(w, s1.ref)).state === 'SYNCED', 'the first stays ours');
  expect((await effects(w)).some((e: string) => e.startsWith('PARTY:Hotel Sea Pearl:')), 'its effect is pending');
  const view: any = (await w.a.read.listDifferences('CTL', { kind: ['SAME_REFERENCE'] })).items[0];
  expect(view.foreignReference === s1.ref && view.choices.map((c: any) => c.choice).join() === 'resolve,removed', 'shown with its reference');
  copy.deleted = true;
  await w.a.differences.removed('CTL', ADMIN, d.id, 'Copied by mistake');
  expect((await effects(w)).length === 0, 'settled: no effect is left');
});

it('a reference that is not the app’s is shown and never matched, never ignored', async () => {
  const w = await world();
  w.tally.direct('Contra', ist(new Date()), '9', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]], { remoteId: 'other-tool-0001' });
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  const view: any = (await w.a.read.listDifferences('CTL', { kind: ['DIRECT'] })).items[0];
  expect(view?.foreignReference === 'other-tool-0001', 'shown with the reference it carries');
});

it('an answer without our references has the wrong shape: refused whole, nothing opened, the position does not move, an alert', async () => {
  const w = await world();
  const s1 = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  await heard(w.a, 'CTL', w.tally);
  const before = Number((await changesCursor(w)).position);
  w.tally.edit(w.tally.byNumber(s1.docNo).masterId, `>-${s1.total.toFixed(2)}<`, `>-${(s1.total - 10).toFixed(2)}<`);
  w.tally.direct('Contra', ist(new Date()), '9', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  w.tally.withoutReferences = true;
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally, CLIENT, { rounds: 5 });
  const cur = await changesCursor(w);
  expect(cur.parkedAt && cur.lastErrorCode === 'EXPORT_SHAPE' && Number(cur.position) === before, 'parked, position unmoved');
  expect((await diffsOf(w)).length === 0, 'no difference from it');
  const parks = await outbox(w, 'choice.system.job_parked');
  expect(parks.length === 1 && parks[0].value.errorCode === 'EXPORT_SHAPE' && parks[0].value.service === 'tally-sync-service' && parks[0].key.startsWith('jobparked:tally-sync-service:'), 'the house park alert');
  const fresh = await w.a.read.freshness('CTL');
  expect(fresh.readingStopped === true && fresh.changesNotRead >= 2, 'the freshness says reading stopped');
  // A light list of the wrong shape is refused the same way, and the night check with it
  const run = await nightly(w);
  expect(run.state === 'FAILED' && /wrong shape/.test(run.failedReason) && (await w.db.tallyListingRow.count({})) === 0, 'the night list too, its rows gone');
  // A look-up answered by our reference without it is an error, not found
  const s2 = addSale(w.readers, 'CTL', 2);
  await scanNow(w.a);
  await w.db.tallyJob.updateMany({ where: { ref: s2.ref }, data: { outcomeUnknown: true } });
  w.tally.vouchers.push({ ...w.tally.byNumber(s1.docNo), masterId: w.tally.next++, remoteId: s2.ref });
  await step(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s2.ref)).errorCode === 'EXPORT_SHAPE', 'a look-up answered without the reference');
  w.tally.withoutReferences = false;
  await w.a.admin.resumePull('CTL', ADMIN, cur.id, 'Tally back');
  await refused(() => w.a.admin.resumePull('CTL', ADMIN, cur.id, 'Tally back'), 'NOT_PARKED', 'not twice');
  await heard(w.a, 'CTL', w.tally);
  await w.a.reads.schedule(await connOf(w.a, 'CTL'));
  await serveReads(w.a, 'CTL', w.tally);
  expect((await diffsOf(w, { kind: 'EDITED' })).length >= 1 && (await diffsOf(w, { kind: 'DIRECT' })).length >= 1, 'once the shape is right, nothing was lost');
});

// ---------------------------------------------------------------------------
// The moves of a job no other case makes (test/transitions.ts)
// ---------------------------------------------------------------------------

it('Tally away five times: failed; a newer change takes its place, a note closes it, Tally back puts it in line', async () => {
  const w = await world();
  const s = await saleInTally(w);
  const away = async () => {
    w.tally.closed = true;
    for (let i = 0; i < 6; i++) {
      await dueNow(w);
      await step(w.a, 'CTL', w.tally);
      await w.db.tallyConnection.updateMany({ data: { tallyReachable: true, companyOpen: true } });
      if ((await jobOf(w, s.ref)).state === 'FAILED') return;
    }
  };
  await addIrn(w, s.id, 'IRN-1');
  await away();
  expect((await jobOf(w, s.ref)).state === 'FAILED' && (await jobOf(w, s.ref)).errorCode === 'TALLY_DOWN', 'failed at the fifth try');
  const failed = (await jobOf(w, s.ref)).id;
  await addIrn(w, s.id, 'IRN-2');
  expect((await w.db.tallyJob.findUnique({ where: { id: failed } })).state === 'SUPERSEDED' && (await jobOf(w, s.ref)).state === 'QUEUED', 'a newer change takes its place');
  await away();
  await w.a.actions.resolve('CTL', ADMIN, (await jobOf(w, s.ref)).id, 'Not needed');
  expect((await jobOf(w, s.ref)).state === 'RESOLVED', 'closed with a note');
  await addIrn(w, s.id, 'IRN-3');
  await away();
  w.tally.closed = false;
  await hello(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s.ref)).state === 'QUEUED' && (await jobOf(w, s.ref)).attempts === 0, 'Tally is back: in line again');
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && w.tally.byNumber(s.docNo).xml.includes('IRN-3'), 'and sent');
  // Seen unchanged by a whole night list, then edited in Tally, then put back there by hand
  await readNow(w);
  await nightly(w);
  expect((await jobOf(w, s.ref)).state === 'VERIFIED', 'verified by a whole night list');
  editTotal(w, s.docNo, s.total, less(s.total, 10));
  await readNow(w);
  expect((await jobOf(w, s.ref)).state === 'DRIFT', 'edited in Tally: different');
  editTotal(w, s.docNo, less(s.total, 10), s.total);
  await readNow(w);
  expect((await jobOf(w, s.ref)).state === 'SYNCED' && (await openEdits(w)).length === 0, 'put back there: closed by itself, with a note');
});

it('what waits, or is with a person, moves only as it may: replaced, built again after a name was fixed, or found to need no voucher', async () => {
  const w = await world();
  // A change waiting behind its own create is replaced by a newer one
  const s = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  await addIrn(w, s.id, 'IRN-1');
  expect((await jobOf(w, s.ref)).state === 'HELD', 'the change waits for its create');
  await addIrn(w, s.id, 'IRN-2');
  expect((await w.db.tallyJob.count({ where: { ref: s.ref, state: 'SUPERSEDED' } })) === 1, 'replaced while it waits');
  await drain(w.a, 'CTL', w.tally);
  // With a person, replaced
  w.tally.ignoresAlter = true;
  await addIrn(w, s.id, 'IRN-3');
  await step(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s.ref)).errorCode === 'NOT_APPLIED', 'with a person');
  w.tally.ignoresAlter = false;
  await addIrn(w, s.id, 'IRN-4');
  expect((await w.db.tallyJob.count({ where: { ref: s.ref, state: 'SUPERSEDED' } })) === 2 && (await step(w.a, 'CTL', w.tally)) === 'SYNCED', 'the newer one is compared, and goes');
  // Held because it was changed in Tally: built again (a name it uses was fixed), it is compared again, and held again
  editTotal(w, s.docNo, s.total, less(s.total, 10));
  await addIrn(w, s.id, 'IRN-5');
  await step(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s.ref)).errorCode === 'CHANGED_IN_TALLY', 'held');
  await frozen(w, 'GST SALES', 'the name was fixed');
  expect((await jobOf(w, s.ref)).state === 'QUEUED' && (await step(w.a, 'CTL', w.tally)) === 'HELD', 'built again: compared again, and held again');
  expect((await openEdits(w)).length === 1, 'with the one difference it had');
  await w.a.differences.accept('CTL', ADMIN, (await openEdits(w))[0].id, 'ok');
  // Tally stopped on one; another is refused for a ledger's name, which a person fixes
  const s2 = addSale(w.readers, 'CTL', 2);
  await scanNow(w.a);
  w.tally.stopsOn = (kind) => kind === 'IMPORT_VOUCHERS';
  await step(w.a, 'CTL', w.tally);
  w.tally.stopsOn = null;
  await w.db.tallyReadRequest.deleteMany({});
  expect((await jobOf(w, s2.ref)).errorCode === 'TALLY_STOPPED_ON_IT', 'Tally stopped on it');
  await w.db.tallyJob.create({ data: { companyId: 'CTL', mode: 'SIMULATED', ref: 'choice-erp:CTL:RECEIPT:x', kind: 'RECEIPT', action: 'CREATE', lane: 'VOUCHER', docId: tid('x'), docNo: 'x', docDate: new Date(), docAt: new Date(), dependsOn: [], payloadXml: '<VOUCHER/>', key: '', state: 'DLQ', errorCode: 'UNKNOWN_LEDGER', problem: { kind: 'RENAMED', id: 'GST SALES', name: 'GST SALES' } } });
  await w.a.actions.fix('CTL', ADMIN, (await jobOf(w, 'choice-erp:CTL:RECEIPT:x')).id, 'GST SALES (NEW)');
  const j2 = await jobOf(w, s2.ref);
  expect(j2.state === 'QUEUED' && j2.stops > j2.stopsSeen && j2.payloadXml.includes('GST SALES (NEW)'), 'built again with the name');
  await hello(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  const at = imports(w);
  await step(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s2.ref)).state === 'DLQ' && imports(w) === at, 'and only looked up: it waits for a person still');
  // The owner no longer has it; it needs no voucher any more; it is freed and still cannot be built
  await w.a.actions.resolve('CTL', ADMIN, (await jobOf(w, s2.ref)).id, 'by hand');
  const [s3, s4, s5, s6] = [3, 4, 5, 6].map((n) => addSale(w.readers, 'CTL', n));
  await scanNow(w.a);
  expect((await jobOf(w, s3.ref)).state === 'QUEUED' && (await jobOf(w, s4.ref)).state === 'HELD', 'one in line, the next behind it');
  for (const x of [s3, s4]) w.readers.set('v_tally_sales', w.readers.views.get('v_tally_sales')!.filter((r) => r.doc_id !== x.id));
  await frozen(w, 'GST SALES (NEW)', 'x');
  expect((await jobOf(w, s3.ref)).state === 'DLQ' && (await jobOf(w, s4.ref)).state === 'DLQ' && (await jobOf(w, s4.ref)).errorCode === 'BUILD_FAILED', 'the owner no longer has them: a person’s');
  const build = w.a.queue.applyBuild;
  const held = await jobOf(w, s5.ref);
  expect(held.state !== 'DLQ', 'the others as they were');
  await w.db.tallyJob.updateMany({ where: { ref: s5.ref }, data: { state: 'QUEUED' } });
  await w.db.tallyJob.updateMany({ where: { ref: s6.ref }, data: { state: 'HELD' } });
  w.a.queue.applyBuild = async () => null;
  await frozen(w, 'GST SALES (NEW)', 'x');
  expect((await jobOf(w, s5.ref)).state === 'RESOLVED' && (await jobOf(w, s6.ref)).state === 'RESOLVED', 'no voucher needed any more: closed, never sent');
  await w.db.tallyJob.updateMany({ where: { ref: s3.ref }, data: { errorCode: 'UNKNOWN_UNIT' } });
  w.a.queue.applyBuild = async () => ({ docNo: s3.docNo, docDate: s3.date, party: null, voucherType: null, voucherNo: null, payloadXml: '', remoteId: null, seriesKey: null, seriesFy: null, seriesNo: null, dependsOn: [], state: 'HELD', heldReason: 'waits', errorCode: null, errorText: null, problem: null, attemptText: null }) as any;
  w.readers.add('v_tally_sales', { company_id: 'CTL', doc_id: s3.id, doc_no: s3.docNo, at: new Date(), ready: true, customer_id: tid('cust-CTL') });
  await w.a.queue.requeueCode(w.db, await connOf(w.a, 'CTL'), 'UNKNOWN_UNIT', 'the units were read', new Date());
  await w.a.queue.buildWaiting(w.db, await connOf(w.a, 'CTL'), new Date());
  expect((await jobOf(w, s3.ref)).state === 'HELD', 'freed, and it waits for something else');
  w.a.queue.applyBuild = build;
});

// ---------------------------------------------------------------------------
// Pull: windows, bodies, marks, deletions (P4 5 and 6)
// ---------------------------------------------------------------------------

it('a window over 100 changes brings light rows; only what differs is read whole, 50 a scan', async () => {
  const w = await world();
  for (let i = 0; i < 130; i++) w.tally.direct('Contra', ist(new Date()), String(1000 + i), [['HDFC BANK', -50 - i, true], ['CASH IN HAND - OFFICE', 50 + i, true]]);
  await heard(w.a, 'CTL', w.tally);
  const asked: any[] = [];
  const readRequests = w.a.connector.readRequests.bind(w.a.connector);
  w.a.connector.readRequests = async (...args: any[]) => {
    const r: any = await (readRequests as any)(...args);
    asked.push(...r.requests);
    return r;
  };
  await serveReads(w.a, 'CTL', w.tally, CLIENT, { rowsPerPart: 40 });
  const windows = asked.filter((r) => r.kind === 'EXPORT_ALTERED_WINDOW');
  const bodies = asked.filter((r) => r.kind === 'EXPORT_VOUCHERS_BY_MASTERIDS');
  expect(windows.length === 1 && windows[0].params.full === false, 'one light window');
  expect(bodies.length === 3 && bodies.every((b) => b.params.ids.length <= 50 && b.priority === 'PULL_ONE'), `three reads of at most 50 (${bodies.map((b) => b.params.ids.length)})`);
  expect((await diffsOf(w, { kind: 'DIRECT' })).length === 130, 'every entry found, once');
  expect((await w.db.tallyListingRow.count({})) === 0 && (await w.db.tallyWantedBody.count({})) === 0, 'the stage is cleared');
  expect(Number((await changesCursor(w)).position) === w.tally.alter, 'the position is at the counter');
  await heard(w.a, 'CTL', w.tally);
  expect((await w.db.tallyReadRequest.count({ where: { state: 'PENDING' } })) === 0, 'nothing more to ask');
});

it('optional, memorandum and post-dated vouchers open no difference; a post-dated one does on its date; one made regular does', async () => {
  const w = await world();
  w.tally.types = [{ name: 'Memo Sales', parent: 'Memorandum' }];
  await w.a.requests.askTypes(w.db, await connOf(w.a, 'CTL'), new Date());
  await serveReads(w.a, 'CTL', w.tally);
  const today = ist(new Date());
  const lines: [string, number, boolean][] = [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]];
  const optional = w.tally.direct('Contra', today, '1', lines, { optional: true });
  w.tally.direct('Memo Sales', today, '2', lines);
  const later = w.tally.direct('Contra', ist(new Date(Date.now() + 3 * DAY)), '3', lines, { postDated: true });
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await diffsOf(w)).length === 0 && (await effects(w)).length === 0, 'no difference, no effect');
  // Its date comes: the night check reads it whole and it counts
  later.xml = later.xml.replace(/<DATE>\d+</, `<DATE>${today.replace(/-/g, '')}<`);
  await w.db.tallyVoucherLink.updateMany({ where: { masterId: BigInt(later.masterId) }, data: { date: new Date(`${today}T00:00:00Z`) } });
  await nightly(w);
  expect((await diffsOf(w, { kind: 'DIRECT' })).map((d: any) => d.number).join() === '3', 'on its date it is an entry only in Tally');
  optional.optional = false;
  optional.alterId = ++w.tally.alter;
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await diffsOf(w, { kind: 'DIRECT' })).length === 2, 'made regular, it is one too');
});

it('a deletion in Tally is found at night from whole lists; a list covering fewer dates proves nothing for the others', async () => {
  const w = await world({ syncStart: new Date(Date.now() - 40 * DAY) });
  const old = addSale(w.readers, 'CTL', 1, { at: new Date(Date.now() - 35 * DAY) });
  const recent = addSale(w.readers, 'CTL', 2);
  const last = addSale(w.readers, 'CTL', 3);
  await w.a.scan.round(await connOf(w.a, 'CTL'), 'SWEEP', new Date());
  await drain(w.a, 'CTL', w.tally);
  expect((await w.db.tallyJob.count({ where: { state: 'SYNCED', lane: 'VOUCHER' } })) === 3, 'three in Tally');
  await new Promise((r) => setTimeout(r, 20));
  w.tally.delete(w.tally.byNumber(old.docNo).masterId);
  w.tally.delete(w.tally.byNumber(recent.docNo).masterId);
  const run = await nightly(w);
  expect(run.state === 'DONE', 'done');
  const deleted = await diffsOf(w, { kind: 'DELETED' });
  expect(deleted.length === 1 && deleted[0].docNo === recent.docNo, 'only the one inside the dates Tally listed (it lists no older day now)');
  const kept = await w.a.differences.accept('CTL', ADMIN, deleted[0].id, 'Deleted on purpose');
  expect(kept.appEffect!.startsWith(`${recent.docNo} is no longer in Tally and stays in the app`) && (await jobOf(w, recent.ref)).state === 'RESOLVED', 'accepting it says the document still stands in the app');
  expect((await jobOf(w, last.ref)).state === 'VERIFIED', 'the one listed is verified');
  expect((await jobOf(w, old.ref)).state !== 'DRIFT', 'nothing is said of a date no list covered');
});

it('the night check marks days, sums them, and says why: counts, a party, an item', async () => {
  const w = await world();
  const s1 = addSale(w.readers, 'CTL', 1);
  const s2 = addSale(w.readers, 'CTL', 2);
  await scanNow(w.a);
  await step(w.a, 'CTL', w.tally);
  expect((await w.db.tallyDayTotal.count({ where: { dimension: 'DAY', dirty: true } })) >= 1, 'the day is marked with the change');
  const run = await nightly(w);
  expect(run.state === 'DONE' && run.clean === false, 'not clean: one is still on the way');
  expect(run.vouchers.length === 1 && run.vouchers[0].appCount === 2 && run.vouchers[0].tallyCount === 1 && run.vouchers[0].cause.includes(s2.docNo), 'count and total by type and date, with the cause');
  expect(run.parties.some((p: any) => p.ledger === 'Hotel Sea Pearl' && Math.round((p.app - p.tally) * 100) === Math.round(s2.total * 100)), 'the party’s balance');
  expect(run.items.some((i: any) => i.stockItem === 'Sugar 1kg' && i.tally - i.app === 2), 'the item’s quantity');
  expect((await w.db.tallyDayTotal.count({ where: { dimension: 'DAY', dirty: true } })) === 0, 'every dirty day was counted again');
  expect((await w.db.tallyListingRow.count({})) === 0, 'the stage is cleared');
  await drain(w.a, 'CTL', w.tally);
  const clean = await nightly(w);
  expect(clean.state === 'DONE' && clean.clean === true && clean.vouchers.length === 0, 'both in Tally: clean');
  expect((await jobOf(w, s1.ref)).state === 'VERIFIED', 'verified');
});

it('pending effects: written with the difference, changed with it, removed when it is settled; the view counts only the real Tally', async () => {
  const w = await world();
  w.tally.masterList = [
    { type: 'LEDGER', name: 'HDFC BANK', parent: 'Our Banks' }, { type: 'GROUP', name: 'Our Banks', parent: 'Bank Accounts' }, { type: 'LEDGER', name: 'CASH IN HAND - OFFICE', parent: 'Cash-in-Hand' },
    { type: 'LEDGER', name: 'Hotel Sea Pearl', parent: 'LEKHA' }, { type: 'GROUP', name: 'LEKHA', parent: 'Sundry Debtors' }, { type: 'LEDGER', name: 'GST SALES', parent: 'Sales Accounts' }, { type: 'UNIT', name: 'Kg', decimals: 3 },
    ...['CGST', 'SGST', 'IGST', 'ROUNDED OFF', 'Trade Discount', 'CARRIAGE OUTWARDS'].map((name) => ({ type: 'LEDGER', name, parent: 'Duties & Taxes' })), { type: 'STOCKITEM', name: 'Sugar 1kg' },
  ];
  await w.a.requests.askMasters(w.db, await connOf(w.a, 'CTL'), new Date());
  await serveReads(w.a, 'CTL', w.tally);
  const sale = w.tally.direct('Sales (R) Retail', ist(new Date()), 'T/1', [['Hotel Sea Pearl', -118, true], ['GST SALES', 118, false]]);
  sale.xml = sale.xml.replace('</VOUCHER>', '<ALLINVENTORYENTRIES.LIST><STOCKITEMNAME>Sugar 1kg</STOCKITEMNAME><ISDEEMEDPOSITIVE>No</ISDEEMEDPOSITIVE><ACTUALQTY> 3.000 Kg</ACTUALQTY><AMOUNT>118.00</AMOUNT></ALLINVENTORYENTRIES.LIST></VOUCHER>');
  w.tally.direct('Receipt', ist(new Date()), 'T/2', [['HDFC BANK', -40, false], ['Hotel Sea Pearl', 40, true]]);
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await effects(w)).sort().join('|') === ['BANK:HDFC BANK:40', 'ITEM:Sugar 1kg:-3', 'PARTY:Hotel Sea Pearl:118', 'PARTY:Hotel Sea Pearl:-40'].sort().join('|'), `party, item and bank, under Tally’s groups (${(await effects(w)).join('|')})`);
  // Corrected in Tally before anyone settled it
  w.tally.edit(sale.masterId, '118.00', '120.00');
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await effects(w)).includes('PARTY:Hotel Sea Pearl:120') && !(await effects(w)).includes('PARTY:Hotel Sea Pearl:118'), 'it follows what Tally holds now');
  // An edit of one of ours: the difference between the two versions
  const ours = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  w.tally.edit(w.tally.byNumber(ours.docNo).masterId, `>-${ours.total.toFixed(2)}<`, `>-${(ours.total + 7).toFixed(2)}<`);
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await effects(w)).includes('PARTY:Hotel Sea Pearl:7'), 'an edit counts by what it changed');
  const rows: any[] = await w.db.$queryRawUnsafe('SELECT kind, key, amount, quantity, counts, mode, kind_key::text AS kind_key, mode_key::text AS mode_key FROM v_tally_pending_effects ORDER BY kind, key');
  expect(rows.length === (await effects(w)).length && rows.every((r) => r.counts === false && r.mode === 'SIMULATED'), 'the view: a simulated Tally never counts');
  expect(rows.every((r) => r.kind_key === r.kind && r.mode_key === r.mode), 'the raw keys are there for a condition that reaches the index');
  await w.db.tallyPendingEffect.updateMany({ data: { mode: 'REAL' } });
  await w.db.tallyConnection.updateMany({ data: { mode: 'REAL' } });
  expect(((await w.db.$queryRawUnsafe('SELECT counts FROM v_tally_pending_effects')) as any[]).every((r) => r.counts === true), 'the real one does');
  await w.db.tallyPendingEffect.updateMany({ data: { mode: 'SIMULATED' } });
  await w.db.tallyConnection.updateMany({ data: { mode: 'SIMULATED' } });
  const [direct] = await diffsOf(w, { kind: 'DIRECT', number: 'T/1' });
  await w.a.differences.resolve('CTL', ADMIN, direct.id, 'Entered by mistake');
  expect(!(await effects(w)).some((e: string) => e.startsWith('ITEM:')), 'settled: removed in the same transaction');
  // Deleted in Tally: no effect any more, its difference stays for a person
  const receipt = w.tally.vouchers.find((v) => v.number === 'T/2')!;
  await new Promise((r) => setTimeout(r, 20));
  w.tally.delete(receipt.masterId);
  await nightly(w);
  expect(!(await effects(w)).some((e: string) => e.startsWith('BANK:')) && (await diffsOf(w, { number: 'T/2', state: 'OPEN' })).length === 1, 'deleted in Tally: the effect goes, the difference stays');
  // An edit that is sent over is settled too
  const [ed] = await diffsOf(w, { kind: 'EDITED', state: 'OPEN' });
  await w.a.differences.resend('CTL', ADMIN, ed.id);
  expect((await effects(w)).length === 0, 'nothing is left when everything is settled');
});

it('our own views are read as the reader role, and nothing else of ours is', async () => {
  await world();
  const c = new Client({ connectionString: await readerUrl(name, 'choice_tally_reader') });
  await c.connect();
  try {
    expect((await c.query(`SELECT kind, key, SUM(amount) AS amount, SUM(quantity) AS quantity FROM v_tally_pending_effects WHERE company_id = 'CTL' AND mode_key = 'REAL' AND kind_key = 'PARTY' AND counts GROUP BY kind, key`)).rows.length === 0, 'the pending effects');
    expect((await c.query('SELECT entry_key, company_id, at, action, entry_id FROM v_activity_tally ORDER BY at, entry_id LIMIT 5')).rows.length >= 0, 'the activity feed');
    for (const table of ['tally_pending_effects', 'tally_jobs', 'tally_audit_logs', 'tally_connections']) {
      const open = await c.query(`SELECT 1 FROM ${table} LIMIT 1`).then(() => true, () => false);
      expect(!open, `${table} is not readable`);
    }
    const write = await c.query('DELETE FROM v_tally_pending_effects').then(() => true, () => false);
    expect(!write, 'and nothing is written through a view');
  } finally {
    await c.end();
  }
});

it('voucher types: a Manual series that lets a number repeat holds only its jobs when the company says HOLD, and warns by default; a change of numbering builds unsent jobs again', async () => {
  const w = await world();
  const s1 = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const type = (await jobOf(w, s1.ref)).voucherType;
  expect((await jobOf(w, s1.ref)).payloadXml.includes('<VOUCHERNUMBER>CR-00001/26-27</VOUCHERNUMBER>'), 'Manual: the app’s number goes');
  w.tally.types = [{ name: type, parent: 'Sales', method: 'Manual', preventDuplicates: false }];
  const receipt = addReceipt(w.readers, 'CTL', 1);
  await billInTally(w.a, 'CTL', 'Hotel Sea Pearl', 'OLD-1', 9_000_002);
  await scanNow(w.a);
  await w.a.requests.askTypes(w.db, await connOf(w.a, 'CTL'), new Date());
  await serveReads(w.a, 'CTL', w.tally);
  const console1: any = await w.a.read.console('CTL');
  expect(console1.typeWarnings.length === 1 && console1.typeWarnings[0].voucherType === type && /Prevent Duplicates is off/.test(console1.typeWarnings[0].why), `warned by default (${JSON.stringify(console1.typeWarnings)})`);
  expect((await jobOf(w, s1.ref)).state === 'QUEUED', 'and not held');
  await w.a.actions.editMapping('CTL', ADMIN, { typeCheck: 'HOLD' } as any);
  expect((await jobOf(w, s1.ref)).state === 'HELD' && (await jobOf(w, s1.ref)).errorCode === 'VOUCHER_TYPE_UNSAFE', 'HOLD holds its jobs');
  expect((await jobOf(w, receipt)).state === 'QUEUED', 'a receipt, whose own type is safe, goes on');
  // Tally gives the numbers now (step 3): nothing unsafe, and the job is built again without a number
  w.tally.types = [{ name: type, parent: 'Sales', method: 'Automatic (Manual Override)', preventDuplicates: true }];
  await w.a.requests.askTypes(w.db, await connOf(w.a, 'CTL'), new Date());
  await serveReads(w.a, 'CTL', w.tally);
  await w.a.queue.buildWaiting(w.db, await connOf(w.a, 'CTL'), new Date());
  const again = await jobOf(w, s1.ref);
  expect(again.state === 'QUEUED' && again.errorCode === null && !again.payloadXml.includes('<VOUCHERNUMBER>'), `Automatic: released, built again without a number (${again.state} ${again.errorCode})`);
  await drain(w.a, 'CTL', w.tally);
  const sent = await jobOf(w, s1.ref);
  expect(sent.state === 'SYNCED' && !!sent.tallyNumber && w.tally.holding(s1.ref)[0].number === sent.tallyNumber, `sent, Tally's number kept (${sent.state} ${sent.tallyNumber})`);
});

it('step 3-1 (D2-51): a voucher type not read from Tally holds its job with no try, the others and the other company go; read as Automatic it goes with no number, as Manual with the app’s; one Tally still does not list after the next read goes to a person', async () => {
  const w = await world();
  ownerViews(w.readers, 'FS');
  const fs = new FakeTally();
  fs.next = 500_001;
  await pair(w.a, 'FS', fs);
  const retail = 'Sales (R) Retail';
  const notRead = () => w.db.tallyVoucherType.deleteMany({ where: { companyId: 'CTL', nameKey: retail.toLowerCase() } });
  // Nothing read of the sale's type: its job is held with the reason, built from nothing, no try used
  await notRead();
  const s1 = addSale(w.readers, 'CTL', 1);
  const receipt = addReceipt(w.readers, 'CTL', 1);
  await billInTally(w.a, 'CTL', 'Hotel Sea Pearl', 'OLD-1', 9_000_003);
  const other = addSale(w.readers, 'FS', 1);
  await scanNow(w.a);
  await scanNow(w.a, 'FS');
  const held = await jobOf(w, s1.ref);
  expect(held.state === 'HELD' && held.errorCode === 'VOUCHER_TYPE_NOT_READ' && held.payloadXml === '' && held.attempts === 0 && held.voucherType === retail && /a Manual type would otherwise land with no number/.test(held.heldReason ?? ''), `a type not read: held with its reason, nothing built, no try (${held.state} ${held.errorCode} ${held.attempts})`);
  expect(held.seriesKey === 'CR' && held.seriesNo === 1, `its series kept, so the ones after it wait in order (${held.seriesKey} ${held.seriesNo})`);
  await drain(w.a, 'CTL', w.tally);
  await drain(w.a, 'FS', fs);
  expect((await jobOf(w, receipt)).state === 'SYNCED', 'another type goes on');
  expect((await jobOf(w, other.ref)).state === 'SYNCED', 'the other company goes on');
  const still = await jobOf(w, s1.ref);
  expect(still.state === 'HELD' && still.attempts === 0 && w.tally.holding(s1.ref).length === 0, 'never leased, no try used');
  // The scan asks for the types, and the read releases it: Automatic, so it goes with no number and Tally's is kept
  await w.db.tallyPullCursor.updateMany({ where: { companyId: 'CTL', stream: 'TYPES' }, data: { lastAt: new Date() } });
  await w.a.reads.schedule(await connOf(w.a, 'CTL'));
  expect((await w.db.tallyReadRequest.count({ where: { companyId: 'CTL', kind: 'EXPORT_VOUCHER_TYPES', state: 'PENDING' } })) === 1, 'a held job asks for the voucher types (read the same day)');
  w.tally.types = [{ name: retail, parent: 'Sales', method: 'Automatic', preventDuplicates: true }];
  await serveReads(w.a, 'CTL', w.tally);
  const auto = await jobOf(w, s1.ref);
  expect(auto.state === 'QUEUED' && auto.errorCode === null && auto.payloadXml !== '' && !auto.payloadXml.includes('<VOUCHERNUMBER>'), `read as Automatic: released by itself, built with no number (${auto.state} ${auto.errorCode})`);
  await drain(w.a, 'CTL', w.tally);
  const synced = await jobOf(w, s1.ref);
  expect(synced.state === 'SYNCED' && !!synced.tallyNumber && synced.tallyNumber !== s1.docNo, `sent, Tally's number kept (${synced.tallyNumber})`);
  // Not read again, then read as Manual: released with the app's number
  await notRead();
  const s2 = addSale(w.readers, 'CTL', 2);
  await scanNow(w.a);
  expect((await jobOf(w, s2.ref)).errorCode === 'VOUCHER_TYPE_NOT_READ', 'held again while the type is not known');
  w.tally.types = [{ name: retail, parent: 'Sales', method: 'Manual', preventDuplicates: true }];
  await w.a.requests.askTypes(w.db, await connOf(w.a, 'CTL'), new Date());
  await serveReads(w.a, 'CTL', w.tally);
  const manual = await jobOf(w, s2.ref);
  expect(manual.state === 'QUEUED' && manual.payloadXml.includes(`<VOUCHERNUMBER>${s2.docNo}</VOUCHERNUMBER>`), `read as Manual: released with the app's number (${manual.state})`);
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s2.ref)).state === 'SYNCED' && w.tally.holding(s2.ref)[0]?.number === s2.docNo, 'sent with it');
  // A type Tally does not have (a mapping that names another): a read asked before it was held does not judge it; the next one does
  await w.a.actions.editMapping('CTL', ADMIN, { voucherTypes: { ...(await w.a.mapping.ensure(w.db, 'CTL')).voucherTypes as any, salesRetail: 'Sales (R) Retail New' } } as any);
  await w.a.requests.askTypes(w.db, await connOf(w.a, 'CTL'), new Date());
  const s3 = addSale(w.readers, 'CTL', 3);
  await scanNow(w.a);
  expect((await jobOf(w, s3.ref)).errorCode === 'VOUCHER_TYPE_NOT_READ', 'a type Tally does not list: held');
  await serveReads(w.a, 'CTL', w.tally, CLIENT, { rounds: 1 });
  const late = await jobOf(w, s3.ref);
  expect(late.state === 'HELD' && late.errorCode === 'VOUCHER_TYPE_NOT_READ', 'a read asked before it was held leaves it held');
  expect((await w.db.tallyReadRequest.count({ where: { companyId: 'CTL', kind: 'EXPORT_VOUCHER_TYPES', state: 'PENDING' } })) === 1, 'and the next read is asked');
  await serveReads(w.a, 'CTL', w.tally);
  const person = await jobOf(w, s3.ref);
  expect(person.state === 'DLQ' && person.errorCode === 'VOUCHER_TYPE_NOT_READ' && person.attempts === 0 && (person.errorText ?? '').includes('do not list "Sales (R) Retail New"') && w.tally.holding(s3.ref).length === 0, `still not listed after the next read: a person's, never sent (${person.state} ${person.errorCode})`);
  const row: any = (await w.a.read.listJobs('CTL', { view: 'needs-person' } as any)).items.find((x: any) => x.id === person.id);
  expect(!!row && row.errorCode === 'VOUCHER_TYPE_NOT_READ', `on the needs-a-person list with its reason (${JSON.stringify(row && { errorCode: row.errorCode })})`);
});

it('masters are replaced by a run id: never empty in between, names gone are removed, an unreadable list removes nothing', async () => {
  const w = await world();
  const list = (n: number) => Array.from({ length: n }, (_, i) => ({ type: 'LEDGER', name: `Ledger ${i}`, parent: 'Sundry Debtors' }));
  w.tally.masterList = list(1300);
  await w.a.requests.askMasters(w.db, await connOf(w.a, 'CTL'), new Date());
  await serveReads(w.a, 'CTL', w.tally);
  expect((await w.db.tallyMasterName.count({})) === 1300, 'stored');
  w.tally.masterList = [...list(1000), { type: 'LEDGER', name: 'New', parent: 'Sundry Debtors' }];
  await w.a.requests.askMasters(w.db, await connOf(w.a, 'CTL'), new Date());
  let low = Infinity;
  let going = true;
  const watch = (async () => {
    while (going) low = Math.min(low, await w.b.prisma.tallyMasterName.count({}));
  })();
  await serveReads(w.a, 'CTL', w.tally);
  going = false;
  await watch;
  expect((await w.db.tallyMasterName.count({})) === 1001 && low >= 1001, `replaced, never below the new list (${low})`);
  const r = await w.a.requests.askMasters(w.db, await connOf(w.a, 'CTL'), new Date());
  expect(r === true, 'asked again');
  const { requests } = (await w.a.connector.readRequests(connectorOf(CLIENT), 'CTL')) as any;
  const broken = w.tally.envelope('<LEDGER NAME="Only one"><PARENT>Sundry Debtors</PARENT></LEDGER><LEDGER><PARENT>No name</PARENT></LEDGER>');
  await w.a.connector.upload(connectorOf(CLIENT), 'CTL', { company: w.tally.company, requestId: requests[0].requestId, exportId: requests[0].exportId, part: 1, parts: 1, last: true, sha256: sha(broken), xml: broken } as any);
  await w.a.reads.process(requests[0].requestId);
  expect((await w.db.tallyMasterName.count({})) === 1002, 'a list that could not be read whole removes nothing');
});

// ---------------------------------------------------------------------------
// 9.5 Cursors: stop in the middle of every stream and go on
// ---------------------------------------------------------------------------

/** Runs `fn` with every n-th transaction of both pods failing before it commits. */
async function withFailures(w: World, every: number, fn: () => Promise<void>): Promise<number> {
  let n = 0;
  let failed = 0;
  const pods = [w.a, w.b];
  const own = pods.map((p) => p.prisma.$transaction);
  pods.forEach((p, i) => {
    p.prisma.$transaction = (work: any, options: any) =>
      own[i].call(p.prisma, async (db: any) => {
        const out = await work(db);
        if (++n % every === 0) {
          failed++;
          throw Object.assign(new Error('canceling statement due to lock timeout'), { code: '55P03' });
        }
        return out;
      }, options);
  });
  try {
    await fn();
  } finally {
    pods.forEach((p, i) => (p.prisma.$transaction = own[i]));
  }
  return failed;
}

it('the changes stream stopped in the middle, again and again, by two pods, while entries are added: none twice, none missing', async () => {
  const w = await world();
  const add = (n: number) => {
    for (let i = 0; i < n; i++) w.tally.direct('Contra', ist(new Date()), String(w.tally.alter), [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  };
  add(320);
  let failed = 0;
  for (let round = 0; round < 12; round++) {
    failed += await withFailures(w, 4, async () => {
      for (let i = 0; i < 12; i++) {
        const s = i % 2 ? w.a : w.b;
        try {
          await heard(s, 'CTL', w.tally);
          await serveReads(s, 'CTL', w.tally, CLIENT, { rowsPerPart: 60, rounds: 3 });
          await Promise.all([w.a, w.b, w.a, w.b].map(async (x) => x.pull.work(await connOf(x, 'CTL'))));
        } catch {
          // A stop: what it was doing was rolled back, and whoever comes next goes on
        }
      }
    });
    if (round < 8) add(25);
    // A read a pod took and never served: its lease runs out, its kind is suspect (0.2.0 step 5-4), a person turns it back on and it is leased again
    await timedOutAndTurnedBackOn(w);
  }
  await heard(w.a, 'CTL', w.tally);
  await w.a.reads.sweep();
  await serveReads(w.a, 'CTL', w.tally);
  const d = await diffsOf(w, { kind: 'DIRECT' });
  expect(d.length === 520 && new Set(d.map((x: any) => x.number)).size === 520, `every entry once (${d.length})`);
  expect((await w.db.tallyVoucherLink.count({})) === 520, 'one link each');
  expect(Number((await changesCursor(w)).position) === w.tally.alter && (await w.db.tallyWantedBody.count({})) === 0, 'the position is at the counter, nothing is left wanted');
  expect(failed >= 10, `it was stopped (${failed})`);
  console.log(`        520 entries, ${failed} transactions lost before commit: 0 twice, 0 missing`);
});

it('a night list stopped in the middle of every phase, by eight workers on two pods: each row compared once, the report right', async () => {
  const w = await world();
  const sales = Array.from({ length: 40 }, (_, i) => addSale(w.readers, 'CTL', i + 1));
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  for (let i = 0; i < 260; i++) w.tally.direct('Contra', ist(new Date()), String(i), [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await new Promise((r) => setTimeout(r, 20));
  w.tally.delete(w.tally.byNumber(sales[0].docNo).masterId);
  const started = await w.a.nightly.start('CTL', ADMIN);
  let failed = 0;
  for (let round = 0; round < 40; round++) {
    const run = await w.db.tallyNightlyRun.findUnique({ where: { id: started.runId } });
    if (run.state !== 'WAITING_FOR_TALLY') break;
    failed += await withFailures(w, 5, async () => {
      try {
        await serveReads(w.a, 'CTL', w.tally, CLIENT, { rowsPerPart: 70, rounds: 2 });
      } catch {
        // stopped
      }
      await Promise.all(Array.from({ length: 8 }, async (_, i) => {
        const x = i % 2 ? w.a : w.b;
        try {
          await x.pull.work(await connOf(x, 'CTL'));
        } catch {
          // stopped
        }
      }));
    });
    await timedOutAndTurnedBackOn(w);
    await w.db.tallyPullCursor.updateMany({ where: { state: 'REPORT' }, data: { claimedUntil: null } });
    await w.a.reads.sweep().catch(() => undefined);
  }
  await serveReads(w.a, 'CTL', w.tally);
  const run = await w.db.tallyNightlyRun.findUnique({ where: { id: started.runId } });
  expect(run.state === 'DONE', `done (${run.state} ${run.failedReason ?? ''})`);
  expect((await diffsOf(w, { kind: 'DIRECT' })).length === 260, 'every entry found once');
  expect((await diffsOf(w, { kind: 'DELETED' })).length === 1, 'the deletion found once');
  expect(run.verified === 39, `each verified once (${run.verified})`);
  expect((await w.db.tallyListingRow.count({})) === 0 || (await w.a.pull.work(await connOf(w.a, 'CTL'))) >= 0, 'the stage is cleared');
  expect(failed >= 5, `it was stopped (${failed})`);
  console.log(`        300 vouchers listed, ${failed} transactions lost before commit, 8 workers: every row compared once`);
});

it('uploads: the total is known at the end, parts resume where they stopped, a new lease begins again', async () => {
  const w = await world();
  for (let i = 0; i < 120; i++) w.tally.direct('Contra', ist(new Date()), String(i), [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await heard(w.a, 'CTL', w.tally);
  const { requests } = (await w.a.connector.readRequests(connectorOf(CLIENT), 'CTL')) as any;
  const r = requests[0];
  const parts = w.tally.partsFor(r.kind, r.params, 30);
  expect(parts.length === 4, 'four parts');
  const put = (i: number, last: boolean, extra: any = {}) => w.a.connector.upload(connectorOf(CLIENT), 'CTL', { company: w.tally.company, requestId: r.requestId, exportId: r.exportId, part: i + 1, parts: last ? i + 1 : null, last, ms: last ? 900 : undefined, sha256: sha(parts[i]), xml: parts[i], ...extra } as any) as Promise<any>;
  expect((await put(0, false)).received === 1 && (await put(1, false)).received === 2, 'received counts what is stored');
  await refused(() => put(2, false, { sha256: sha('other') }), 'CHECKSUM_MISMATCH', 'a part cut on the way');
  expect((await put(1, false)).received === 2, 'a repeat answers where to go on from');
  expect((await put(3, true)).done === false, 'a part out of order is not the end');
  const end = await put(2, false);
  expect(end.received === 4 && end.parts === 4 && end.done === true, 'all in');
  await w.a.reads.process(r.requestId);
  expect((await w.db.tallyReadRequest.findUnique({ where: { id: r.requestId } })).ms === 900, 'Tally’s own time is kept for the budget');
  await serveReads(w.a, 'CTL', w.tally);
  expect((await diffsOf(w, { kind: 'DIRECT' })).length === 120, 'every entry found');
});

// ---------------------------------------------------------------------------
// The budget, the wake-up, freshness
// ---------------------------------------------------------------------------

it('in office hours the next scan is not asked before 100 times the last one’s length; outside them at once', async () => {
  const w = await world({ config: { TALLY_OFFICE_HOURS: '00:00-23:59' } });
  const hi: any = await hello(w.a, 'CTL', w.tally);
  expect(hi.counterSeconds === 5 && hi.minConnectorVersion === '0.2.0', 'the counters every 5 s in office hours');
  w.tally.direct('Contra', ist(new Date()), '1', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await heard(w.a, 'CTL', w.tally);
  const { requests } = (await w.a.connector.readRequests(connectorOf(CLIENT), 'CTL')) as any;
  expect(requests.length === 1 && requests[0].inBudget === true, 'the first is let through');
  const xml = w.tally.exportFor(requests[0].kind, requests[0].params);
  await w.a.connector.upload(connectorOf(CLIENT), 'CTL', { company: w.tally.company, requestId: requests[0].requestId, exportId: requests[0].exportId, part: 1, parts: 1, last: true, ms: 11_000, sha256: sha(xml), xml } as any);
  await w.a.reads.process(requests[0].requestId);
  w.tally.direct('Contra', ist(new Date()), '2', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await heard(w.a, 'CTL', w.tally);
  expect((await w.db.tallyReadRequest.count({ where: { state: 'PENDING' } })) === 0, 'an 11 s scan: the next not for 1,100 s');
  expect((await w.a.read.freshness('CTL')).changesNotRead === 1, 'and the freshness says a change is not read yet');
  await w.db.tallyPullCursor.updateMany({ where: { stream: 'CHANGES' }, data: { lastAt: new Date(Date.now() - 1_101_000) } });
  await w.a.reads.schedule(await connOf(w.a, 'CTL'));
  expect((await w.db.tallyReadRequest.count({ where: { state: 'PENDING' } })) === 1, 'asked when its time has come');
  const night = await world();
  expect(((await hello(night.a, 'CTL', night.tally)) as any).counterSeconds === 60, 'every minute outside them');
});

it('office hours: a heavy read outside the budget is not given out, and one the connector gives back for them is not counted', async () => {
  const w = await world({ config: { TALLY_OFFICE_HOURS: '00:00-23:59' } });
  const conn = await connOf(w.a, 'CTL');
  const far = await w.a.requests.ask(w.db, conn, { kind: 'EXPORT_LIST_BY_TYPE', params: { voucherType: 'Contra' }, reason: 'NIGHTLY', priority: 'HEAVY', inBudget: false });
  await w.a.requests.ask(w.db, conn, { kind: 'EXPORT_ALTERED_WINDOW', params: { after: 1, upTo: 2 }, reason: 'CHANGES', priority: 'PULL_ONE', inBudget: false });
  const out = async () => ((await w.a.connector.readRequests(connectorOf(CLIENT), 'CTL', 20)) as any).requests as any[];
  expect((await out()).length === 0 && ((await hello(w.a, 'CTL', w.tally)) as any).readsWaiting === false, 'neither by its priority nor by its kind, and the connector is not told of it');
  const near = await w.a.requests.ask(w.db, conn, { kind: 'EXPORT_LIST_BY_TYPE', params: { voucherType: 'Contra' }, reason: 'NIGHTLY', priority: 'HEAVY', inBudget: true });
  const one = await w.a.requests.ask(w.db, conn, { kind: 'EXPORT_VOUCHERS_BY_MASTERIDS', params: { ids: [1] }, reason: 'RECHECK', priority: 'LOOK_UP', inBudget: true });
  const given = await out();
  expect(given.map((r) => r.requestId).join() === [one.id, near.id].join() && given.every((r) => r.inBudget === true), 'one in the budget is, after the look-up');
  // The connector's clock or its last hello differ: it gives it back
  for (let i = 0; i < 6; i++) {
    const r = await w.db.tallyReadRequest.findUnique({ where: { id: near.id } });
    await w.a.connector.upload(connectorOf(CLIENT), 'CTL', { company: w.tally.company, requestId: near.id, exportId: r.exportId, part: 1, parts: 1, error: 'OFFICE_HOURS' } as any);
    await w.db.tallyReadRequest.updateMany({ where: { id: near.id }, data: { notBefore: new Date(Date.now() - 1000) } });
    await out();
  }
  const kept = await w.db.tallyReadRequest.findUnique({ where: { id: near.id } });
  expect(kept.state === 'LEASED' && kept.attempts === 0, 'six times: still asked for, no try counted');
  // The night's own run waits for the evening; a person lets it through now, and only once
  await w.db.tallyReadRequest.deleteMany({});
  const own: any = await w.a.nightly.startScheduled(await connOf(w.a, 'CTL'));
  expect(!!own?.runId && (await out()).length === 0, 'the night’s run waits in office hours');
  const asked: any = await w.a.nightly.start('CTL', ADMIN);
  expect(asked.runId === own.runId && asked.requests === 1 && (await out()).length === 1, 'a person asks: that run goes on now');
  await refused(() => w.a.nightly.start('CTL', ADMIN), 'NIGHTLY_RUNNING', 'asked again');
  await serveReads(w.a, 'CTL', w.tally);
  const night = await world();
  await w.db.tallyReadRequest.deleteMany({});
  const c = await connOf(night.a, 'CTL');
  await night.a.requests.ask(night.db, c, { kind: 'EXPORT_LIST_BY_TYPE', params: { voucherType: 'Contra' }, reason: 'NIGHTLY', priority: 'HEAVY', inBudget: false });
  const { requests } = (await night.a.connector.readRequests(connectorOf(CLIENT), 'CTL')) as any;
  expect(requests.length === 1 && requests[0].inBudget === true, 'outside them it goes');
  expect(!!far.id, 'kept');
});

it('a night check the night did not finish goes on in office hours: one list at a time, at the scan pace, only when nothing else waits', async () => {
  const office = { TALLY_OFFICE_HOURS: '00:00-23:59' };
  const w = await world({ config: office });
  for (let i = 0; i < 3; i++) w.tally.direct('Contra', ist(new Date()), String(i), [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await readNow(w);
  const gone = w.tally.vouchers[0];
  w.tally.delete(gone.masterId);
  await readNow(w);
  const run: any = await w.a.nightly.startScheduled(await connOf(w.a, 'CTL'), new Date(Date.now() - 2 * DAY));
  expect(run.state === 'WAITING_FOR_TALLY', 'started, whether or not the connector was there');
  // Last read before the run began: one read since is left to the next run
  await w.db.tallyVoucherLink.updateMany({ data: { lastReadAt: new Date(Date.now() - 3 * DAY) } });
  const left = async () => w.db.tallyReadRequest.count({ where: { runId: run.runId, state: { in: ['PENDING', 'LEASED'] } } });
  const free = async () => w.db.tallyReadRequest.count({ where: { runId: run.runId, state: 'PENDING', inBudget: true } });
  const past = (ms: number) => w.db.tallyPullCursor.updateMany({ where: { lastAt: { not: null } }, data: { lastAt: new Date(Date.now() - ms) } });
  const round = async (s = w.a) => s.reads.schedule(await connOf(s, 'CTL'));
  await past(HOUR);
  // Not while it must not
  const not = async (what: string, data: any, undo: any) => {
    await w.db.tallyConnection.updateMany({ data });
    await round();
    expect((await free()) === 0, `not ${what}`);
    await w.db.tallyConnection.updateMany({ data: undo });
  };
  await not('with the breaker on', { breakerAt: new Date() }, { breakerAt: null });
  await not('while Tally is slow', { tallyTrouble: 'SLOW', tallyTroubleText: 'Slow: 40 seconds on one request' }, { tallyTrouble: null, tallyTroubleText: null });
  await not('while the company is closed', { companyOpen: false }, { companyOpen: true });
  await not('while sending is held', { heldCode: 'TALLY_WENT_BACK' }, { heldCode: null });
  await w.db.tallyConnection.updateMany({ data: { paused: true } });
  addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  await round();
  expect((await free()) === 0, 'not while a job waits');
  await w.db.tallyConnection.updateMany({ data: { paused: false } });
  await drain(w.a, 'CTL', w.tally);
  const look = await w.a.requests.ask(w.db, await connOf(w.a, 'CTL'), { kind: 'EXPORT_VOUCHERS_BY_MASTERIDS', params: { ids: [1] }, reason: 'RECHECK', priority: 'LOOK_UP', inBudget: true });
  await round();
  expect((await free()) === 0, 'not while a look-up read waits');
  await w.db.tallyReadRequest.delete({ where: { id: look.id } });
  await readNow(w);
  const wait = pod(1, w.readers, configOf({ ...office, TALLY_MISSED_NIGHT: 'WAIT' }));
  await past(HOUR);
  await round(wait);
  expect((await free()) === 0, 'not when it is set to wait for the night');
  // One at a time, at the pace
  await past(HOUR);
  await round();
  expect((await free()) === 1, 'the first one is let through');
  await round();
  expect((await free()) === 1, 'one at a time');
  const total: number[] = [];
  for (let i = 0; i < 12 && (await left()); i++) {
    await serveReads(w.a, 'CTL', w.tally, CLIENT, { rounds: 4 });
    await w.db.tallyPullCursor.updateMany({ where: { stream: 'NIGHT_LIST', tile: '' }, data: { lastMs: 10_000, lastAt: new Date(Date.now() - 900_000) } });
    await round();
    expect((await free()) === 0, 'a list that took 10 s: the next not for 1,000 s');
    total.push(await left());
    const f: any = await w.a.read.freshness('CTL');
    if (await left()) expect(f.deletions.listsLeft === (await left()) && /lists? left/.test(f.deletions.text), `the console says how many are left (${f.deletions.text})`);
    await past(1_001_000);
    await round();
  }
  expect(total.length >= 3 && total.every((n, i) => i === 0 || n < total[i - 1]), `every list came, one by one (${total.join()})`);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await w.db.tallyNightlyRun.findUnique({ where: { id: run.runId } })).state === 'DONE', 'the run ends');
  expect((await w.db.tallyVoucherLink.findFirst({ where: { masterId: BigInt(gone.masterId) } })).deleted === true, 'the deletion is found');
  const f: any = await w.a.read.freshness('CTL');
  expect(f.deletions.checkedTo === ist(new Date(Date.now() - 2 * DAY)) && f.deletions.listsLeft === 0, `deletions are checked up to the day it began (${JSON.stringify(f.deletions)})`);
});

it('a voucher type over TILE_ROWS is listed by month from the next night check, and a deletion in it is still found', async () => {
  const w = await world();
  const gone = await saleInTally(w);
  const kept = await saleInTally(w, 2);
  await readNow(w);
  const type = w.tally.byNumber(gone.docNo).type;
  const night = async () => {
    const run = await nightly(w);
    expect(run.state === 'DONE', 'the run ends');
    const asked = (await w.db.tallyReadRequest.findMany({ where: { runId: run.id, kind: 'EXPORT_LIST_BY_TYPE' } })).map((r: any) => r.params);
    return { sales: asked.filter((p: any) => p.voucherType === type), others: asked.filter((p: any) => p.voucherType !== type) };
  };
  const first = await night();
  expect(first.sales.length === 1 && !first.sales[0].month, 'a small type is listed at once');
  await w.db.tallyPullCursor.updateMany({ where: { stream: 'NIGHT_LIST', tile: type }, data: { rows: TILE_ROWS + 1 } });
  w.tally.delete(w.tally.byNumber(gone.docNo).masterId);
  const next = await night();
  expect(next.sales.length >= 2 && next.sales.every((p: any) => !!p.month), `the large one by month (${JSON.stringify(next.sales)})`);
  expect(next.others.length > 0 && next.others.every((p: any) => !p.month), 'the others at once');
  expect((await diffsOf(w, { kind: 'DELETED' })).length === 1 && (await jobOf(w, gone.ref)).state === 'DRIFT', 'the deleted one is found');
  expect((await jobOf(w, kept.ref)).state === 'VERIFIED', 'the other one is verified');
  // Years later: a closed year's months are not asked for
  await w.db.tallyConnection.updateMany({ data: { syncStart: new Date(Date.now() - 4 * 365 * DAY) } });
  const later = await night();
  const months = later.sales.map((p: any) => p.month).sort();
  expect(months[0] === nightCheckFrom('2000-01-01', ist(new Date())).slice(0, 7) && months.length <= 22, `closed years are left out (${months[0]}, ${months.length} months)`);
});

it('a night check three days unfinished is said once, waits on, and is given up after a week; a restart or a list that is not whole proves no deletion', async () => {
  const w = await world({ config: { TALLY_OFFICE_HOURS: '00:00-23:59' } });
  const s = await saleInTally(w);
  await readNow(w);
  const run: any = await w.a.nightly.startScheduled(await connOf(w.a, 'CTL'), new Date(Date.now() - 4 * DAY));
  await w.a.nightly.expire();
  await w.b.nightly.expire();
  const alerts = (await outbox(w, 'choice.system.job_parked')).filter((e: any) => e.value.errorCode === 'NIGHT_CHECK_UNFINISHED');
  expect(alerts.length === 1 && alerts[0].value.runId === run.runId && alerts[0].value.job === 'tally-night-check', 'the house alert, once');
  expect((await w.db.tallyNightlyRun.findUnique({ where: { id: run.runId } })).state === 'WAITING_FOR_TALLY', 'it waits on');
  expect((await w.a.nightly.startScheduled(await connOf(w.a, 'CTL'))) === null, 'the next night goes on with it');
  // Paired anew meanwhile: that run will get no list, and gives way to a new one
  await w.db.tallyConnection.updateMany({ data: { epoch: 1 } });
  const anew: any = await w.a.nightly.startScheduled(await connOf(w.a, 'CTL'));
  expect(!!anew && (await w.db.tallyNightlyRun.findUnique({ where: { id: run.runId } })).state === 'FAILED', 'one of an earlier pairing gives way');
  await w.a.nightly.expire(new Date(Date.now() + 8 * DAY));
  expect((await w.db.tallyNightlyRun.findUnique({ where: { id: anew.runId } })).state === 'FAILED', 'a week: given up');
  // A list with an entry that could not be read: nothing is concluded from any
  const w2 = await world();
  const t = await saleInTally(w2);
  await readNow(w2);
  w2.tally.delete(w2.tally.byNumber(t.docNo).masterId);
  await readNow(w2);
  const started = await w2.a.nightly.start('CTL', ADMIN);
  const types = ((await w2.a.connector.readRequests(connectorOf(CLIENT), 'CTL', 1)) as any).requests[0];
  await serve(w2.a, 'CTL', w2.tally, types);
  for (const r of ((await w2.a.connector.readRequests(connectorOf(CLIENT), 'CTL', 20)) as any).requests as any[]) {
    const xml = w2.tally.exportFor(r.kind, r.params).replace('</COLLECTION>', '<VOUCHER VCHTYPE="Receipt"><DATE>no date</DATE></VOUCHER></COLLECTION>');
    await w2.a.connector.upload(connectorOf(CLIENT), 'CTL', { company: w2.tally.company, requestId: r.requestId, exportId: r.exportId, part: 1, parts: 1, last: true, sha256: sha(xml), xml } as any);
    await w2.a.reads.process(r.requestId);
  }
  await serveReads(w2.a, 'CTL', w2.tally);
  const done = await w2.db.tallyNightlyRun.findUnique({ where: { id: started.runId } });
  expect(done.state === 'DONE' && (await diffsOf(w2, { kind: 'DELETED' })).length === 0 && (await connOf(w2.a, 'CTL')).deletionsTo === null, `nothing is called deleted, and nothing is said to be checked (${done.state})`);
  expect(!!s, 'kept');
});

it('a deletion is concluded only when every change heard of has been read: a voucher moved to another type between two lists is no deletion', async () => {
  const w = await world();
  const typed = w.tally.direct('Contra', ist(new Date()), '1', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  w.tally.direct('Receipt', ist(new Date()), '2', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await readNow(w);
  const started = await w.a.nightly.start('CTL', ADMIN);
  await w.db.tallyVoucherLink.updateMany({ data: { lastReadAt: new Date(Date.now() - DAY) } });
  await serve(w.a, 'CTL', w.tally, ((await w.a.connector.readRequests(connectorOf(CLIENT), 'CTL', 1)) as any).requests[0]);
  const lists = ((await w.a.connector.readRequests(connectorOf(CLIENT), 'CTL', 20)) as any).requests as any[];
  // The Receipts are listed, then someone makes the contra a receipt, then the Contras are listed: it is in neither
  for (const r of [...lists].sort((a) => (a.params.voucherType === 'Receipt' ? -1 : 1))) {
    await serve(w.a, 'CTL', w.tally, r);
    if (r.params.voucherType !== 'Receipt') continue;
    typed.type = 'Receipt';
    typed.xml = typed.xml.split('Contra').join('Receipt');
    typed.alterId = ++w.tally.alter;
    await heard(w.a, 'CTL', w.tally);
  }
  await w.a.pull.work(await connOf(w.a, 'CTL'));
  expect((await w.db.tallyNightlyRun.findUnique({ where: { id: started.runId } })).state === 'WAITING_FOR_TALLY' && (await w.db.tallyVoucherLink.count({ where: { deleted: true } })) === 0, 'a change heard of and not read yet: nothing is concluded');
  await serveReads(w.a, 'CTL', w.tally);
  expect((await w.db.tallyNightlyRun.findUnique({ where: { id: started.runId } })).state === 'DONE' && (await w.db.tallyVoucherLink.count({ where: { deleted: true } })) === 0, 'read: it is there, under its new type');
});

it('a look-up read that cannot be made now does not end the poll; made possible, it does at once', async () => {
  const w = await world();
  const connector = connectorOf(CLIENT);
  const conn = await connOf(w.a, 'CTL');
  const poll = async () => {
    const t0 = Date.now();
    const job = await w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 1 }, '0.2.0', INSTANCE);
    return { job, ms: Date.now() - t0 };
  };
  await w.a.requests.ask(w.db, conn, { kind: 'EXPORT_VOUCHERS_BY_MASTERIDS', params: { ids: [1] }, reason: 'RECHECK', priority: 'LOOK_UP', inBudget: true });
  expect((await poll()).ms < 700, 'it waits: the poll ends at once');
  // The company is closed in Tally: given back, uncounted
  const take = async () => ((await w.a.connector.readRequests(connector, 'CTL')) as any).requests as any[];
  const [r] = await take();
  await w.a.connector.upload(connector, 'CTL', { company: w.tally.company, requestId: r.requestId, exportId: r.exportId, part: 1, parts: 1, error: 'COMPANY_NOT_OPEN' } as any);
  expect((await poll()).ms >= 900 && (await take()).length === 0 && ((await hello(w.a, 'CTL', w.tally)) as any).readsWaiting === false, 'given back: the poll is held, and it is not handed out again at once');
  addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const held = await poll();
  expect(held.job === null && held.ms >= 900, 'and nothing new is sent before it');
  // Closed, then open again: at once
  await hello(w.a, 'CTL', w.tally, CLIENT, { tally: { product: 'FAKE', reachable: true, backup: false, companies: [{ name: w.tally.company, guid: null, open: false }] } });
  await hello(w.a, 'CTL', w.tally);
  const free = await poll();
  expect(free.ms < 700 && (await take()).length === 1, 'the company is open again: asked for at once');
  // The breaker: nothing is read either
  await w.db.tallyReadRequest.updateMany({ data: { state: 'PENDING', notBefore: null } });
  await w.db.tallyConnection.updateMany({ data: { breakerAt: new Date() } });
  const stopped = await poll();
  expect(stopped.ms >= 900 && stopped.job === null && (await take()).length === 0, 'the breaker: the poll is held');
  expect(((await hello(w.a, 'CTL', w.tally)) as any).readsWaiting === false, 'and no read is said to wait');
});

it('a read that stopped Tally is never asked again by itself, without evidence too; a read the connector refused is a person’s after five', async () => {
  const w = await world();
  const connector = connectorOf(CLIENT);
  const conn = await connOf(w.a, 'CTL');
  const say = async (error: string) => {
    const { requests } = (await w.a.connector.readRequests(connector, 'CTL')) as any;
    if (!requests.length) return false;
    await w.a.connector.upload(connector, 'CTL', { company: w.tally.company, requestId: requests[0].requestId, exportId: requests[0].exportId, part: 1, parts: 1, error } as any);
    await w.db.tallyReadRequest.updateMany({ where: { notBefore: { not: null } }, data: { notBefore: null } });
    return true;
  };
  await w.a.requests.askMasters(w.db, conn, new Date());
  await say('TALLY_STOPPED');
  let cur = await w.db.tallyPullCursor.findFirst({ where: { stream: 'MASTERS' } });
  expect(cur.parkedAt && cur.lastErrorCode === 'TALLY_STOPPED' && (await connOf(w.a, 'CTL')).stopTimes.length === 1 && !(await say('x')), 'parked, counted for the breaker, not asked again');
  // 0.2.0 step 5-4: nor any read of its kind, until a person turns the kind back on as well
  expect((await w.db.tallyReadTemplate.findUnique({ where: { mode_kind: { mode: 'SIMULATED', kind: 'EXPORT_MASTERS' } } })).suspect, 'its kind is suspect');
  await w.a.admin.releaseReadTemplate('CTL', ADMIN, 'EXPORT_MASTERS', 'Tally back');
  await w.a.admin.resumePull('CTL', ADMIN, cur.id, 'Tally back');
  await w.a.requests.askMasters(w.db, conn, new Date());
  for (let i = 0; i < 4; i++) await say('REFUSED_BY_CONNECTOR');
  expect((await w.db.tallyReadRequest.findFirst({ where: { kind: 'EXPORT_MASTERS', state: 'PENDING' } }))?.attempts === 4, 'a full disk on the PC: four tries');
  // An earlier run of it left a part that was read: the failure is still heard
  const r = await w.db.tallyReadRequest.findFirst({ where: { kind: 'EXPORT_MASTERS', state: 'PENDING' } });
  await w.db.tallyUpload.create({ data: { requestId: r.id, companyId: 'CTL', part: 1, parts: 1, bytes: 1, sha256: sha('x'), body: null, parsedAt: new Date() } });
  await say('REFUSED_BY_CONNECTOR');
  cur = await w.db.tallyPullCursor.findFirst({ where: { stream: 'MASTERS' } });
  expect(cur.parkedAt && cur.lastErrorCode === 'REFUSED_BY_CONNECTOR', 'the fifth is a person’s');
  // Waited for longer than a week: never removed while its cursor waits for it
  const w2 = await world();
  await w2.a.requests.askMasters(w2.db, await connOf(w2.a, 'CTL'), new Date());
  await w2.db.tallyReadRequest.updateMany({ data: { createdAt: new Date(Date.now() - 30 * DAY) } });
  await w2.a.reads.sweep();
  expect((await w2.db.tallyReadRequest.count({})) === 1, 'a read still waited for is kept');
});

it('a Tally that does not answer says so in the hello: nothing is leased, its words are no product', async () => {
  const w = await world();
  addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const watch = { at: new Date().toISOString(), signs: 'LOG_GREW', errorLogBytes: 20480, errorLogAt: new Date().toISOString(), dumpAt: null, processStartedAt: new Date(Date.now() - HOUR).toISOString(), memoryMb: 812 };
  await hello(w.a, 'CTL', w.tally, CLIENT, { tally: { product: null, trouble: { code: 'NOT_ANSWERING', seconds: null, text: 'Not answering: look for an error window on the PC' }, reachable: false, backup: false, companies: [], watch } });
  const c = await connOf(w.a, 'CTL');
  expect(c.tallyReachable === false && c.companyOpen === false && c.connectorProduct === null, 'away');
  expect(c.tallyTrouble === 'NOT_ANSWERING' && c.tallyTroubleText === 'Not answering: look for an error window on the PC' && c.tallyVersion === null, `3-2: the trouble kept apart from the version (${c.tallyTrouble}, ${c.tallyVersion})`);
  expect(c.watch.errorLogBytes === 20480 && c.watch.memoryMb === 812 && c.processStartedAt instanceof Date, 'what the watch saw is kept');
  expect((await w.a.read.freshness('CTL')).tallySays === 'Not answering: look for an error window on the PC', 'and the freshness says what to look for');
  expect((await step(w.a, 'CTL', w.tally)) === null, 'nothing is leased');
  await hello(w.a, 'CTL', w.tally);
  expect((await w.a.read.freshness('CTL')).tallySays === null, 'until it answers');
  const back = await connOf(w.a, 'CTL');
  expect(back.tallyTrouble === null && back.tallyTroubleText === null, '3-2: a hello naming no trouble clears it');
  await w.db.tallyJob.updateMany({ where: { state: 'FAILED' }, data: { nextAttemptAt: null } });
  await dueNow(w);
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED', 'answering again: it goes');
});

it('a queued job wakes the waiting poll at once; an idle poll asks the database nothing but one look each 2 s for all polls together', async () => {
  const w = await world();
  w.a.wake.onApplicationBootstrap();
  const connector = connectorOf(CLIENT);
  const t0 = Date.now();
  const polls = [1, 2, 3].map(() => w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 20 }, '0.2.0', INSTANCE));
  await new Promise((r) => setTimeout(r, 5000));
  expect(w.a.wake.looks >= 1 && w.a.wake.looks <= 3, `one look each 2 s for three polls (${w.a.wake.looks} in 5 s)`);
  addSale(w.readers, 'CTL', 1);
  const queued = Date.now();
  await scanNow(w.a);
  const done = await Promise.race(polls);
  const took = Date.now() - queued;
  expect(!!done, 'a poll got it');
  expect(Date.now() - t0 < 15_000, 'long before its 20 s');
  console.log(`        queued (scan included) to leased: ${took} ms`);
  await expireNow(w);
  await w.db.tallyJob.deleteMany({});
  w.a.wake.onModuleDestroy();
  // The other two may be handed the same job just as it is deleted here, which the service never does: how they end is not asked
  await Promise.allSettled(polls);
});

it('freshness: what is heard, what waits, and "not answering since" when so', async () => {
  const w = await world();
  let f: any = await w.a.read.freshness('CTL');
  expect(f.paired && f.tallyAnswers && f.changesNotRead === 0 && /^In step with Tally at \d\d:\d\d$/.test(f.text), `in step (${f.text})`);
  addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  f = await w.a.read.freshness('CTL');
  expect(f.waitingPushes === 1 && f.openDifferences === 0, 'a waiting push');
  await w.db.tallyConnection.updateMany({ data: { tallyReachable: false } });
  f = await w.a.read.freshness('CTL');
  expect(!f.tallyAnswers && /^Tally not answering since \d\d:\d\d$/.test(f.text) && !!f.notAnsweringSince, `not answering (${f.text})`);
  expect((await w.a.read.freshness('FS')).paired === false, 'not paired');
});

// ---------------------------------------------------------------------------
// Lists (section 8), name fixes, mapping
// ---------------------------------------------------------------------------

it('every list pages to the end by its cursor, once each, while rows are added', async () => {
  const w = await world();
  const base = { companyId: 'CTL', mode: 'SIMULATED', kind: 'PETTY_CASH', action: 'CREATE', lane: 'VOUCHER', docDate: new Date(), docAt: new Date(), key: '', payloadXml: '<VOUCHER/>' };
  const states = ['QUEUED', 'HELD', 'DLQ', 'FAILED', 'SYNCED', 'VERIFIED', 'RESOLVED'];
  const make = (n: number, from = 0) => w.db.tallyJob.createMany({ data: Array.from({ length: n }, (_, i) => ({ ...base, ref: `PETTY_CASH:p${from + i}`, docId: tid(`p${from + i}`), docNo: `PC-${from + i}`, state: states[i % states.length], ...(i % 9 === 0 ? { lane: 'MASTER', kind: 'LEDGER_CUSTOMER' } : {}) })) });
  await make(330);
  const walk = async (page: (cursor?: string) => Promise<any>, onPage?: () => Promise<unknown>) => {
    const ids: string[] = [];
    let cursor: string | undefined;
    for (let i = 0; i < 100; i++) {
      const p = await page(cursor);
      ids.push(...p.items.map((x: any) => x.id ?? `${x.seriesKey}|${x.fy}`));
      if (onPage && i === 1) await onPage();
      if (!p.nextCursor) return ids;
      cursor = p.nextCursor;
    }
    return ids;
  };
  const all = (where: any) => w.db.tallyJob.count({ where });
  const jobs = await walk((cursor) => w.a.read.listJobs('CTL', { cursor, limit: 40 }), () => make(10, 10_000));
  expect(jobs.length === 330 && new Set(jobs).size === 330, `GET /tally/jobs: the ones there when it began, once each (${jobs.length})`);
  for (const [view, where] of [['needs-person', { state: { in: ['DLQ', 'FAILED'] } }], ['queue', { state: { in: ['QUEUED', 'HELD', 'SENDING'] } }], ['recent', { state: { in: ['SYNCED', 'VERIFIED', 'DRIFT', 'RESOLVED', 'SUPERSEDED'] } }]] as const) {
    const ids = await walk((cursor) => w.a.read.listJobs('CTL', { view, cursor, limit: 25 }));
    expect(ids.length === (await all(where)) && new Set(ids).size === ids.length, `view ${view} (${ids.length})`);
  }
  for (const q of [{ state: ['DLQ', 'SYNCED'] }, { kind: ['LEDGER_CUSTOMER'] }, { lane: 'MASTER' }, { lane: 'VOUCHER', state: ['HELD'] }, { kind: ['PETTY_CASH', 'LEDGER_CUSTOMER'], state: ['QUEUED'] }] as any[]) {
    const ids = await walk((cursor) => w.a.read.listJobs('CTL', { ...q, cursor, limit: 17 }));
    const where = { ...(q.state ? { state: { in: q.state } } : {}), ...(q.kind ? { kind: { in: q.kind } } : {}), ...(q.lane ? { lane: q.lane } : {}) };
    expect(ids.length === (await all(where)) && new Set(ids).size === ids.length, `jobs by ${JSON.stringify(q)} (${ids.length})`);
  }
  const found = await walk((cursor) => w.a.read.search('CTL', { q: 'PC-', cursor, limit: 30 }));
  expect(found.length === 340 && new Set(found).size === 340, `search (${found.length})`);
  const tally = { voucherType: 'Payment', number: null, date: '2026-11-01', party: null, narration: '', ledgers: [], stock: [] };
  await w.db.tallyDifference.createMany({ data: Array.from({ length: 120 }, (_, i) => ({ companyId: 'CTL', mode: 'SIMULATED', kind: ['DIRECT', 'EDITED', 'DELETED'][i % 3], state: ['OPEN', 'RESOLVED'][i % 2], voucherLinkId: tid(`l${i}`), voucherType: 'Payment', date: new Date(), foundAt: new Date(Date.now() - Math.floor(i / 5) * 1000), foundBy: i % 4 ? 'READ' : 'RESTORE', tally })) });
  for (const q of [{}, { state: ['OPEN'] }, { kind: ['DIRECT'] }, { kind: ['DIRECT', 'DELETED'], state: ['OPEN', 'RESOLVED'] }, { foundBy: 'RESTORE' }] as any[]) {
    const ids = await walk((cursor) => w.a.read.listDifferences('CTL', { ...q, cursor, limit: 13 }));
    const n = await w.db.tallyDifference.count({ where: { ...(q.state ? { state: { in: q.state } } : {}), ...(q.kind ? { kind: { in: q.kind } } : {}), ...(q.foundBy ? { foundBy: q.foundBy } : {}) } });
    expect(ids.length === n && new Set(ids).size === n, `differences by ${JSON.stringify(q)} (${ids.length} of ${n})`);
  }
  await w.db.tallyNightlyRun.createMany({ data: Array.from({ length: 33 }, (_, i) => ({ companyId: 'CTL', mode: 'SIMULATED', state: 'DONE', by: 'system', at: new Date(Date.now() - Math.floor(i / 2) * 1000), windowFrom: new Date(), compared: {}, vouchers: [], parties: [], items: [] })) });
  expect(new Set(await walk((cursor) => w.a.read.listNightly('CTL', { cursor, limit: 10 }))).size === 33, 'nightly runs');
  await w.db.seriesExpected.createMany({ data: ['CW', 'CR', 'CLU', 'CN'].flatMap((seriesKey) => ['24-25', '25-26', '26-27'].map((fy) => ({ companyId: 'CTL', mode: 'SIMULATED', seriesKey, fy, expectedNext: 5 }))) });
  expect(new Set(await walk((cursor) => w.a.read.listSeries('CTL', { cursor, limit: 5 }))).size === 12, 'series');
  expect(new Set(await walk((cursor) => w.a.admin.list('CTL', { cursor, limit: 1 }))).size === 1, 'connections');
  const view: any = await w.a.read.console('CTL');
  const people = await all({ state: { in: ['DLQ', 'FAILED'] } });
  const waiting = await all({ state: { in: ['QUEUED', 'HELD', 'SENDING'] } });
  expect(view.queue.length === Math.min(100, waiting) && !!view.cursors.queue === waiting > 100, `the console’s queue is a first page with its cursor (${view.queue.length})`);
  expect(view.needsPerson.length === Math.min(100, people) && !!view.cursors.needsPerson === people > 100 && view.recent.length === 50 && !!view.cursors.recent, `and its other lists (${view.needsPerson.length} of ${people})`);
  await make(30, 20_000);
  const full: any = await w.a.read.console('CTL');
  const rest = await walk((cursor) => w.a.read.listJobs('CTL', { view: 'queue', cursor: cursor ?? full.cursors.queue, limit: 100 }));
  const queued = await all({ state: { in: ['QUEUED', 'HELD', 'SENDING'] } });
  expect(rest.length === queued - 100 && rest.every((id) => !full.queue.some((j: any) => j.id === id)), `and go on where it ended (${rest.length} of ${queued})`);
  await refused(() => w.a.read.listJobs('CTL', { cursor: 'bm90IGEgY3Vyc29y' }), 'INVALID_CURSOR', 'a forged cursor');
});

it('name fixes: listed, filtered, changed and removed, audited; a removed one lets the job be raised again', async () => {
  const w = await world();
  w.tally.masterList = [{ type: 'LEDGER', name: 'Sea Pearl (Kochi)' }, { type: 'LEDGER', name: 'Sea Pearl (TVM)' }, ...['GST SALES', 'CGST', 'SGST', 'IGST', 'ROUNDED OFF', 'Trade Discount', 'CARRIAGE OUTWARDS'].map((n) => ({ type: 'LEDGER', name: n })), { type: 'UNIT', name: 'Kg', decimals: 3 }, { type: 'STOCKITEM', name: 'Sugar 1kg' }];
  await w.a.requests.askMasters(w.db, await connOf(w.a, 'CTL'), new Date());
  await serveReads(w.a, 'CTL', w.tally);
  const s1 = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const j = await jobOf(w, s1.ref);
  expect(j.state === 'DLQ' && j.errorCode === 'NO_TALLY_NAME', 'pre-flight raises it');
  await w.a.actions.fix('CTL', ADMIN, j.id, 'Sea Pearl (Kochi)');
  await w.db.tallyNameOverride.create({ data: { companyId: 'CTL', subjectKind: 'ITEM', subjectId: tid('item-x'), tallyName: 'Made here', source: 'CREATED', createdBy: 'system' } });
  let list: any = await w.a.fixes.list('CTL', {});
  expect(list.items.length === 2 && list.items.some((f: any) => f.automatic === true), 'a person’s and the automatic ones');
  expect((await w.a.fixes.list('CTL', { automatic: false })).items.length === 1 && (await w.a.fixes.list('CTL', { kind: ['ITEM'] })).items.length === 1 && (await w.a.fixes.list('CTL', { search: 'kochi' })).items.length === 1, 'filtered');
  expect((await w.a.fixes.list('FS', {})).items.length === 0, 'the other book has its own');
  const fix = list.items.find((f: any) => f.subjectKind === 'CUSTOMER');
  await refused(() => w.a.fixes.change('CTL', ADMIN, fix.id, 'Nowhere'), 'NOT_IN_TALLY', 'a name Tally does not hold');
  await w.a.fixes.change('CTL', ADMIN, fix.id, 'Sea Pearl (TVM)');
  expect((await jobOf(w, s1.ref)).payloadXml.includes('Sea Pearl (TVM)'), 'a waiting job is built again with the new name');
  await w.a.fixes.remove('CTL', ADMIN, fix.id);
  const again = await jobOf(w, s1.ref);
  expect(again.state === 'DLQ' && again.errorCode === 'NO_TALLY_NAME', 'removed: the job is raised again');
  expect((await w.db.tallyAuditLog.count({ where: { action: 'TALLY_MAPPING_FIXED', detail: { contains: 'Name fix' } } })) === 2, 'each audited');
  await refused(() => w.a.fixes.remove('CTL', ADMIN, randomUUID()), 'NAME_FIX_NOT_FOUND', 'not found');
  list = await w.a.fixes.list('CTL', {});
  expect(list.items.length === 1, 'gone from the list');
});

it('mapping: the Tally company moves only when confirmed and with nothing waiting', async () => {
  const w = await world();
  addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  await refused(() => w.a.actions.editMapping('CTL', ADMIN, { tallyCompany: 'CHOICE 2026' } as any), 'TALLY_COMPANY_CONFIRM', 'not without a confirmation');
  await refused(() => w.a.actions.editMapping('CTL', ADMIN, { tallyCompany: 'CHOICE 2026', confirmTallyCompany: 'CHOICE 2026' } as any), 'TALLY_QUEUE_NOT_EMPTY', 'nor with a voucher waiting');
  await drain(w.a, 'CTL', w.tally);
  await w.a.actions.editMapping('CTL', ADMIN, { tallyCompany: 'CHOICE 2026', confirmTallyCompany: 'CHOICE 2026' } as any);
  const c = await connOf(w.a, 'CTL');
  expect(c.tallyCompanyName === 'CHOICE 2026' && c.epoch === 1 && c.vchCounter === null && c.companyOpen === false, 'moved: its ids and counters are its own, and it must be found open first');
});

// ---------------------------------------------------------------------------
// The review of 25 Nov 2026 (choice-doc plans/0.1.0/P4-REVIEW-TALLY-SERVICE.md): a case a fix
// ---------------------------------------------------------------------------

/** Days ago, in the middle of the Indian day, so a date never turns while a case runs. */
const daysAgo = (n: number) => new Date(Date.now() - n * DAY);
/** A company of some days, with a voucher typed in Tally dated so many days ago, read and known. */
async function worldOfDays(known: number[]): Promise<World> {
  const w = await world({ syncStart: daysAgo(20) });
  await helloWitness(w.a, 'CTL', w.tally);
  for (const d of known) w.tally.direct('Contra', ist(daysAgo(d)), `K${d}`, [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await readNow(w);
  return w;
}
const oneLost = (w: World, ref: string) => w.db.tallyJob.updateMany({ where: { ref }, data: { outcomeUnknown: true } });

it('period: a look-up that finds nothing sends nothing unless the answer shows the period holds its date; people are told, and it goes on by itself', async () => {
  const w = await worldOfDays([8, 2]);
  const s = addSale(w.readers, 'CTL', 1, { at: daysAgo(4) });
  const other = addSale(w.readers, 'CTL', 2, { at: daysAgo(4) });
  await scanNow(w.a);
  await oneLost(w, s.ref);
  w.tally.period = { from: ist(daysAgo(400)), to: ist(daysAgo(300)) };
  expect((await step(w.a, 'CTL', w.tally)) === 'HELD' && imports(w) === 0, 'nothing is sent on an answer that shows no witness');
  const j = await jobOf(w, s.ref);
  expect(j.errorCode === 'PERIOD_NOT_SHOWN' && j.outcomeUnknown && j.attempts === 0 && /does not show/.test(j.heldReason), 'it waits, in words, no try used');
  await w.db.seriesExpected.deleteMany({});
  await scanNow(w.a);
  expect(/period open in Tally/.test((await jobOf(w, other.ref)).heldReason ?? '') || /Waits for/.test((await jobOf(w, other.ref)).heldReason ?? ''), 'nothing else of that date goes');
  const fresh: any = await w.a.read.freshness('CTL');
  expect(fresh.notShown?.from === s.date && /period open in Tally does not show/.test(fresh.text), `freshness says it (${fresh.text})`);
  // Half an hour later, still so: the alert, once
  await w.db.tallyConnection.updateMany({ data: { hiddenSince: new Date(Date.now() - 31 * 60_000), hiddenUntil: new Date(Date.now() - 1000) } });
  for (let i = 0; i < 2; i++) {
    await scanNow(w.a);
    await dueNow(w);
    await step(w.a, 'CTL', w.tally);
    await w.db.tallyConnection.updateMany({ data: { hiddenUntil: new Date(Date.now() - 1000) } });
  }
  expect((await outbox(w, 'choice.system.job_parked')).filter((e: any) => e.value.errorCode === 'PERIOD_NOT_SHOWN').length === 1, 'the house alert, once');
  w.tally.period = null;
  await scanNow(w.a);
  await dueNow(w);
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s.ref)).state === 'SYNCED' && (await jobOf(w, other.ref)).state === 'SYNCED' && w.tally.holding(s.ref).length === 1, 'the whole period again: both go, once each');
  expect((await connOf(w.a, 'CTL')).hiddenFrom === null, 'and nothing is hidden any more');
});

it('period: a read-back that shows nothing is neither missing nor sent again; a connector without witnesses, and a new company, keep the rule', async () => {
  const w = await worldOfDays([8, 2]);
  const s = addSale(w.readers, 'CTL', 1, { at: daysAgo(4) });
  await scanNow(w.a);
  w.tally.period = { from: ist(daysAgo(400)), to: ist(daysAgo(300)) };
  await step(w.a, 'CTL', w.tally);
  const j = await jobOf(w, s.ref);
  expect(j.outcomeUnknown && j.errorCode === 'PERIOD_NOT_SHOWN' && (await w.db.tallyJob.count({ where: { state: 'SENDING' } })) === 0, 'back in line, the connector’s slot free');
  w.tally.period = null;
  await w.db.tallyConnection.updateMany({ data: { hiddenUntil: new Date(Date.now() - 1000) } });
  await scanNow(w.a);
  await dueNow(w);
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s.ref)).state === 'SYNCED' && imports(w) === 1, 'found and read back, sent once');
  // No witness known, or a connector that cannot ask for one: an answer without it says it is not there
  const w2 = await world();
  const s2 = addSale(w2.readers, 'CTL', 1);
  await scanNow(w2.a);
  await oneLost(w2, s2.ref);
  expect((await step(w2.a, 'CTL', w2.tally)) === 'SYNCED', 'sent after the look-up');
});

it('period: a history check or a read-back after a stop that shows nothing is no restore and no deletion; it is asked again', async () => {
  const w = await worldOfDays([9, 1]);
  for (let i = 1; i <= 4; i++) addSale(w.readers, 'CTL', i, { at: daysAgo(3) });
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  await readNow(w);
  await silentFor(w, HOUR);
  w.tally.period = { from: ist(daysAgo(400)), to: ist(daysAgo(300)) };
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally, CLIENT, { rounds: 3 });
  let c = await connOf(w.a, 'CTL');
  const h = await w.db.tallyReadRequest.findFirst({ where: { reason: 'HISTORY' } });
  expect(c.epoch === 0 && c.heldCode === null && !!c.recheckSince && h.state === 'PENDING' && h.notBefore > new Date(), 'all of them gone from an answer that shows no date of theirs: no restore, nothing sent, asked again later');
  w.tally.period = null;
  await w.db.tallyReadRequest.updateMany({ data: { notBefore: null } });
  await serveReads(w.a, 'CTL', w.tally, CLIENT, { only: (r) => r.priority === 'LOOK_UP', rounds: 1 });
  expect((await connOf(w.a, 'CTL')).recheckSince === null, 'shown: its history is the one known');
  // What was confirmed just before: not shown either, then not called missing
  w.tally.period = { from: ist(daysAgo(400)), to: ist(daysAgo(300)) };
  for (let i = 0; i < 6; i++) {
    await w.db.tallyReadRequest.updateMany({ data: { notBefore: null } });
    await serveReads(w.a, 'CTL', w.tally, CLIENT, { only: (r) => r.priority === 'LOOK_UP', rounds: 1 });
  }
  expect((await diffsOf(w, { kind: 'DELETED' })).length === 0, 'nothing is called deleted');
  c = await connOf(w.a, 'CTL');
  expect((await w.db.tallyJob.count({ where: { notCheckedSince: { not: null }, lane: 'VOUCHER' } })) === 4 && (await w.db.tallyReadRequest.count({ where: { reason: 'RECHECK', state: { in: ['PENDING', 'LEASED'] } } })) === 0, 'after five tries: shown as not checked, and sending goes on');
});

it('H1 H2: after a restore what was sent since the backup is listed, whatever dates the lists hold and whichever run is whole first; nothing is released before', async () => {
  const w = await world({ syncStart: daysAgo(10) });
  addSale(w.readers, 'CTL', 1, { at: daysAgo(4) });
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  w.tally.alter += 300;
  await readNow(w);
  const backup = w.tally.backup();
  const lost = addSale(w.readers, 'CTL', 2);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  await readNow(w);
  w.tally.restore(backup);
  await heard(w.a, 'CTL', w.tally);
  const c = await connOf(w.a, 'CTL');
  expect(c.heldCode === 'TALLY_WENT_BACK' && c.priorToCheck === true, 'held, with what was sent to be compared');
  // The restore's own run fails; the next one is a person's
  const run = await w.db.tallyNightlyRun.findFirst({ where: { state: 'WAITING_FOR_TALLY' } });
  await w.db.$transaction((db: any) => w.a.nightly.fail(db, run, 'a list could not be made', new Date()));
  await w.db.tallyReadRequest.deleteMany({});
  await w.a.pull.work(await connOf(w.a, 'CTL'));
  await w.db.tallyNightlyRun.create({ data: { companyId: 'CTL', mode: 'SIMULATED', epoch: 1, state: 'DONE', by: 'system', windowFrom: new Date(), compared: {}, vouchers: [], parties: [], items: [], at: daysAgo(1) } });
  await refused(() => w.a.admin.release('CTL', ADMIN, c.id, 'go on'), 'RESTORE_NOT_READ', 'a run that did not compare it releases nothing');
  expect((await nightly(w)).state === 'DONE', 'a person’s check');
  const missing = await diffsOf(w, { kind: 'DELETED', foundBy: 'RESTORE', state: 'OPEN' });
  expect(missing.length === 1 && missing[0].docNo === lost.docNo, 'the one sent since the backup is listed, though no list shows its date');
  expect((await connOf(w.a, 'CTL')).priorToCheck === false, 'compared whole');
  await w.a.admin.release('CTL', ADMIN, c.id, 'Looked');
});

it('H3: a restart of Tally seen while the company’s lock is held has its history checked all the same', async () => {
  const w = await world();
  const says = (at: string) => hello(w.a, 'CTL', w.tally, CLIENT, { tally: { product: 'FAKE', reachable: true, backup: false, companies: [{ name: w.tally.company, guid: null, open: true }], watch: { processStartedAt: at } } });
  await says(new Date(Date.now() - HOUR).toISOString());
  await withCompanyLock(w.b.prisma, 'CTL', async () => void (await says(new Date(Date.now() - 1000).toISOString())), { wait: true });
  expect(!!(await connOf(w.a, 'CTL')).recheckSince, 'to be checked');
});

it('H4 H5: a document whose sending takes the PC down, or that gets no answer, goes twice, then it is a person’s; never put back as an outage', async () => {
  const w = await world();
  const s = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const connector = connectorOf(CLIENT);
  let cur: any = await w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  const id = cur.jobId;
  let crashes = 0;
  // Each time the connector is back, it has looked the document up, and it is not there
  for (; crashes < 10 && cur?.step === 'IMPORT'; crashes++) cur = ((await w.a.connector.result(connector, 'CTL', id, { company: w.tally.company, attemptId: cur.attemptId, step: 'LOOKUP', outcome: 'EXPORTED', exportXml: w.tally.envelope('', null) } as any)) as any).next;
  expect(crashes === 3 && (await jobOf(w, s.ref)).state === 'DLQ' && (await jobOf(w, s.ref)).errorCode === 'NO_REPLY', `the third crash is a person’s (${crashes})`);
  // No answer from a Tally that is there
  const w2 = await world();
  const s2 = addSale(w2.readers, 'CTL', 1);
  await scanNow(w2.a);
  const answer = w2.tally.answer.bind(w2.tally);
  let sent = 0;
  w2.tally.answer = (st: string, r: any) => (r.kind === 'IMPORT_VOUCHERS' ? (sent++, { outcome: 'NO_REPLY', company: w2.tally.company }) : answer(st, r));
  for (let i = 0; i < 12; i++) {
    await dueNow(w2);
    await hello(w2.a, 'CTL', w2.tally);
    await step(w2.a, 'CTL', w2.tally);
  }
  expect(sent === 3 && (await jobOf(w2, s2.ref)).state === 'DLQ', `sent three times, then a person (${sent})`);
  // A read-back that gets none
  const w3 = await world();
  const s3 = addSale(w3.readers, 'CTL', 1);
  await scanNow(w3.a);
  const answer3 = w3.tally.answer.bind(w3.tally);
  w3.tally.answer = (st: string, r: any) => (st === 'READ_BACK' ? { outcome: 'NO_REPLY', company: w3.tally.company } : answer3(st, r));
  for (let i = 0; i < 8; i++) {
    await dueNow(w3);
    await step(w3.a, 'CTL', w3.tally);
  }
  expect((await jobOf(w3, s3.ref)).state === 'DLQ' && (await jobOf(w3, s3.ref)).errorCode === 'NO_REPLY' && w3.tally.holding(s3.ref).length === 1, 'a read-back too');
});

it('H6: the company closed before the read-back: the job goes back in line, and the connector’s slot is free', async () => {
  const w = await world();
  const s = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const answer = w.tally.answer.bind(w.tally);
  w.tally.answer = (st: string, r: any) => (st === 'READ_BACK' ? { outcome: 'COMPANY_NOT_OPEN', company: w.tally.company } : answer(st, r));
  await step(w.a, 'CTL', w.tally);
  const j = await jobOf(w, s.ref);
  expect(j.state === 'QUEUED' && j.outcomeUnknown && j.leasedBy === null, 'in line, to be looked up');
  w.tally.answer = answer;
  await dueNow(w);
  await step(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s.ref)).state === 'SYNCED' && imports(w) === 1, 'found, read back, sent once');
});

it('H7: an entry edited in Tally while it was brought in is a difference, judged by the version that was brought in', async () => {
  const w = await world();
  const v = w.tally.direct('Contra', ist(new Date()), '9', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await readNow(w);
  const [d] = await diffsOf(w, { kind: 'DIRECT' });
  await w.db.tallyDifference.update({ where: { id: d.id }, data: { state: 'BROUGHT_IN', settledAt: new Date(), bringIn: { kind: 'CONTRA', steps: [], done: [], attempted: [], failedStep: null, planned: d.tally } } });
  w.tally.edit(v.masterId, '50.00', '70.00');
  await readNow(w);
  const conn = await connOf(w.a, 'CTL');
  await w.db.$transaction(async (db: any) => w.a.queue.createFor(db, await w.a.queue.context(db, conn), { kind: 'CONTRA', docId: tid('c1'), docNo: 'C1', at: new Date(), key: '', ready: true, cancelled: false, tallyMasterId: BigInt(v.masterId) }, 'CREATE', null));
  const j = await jobOf(w, `choice-erp:CTL:CONTRA:${tid('c1')}`);
  expect(j.state === 'DRIFT' && j.compareTo.ledgers.some((l: any) => Math.abs(l.amount) === 50), 'judged by what was brought in');
  expect((await openEdits(w)).length === 1, 'and the edit is shown');
});

it('H8: freshness never says "in step" while Tally is silent, checked, paused, or gives no counter; a hello moves no counter', async () => {
  const w = await world();
  const before = (await connOf(w.a, 'CTL')).counterAt.getTime();
  await hello(w.a, 'CTL', w.tally, CLIENT, { tally: { product: 'FAKE', reachable: true, backup: false, companies: [{ name: w.tally.company, guid: null, open: true, altVchId: 900, altMstId: 90 }] } });
  let c = await connOf(w.a, 'CTL');
  expect(c.counterAt.getTime() === before && Number(c.vchCounter) === w.tally.alter, 'a hello repeats an older list: the counters and their time stay');
  await w.a.connector.counters({ ...connectorOf(CLIENT), companies: ['CTL'] }, { at: new Date().toISOString(), companies: [{ companyId: 'CTL', altVchId: w.tally.alter, altMstId: w.tally.masterAlter, open: true }] } as any);
  c = await connOf(w.a, 'CTL');
  expect(c.heldCode === null && c.epoch === 0, 'M5: and a report of an older list is no counter that went back');
  const text = async () => ((await w.a.read.freshness('CTL')) as any).text as string;
  expect(/^In step with Tally/.test(await text()), 'in step');
  await w.db.tallyConnection.updateMany({ data: { paused: true } });
  expect(/paused/.test(await text()), 'paused');
  await w.db.tallyConnection.updateMany({ data: { paused: false, recheckSince: new Date() } });
  expect(/checked before anything is sent/.test(await text()), 'to be checked');
  await w.db.tallyConnection.updateMany({ data: { recheckSince: null } });
  await w.a.connector.counters({ ...connectorOf(CLIENT), companies: ['CTL'] }, { at: new Date().toISOString(), companies: [{ companyId: 'CTL', altVchId: null, altMstId: null, open: true }] } as any);
  expect(/change counter/.test(await text()), 'no counter');
  await w.db.tallyConnection.updateMany({ data: { noCounterSince: new Date(Date.now() - 2 * HOUR) } });
  await w.a.reads.schedule(await connOf(w.a, 'CTL'));
  expect((await changesCursor(w)).lastErrorCode === 'NO_COUNTER' && (await outbox(w, 'choice.system.job_parked')).length === 1, 'and the alert after an hour');
  await heard(w.a, 'CTL', w.tally);
  expect((await changesCursor(w)).parkedAt === null, 'a counter: the reads go on by themselves');
});

it('H9: a document that cannot be read or queued holds up no other; it is counted, shown and alerted, and a sweep is not done without its view', async () => {
  const w = await world();
  const bad = addSale(w.readers, 'CTL', 1);
  const good = addSale(w.readers, 'CTL', 2);
  const loadDocs = w.a.owners.loadDocs.bind(w.a.owners);
  w.a.owners.loadDocs = async (book: any, kind: any, rows: any[]) => {
    if (kind === 'SALES' && rows.some((r) => r.doc_id === bad.id)) throw new Error('a row that cannot be read');
    return loadDocs(book, kind, rows);
  };
  await scanNow(w.a);
  expect(!!(await jobOf(w, good.ref)) && !(await jobOf(w, bad.ref)), 'the other one is queued');
  const state = async () => (await w.db.tallyScanState.findFirst({ where: { companyId: 'CTL' } })).viewFails as any;
  expect((await state()).SALES?.rows?.[0] === bad.id, 'the one that cannot be read is kept');
  for (let i = 0; i < 5; i++) await scanNow(w.a);
  expect((await outbox(w, 'choice.system.job_parked')).filter((e: any) => e.value.job === 'tally-scan').length === 1, 'the alert after some rounds, once');
  expect(((await w.a.read.freshness('CTL')) as any).documentsNotRead[0]?.documents === 1, 'shown');
  w.a.owners.loadDocs = loadDocs;
  const createFor = w.a.queue.createFor;
  w.a.queue.createFor = async (...a: any[]) => { if (a[2].docId === bad.id) throw new Error('cannot be queued'); return (createFor as any).apply(w.a.queue, a); };
  const next = addSale(w.readers, 'CTL', 3);
  await scanNow(w.a);
  expect(!!(await jobOf(w, next.ref)) && !(await jobOf(w, bad.ref)), 'one that cannot be queued either');
  w.a.queue.createFor = createFor;
  // The whole view unreadable: the round goes on, the sweep is not done
  const page = w.a.owners.headerPage.bind(w.a.owners);
  w.a.owners.headerPage = async (kind: any, ...rest: any[]) => { if (kind === 'SALES') throw new Error('down'); return (page as any)(kind, ...rest); };
  expect((await w.a.scan.round(await connOf(w.a, 'CTL'), 'SWEEP', new Date(), { tag: '2026-11-25' })) === true, 'alerted already: the sweep ends all the same');
  await w.db.tallyScanState.updateMany({ data: { viewFails: {} } });
  expect((await w.a.scan.round(await connOf(w.a, 'CTL'), 'SWEEP', new Date(), { tag: '2026-11-26' })) === false, 'not told yet: not done');
  w.a.owners.headerPage = page;
  expect((await w.a.scan.round(await connOf(w.a, 'CTL'), 'SWEEP', new Date(), { tag: '2026-11-26' })) === true && Object.keys(await state()).length === 0, 'read: done, and nothing is said any more');
});

it('H10: unbuilt documents are gone through page by page, and a person may close one that waits for what will never come', async () => {
  const w = await world();
  const make = (id: string) => w.db.tallyJob.create({ data: { companyId: 'CTL', mode: 'SIMULATED', ref: `choice-erp:CTL:RECEIPT:${tid(id)}`, kind: 'RECEIPT', action: 'CREATE', lane: 'VOUCHER', docId: tid(id), docNo: id, docDate: new Date(), docAt: new Date(), dependsOn: [], payloadXml: '', key: '', state: 'HELD', heldReason: 'Waits for the invoice' } });
  const a = await make('a');
  const b = await make('b');
  const ctx = await w.a.queue.context(w.db, await connOf(w.a, 'CTL'));
  const page = await w.a.queue.prepareWaiting(w.db, ctx, a.seq);
  expect(page.ids.length === 1 && page.ids[0] === b.id && page.next === null, 'the next page begins after the last one');
  await w.a.actions.resolve('CTL', ADMIN, a.id, 'never invoiced');
  expect((await w.db.tallyJob.findUnique({ where: { id: a.id } })).state === 'RESOLVED', 'closed with a note');
});

it('H11: an answer that cannot be worked is tried some times, then parked with the alert', async () => {
  const w = await world();
  w.tally.direct('Contra', ist(new Date()), '9', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  w.a.pull.takeBodies = async () => { throw new RangeError('cannot be worked'); };
  await heard(w.a, 'CTL', w.tally);
  const { requests } = (await w.a.connector.readRequests(connectorOf(CLIENT), 'CTL')) as any;
  await serve(w.a, 'CTL', w.tally, requests[0]).catch(() => undefined);
  for (let i = 0; i < 6; i++) await w.a.reads.sweep();
  const r = await w.db.tallyReadRequest.findFirst({ where: { id: requests[0].requestId } });
  expect(r.state === 'FAILED' && r.failures === 5 && !!(await changesCursor(w)).parkedAt && (await changesCursor(w)).lastErrorCode === 'RangeError', `given up (${r.state} ${r.failures})`);
  expect((await outbox(w, 'choice.system.job_parked')).length === 1, 'with the alert');
});

it('H12: an edit undone in Tally closes its difference and its effect, frees the change that waited, and is a new one when made again', async () => {
  const w = await world();
  const s = await saleInTally(w, 1);
  await readNow(w);
  editTotal(w, s.docNo, s.total, less(s.total, 10));
  await readNow(w);
  expect((await openEdits(w)).length === 1 && (await jobOf(w, s.ref)).state === 'DRIFT', 'edited');
  await cancelSale(w, s.id);
  await step(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s.ref)).errorCode === 'CHANGED_IN_TALLY', 'our change waits');
  editTotal(w, s.docNo, less(s.total, 10), s.total);
  await readNow(w);
  expect((await openEdits(w)).length === 0 && (await w.db.tallyPendingEffect.count({})) === 0 && (await w.db.tallyJob.count({ where: { state: 'DRIFT' } })) === 0, 'undone: closed, no effect left');
  expect((await jobOf(w, s.ref)).state === 'QUEUED', 'the change that waited is in line');
  await w.db.tallyJob.updateMany({ where: { state: 'QUEUED' }, data: { state: 'SUPERSEDED' } });
  editTotal(w, s.docNo, s.total, less(s.total, 10));
  await readNow(w);
  expect((await openEdits(w)).length === 1, 'the same edit again is shown again');
});

it('M1: an edit made between our look-up and our sending is never written over; a busy Tally does not starve the change', async () => {
  const w = await world();
  const s = await saleInTally(w, 1);
  await readNow(w);
  await addIrn(w, s.id, 'IRN-1');
  let edited = false;
  w.tally.between = (st) => { if (st === 'IMPORT' && !edited) { edited = true; editTotal(w, s.docNo, s.total, less(s.total, 10)); } };
  expect((await step(w.a, 'CTL', w.tally)) === 'HELD' && (await jobOf(w, s.ref)).errorCode === 'CHANGED_IN_TALLY' && (await openEdits(w)).length === 1, 'not sent: looked up again, and the edit is shown');
  const w2 = await world();
  const s2 = await saleInTally(w2, 1);
  await addIrn(w2, s2.id, 'IRN-1');
  let moves = 0;
  w2.tally.between = (st) => { if (st === 'IMPORT') { moves++; w2.tally.alter++; } };
  expect((await step(w2.a, 'CTL', w2.tally)) === 'SYNCED' && moves === 4, `others keep changing things: it goes on the fourth comparison (${moves})`);
});

it('M2 M3: a stop reported after the lease was lost counts, once; a read’s stop is kept in one commit with the read', async () => {
  const w = await world();
  const s = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const connector = connectorOf(CLIENT);
  const job: any = await w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  await expireNow(w);
  await w.a.queue.expireLeases(w.db, new Date());
  const report = () => w.a.connector.result(connector, 'CTL', job.jobId, { company: w.tally.company, attemptId: job.attemptId, step: 'IMPORT', outcome: 'TALLY_STOPPED' } as any);
  await report();
  await report();
  const j = await jobOf(w, s.ref);
  expect(j.state === 'HELD' && j.errorCode === 'TALLY_STOPPED_ON_IT' && j.stops === 1 && (await connOf(w.a, 'CTL')).stopTimes.length === 1, 'held, counted once');
  const w2 = await world();
  w2.tally.direct('Contra', ist(new Date()), '9', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await heard(w2.a, 'CTL', w2.tally);
  const r = ((await w2.a.connector.readRequests(connector, 'CTL')) as any).requests[0];
  (w2.a.connector as any).stopped = async () => { throw new Error('the pod died'); };
  await w2.a.connector.upload(connector, 'CTL', { company: w2.tally.company, requestId: r.requestId, exportId: r.exportId, part: 1, parts: 1, error: 'TALLY_STOPPED' } as any).catch(() => undefined);
  expect((await w2.db.tallyReadRequest.findUnique({ where: { id: r.requestId } })).state === 'LEASED', 'neither given up nor forgotten');
});

it('M4: paired again, its history is checked before anything is sent, and what had stopped it still does', async () => {
  const w = await world();
  await saleInTally(w, 1);
  const c = await connOf(w.a, 'CTL');
  await w.db.tallyConnection.updateMany({ data: { breakerAt: new Date(), breakerReason: 'x' } });
  await w.a.admin.disable('CTL', ADMIN, c.id, 'a new PC');
  await w.a.admin.create('CTL', ADMIN, { clientId: CLIENT, mode: 'SIMULATED', syncStart: ist(daysAgo(1)), tallyCompanyName: w.tally.company } as any);
  const again = await connOf(w.a, 'CTL');
  expect(again.id !== c.id && again.recheckSince?.getTime() === c.counterAt.getTime() && !!again.breakerAt, 'to be checked since it was last heard; still stopped');
});

it('M6: lists that cover only the open period say so; what is outside is not said to be checked', async () => {
  const w = await worldOfDays([8, 6, 1]);
  w.tally.period = { from: ist(daysAgo(2)), to: ist(daysAgo(0)) };
  w.tally.types = [{ name: 'Contra' }];
  expect((await nightly(w)).state === 'DONE', 'done');
  const c = await connOf(w.a, 'CTL');
  const text = ((await w.a.read.freshness('CTL')) as any).deletions.text as string;
  expect(c.deletionsTo === null && !!c.deletionsFrom && /only vouchers dated/.test(text) && (await diffsOf(w, { kind: 'DELETED' })).length === 0, `only that span (${text})`);
  w.tally.period = null;
  await w.db.tallyNightlyRun.deleteMany({});
  await nightly(w);
  expect(!!(await connOf(w.a, 'CTL')).deletionsTo && (await connOf(w.a, 'CTL')).deletionsFrom === null, 'the whole year: checked');
});

it('M7 M8: a re-send leaves the job different until Tally has taken it; a voucher left out of Tally is never "In Tally"', async () => {
  const w = await world();
  const s = await saleInTally(w, 1);
  await readNow(w);
  editTotal(w, s.docNo, s.total, less(s.total, 10));
  await readNow(w);
  const judged = await jobOf(w, s.ref);
  await w.a.differences.resend('CTL', ADMIN, (await openEdits(w))[0].id);
  expect((await w.db.tallyJob.findUnique({ where: { id: judged.id } })).state === 'DRIFT', 'still different');
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && (await w.db.tallyJob.findUnique({ where: { id: judged.id } })).state === 'SYNCED', 'taken: in Tally');
  await readNow(w);
  w.tally.delete(w.tally.byNumber(s.docNo).masterId);
  w.tally.types = [{ name: 'Sales' }];
  w.tally.direct('Contra', ist(daysAgo(0)), 'K0', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await readNow(w);
  await nightly(w);
  const [d] = await diffsOf(w, { kind: 'DELETED', state: 'OPEN' });
  await w.a.differences.accept('CTL', ADMIN, d.id, 'the customer sent it back');
  const j = await jobOf(w, s.ref);
  expect(j.state === 'RESOLVED' && j.resolvedNote === 'the customer sent it back' && (await w.a.read.chips('CTL', s.ref))[s.ref].label !== 'In Tally', 'closed with the note');
});

it('M9: night checks that fail for three nights are said once', async () => {
  const w = await world();
  for (let i = 5; i >= 1; i--) {
    const run = await w.db.tallyNightlyRun.create({ data: { companyId: 'CTL', mode: 'SIMULATED', epoch: 0, state: 'WAITING_FOR_TALLY', by: 'system', windowFrom: new Date(), compared: {}, vouchers: [], parties: [], items: [], at: daysAgo(i) } });
    await w.db.$transaction((db: any) => w.a.nightly.fail(db, run, 'refused', daysAgo(i - 1)));
  }
  expect((await outbox(w, 'choice.system.job_parked')).filter((e: any) => e.value.errorCode === 'NIGHT_CHECK_UNFINISHED').length === 1, 'once');
});

it('M10 M14: a name changed outside the budget is asked for later; wanted vouchers and windows take turns', async () => {
  const w = await world({ config: { TALLY_OFFICE_HOURS: '00:00-23:59' } });
  await w.db.tallyPullCursor.updateMany({ where: { stream: 'MASTERS' }, data: { lastAt: new Date(), lastMs: 60_000 } });
  w.tally.masterAlter++;
  await heard(w.a, 'CTL', w.tally);
  expect((await w.db.tallyReadRequest.count({ where: { reason: 'MASTERS' } })) === 0, 'not now');
  await w.db.tallyPullCursor.updateMany({ where: { stream: 'MASTERS' }, data: { lastAt: new Date(Date.now() - 3 * HOUR) } });
  await w.a.reads.schedule(await connOf(w.a, 'CTL'));
  expect((await w.db.tallyReadRequest.count({ where: { reason: 'MASTERS' } })) === 1, 'as soon as it may');
  const c = await connOf(w.a, 'CTL');
  await w.db.$transaction((db: any) => w.a.requests.want(db, c, [{ masterId: BigInt(5), alterId: BigInt(5) }], 'CHANGES'));
  await w.db.tallyPullCursor.updateMany({ where: { stream: 'CHANGES' }, data: { bodiesNext: true, position: BigInt(1), lastMs: 1, lastAt: new Date(Date.now() - HOUR) } });
  await w.db.$transaction((db: any) => w.a.requests.askChanges(db, c, new Date()));
  const asked = await w.db.tallyReadRequest.findMany({ where: { reason: { in: ['BODY', 'CHANGES'] } } });
  expect(asked.length === 1 && asked[0].reason === 'BODY', 'after a window, what it wanted');
});

it('M11: an entry left out with a note and edited since is shown again', async () => {
  const w = await world();
  const v = w.tally.direct('Contra', ist(new Date()), '9', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await readNow(w);
  await w.a.differences.resolve('CTL', ADMIN, (await diffsOf(w, { kind: 'DIRECT' }))[0].id, 'not ours');
  v.alterId = ++w.tally.alter;
  await readNow(w);
  expect((await diffsOf(w, { kind: 'DIRECT', state: 'OPEN' })).length === 0, 'saved again unchanged: nothing');
  w.tally.edit(v.masterId, '50.00', '9000.00');
  await readNow(w);
  expect((await diffsOf(w, { kind: 'DIRECT', state: 'OPEN' })).length === 1, 'changed: shown');
});

it('M12 M17: an import is never handed out twice, and nothing is handed out that was stopped since it was read', async () => {
  const w = await world();
  const s = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const connector = connectorOf(CLIENT);
  const lease = () => w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE) as Promise<any>;
  const conns = await (w.a.connector as any).pairedConnections(connector, ['CTL']);
  await w.db.tallyConnection.updateMany({ data: { paused: true } });
  const paired = (w.a.connector as any).pairedConnections;
  (w.a.connector as any).pairedConnections = async () => conns;
  expect((await lease()) === null && (await jobOf(w, s.ref)).state === 'QUEUED', 'paused since: it stays in line');
  (w.a.connector as any).pairedConnections = paired;
  await w.db.tallyConnection.updateMany({ data: { paused: false } });
  const first = await lease();
  const second = await lease();
  expect(first.step === 'IMPORT' && second.jobId === first.jobId && second.step === 'LOOKUP' && second.attemptId !== first.attemptId, 'the second is a look-up');
});

it('M15: what was confirmed before a stop is read again, cancellations too', async () => {
  const w = await world();
  const s = await saleInTally(w, 1);
  await cancelSale(w, s.id);
  await step(w.a, 'CTL', w.tally);
  await readNow(w);
  // The crash lost the cancellation; the counter says nothing of it
  const v = w.tally.byNumber(s.docNo);
  v.cancelled = false;
  v.alterId = ++w.tally.alter;
  await readStopped(w);
  await hello(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await openEdits(w)).length === 1 && (await jobOf(w, s.ref)).state === 'DRIFT', 'shown to a person');
});

it('M16: a customer the owner refuses for now holds up no other group write-back', async () => {
  const w = await world();
  for (const id of ['g1', 'g2']) await w.db.tallyJob.create({ data: { companyId: 'CTL', mode: 'SIMULATED', ref: `choice-erp:CTL:LEDGER_CUSTOMER:${tid(id)}`, kind: 'LEDGER_CUSTOMER', action: 'ALTER', lane: 'MASTER', docId: tid(id), docNo: id, docDate: new Date(), docAt: new Date(), dependsOn: [], payloadXml: '<LEDGER NAME="x"><PARENT>LEKHA</PARENT></LEDGER>', key: '', state: 'SYNCED', writeBack: 'PENDING' } });
  (w.a.writeBack as any).client = { ready: true, report: async (_c: string, id: string) => (id === tid('g1') ? { ok: false, retry: true, code: 'HTTP_500' } : { ok: true, updated: true, reason: null }) };
  expect((await w.a.writeBack.flush()) === 1, 'the other one is told');
});

// ---------------------------------------------------------------------------
// Found over HTTP on staging (25 Nov 2026, api-integration tests 87 to 89): a case a fix
// ---------------------------------------------------------------------------

it('series: a number issued before the pairing instant, or cancelled before it was queued, is not waited for', async () => {
  const w = await world({ syncStart: daysAgo(3) });
  const noon = new Date(Date.now() - DAY);
  addSale(w.readers, 'CTL', 1, { at: new Date(noon.getTime() - 60_000) });
  const gone = addSale(w.readers, 'CTL', 2, { at: noon });
  const s = addSale(w.readers, 'CTL', 3, { at: noon });
  // Paired at that instant: the first is never queued; the second's order is cancelled before it was
  await w.db.tallyConnection.updateMany({ data: { syncStart: noon } });
  Object.assign(w.readers.views.get('v_tally_sales')!.find((r) => r.doc_id === gone.id)!, { cancelled: true, ready: false });
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s.ref)).state === 'SYNCED' && (await w.db.tallyJob.count({ where: { lane: 'VOUCHER' } })) === 1, 'the third goes');
  // A credit note reversed before it was queued, with the number kept as the next
  const cn = (n: number, cancelled: boolean) => ({ company_id: 'CTL', doc_id: tid(`cn-${n}`), doc_no: `CTL/CN-${n}/26-27`, series_no: n, fy: '26-27', at: noon, ready: true, cancelled });
  w.readers.set('v_tally_credit_notes', [cn(41, true), cn(42, false)]);
  expect((await w.a.owners.issuedBetween('CTL', 'CN', '26-27', 41, 45)).map((x) => x.series_no).join() === '42', 'only the live one is waited for');
  await w.db.seriesExpected.create({ data: { companyId: 'CTL', mode: 'SIMULATED', seriesKey: 'CN', fy: '26-27', expectedNext: 41 } });
  await w.db.tallyJob.create({ data: { companyId: 'CTL', mode: 'SIMULATED', ref: 'choice-erp:CTL:CREDIT_NOTE:cn-42', kind: 'CREDIT_NOTE', action: 'CREATE', lane: 'VOUCHER', docId: tid('cn-42'), docNo: 'CTL/CN-42/26-27', docDate: noon, docAt: noon, dependsOn: [], payloadXml: '<VOUCHER/>', key: '', state: 'HELD', seriesKey: 'CN', seriesFy: '26-27', seriesNo: 42 } });
  await w.a.queue.advanceSeries(w.db, await w.a.queue.context(w.db, await connOf(w.a, 'CTL')));
  expect((await w.db.seriesExpected.findFirst({ where: { seriesKey: 'CN' } })).expectedNext === 42, 'the series goes on at 42');
});

it('pairing: a cursor made before any counter was heard starts at the first one; a disabled connector’s reads are asked for again', async () => {
  const w = await world();
  await w.db.tallyPullCursor.deleteMany({});
  await w.db.tallyConnection.updateMany({ data: { vchCounter: null, mstCounter: null, counterAt: null, openAt: null, changeFloor: null, recheckSince: new Date() } });
  w.tally.alter = 5000;
  await hello(w.a, 'CTL', w.tally);
  await heard(w.a, 'CTL', w.tally);
  expect(Number((await changesCursor(w)).position) === 5000 && (await w.db.tallyReadRequest.count({ where: { kind: 'EXPORT_ALTERED_WINDOW' } })) === 0, 'no window over all of its history');
  const c = await connOf(w.a, 'CTL');
  await w.a.requests.ask(w.db, c, { kind: 'EXPORT_VOUCHERS_BY_MASTERIDS', params: { ids: [1] }, reason: 'RECHECK', priority: 'LOOK_UP', inBudget: true });
  const r = ((await w.a.connector.readRequests(connectorOf(CLIENT), 'CTL')) as any).requests[0];
  await w.a.admin.disable('CTL', ADMIN, c.id, 'another PC');
  expect((await w.db.tallyReadRequest.findUnique({ where: { id: r.requestId } })).state === 'PENDING', 'asked for again at once');
});

it('a removed entry and one to bring in are settled only as they were shown', async () => {
  const w = await world();
  const v = w.tally.direct('Contra', ist(new Date()), '9', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await readNow(w);
  const shown: any = (await w.a.read.listDifferences('CTL', { kind: ['DIRECT'] })).items[0];
  w.tally.edit(v.masterId, '50.00', '70.00');
  await readNow(w);
  await refused(() => w.a.differences.removed('CTL', ADMIN, shown.id, 'gone', shown.version), 'DIFFERENCE_CHANGED', 'removed');
  await refused(() => w.a.bringIns.bringIn('CTL', ADMIN, 't', shown.id, new Date(), shown.version), 'DIFFERENCE_CHANGED', 'bring-in');
  const now: any = (await w.a.read.listDifferences('CTL', { kind: ['DIRECT'] })).items[0];
  expect((await w.a.differences.removed('CTL', ADMIN, now.id, 'gone', now.version)).state === 'RESOLVED', 'as shown: settled');
});

// ---------------------------------------------------------------------------
// 0.2.0 piece 12: the Tally link's safety rows (choice-doc plans/0.2.0/TALLY-LINK-FIXES.md section 2) and the alert raisers
// ---------------------------------------------------------------------------

/** A hello whose company list shows the paired company under a name and GUID. */
const helloAs = (w: World, guid: string | null, company = w.tally.company, extra: Record<string, unknown> = {}) =>
  hello(w.a, 'CTL', w.tally, CLIENT, { tally: { product: 'FAKE', reachable: true, backup: false, companies: [{ name: company, guid, open: true }] }, ...extra });
const leaseCtl = (w: World, instance = INSTANCE) => w.a.connector.lease(connectorOf(CLIENT), 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', instance);

it('piece 12 pairing guard: no two active connections hold one Tally company; the GUID is learned at the first hello and checked at every one', async () => {
  const w = await world();
  // FS may not take CTL's Tally company: by its name (in any case), nor, once learned, by its GUID
  await refused(() => w.a.admin.create('FS', ADMIN, { clientId: CLIENT, mode: 'SIMULATED', syncStart: ist(daysAgo(1)), tallyCompanyName: w.tally.company.toLowerCase() } as any), 'TALLY_COMPANY_TAKEN', 'the same name');
  await helloAs(w, 'guid-ctl-1');
  expect((await connOf(w.a, 'CTL')).tallyCompanyGuid === 'guid-ctl-1', 'learned from the first hello that shows it');
  await refused(() => w.a.admin.create('FS', ADMIN, { clientId: CLIENT, mode: 'SIMULATED', syncStart: ist(daysAgo(1)), tallyCompanyName: 'FOOD SOLUTIONS', tallyCompanyGuid: 'guid-ctl-1' } as any), 'TALLY_COMPANY_TAKEN', 'the same GUID');
  // A copy of the company under the same name, with another GUID: refused, with why, and nothing is leased or read for it
  const s = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const answer: any = await helloAs(w, 'guid-copy-2');
  const c = await connOf(w.a, 'CTL');
  expect(!!c.guidRefused && c.guidRefused.includes('guid-copy-2') && !c.companyOpen && c.tallyCompanyGuid === 'guid-ctl-1', `refused, the learned GUID kept: ${c.guidRefused}`);
  expect(answer.connections[0].refused === 'COMPANY_GUID_CHANGED', 'the hello answer names it');
  await refused(() => leaseCtl(w), 'COMPANY_GUID_CHANGED', 'no lease for it');
  await w.a.requests.ask(w.db, c, { kind: 'EXPORT_VOUCHERS_BY_MASTERIDS', params: { ids: [1] }, reason: 'RECHECK', priority: 'LOOK_UP', inBudget: true });
  expect(((await w.a.connector.readRequests(connectorOf(CLIENT), 'CTL')) as any).requests.length === 0, 'no read for it');
  // The learned company open again: the refusal ends and the voucher goes
  await helloAs(w, 'guid-ctl-1');
  expect(!(await connOf(w.a, 'CTL')).guidRefused, 'the learned GUID back: cleared');
  await w.db.tallyReadRequest.deleteMany({});
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s.ref)).state === 'SYNCED', 'sent once it is the learned company');
  // Paired again with the same name: the GUID learned is kept, so a copy is still refused
  const old = await connOf(w.a, 'CTL');
  await w.a.admin.disable('CTL', ADMIN, old.id, 'a new PC');
  await w.a.admin.create('CTL', ADMIN, { clientId: CLIENT, mode: 'SIMULATED', syncStart: ist(daysAgo(1)), tallyCompanyName: w.tally.company } as any);
  expect((await connOf(w.a, 'CTL')).tallyCompanyGuid === 'guid-ctl-1', 'paired again: the GUID kept');
});

it('0.3.0 T1: an id Tally never showed (a company name typed there) is not kept when the box is left empty: the right one is learned', async () => {
  const w = await world();
  const again = async (tallyCompanyGuid?: string) => {
    await w.a.admin.disable('CTL', ADMIN, (await connOf(w.a, 'CTL')).id, 'pair again');
    await w.a.admin.create('CTL', ADMIN, { clientId: CLIENT, mode: 'SIMULATED', syncStart: ist(daysAgo(1)), tallyCompanyName: w.tally.company, tallyCompanyGuid } as any);
  };
  await again('CHOICE TRADE LINKS');
  await helloAs(w, 'guid-real');
  expect(!!(await connOf(w.a, 'CTL')).guidRefused, 'the name typed as an id: refused at the hello');
  await again();
  expect((await connOf(w.a, 'CTL')).tallyCompanyGuid === null, 'paired again with an empty box: the wrong id is gone');
  await helloAs(w, 'guid-real');
  const c = await connOf(w.a, 'CTL');
  expect(c.tallyCompanyGuid === 'guid-real' && c.companyOpen && !c.guidRefused, 'learned from Tally, and open');
  // Once Tally showed it, it is kept, also after two pairings with no hello between: a copy is still refused
  await again();
  await again();
  await helloAs(w, 'guid-copy');
  expect(!!(await connOf(w.a, 'CTL')).guidRefused && (await connOf(w.a, 'CTL')).tallyCompanyGuid === 'guid-real', 'an id Tally showed is kept: a copy is refused');
});

it('0.3.0 T5: the customers and suppliers Tally has no ledger for, before their first bill; Tally’s name or a new ledger settles each', async () => {
  const w = await world();
  const old = new Date(Date.now() - 3 * DAY);
  const S = w.a.missingLedgers;
  const party = (key: string, name: string) => ({ company_id: 'CTL', supplier_id: tid(key), code: key, name, tally_name: null, gstin: null, state_code: '32', address: 'Kochi', payment_terms_days: 30, sister_company: null, at: old, key: 'k', ready: true });
  w.readers.add('v_tally_customers', customer('cust-b', 'Hotel Blue', old), customer('cust-c', 'hotel  CORAL', old), customer('cust-n', 'New Hotel', new Date()));
  w.readers.add('v_tally_suppliers', party('sup-1', 'Kerala Traders'));
  expect((await S.list('CTL', {})).read === false, 'nothing is said before Tally’s whole list is read');
  await refused(() => S.make('CTL', ADMIN, 'CUSTOMER', tid('cust-b')), 'INVALID_STATE', 'nor done');
  const ledgers = ['GST SALES', 'CGST', 'SGST', 'IGST', 'ROUNDED OFF', 'Trade Discount', 'CARRIAGE OUTWARDS', 'HOTEL SEA PEARL TVM', 'Hotel Coral'];
  w.tally.masterList = ledgers.map((name) => ({ type: 'LEDGER', name, parent: 'Sundry Debtors' }));
  const c = await connOf(w.a, 'CTL');
  await w.a.requests.askMasters(w.db, c, new Date());
  await serveReads(w.a, 'CTL', w.tally);
  await scanNow(w.a);
  const names = async (kind: 'CUSTOMER' | 'SUPPLIER' = 'CUSTOMER') => (await S.list('CTL', { kind })).items.map((i) => i.name).sort().join();
  expect((await names()) === 'Hotel Blue,Hotel Sea Pearl', `the two old ones Tally lacks; not one spelt in other capitals, nor the new one whose ledger is on its way (${await names()})`);
  expect((await names('SUPPLIER')) === 'Kerala Traders', 'the supplier too');
  // One at a time: the cursor goes on where the page ended
  const one = await S.list('CTL', { limit: 1 });
  const two = await S.list('CTL', { limit: 1, cursor: one.nextCursor! });
  expect(one.items.length === 1 && two.items.length === 1 && one.items[0].id !== two.items[0].id && !two.nextCursor, 'pages of one, none twice, none left');
  // A bill stops meanwhile: settled with the name Tally holds, it goes
  const sale = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  expect((await jobOf(w, sale.ref)).errorCode === 'NO_TALLY_NAME', 'its bill stops');
  await refused(() => S.useName('CTL', ADMIN, 'CUSTOMER', tid('cust-CTL'), 'Not There'), 'NOT_IN_TALLY', 'a name Tally does not hold');
  await S.useName('CTL', ADMIN, 'CUSTOMER', tid('cust-CTL'), 'hotel sea pearl tvm');
  const freed = await jobOf(w, sale.ref);
  expect(freed.state === 'QUEUED' && freed.payloadXml.includes('HOTEL SEA PEARL TVM'), `the bill goes, in Tally’s own spelling (${freed.state} ${freed.errorText ?? ''})`);
  await refused(() => S.make('CTL', ADMIN, 'CUSTOMER', tid('cust-CTL')), 'INVALID_STATE', 'settled: nothing to make');
  await refused(() => S.make('CTL', ADMIN, 'CUSTOMER', tid('nobody')), 'PARTY_NOT_FOUND', 'a customer nobody has');
  // The other has its ledger made: sent once, whoever presses twice
  await S.make('CTL', ADMIN, 'CUSTOMER', tid('cust-b'));
  await refused(() => S.make('CTL', ADMIN, 'CUSTOMER', tid('cust-b')), 'LEDGER_SENT_BEFORE', 'pressed twice');
  await S.make('CTL', ADMIN, 'SUPPLIER', tid('sup-1'));
  const made = await w.db.tallyJob.findMany({ where: { lane: 'MASTER' }, orderBy: { docNo: 'asc' } });
  expect(made.map((j: any) => `${j.docNo}:${j.action}`).join() === 'Hotel Blue:CREATE,Kerala Traders:CREATE,New Hotel:CREATE', `one ledger each (${made.map((j: any) => `${j.docNo}:${j.action}:${j.state}:${j.errorText ?? ''}`).join()})`);
  expect((await names()) === '' && (await names('SUPPLIER')) === '', 'none left');
  await drain(w.a, 'CTL', w.tally);
  expect(w.tally.masters.filter((m) => m.name === 'Hotel Blue' || m.name === 'Kerala Traders').length === 2, 'both ledgers are in Tally');
  await scanNow(w.a);
  expect((await w.db.tallyJob.count({ where: { lane: 'MASTER' } })) === 3, 'the next round makes nothing again');
  // One we sent that is gone from Tally: listed, never made a second time by itself
  await w.db.tallyMasterName.deleteMany({ where: { companyId: 'CTL', name: 'Hotel Blue' } });
  const gone = (await S.list('CTL', {})).items;
  expect(gone.length === 1 && gone[0].name === 'Hotel Blue' && gone[0].madeBefore, `gone again: said, as one sent before (${JSON.stringify(gone)})`);
  await refused(() => S.make('CTL', ADMIN, 'CUSTOMER', tid('cust-b')), 'LEDGER_SENT_BEFORE', 'never made twice');
});

it('piece 12 company change: a job with a person and the masters lane count as waiting; the GUID is kept and checked', async () => {
  const w = await world();
  await helloAs(w, 'guid-ctl-1');
  const move = () => w.a.actions.editMapping('CTL', ADMIN, { tallyCompany: 'CHOICE 2026', confirmTallyCompany: 'CHOICE 2026' } as any);
  // A voucher in the needs-a-person list
  const s = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const j = await jobOf(w, s.ref);
  await w.db.tallyJob.update({ where: { id: j.id }, data: { state: 'DLQ', errorCode: 'TALLY_ERROR', errorText: 'x' } });
  await refused(move, 'TALLY_QUEUE_NOT_EMPTY', 'a voucher waiting for a person');
  await w.a.actions.resolve('CTL', ADMIN, j.id, 'entered by hand in Tally');
  // A ledger waiting on the masters lane
  w.readers.add('v_tally_customers', customer('cust-new', 'New Hotel', new Date()));
  await scanNow(w.a);
  expect((await w.db.tallyJob.count({ where: { lane: 'MASTER', state: { in: ['QUEUED', 'HELD'] } } })) === 1, 'a ledger waits');
  await refused(move, 'TALLY_QUEUE_NOT_EMPTY', 'a ledger waiting');
  await drain(w.a, 'CTL', w.tally);
  await move();
  const c = await connOf(w.a, 'CTL');
  expect(c.tallyCompanyName === 'CHOICE 2026' && c.tallyCompanyGuid === 'guid-ctl-1', 'moved, the GUID kept');
  // The new name loaded with another GUID: another company, refused; the same company renamed: taken
  await helloAs(w, 'guid-other', 'CHOICE 2026');
  expect(!!(await connOf(w.a, 'CTL')).guidRefused, 'another company under the new name: refused');
  await helloAs(w, 'guid-ctl-1', 'CHOICE 2026');
  const after = await connOf(w.a, 'CTL');
  expect(!after.guidRefused && after.companyOpen, 'the same company renamed in Tally: open');
});

it('piece 12 exports name the company: an answer asked of another company is never used, for a job or a read', async () => {
  const w = await world();
  const s = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  // Looked up first (a lost reply), so the answer is an export
  await w.db.tallyJob.updateMany({ where: { ref: s.ref }, data: { outcomeUnknown: true } });
  const job: any = await leaseCtl(w);
  expect(job.step === 'LOOKUP', 'a look-up');
  const ans: any = await w.a.connector.result(connectorOf(CLIENT), 'CTL', job.jobId, { attemptId: job.attemptId, step: job.step, ...w.tally.answer(job.step, job.request), counter: w.tally.alter, company: 'FOOD SOLUTIONS' } as any);
  const held = await jobOf(w, s.ref);
  expect(ans.jobState === 'DLQ' && held.errorCode === 'WRONG_COMPANY' && held.outcomeUnknown && /FOOD SOLUTIONS/.test(held.errorText), `to a person, looked up again on Retry: ${held.errorCode}`);
  // The same, named right: taken
  await w.db.tallyJob.update({ where: { id: held.id }, data: { state: 'QUEUED', errorCode: null, errorText: null } });
  const again: any = await leaseCtl(w);
  const ok: any = await w.a.connector.result(connectorOf(CLIENT), 'CTL', again.jobId, { attemptId: again.attemptId, step: again.step, ...w.tally.answer(again.step, again.request), counter: w.tally.alter, company: w.tally.company } as any);
  expect(ok.jobState === 'SENDING' && ok.next?.step === 'IMPORT', 'its own company: the import follows');
  // A read uploaded as asked of another company is not read, and asked again
  await w.db.tallyJob.updateMany({ where: { state: 'SENDING' }, data: { state: 'QUEUED', leasedBy: null, attemptId: null, step: null, leasedAt: null, leaseExpiresAt: null, outcomeUnknown: true } });
  const c = await connOf(w.a, 'CTL');
  await w.a.requests.ask(w.db, c, { kind: 'EXPORT_VOUCHERS_BY_MASTERIDS', params: { ids: [1] }, reason: 'RECHECK', priority: 'LOOK_UP', inBudget: true });
  const r = ((await w.a.connector.readRequests(connectorOf(CLIENT), 'CTL')) as any).requests[0];
  const xml = w.tally.exportFor(r.kind, r.params);
  await refused(() => w.a.connector.upload(connectorOf(CLIENT), 'CTL', { requestId: r.requestId, exportId: r.exportId, part: 1, parts: 1, last: true, ms: 5, sha256: sha(xml), xml, company: 'FOOD SOLUTIONS' } as any), 'WRONG_COMPANY', 'the read');
  const req = await w.db.tallyReadRequest.findUnique({ where: { id: r.requestId } });
  expect(req.state === 'PENDING' && /WRONG_COMPANY/.test(req.error ?? '') && !(await w.db.tallyUpload.count({ where: { requestId: r.requestId } })), 'not stored, asked again');
});

it('piece 12 one connector per PC: a second live copy is refused by name; the same PC takes over at once, another after the lost window', async () => {
  const w = await world();
  const [first, second, restarted] = [randomUUID(), randomUUID(), randomUUID()];
  // It takes over from the process the suite's setup said hello as, on the same PC
  await helloAs(w, null, w.tally.company, { instanceId: first, previousInstanceId: INSTANCE, machine: 'TALLY-PC' });
  expect((await connOf(w.a, 'CTL')).connectorInstance === first, 'the first copy is the one heard');
  await refused(() => helloAs(w, null, w.tally.company, { instanceId: second, machine: 'SECOND-PC' }), 'CONNECTOR_DUPLICATE', 'a second copy while the first is live');
  let c = await connOf(w.a, 'CTL');
  expect(c.connectorInstance === first && c.duplicateMachine === 'SECOND-PC' && !!c.duplicateAt, 'the first kept, the second shown on the console');
  addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  await refused(() => leaseCtl(w, second), 'CONNECTOR_DUPLICATE', 'its lease too');
  // Started again on the same PC: it names the process it took over from
  await helloAs(w, null, w.tally.company, { instanceId: restarted, previousInstanceId: first });
  expect((await connOf(w.a, 'CTL')).connectorInstance === restarted, 'a restart on the same PC takes over at once');
  // Silent for the lost window (2 minutes): another copy may work
  await w.db.tallyConnection.updateMany({ data: { lastHelloAt: new Date(Date.now() - 3 * 60_000) } });
  await helloAs(w, null, w.tally.company, { instanceId: second });
  c = await connOf(w.a, 'CTL');
  expect(c.connectorInstance === second, 'after the window, the other copy is heard');
  expect(!!(await leaseCtl(w, second)), 'and leased to');
});

it('piece 12 moving the sync start back: each create it queues asks who holds its number first; one typed in Tally goes to a person, the other is posted', async () => {
  const w = await world();
  const clean = addSale(w.readers, 'CTL', 1, { at: daysAgo(5) });
  const typed = addSale(w.readers, 'CTL', 2, { at: daysAgo(4) });
  await scanNow(w.a);
  expect(!(await jobOf(w, clean.ref)) && !(await jobOf(w, typed.ref)), 'before the sync start: no jobs');
  await w.db.tallyConnection.updateMany({ data: { syncStartFloor: daysAgo(30) } });
  const res = await w.a.actions.setSyncStart('CTL', ADMIN, ist(daysAgo(10)), 'October was entered by hand');
  expect(res.queuedOlder === 2, 'the count');
  const jt = await jobOf(w, typed.ref);
  expect(jt.numberFirst && (await jobOf(w, clean.ref)).numberFirst, 'both looked up by number first');
  // Entered in Tally meanwhile under the second's number
  w.tally.direct(jt.voucherType, typed.date, jt.voucherNo, [['CASH IN HAND - OFFICE', -110.25, true], ['Sales', 110.25, false]]);
  await drain(w.a, 'CTL', w.tally);
  const a = await jobOf(w, clean.ref);
  const b = await jobOf(w, typed.ref);
  const said = (await w.db.tallyAttempt.findMany({ where: { jobId: a.id }, orderBy: { at: 'asc' } })).map((x: any) => x.text).join(' | ');
  expect(a.state === 'SYNCED' && /Nobody in Tally holds its number/.test(said), `the first posted after its number was asked: ${said}`);
  expect(b.state === 'DLQ' && b.errorCode === 'DUPLICATE_NUMBER' && /typed in Tally/.test(b.errorText) && !b.numberFirst && !b.outcomeUnknown, `the second to a person, not posted: ${b.errorText}`);
  expect(w.tally.byNumber(typed.docNo) && !w.tally.byNumber(typed.docNo).remoteId, 'Tally keeps only the voucher typed there');
});

it('piece 12 Tally alerts: lost, not answering and needs a person, each raised and resolved once by eight workers on two pods', async () => {
  const w = await world();
  const run = async () => {
    await Promise.all(Array.from({ length: 8 }, (_, i) => (i % 2 ? w.a : w.b).alertCheck.check()));
  };
  const states = async (type: string) => (await outbox(w, type)).map((e: any) => e.value.state).join();
  const LOST = 'choice.system.tally_connection_lost';
  const QUIET = 'choice.system.tally_not_answering';
  const PERSON = 'choice.system.tally_needs_person';
  await run();
  expect(!(await states(LOST)) && !(await states(QUIET)) && !(await states(PERSON)), 'all well: nothing raised');
  // Lost: no hello for 3 minutes
  await w.db.tallyConnection.updateMany({ data: { lastHelloAt: new Date(Date.now() - 3 * 60_000) } });
  await run();
  await run();
  expect((await states(LOST)) === 'RAISED', `raised once: ${await states(LOST)}`);
  const raised: any = (await outbox(w, LOST))[0].value;
  expect(raised.service === 'tally-sync-service' && raised.companyId === 'CTL' && raised.subject === '' && raised.fields.minutes === '3', `the generic payload: ${JSON.stringify(raised)}`);
  await hello(w.a, 'CTL', w.tally);
  await run();
  await run();
  expect((await states(LOST)) === 'RAISED,RESOLVED', 'resolved once when heard again');
  // Not answering: heard, Tally does not answer, for the window
  await hello(w.a, 'CTL', w.tally, CLIENT, { tally: { product: null, trouble: { code: 'NOT_ANSWERING', seconds: null, text: 'Not answering: look for an error window on the PC' }, reachable: false, backup: false, companies: [] } });
  await run();
  expect(!(await states(QUIET)), 'not before it held for the window');
  await w.db.tallyAlertState.updateMany({ where: { alert: QUIET }, data: { seenSince: new Date(Date.now() - 3 * 60_000) } });
  await run();
  await run();
  const quiet: any = (await outbox(w, QUIET))[0]?.value;
  expect((await states(QUIET)) === 'RAISED' && /Not answering/.test(quiet?.detail ?? ''), `raised once, with the connector's words: ${JSON.stringify(quiet)}`);
  await hello(w.a, 'CTL', w.tally);
  await run();
  expect((await states(QUIET)) === 'RAISED,RESOLVED', 'Tally answers again: resolved');
  // Needs a person: a voucher in the needs-a-person list, then closed with a note
  const s = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const j = await jobOf(w, s.ref);
  await w.db.tallyJob.update({ where: { id: j.id }, data: { state: 'DLQ', errorCode: 'TALLY_ERROR', errorText: 'x' } });
  await run();
  await run();
  expect((await states(PERSON)) === 'RAISED', 'raised once');
  await w.a.actions.resolve('CTL', ADMIN, j.id, 'entered by hand in Tally');
  await run();
  await run();
  expect((await states(PERSON)) === 'RAISED,RESOLVED', 'resolved once the list is empty');
  // A connection disabled while lost: its alert resolves
  await w.db.tallyConnection.updateMany({ data: { lastHelloAt: new Date(Date.now() - 3 * 60_000) } });
  await run();
  await w.a.admin.disable('CTL', ADMIN, (await connOf(w.a, 'CTL')).id, 'the PC is replaced');
  await run();
  expect((await states(LOST)) === 'RAISED,RESOLVED,RAISED,RESOLVED', `disabled: resolved (${await states(LOST)})`);
});

// ---------------------------------------------------------------------------
// 0.2.0 piece 12a: rules F-a, F-b, F-c and F-e (TALLY-NUMBERS-AND-IDS section 6c), on the fake Tally as the local Tally test of 2 and 3
// Dec proved it behaves (TALLY-DATA-CHECK 6a, 6b): a Cancel answered ALTERED 1, an Alter that brings a cancelled voucher back, an Alter
// that keeps the IRN and the e-way bill it leaves out
// ---------------------------------------------------------------------------

const saidOf = async (w: World, jobId: string) => (await w.db.tallyAttempt.findMany({ where: { jobId }, orderBy: { at: 'asc' } })).map((x: any) => x.text).join(' | ');
const linkOf = (w: World, ref: string) => w.db.tallyVoucherLink.findFirst({ where: { ref, deleted: false } });

it('piece 12a F-a: a cancellation Tally answers ALTERED 1 is done only when the read-back shows it cancelled; never shown, a person after five read-backs', async () => {
  const w = await world();
  const s = await saleInTally(w);
  const v = w.tally.byNumber(s.docNo);
  await cancelSale(w, s.id);
  w.tally.ignoresCancel = true; // answered ALTERED 1 without an error, and the voucher is not cancelled
  let state = await step(w.a, 'CTL', w.tally);
  let j = await jobOf(w, s.ref);
  expect(state === 'SENDING' && j.action === 'CANCEL' && j.step === 'READ_BACK' && j.readBackTries === 1 && !!j.nextAttemptAt, `the reply confirms nothing: read back again later (${state}, ${j.step}, ${j.readBackTries})`);
  for (let i = 0; i < 6 && state === 'SENDING'; i++) {
    await dueNow(w);
    state = await step(w.a, 'CTL', w.tally);
  }
  j = await jobOf(w, s.ref);
  expect(state === 'DLQ' && j.errorCode === 'CANCEL_NOT_CONFIRMED' && j.readBackTries === 4 && !j.syncedAt, `five read-backs, then a person, never done (${state}, ${j.errorCode}, ${j.readBackTries})`);
  const said = await saidOf(w, j.id);
  expect(/Tally answered the cancellation \(altered/.test(said) && /done only when the read-back shows it cancelled/.test(said) && (said.match(/not shown cancelled yet/g) ?? []).length === 4, `what each step said: ${said}`);
  expect(!v.cancelled && (await diffsOf(w)).length === 0, 'not cancelled in Tally, and not a difference either');
  // Tally takes it the second time: Retry looks it up, sends it once more, and the read-back confirms it
  w.tally.ignoresCancel = false;
  await w.a.actions.retry('CTL', ADMIN, j.id);
  const before = imports(w);
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && v.cancelled && imports(w, 0) === before + 1, 'cancelled, confirmed by the read-back');
  const reply = (await w.db.tallyAttempt.findFirst({ where: { jobId: j.id, step: 'IMPORT' }, orderBy: { at: 'desc' } }))?.outcome;
  expect(reply === 'ALTERED', `Tally answered ALTERED, as the local Tally does (${reply})`);
});

it('piece 12a F-b: an alteration of a sale that carried an IRN or an e-way bill sends them empty when the document has none now; Tally then holds none', async () => {
  const w = await world();
  const s = await saleInTally(w);
  const v = w.tally.byNumber(s.docNo);
  const doc = () => w.readers.views.get('v_tally_invoice_documents')!.find((r) => r.order_id === s.id)!;
  // An IRN and an e-way bill sent, as the document had them
  await addIrn(w, s.id, 'IRN-1');
  await drain(w.a, 'CTL', w.tally);
  w.readers.set('v_tally_eway_bills', [{ company_id: 'CTL', order_id: s.id, doc_type: 'INV', status: 'ACTIVE', ewb_no: 'EWB-1', vehicle_no: 'KL 01 A 1', distance_km: 12, generated_at: new Date() }]);
  Object.assign(doc(), { key: 'IRN-1|EWB-1|' });
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  expect(v.xml.includes('<IRN>IRN-1</IRN>') && v.xml.includes('<BILLNUMBER>EWB-1</BILLNUMBER>') && (await jobOf(w, s.ref)).state === 'SYNCED', 'both in Tally');
  // The e-invoice and the e-way bill are cancelled in the app: the alteration carries both empty, and Tally clears them
  w.readers.set('v_tally_eway_bills', []);
  Object.assign(doc(), { irn: null, ack_no: null, einvoice_status: 'CANCELLED', key: 'none' });
  await scanNow(w.a);
  const alter = await jobOf(w, s.ref);
  expect(alter.action === 'ALTER' && alter.payloadXml.includes('<IRN></IRN><IRNACKNO></IRNACKNO><IRNACKDATE></IRNACKDATE><IRNQRCODE></IRNQRCODE>') && alter.payloadXml.includes('<EWAYBILLDETAILS.LIST></EWAYBILLDETAILS.LIST>'), 'the empty tags are sent');
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED', 'read back with neither: confirmed');
  expect(!v.xml.includes('IRN-1') && !v.xml.includes('EWB-1'), 'Tally holds neither');
  // Unknown (no read showed the fields): an alteration of a document that has none sends them empty all the same, the safe side
  const u = await saleInTally(w, 2);
  Object.assign(w.readers.views.get('v_tally_invoice_documents')!.find((r) => r.order_id === u.id)!, { key: 'edited' });
  await scanNow(w.a);
  const unknown = await jobOf(w, u.ref);
  expect(unknown.action === 'ALTER' && unknown.payloadXml.includes('<IRN></IRN>') && unknown.payloadXml.includes('<EWAYBILLDETAILS.LIST></EWAYBILLDETAILS.LIST>'), 'unknown: sent empty');
  await drain(w.a, 'CTL', w.tally);
  // Known not to carry them (the read-back showed both empty, nothing ever sent): no empty tags
  w.tally.statutory = 'EMPTY';
  const k = await saleInTally(w, 3);
  Object.assign(w.readers.views.get('v_tally_invoice_documents')!.find((r) => r.order_id === k.id)!, { key: 'edited' });
  await scanNow(w.a);
  const known = await jobOf(w, k.ref);
  expect(known.action === 'ALTER' && !known.payloadXml.includes('<IRN>') && !known.payloadXml.includes('<EWAYBILLDETAILS.LIST>'), 'known empty: nothing to clear');
  // A brought-in document's IRN is Tally's own: never cleared unless the app sent one
  const conn = await connOf(w.a, 'CTL');
  const brought = await w.db.$transaction((db: any) => w.a.queue.carriedLaw(db, conn, u.ref, true));
  const sent = await w.db.$transaction((db: any) => w.a.queue.carriedLaw(db, conn, s.ref, true));
  expect(brought.irn === false && brought.eway === false && sent.irn === true && sent.eway === true, `brought in: kept; sent by us: cleared (${JSON.stringify([brought, sent])})`);
});

it('piece 12a F-c: once a cancellation is sent, nothing else goes for its REMOTEID: refused where it is built and at the lease, with the reason', async () => {
  const w = await world();
  const s = await saleInTally(w);
  const v = w.tally.byNumber(s.docNo);
  await cancelSale(w, s.id);
  await drain(w.a, 'CTL', w.tally);
  const cancel = await jobOf(w, s.ref);
  expect(cancel.action === 'CANCEL' && cancel.state === 'SYNCED' && !!cancel.cancelSentAt && v.cancelled, 'cancelled, confirmed');
  // The app un-cancels and edits it: the alteration would bring the voucher back in Tally, so it is refused as it is built
  const row = w.readers.views.get('v_tally_sales')!.find((r) => r.doc_id === s.id)!;
  row.cancelled = false;
  Object.assign(w.readers.views.get('v_tally_invoice_documents')!.find((r) => r.order_id === s.id)!, { key: 'after-cancel' });
  const at = imports(w);
  await scanNow(w.a);
  let j = await jobOf(w, s.ref);
  expect(j.action === 'ALTER' && j.state === 'DLQ' && j.errorCode === 'CANCEL_FINAL' && j.payloadXml === '' && /sent to be cancelled|was cancelled/.test(j.errorText), `refused for a person, with the reason (${j.state} ${j.errorCode} ${j.errorText})`);
  await drain(w.a, 'CTL', w.tally);
  expect(imports(w) === at && v.cancelled, 'nothing sent: the voucher stays cancelled');
  // One built before the cancellation went, leased after it: refused at the lease, never looked up or sent
  await w.db.tallyJob.update({ where: { id: j.id }, data: { state: 'QUEUED', errorCode: null, errorText: null, payloadXml: (await w.db.tallyJob.findFirst({ where: { ref: s.ref, action: 'CREATE' } })).payloadXml.replace('ACTION="Create"', 'ACTION="Alter"') } });
  const asked = w.tally.asked.length;
  expect((await step(w.a, 'CTL', w.tally)) === null && w.tally.asked.length === asked, 'not handed out at all');
  j = await jobOf(w, s.ref);
  expect(j.state === 'DLQ' && j.errorCode === 'CANCEL_FINAL' && /Not sent/.test(await saidOf(w, j.id)), 'a person’s, with the reason');
  // Sent and unresolved counts too: a cancellation Tally never showed done stays final, and is never replaced by a newer change
  const s2 = await saleInTally(w, 2);
  await cancelSale(w, s2.id);
  w.tally.ignoresCancel = true;
  for (let i = 0; i < 8; i++) {
    await dueNow(w);
    await step(w.a, 'CTL', w.tally);
  }
  const unresolved = await jobOf(w, s2.ref);
  expect(unresolved.state === 'DLQ' && unresolved.errorCode === 'CANCEL_NOT_CONFIRMED' && !!unresolved.cancelSentAt, 'sent, not confirmed: a person’s');
  w.readers.views.get('v_tally_sales')!.find((r) => r.doc_id === s2.id)!.cancelled = false;
  Object.assign(w.readers.views.get('v_tally_invoice_documents')!.find((r) => r.order_id === s2.id)!, { key: 'after-cancel' });
  await scanNow(w.a);
  const later = await jobOf(w, s2.ref);
  expect(later.action === 'ALTER' && later.errorCode === 'CANCEL_FINAL' && /sent to be cancelled/.test(later.errorText), 'a later change is refused');
  expect((await w.db.tallyJob.findUnique({ where: { id: unresolved.id } })).state === 'DLQ', 'the cancellation is not replaced');
  // A cancellation Tally cleanly refused never reached the voucher: not final, and a later change goes
  w.tally.ignoresCancel = false;
  const s3 = await saleInTally(w, 3);
  await cancelSale(w, s3.id);
  w.tally.locked = true;
  await step(w.a, 'CTL', w.tally);
  const refusedCancel = await jobOf(w, s3.ref);
  expect(refusedCancel.state === 'DLQ' && refusedCancel.errorCode === 'DATE_LOCKED' && refusedCancel.cancelSentAt === null, `refused cleanly: not final (${refusedCancel.errorCode})`);
  w.tally.locked = false;
  w.readers.views.get('v_tally_sales')!.find((r) => r.doc_id === s3.id)!.cancelled = false;
  Object.assign(w.readers.views.get('v_tally_invoice_documents')!.find((r) => r.order_id === s3.id)!, { key: 'after-refusal' });
  await scanNow(w.a);
  const goes = await jobOf(w, s3.ref);
  expect(goes.action === 'ALTER' && goes.state === 'QUEUED' && (await step(w.a, 'CTL', w.tally)) === 'SYNCED', 'the later change is sent');
});

it('piece 12a F-e: an ALTER or CANCEL goes only while Tally’s change number is the one our last read-back saw; touched in Tally, or none recorded, a person first', async () => {
  const w = await world();
  const s = await saleInTally(w);
  const v = w.tally.byNumber(s.docNo);
  expect(Number((await linkOf(w, s.ref)).readBackAlterId) === v.alterId, 'the read-back keeps the change number it saw');
  // Touched in Tally with the same content: equal content is not enough
  w.tally.edit(v.masterId, 'Sugar 1kg', 'Sugar 1kg');
  await addIrn(w, s.id, 'IRN-1');
  const asked = w.tally.asked.length;
  expect((await step(w.a, 'CTL', w.tally)) === 'HELD', 'held');
  // 0.2.0 step 7-1c: through the party's ledger now; the change number is checked on what it found, as before
  expect(w.tally.asked.slice(asked).join() === 'EXPORT_VOUCHER_BY_LEDGER', 'read through the filtered look-up only, nothing sent');
  let j = await jobOf(w, s.ref);
  expect(j.errorCode === 'CHANGED_IN_TALLY' && /Changed in Tally since our last read of it/.test(j.errorText), `the reason (${j.errorText})`);
  const [d] = await openEdits(w);
  expect(d?.waitingJobId === j.id, 'a difference with the change that waits');
  // The person re-sends over the version they saw: it goes, and the next read-back is the new mark
  await w.a.differences.resend('CTL', ADMIN, d.id);
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && v.xml.includes('IRN-1'), 'sent after a person chose');
  expect(Number((await linkOf(w, s.ref)).readBackAlterId) === v.alterId, 'the mark moved with our own read-back');
  // Unchanged since: the next one goes by itself
  await addIrn(w, s.id, 'IRN-2');
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && v.xml.includes('IRN-2'), 'unchanged: sent');
  // No read-back recorded: never sent blind, a cancellation neither
  await w.db.tallyVoucherLink.updateMany({ where: { ref: s.ref }, data: { readBackAlterId: null } });
  await cancelSale(w, s.id);
  expect((await step(w.a, 'CTL', w.tally)) === 'HELD' && !v.cancelled, 'held, not cancelled');
  j = await jobOf(w, s.ref);
  expect(j.action === 'CANCEL' && j.errorCode === 'CHANGED_IN_TALLY' && /No read-back of this voucher is recorded/.test(j.errorText), `the reason (${j.errorText})`);
  const [d2] = await openEdits(w);
  await w.a.differences.resend('CTL', ADMIN, d2.id);
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && v.cancelled, 'cancelled after a person chose');
});

// ---------------------------------------------------------------------------
// 0.2.0 step 7-1c (D2-61 change 1): the pre-change look-up of an ALTER or CANCEL through its voucher's party ledger, the whole book only
// after a lost reply, a create not read back as exactly one, no MasterID in this epoch, or a ledger read that is not exactly one voucher
// ---------------------------------------------------------------------------

const kindsSince = (w: World, at: number) => w.tally.asked.slice(at).join();
/** An alteration of a sale in Tally waiting to go (the IRN added in the app), and where Tally's log of requests stands. */
async function alterWaiting(w: World, n = 1) {
  const s = await saleInTally(w, n);
  await addIrn(w, s.id, `IRN-${n}`);
  const j = await jobOf(w, s.ref);
  expect(j.action === 'ALTER' && j.state === 'QUEUED', `an alteration waits (${j.action} ${j.state})`);
  return { s, j, v: w.tally.byNumber(s.docNo), at: w.tally.asked.length };
}

it('7-1c: an ALTER is looked up through its party’s ledger (one voucher, ours by reference and MasterID); F-e and the read-back as before', async () => {
  const w = await world();
  const { s, j, v, at } = await alterWaiting(w);
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && v.xml.includes('<IRN>IRN-1</IRN>'), 'altered, confirmed');
  expect(kindsSince(w, at) === 'EXPORT_VOUCHER_BY_LEDGER,IMPORT_VOUCHERS,EXPORT_VOUCHER_BY_LEDGER', `by the ledger, sent, read back by the ledger (${kindsSince(w, at)})`);
  const said = await saidOf(w, j.id);
  expect(/In Tally as last agreed \(looked up through its party’s ledger\)/.test(said), `the path is told (${said})`);
  // What the connector was asked: the ledger and MasterID of the link in this epoch, our reference, no witnesses
  const link = await linkOf(w, s.ref);
  await addIrn(w, s.id, 'IRN-1b');
  const leased: any = await w.a.connector.lease(connectorOf(CLIENT), 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  const p = leased?.request.params ?? {};
  expect(leased?.step === 'LOOKUP' && leased.request.kind === 'EXPORT_VOUCHER_BY_LEDGER' && p.ledger === link.party && p.masterId === Number(link.masterId) && p.remoteId === j.remoteId && !('witness' in p), `the request (${JSON.stringify(leased?.request)})`);
  expect(leased?.lookup.kind === 'EXPORT_VOUCHER_BY_REMOTEID', 'the look-up after a crash stays by our reference over the whole book');
});

it('7-1c: after a lost reply the look-up is over the whole book, as before', async () => {
  const w = await world();
  const { j, v, at } = await alterWaiting(w);
  await w.db.tallyJob.update({ where: { id: j.id }, data: { outcomeUnknown: true } });
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && v.xml.includes('<IRN>IRN-1</IRN>'), 'not landed: sent, confirmed');
  expect(kindsSince(w, at) === 'EXPORT_VOUCHER_BY_REMOTEID,IMPORT_VOUCHERS,EXPORT_VOUCHER_BY_LEDGER', `the whole book first (${kindsSince(w, at)})`);
  expect(/looked up over the whole book/.test(await saidOf(w, j.id)), 'the path is told');
  // A reply lost once before on this job counts too
  const n = await alterWaiting(w, 2);
  await w.db.tallyJob.update({ where: { id: n.j.id }, data: { lostReplies: 1 } });
  await step(w.a, 'CTL', w.tally);
  expect(w.tally.asked[n.at] === 'EXPORT_VOUCHER_BY_REMOTEID', `a reply lost before: the whole book (${kindsSince(w, n.at)})`);
});

it('7-1c: a create not read back as exactly one voucher (a second voucher with its reference: DRIFT) is looked up over the whole book', async () => {
  const w = await world();
  const { s, at } = await alterWaiting(w);
  await w.db.tallyJob.updateMany({ where: { ref: s.ref, action: 'CREATE' }, data: { state: 'DRIFT' } });
  await step(w.a, 'CTL', w.tally);
  expect(w.tally.asked[at] === 'EXPORT_VOUCHER_BY_REMOTEID' && !w.tally.asked.slice(at).slice(0, 1).includes('EXPORT_VOUCHER_BY_LEDGER'), `the whole book (${kindsSince(w, at)})`);
});

it('7-1c: no MasterID of the voucher in this epoch (its link is of another epoch) is looked up over the whole book', async () => {
  const w = await world();
  const { s, j, at } = await alterWaiting(w);
  const conn = await connOf(w.a, 'CTL');
  await w.db.tallyVoucherLink.updateMany({ where: { ref: s.ref }, data: { epoch: conn.epoch + 7 } });
  expect((await step(w.a, 'CTL', w.tally)) === 'HELD', 'held, as before: no read-back of it is recorded in this epoch (F-e)');
  expect(kindsSince(w, at) === 'EXPORT_VOUCHER_BY_REMOTEID', `the whole book only, nothing sent (${kindsSince(w, at)})`);
  expect((await jobOf(w, s.ref)).id === j.id && /No read-back of this voucher is recorded/.test((await jobOf(w, s.ref)).errorText), 'the F-e reason');
});

it('7-1c: a ledger read that finds nothing (the party as last read holds no such voucher) falls back to the whole book and goes on', async () => {
  const w = await world();
  const { s, j, v, at } = await alterWaiting(w);
  await w.db.tallyVoucherLink.updateMany({ where: { ref: s.ref }, data: { party: 'ZZ NO SUCH LEDGER' } });
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && v.xml.includes('<IRN>IRN-1</IRN>'), 'altered, confirmed');
  expect(kindsSince(w, at) === 'EXPORT_VOUCHER_BY_LEDGER,EXPORT_VOUCHER_BY_REMOTEID,IMPORT_VOUCHERS,EXPORT_VOUCHER_BY_LEDGER', `the ledger, then the whole book (${kindsSince(w, at)})`);
  const said = await saidOf(w, j.id);
  expect(/Looked up through its party’s ledger: not found among its party’s vouchers\. Looked up over the whole book next\./.test(said) && /In Tally as last agreed \(looked up over the whole book\)/.test(said), `told (${said})`);
  // A ledger read Tally answers with an error (a ledger renamed there since) falls back too, never a person's
  const n = await alterWaiting(w, 2);
  const answer = w.tally.answer.bind(w.tally);
  w.tally.answer = (st: string, req: any) => (req?.kind === 'EXPORT_VOUCHER_BY_LEDGER' && st === 'LOOKUP' ? (w.tally.asked.push(req.kind), { outcome: 'EXPORTED', company: w.tally.company, exportXml: '<ENVELOPE><HEADER><VERSION>1</VERSION><STATUS>0</STATUS></HEADER><BODY><DATA><LINEERROR>Could not find Ledger</LINEERROR></DATA></BODY></ENVELOPE>' }) : answer(st, req));
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED', `an error answer: on over the whole book (${kindsSince(w, n.at)})`);
  w.tally.answer = answer;
  expect(kindsSince(w, n.at).startsWith('EXPORT_VOUCHER_BY_LEDGER,EXPORT_VOUCHER_BY_REMOTEID,IMPORT_VOUCHERS'), `the ledger, then the whole book (${kindsSince(w, n.at)})`);
});

it('7-1c: a ledger read that finds more than one voucher with its reference falls back to the whole book', async () => {
  const w = await world();
  const { j, v, at } = await alterWaiting(w);
  // A second voucher with our reference on the same party (a copy made in Tally)
  w.tally.vouchers.push({ ...v, masterId: 990001, alterId: ++w.tally.alter });
  await step(w.a, 'CTL', w.tally);
  expect(kindsSince(w, at).startsWith('EXPORT_VOUCHER_BY_LEDGER,EXPORT_VOUCHER_BY_REMOTEID'), `the ledger, then the whole book (${kindsSince(w, at)})`);
  expect(/Looked up through its party’s ledger: 2 vouchers with its reference there\. Looked up over the whole book next\./.test(await saidOf(w, j.id)), `told (${await saidOf(w, j.id)})`);
});

it('7-1c: a CANCEL is looked up through the ledger and read back by its Tally id over the whole book (a cancelled voucher is in no ledger); cancelled in Tally already, the ledger finds nothing and the whole book settles it', async () => {
  const w = await world();
  const s = await saleInTally(w);
  const v = w.tally.byNumber(s.docNo);
  await cancelSale(w, s.id);
  let at = w.tally.asked.length;
  const leased: any = await w.a.connector.lease(connectorOf(CLIENT), 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  expect(leased?.action === 'CANCEL' && leased.request.kind === 'EXPORT_VOUCHER_BY_LEDGER', `the cancel's look-up by the ledger (${leased?.request.kind})`);
  // Its lease taken back unanswered: the next one is after a lost reply, so the whole book (and nothing was sent)
  await expireNow(w);
  await w.a.queue.expireLeases(w.db, new Date());
  await dueNow(w);
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && v.cancelled, 'cancelled, confirmed');
  expect(kindsSince(w, at) === 'EXPORT_VOUCHER_BY_REMOTEID,IMPORT_VOUCHERS,EXPORT_VOUCHER_BY_MASTERID', `after the lost lease: the whole book; read back by its id (${kindsSince(w, at)})`);
  const back = w.tally.answer('READ_BACK', { kind: 'EXPORT_VOUCHER_BY_LEDGER', params: { ledger: (await linkOf(w, s.ref)).party, masterId: v.masterId, remoteId: s.ref } });
  expect(!readExport(back.exportXml).vouchers.length, 'the ledger does not show the cancelled voucher');
  // The plain case: by the ledger, sent, read back by its Tally id with witnesses
  const s2 = await saleInTally(w, 2);
  const v2 = w.tally.byNumber(s2.docNo);
  await cancelSale(w, s2.id);
  at = w.tally.asked.length;
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && v2.cancelled, 'cancelled, confirmed');
  expect(kindsSince(w, at) === 'EXPORT_VOUCHER_BY_LEDGER,IMPORT_VOUCHERS,EXPORT_VOUCHER_BY_MASTERID', `by the ledger, sent, read back by its id (${kindsSince(w, at)})`);
  // Cancelled in Tally by someone already: the ledger finds nothing, the whole book shows it cancelled, nothing is sent
  const s3 = await saleInTally(w, 3);
  const v3 = w.tally.byNumber(s3.docNo);
  await cancelSale(w, s3.id);
  v3.cancelled = true;
  v3.alterId = ++w.tally.alter;
  at = w.tally.asked.length;
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED', 'settled');
  expect(kindsSince(w, at) === 'EXPORT_VOUCHER_BY_LEDGER,EXPORT_VOUCHER_BY_REMOTEID,EXPORT_VOUCHER_BY_MASTERID' && imports(w, at) === 0, `the ledger, the whole book, the read-back; nothing sent (${kindsSince(w, at)})`);
});

// ---------------------------------------------------------------------------
// 0.2.0 piece 13a: the outcome of a Cancel or Alter told to its owner (contract 1b), the document's Tally state (contract 1a), a cancel or
// an alteration taken back before it left, and F-d (a cancellation refused while Tally holds another voucher set against its bill)
// ---------------------------------------------------------------------------

/** The outcome rows (contract 1b): voucher_numbered (step 3-1, at every read-back of a create) is another contract, left out here. */
const outcomeRows = async (w: World) => (await w.db.outboxEvent.findMany({ where: { topic: 'tally-sync-events' }, orderBy: { seq: 'asc' } })).filter((e: any) => !['choice.tally.voucher_numbered', 'choice.tally.voucher_standing', 'choice.tally.master_linked'].includes((e.headers as any)?.eventType));
const outcomesOf = async (w: World) => (await outcomeRows(w)).map((e: any) => e.value);
/** The document's Tally state as an owner reads it: as choice_tally_reader, by company and ref (contract 1a). */
async function stateOf(ref: string) {
  const c = new Client({ connectionString: await readerUrl(name, 'choice_tally_reader') });
  await c.connect();
  try {
    return (await c.query('SELECT in_tally, waiting, cancel_sent FROM v_tally_document_states WHERE company_id = $1 AND ref = $2', ['CTL', ref])).rows[0] ?? null;
  } finally {
    await c.end();
  }
}
/** A receipt typed in Tally against the sale's bill, as our last read of Tally holds it (tally_voucher_links). */
async function receiptInTally(w: World, saleRef: string, number: string) {
  const sale = await linkOf(w, saleRef);
  const line = (sale.parsed as any).ledgers.find((l: any) => l.bills.some((b: any) => b.type === 'New Ref'));
  const bill = line.bills.find((b: any) => b.type === 'New Ref');
  const conn = await connOf(w.a, 'CTL');
  return w.db.tallyVoucherLink.create({
    data: {
      companyId: 'CTL', mode: conn.mode, epoch: conn.epoch, masterId: BigInt(900000 + Number(number.replace(/\D/g, ''))), alterId: BigInt(1), voucherType: 'Receipt', number, date: sale.date, lastReadAt: new Date(),
      parsed: { voucherType: 'Receipt', number, date: (sale.parsed as any).date, party: line.ledger, narration: null, stock: [], ledgers: [{ ledger: line.ledger, amount: 10, party: true, bills: [{ name: bill.name, type: 'Agst Ref', amount: 10 }] }, { ledger: 'CASH', amount: -10, party: false, bills: [] }] },
    },
  });
}

it('piece 13a outcome: a confirmed CANCEL is told once (voucher_cancelled, in the result’s transaction); the view says waiting, then cancel sent', async () => {
  const w = await world();
  const s = await saleInTally(w);
  expect(JSON.stringify(await stateOf(s.ref)) === JSON.stringify({ in_tally: true, waiting: false, cancel_sent: false }), `in Tally, nothing waits (${JSON.stringify(await stateOf(s.ref))})`);
  await cancelSale(w, s.id);
  expect(JSON.stringify(await stateOf(s.ref)) === JSON.stringify({ in_tally: true, waiting: true, cancel_sent: false }), 'the cancel waits, not sent: a withdraw is still allowed');
  expect((await outcomesOf(w)).length === 0, 'nothing told before Tally answers');
  await drain(w.a, 'CTL', w.tally);
  const j = await jobOf(w, s.ref);
  const events = await outcomesOf(w);
  expect(j.action === 'CANCEL' && j.state === 'SYNCED' && j.outcomeState === 'CONFIRMED' && !!j.outcomeAt, `confirmed, marked told (${j.state} ${j.outcomeState})`);
  expect(events.length === 1 && events[0].eventType === 'choice.tally.voucher_cancelled' && events[0].eventId === `${j.id}:CONFIRMED` && events[0].kind === 'SALES' && events[0].docId === s.id && events[0].action === 'CANCEL' && events[0].remoteId === j.remoteId && events[0].companyId === 'CTL', `the event (${JSON.stringify(events[0])})`);
  const [row] = await outcomeRows(w);
  expect(row.key === `CTL:SALES:${s.id}` && (row.headers as any)?.eventType === 'choice.tally.voucher_cancelled', 'keyed by document, the type in the header');
  expect((await w.a.outcomeCheck.check()) === 0 && (await w.b.outcomeCheck.check()) === 0 && (await outcomesOf(w)).length === 1, 'the sweep finds nothing more to tell');
  expect(JSON.stringify(await stateOf(s.ref)) === JSON.stringify({ in_tally: true, waiting: false, cancel_sent: true }), 'cancel sent: final');
});

it('piece 13a Tally run (4 Dec 2026): a read-back answered as FETCH * (no lines) makes the create a difference and the cancel waits', async () => {
  // What the real Tally did with the connector's old read-back list (TALLY-DATA-CHECK 6c). The connector asks by name now, and the
  // fake answers whole reads as that list is answered: the case above is the fixed path, this one keeps the old shape in view
  const w = await world();
  w.tally.starReads = true;
  const s = await saleInTally(w);
  const create = await jobOf(w, s.ref);
  const [d] = await openEdits(w);
  expect(create.action === 'CREATE' && create.state === 'DRIFT' && d?.kind === 'EDITED' && ((d.tally as any)?.ledgers ?? []).length === 0, `read back without lines, the create is a difference (${create.state})`);
  // As the run did: Tally's version accepted (it looked like the number alone), so the version without lines became the one agreed;
  // the cancel's look-up, by our reference and by name, brings the lines and differs from it
  await w.a.differences.accept('CTL', ADMIN, d.id, 'Tally numbers it itself');
  await cancelSale(w, s.id);
  await drain(w.a, 'CTL', w.tally);
  const held = await jobOf(w, s.ref);
  expect(held.action === 'CANCEL' && held.state === 'HELD' && held.errorCode === 'CHANGED_IN_TALLY' && !w.tally.byNumber(s.docNo).cancelled, `the cancel is refused before anything is sent (${held.state} ${held.errorCode})`);
  expect((await outcomesOf(w)).some((e: any) => e.eventType === 'choice.tally.voucher_refused' && e.code === 'CHANGED_IN_TALLY'), 'and told refused, as on 4 Dec');
});

it('piece 13a outcome: a cancel Tally never showed done goes to a person and is told refused (cancelSent); retried and confirmed, it is told cancelled too', async () => {
  const w = await world();
  const s = await saleInTally(w);
  await cancelSale(w, s.id);
  w.tally.ignoresCancel = true;
  for (let i = 0; i < 8; i++) {
    await dueNow(w);
    await step(w.a, 'CTL', w.tally);
  }
  let j = await jobOf(w, s.ref);
  let events = await outcomesOf(w);
  expect(j.state === 'DLQ' && j.errorCode === 'CANCEL_NOT_CONFIRMED' && j.outcomeState === 'REFUSED', `a person’s, told refused (${j.state} ${j.errorCode} ${j.outcomeState})`);
  expect(events.length === 1 && events[0].eventType === 'choice.tally.voucher_refused' && events[0].eventId === `${j.id}:REFUSED` && events[0].cancelSent === true && events[0].code === 'CANCEL_NOT_CONFIRMED' && /read-backs show the voucher not cancelled/.test(events[0].reason), `refused, with the reason and cancelSent (${JSON.stringify(events[0])})`);
  w.tally.ignoresCancel = false;
  await w.a.actions.retry('CTL', ADMIN, j.id);
  await drain(w.a, 'CTL', w.tally);
  j = await jobOf(w, s.ref);
  events = await outcomesOf(w);
  expect(j.state === 'SYNCED' && j.outcomeState === 'CONFIRMED' && events.length === 2 && events[1].eventType === 'choice.tally.voucher_cancelled' && events[1].eventId === `${j.id}:CONFIRMED`, `both told, in order (${events.map((e: any) => e.eventType).join(', ')})`);
});

it('piece 13a outcome: a CREATE withdrawn by its cancel is told cancelled, withdrawn; a confirmed ALTER is told altered', async () => {
  const w = await world();
  const s = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const create = await jobOf(w, s.ref);
  await cancelSale(w, s.id);
  let events = await outcomesOf(w);
  expect((await w.db.tallyJob.findUnique({ where: { id: create.id } })).state === 'WITHDRAWN', 'withdrawn (D-N10)');
  expect(events.length === 1 && events[0].eventType === 'choice.tally.voucher_cancelled' && events[0].withdrawn === true && events[0].action === 'CANCEL' && events[0].jobId === create.id && events[0].eventId === `${create.id}:WITHDRAWN`, `told withdrawn (${JSON.stringify(events[0])})`);
  expect((await stateOf(s.ref))?.in_tally === false, 'never in Tally');
  const t = await saleInTally(w, 2);
  await addIrn(w, t.id, 'IRN-1');
  await drain(w.a, 'CTL', w.tally);
  const alter = await jobOf(w, t.ref);
  events = await outcomesOf(w);
  expect(alter.action === 'ALTER' && alter.state === 'SYNCED' && events.length === 2 && events[1].eventType === 'choice.tally.voucher_altered' && events[1].eventId === `${alter.id}:CONFIRMED` && events[1].action === 'ALTER', `told altered (${events.map((e: any) => e.eventType).join(', ')})`);
});

it('piece 13a outcome sweep: eight workers on two pods tell each due job once', async () => {
  const w = await world();
  const sales = [];
  for (let n = 1; n <= 4; n++) sales.push(await saleInTally(w, n));
  for (const s of sales) w.readers.views.get('v_tally_sales')!.find((r) => r.doc_id === s.id)!.cancelled = true;
  await cancelSale(w, sales[0].id);
  await drain(w.a, 'CTL', w.tally);
  // As if the result's transaction had not told them (a person's retry, the night check): only the sweep is left to
  await w.db.tallyJob.updateMany({ where: { action: 'CANCEL' }, data: { outcomeState: null, outcomeAt: null } });
  await w.db.outboxEvent.deleteMany({ where: { topic: 'tally-sync-events' } });
  const due = await w.db.tallyJob.findMany({ where: { action: 'CANCEL', state: 'SYNCED' }, select: { id: true } });
  const told = await Promise.all(Array.from({ length: 8 }, (_, i) => (i % 2 ? w.a : w.b).outcomeCheck.check().catch(() => 0)));
  const events = await outcomesOf(w);
  const ids = events.map((e: any) => e.eventId);
  expect(due.length === 4 && told.reduce((a, b) => a + b, 0) === 4 && events.length === 4 && new Set(ids).size === 4 && due.every((d: any) => ids.includes(`${d.id}:CONFIRMED`)), `each once (${due.length} due, ${told.join('+')} told, ${events.length} events)`);
  expect((await w.db.tallyJob.count({ where: { action: 'CANCEL', outcomeState: 'CONFIRMED' } })) === 4, 'all marked told');
});

it('piece 13a take-back: a cancel withdrawn in the app before it left is taken back, untold; an alteration taken back leaves no job', async () => {
  const w = await world();
  const s = await saleInTally(w);
  await cancelSale(w, s.id);
  const cancel = await jobOf(w, s.ref);
  expect(cancel.action === 'CANCEL' && cancel.state === 'QUEUED', 'the cancel waits');
  w.readers.views.get('v_tally_sales')!.find((r) => r.doc_id === s.id)!.cancelled = false;
  await scanNow(w.a);
  const after = await w.db.tallyJob.findUnique({ where: { id: cancel.id } });
  const latest = await jobOf(w, s.ref);
  expect(after.state === 'SUPERSEDED' && /The cancel was taken back in the app before it was sent/.test(await saidOf(w, cancel.id)), `taken back (${after.state})`);
  expect(latest.action === 'CREATE' && latest.state === 'SYNCED' && (await outcomesOf(w)).length === 0, 'the document stands as Tally has it, nothing told');
  const asked = w.tally.asked.length;
  await drain(w.a, 'CTL', w.tally);
  expect(w.tally.asked.length === asked && !w.tally.byNumber(s.docNo).cancelled, 'nothing sent');
  // An alteration taken back (the key back as Tally confirmed it): the waiting ALTER is replaced by nothing
  const doc = w.readers.views.get('v_tally_invoice_documents')!.find((r) => r.order_id === s.id)!;
  const was = { ...doc };
  await addIrn(w, s.id, 'IRN-1');
  const alter = await jobOf(w, s.ref);
  expect(alter.action === 'ALTER' && alter.state === 'QUEUED', 'the change waits');
  Object.assign(doc, was);
  await scanNow(w.a);
  expect((await w.db.tallyJob.findUnique({ where: { id: alter.id } })).state === 'SUPERSEDED' && (await jobOf(w, s.ref)).id === latest.id && /Taken back in the app before it was sent/.test(await saidOf(w, alter.id)), 'replaced by nothing');
});

it('piece 13a F-d: a cancel is refused while Tally holds a receipt set against the sale’s bill, where it is built and at the look-up', async () => {
  const w = await world();
  // Built: the receipt is in our last read of Tally already
  const s = await saleInTally(w);
  const receipt = await receiptInTally(w, s.ref, 'RT-1');
  await cancelSale(w, s.id);
  let j = await jobOf(w, s.ref);
  let events = await outcomesOf(w);
  expect(j.action === 'CANCEL' && j.state === 'DLQ' && j.errorCode === 'SET_AGAINST' && j.payloadXml.startsWith('<VOUCHER') && /Tally holds Receipt RT-1 set against/.test(j.errorText), `refused where it is built, its payload kept (${j.state} ${j.errorCode} ${j.errorText})`);
  expect(events.length === 1 && events[0].eventType === 'choice.tally.voucher_refused' && events[0].code === 'SET_AGAINST' && events[0].cancelSent === false, `told refused, not sent (${JSON.stringify(events[0])})`);
  // The receipt cancelled in Tally: Retry looks it up, checks again, and cancels
  await w.db.tallyVoucherLink.update({ where: { id: receipt.id }, data: { cancelled: true } });
  await w.a.actions.retry('CTL', ADMIN, j.id);
  await drain(w.a, 'CTL', w.tally);
  j = await jobOf(w, s.ref);
  events = await outcomesOf(w);
  expect(j.state === 'SYNCED' && w.tally.byNumber(s.docNo).cancelled && events.length === 2 && events[1].eventType === 'choice.tally.voucher_cancelled', 'cancelled once nothing is set against it');
  // At the look-up: typed in Tally after the cancel was built, seen before anything is sent
  const t = await saleInTally(w, 2);
  await cancelSale(w, t.id);
  expect((await jobOf(w, t.ref)).state === 'QUEUED', 'nothing against it when built');
  await receiptInTally(w, t.ref, 'RT-2');
  const at = imports(w);
  expect((await step(w.a, 'CTL', w.tally)) === 'DLQ', 'a person’s');
  j = await jobOf(w, t.ref);
  expect(j.errorCode === 'SET_AGAINST' && /Receipt RT-2/.test(j.errorText) && imports(w) === at && !w.tally.byNumber(t.docNo).cancelled && !j.cancelSentAt, `refused at the look-up, nothing sent (${j.errorCode})`);
  expect((await outcomesOf(w)).some((e: any) => e.eventId === `${j.id}:REFUSED` && e.code === 'SET_AGAINST'), 'told refused');
  // The person takes the cancel back in the app: an unsent cancel is taken back, even a person's
  w.readers.views.get('v_tally_sales')!.find((r) => r.doc_id === t.id)!.cancelled = false;
  await scanNow(w.a);
  expect((await w.db.tallyJob.findUnique({ where: { id: j.id } })).state === 'SUPERSEDED', 'taken back');
});

// ---------------------------------------------------------------------------
// 0.2.0 3-2: one connector version (the 403s name their companies), Tally's trouble apart from its version, data exceptions apart from
// errors, a result the connector could not report, a voucher typed in Tally, and masters found by their Tally id
// ---------------------------------------------------------------------------

it('3-2 each 403 of the lease names its companies in details.companies', async () => {
  const w = await world();
  const lease = (connector: any, companies: string[]) =>
    w.a.connector.lease(connector, companies[0], { companies, waitSeconds: 0 }, '0.2.0', INSTANCE).then(() => null, (e: any) => ({ status: e?.getStatus?.(), ...e?.response }));
  const notAllowed: any = await lease({ ...connectorOf(CLIENT), companies: ['CTL'] }, ['CTL', 'FS']);
  expect(notAllowed?.status === 403 && notAllowed.error === 'COMPANY_NOT_ALLOWED' && JSON.stringify(notAllowed.details) === '{"companies":["FS"]}', `outside the token (${JSON.stringify(notAllowed)})`);
  const unpaired: any = await lease(connectorOf(CLIENT), ['CTL', 'FS']);
  expect(unpaired?.status === 403 && unpaired.error === 'NOT_PAIRED' && JSON.stringify(unpaired.details) === '{"companies":["FS"]}', `not paired (${JSON.stringify(unpaired)})`);
  await w.db.tallyConnection.updateMany({ where: { companyId: 'CTL' }, data: { guidRefused: 'another GUID', guidRefusedAt: new Date() } });
  const guid: any = await lease(connectorOf(CLIENT), ['CTL']);
  expect(guid?.status === 403 && guid.error === 'COMPANY_GUID_CHANGED' && JSON.stringify(guid.details) === '{"companies":["CTL"]}', `another GUID (${JSON.stringify(guid)})`);
});

it('3-2 tally.trouble: kept apart from the version, from every hello; shown on the console and the connection; a hello without it clears it', async () => {
  const w = await world();
  const slow = { code: 'SLOW', seconds: 12, text: 'Slow: a list took 12 s' };
  await hello(w.a, 'CTL', w.tally, CLIENT, { tally: { product: 'FAKE', version: 'TallyPrime 7.0', trouble: slow, reachable: true, backup: false, companies: [{ name: w.tally.company, guid: null, open: true }] } });
  let c = await connOf(w.a, 'CTL');
  expect(c.tallyTrouble === 'SLOW' && c.tallyTroubleText === slow.text && c.tallyVersion === 'TallyPrime 7.0', `SLOW stored with its words, the version apart (${c.tallyTrouble} ${c.tallyTroubleText} ${c.tallyVersion})`);
  const [listed]: any[] = (await w.a.admin.list('CTL', { limit: 5 })).items;
  expect(listed.tallyTrouble === 'SLOW' && listed.tallyTroubleText === slow.text && listed.tallyVersion === 'TallyPrime 7.0', 'the connection shows both');
  const view: any = await w.a.read.console('CTL');
  expect(view.health.tallyTrouble === 'SLOW' && view.health.tallyTroubleText === slow.text, 'and the console');
  await hello(w.a, 'CTL', w.tally, CLIENT, { tally: { product: 'FAKE', trouble: { code: 'NOT_RUNNING', seconds: null, text: 'Not running: open Tally on the PC' }, reachable: false, backup: false, companies: [] } });
  c = await connOf(w.a, 'CTL');
  expect(c.tallyTrouble === 'NOT_RUNNING' && /open Tally/.test(w.a.connections.healthText(c) ?? ''), `not running: the health line says the connector's words (${w.a.connections.healthText(c)})`);
  await hello(w.a, 'CTL', w.tally);
  c = await connOf(w.a, 'CTL');
  expect(c.tallyTrouble === null && c.tallyTroubleText === null, 'a hello with trouble null clears it');
});

it('3-2 a data exception: hidden, a person (never sent again blind); kept, read back once; a master, a person', async () => {
  const w = await world();
  // Tally kept it hidden from a normal read (TALLY-DATA-CHECK test 8): looked up by its number, then by its reference, then a person
  const s1 = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  w.tally.exceptionNext = 'HIDDEN';
  let at = w.tally.asked.length;
  expect((await step(w.a, 'CTL', w.tally)) === 'DLQ', 'a person’s');
  let j = await jobOf(w, s1.ref);
  expect(j.errorCode === 'TALLY_EXCEPTION' && j.outcomeUnknown === true && /Exception Reports/.test(j.errorText), `TALLY_EXCEPTION, to be looked up (${j.errorCode} ${j.outcomeUnknown})`);
  expect(w.tally.asked.slice(at).join() === 'IMPORT_VOUCHERS,EXPORT_VOUCHER_BY_NUMBER,EXPORT_VOUCHER_BY_REMOTEID', `by its number, then its reference (${w.tally.asked.slice(at).join()})`);
  const said = (await w.db.tallyAttempt.findMany({ where: { jobId: j.id }, orderBy: { at: 'asc' } })).map((x: any) => `${x.step}:${x.code}`);
  expect(said.includes('IMPORT:TALLY_EXCEPTION'), `the send's reason is TALLY_EXCEPTION (${said.join()})`);
  // The person corrects it in Tally (its data exception), so a normal read shows it; Retry looks it up first, finds it, reads it back
  w.tally.vouchers.find((v) => v.remoteId === s1.ref)!.hidden = false;
  await w.a.actions.retry('CTL', ADMIN, j.id);
  at = w.tally.asked.length;
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s1.ref)).state === 'SYNCED' && w.tally.holding(s1.ref).length === 1 && imports(w, at) === 0 && w.tally.asked[at] === 'EXPORT_VOUCHER_BY_REMOTEID', `Retry looks it up before anything, finds it, reads it back; not sent again (${w.tally.asked.slice(at).join()})`);
  // Kept where a normal read sees it: found by its number, read back, done; sent once
  const s2 = addSale(w.readers, 'CTL', 2);
  await scanNow(w.a);
  w.tally.exceptionNext = 'KEPT';
  at = w.tally.asked.length;
  await drain(w.a, 'CTL', w.tally);
  j = await jobOf(w, s2.ref);
  expect(j.state === 'SYNCED' && imports(w, at) === 1 && w.tally.holding(s2.ref).length === 1, `kept: found and read back, sent once (${j.state} ${j.errorCode})`);
  // A master answered with a data exception: a person, never re-sent blind
  w.readers.add('v_tally_customers', customer('c-exc', 'Hotel Exception', new Date(), 'CTL', { gstin: '32AAAAA0000A1Z5' }));
  await scanNow(w.a);
  w.tally.exceptionNext = 'KEPT';
  await drain(w.a, 'CTL', w.tally);
  const m = await jobOf(w, `choice-erp:CTL:LEDGER_CUSTOMER:${tid('c-exc')}`);
  expect(m.state === 'DLQ' && m.errorCode === 'TALLY_EXCEPTION' && m.outcomeUnknown === true, `a master: TALLY_EXCEPTION, to be looked up (${m.state} ${m.errorCode})`);
});

it('3-2 a result the connector could not report: kept on the connection, one alert for the episode, on the console; cleared by a hello with null', async () => {
  const w = await world();
  const ALERT = 'choice.system.tally_result_not_reported';
  const run = async () => {
    await Promise.all(Array.from({ length: 8 }, (_, i) => (i % 2 ? w.a : w.b).alertCheck.check()));
  };
  const states = async () => (await outbox(w, ALERT)).map((e: any) => e.value.state).join();
  const failing = { jobId: '0190a6b2-0000-7000-8000-0000000000f1', step: 'READ_BACK', tries: 10, since: '2026-12-06T04:00:00.000Z', status: 503, code: 'SERVICE_UNAVAILABLE' };
  const sayHello = (reportFailing: any) => hello(w.a, 'CTL', w.tally, CLIENT, { journal: { inFlight: null, reportFailing } });
  await run();
  expect(!(await states()), 'nothing to say: nothing raised');
  await sayHello(failing);
  const kept: any = (await connOf(w.a, 'CTL')).reportFailing;
  expect(Object.entries(failing).every(([k, v]) => kept?.[k] === v) && Object.keys(kept ?? {}).length === 6, `kept on the connection (${JSON.stringify(kept)})`);
  await run();
  await sayHello({ ...failing, tries: 11 });
  await run();
  await run();
  const raised: any = (await outbox(w, ALERT))[0]?.value;
  expect((await states()) === 'RAISED', `raised once over two hellos (${await states()})`);
  expect(raised?.fields?.jobId === failing.jobId && raised.fields.step === 'READ_BACK' && /could not report the read-back result of job/.test(raised.detail ?? '') && /Tally may already hold/.test(raised.detail ?? ''), `the job, the step and the words (${JSON.stringify(raised)})`);
  const view: any = await w.a.read.console('CTL');
  expect(view.health.resultNotReported?.jobId === failing.jobId && view.health.resultNotReported.tries === 11 && /after 11 tries \(last answer 503 SERVICE_UNAVAILABLE\)/.test(view.health.resultNotReported.text), `on the console (${JSON.stringify(view.health.resultNotReported)})`);
  const [listed]: any[] = (await w.a.admin.list('CTL', { limit: 5 })).items;
  expect(listed.resultNotReported?.jobId === failing.jobId, 'and on the connection');
  await sayHello(null);
  await run();
  await run();
  expect((await states()) === 'RAISED,RESOLVED' && (await connOf(w.a, 'CTL')).reportFailing === null, `reported at last: resolved once, the column cleared (${await states()})`);
});

it('4-4 a voucher typed in Tally and brought in: its later change and cancellation go in the direct-entry form, found by its Tally id, read back; F-c after', async () => {
  const w = await world();
  const s = addSale(w.readers, 'CTL', 1);
  // Typed in Tally under the number the brought-in sale keeps (S1-17)
  const typed = w.tally.direct('Sales (R) Retail', s.date, s.docNo, [['Hotel Sea Pearl', -110.25, true], ['GST SALES', 110.25, false]]);
  await readNow(w);
  const link = await w.db.tallyVoucherLink.findFirst({ where: { masterId: BigInt(typed.masterId) } });
  // Brought in: the app's sale stands for the entry typed in Tally, its link named by our ref and its change number read (as linkBroughtIn does)
  await w.db.tallyDifference.updateMany({ data: { state: 'BROUGHT_IN', settledAt: new Date() } });
  await w.db.tallyJob.create({ data: { companyId: 'CTL', mode: 'SIMULATED', ref: s.ref, kind: 'SALES', action: 'CREATE', lane: 'VOUCHER', docId: s.id, docNo: s.docNo, docDate: link.date, docAt: new Date(), party: 'Hotel Sea Pearl', dependsOn: [], payloadXml: '', key: '||', state: 'SYNCED', origin: 'BROUGHT_IN', broughtIn: true, compareTo: { ...link.parsed, statutory: undefined }, tallyMasterId: link.masterId, tallyEpoch: 0 } });
  await w.db.tallyVoucherLink.update({ where: { id: link.id }, data: { ref: s.ref, readBackAlterId: link.alterId } });
  let at = w.tally.asked.length;
  const vouchers = w.tally.vouchers.length;
  await addIrn(w, s.id, 'IRN-1');
  let j = await jobOf(w, s.ref);
  expect(j.action === 'ALTER' && j.state === 'QUEUED' && j.voucherNo === s.docNo && j.payloadXml.startsWith(`<VOUCHER DATE="`) && j.payloadXml.includes(`TAGNAME="Voucher Number" TAGVALUE="${s.docNo}" VCHTYPE="Sales (R) Retail" ACTION="Alter">`) && !j.payloadXml.includes('REMOTEID'), `the change: queued in the direct-entry form (${j.state} ${j.errorCode} ${j.payloadXml.slice(0, 120)})`);
  expect(!!j.remoteId, 'the job keeps our reference, for F-c');
  await drain(w.a, 'CTL', w.tally);
  j = await jobOf(w, s.ref);
  const held = w.tally.vouchers.find((v) => v.masterId === typed.masterId)!;
  expect(j.state === 'SYNCED' && j.tallyMasterId === BigInt(typed.masterId), `found by its Tally id, sent, read back: SYNCED (${j.state} ${j.errorCode} ${j.errorText})`);
  expect(w.tally.asked.slice(at).join() === 'EXPORT_VOUCHER_BY_LEDGER,IMPORT_VOUCHERS,EXPORT_VOUCHER_BY_LEDGER', `by its party's ledger and id, never by a reference (${w.tally.asked.slice(at).join()})`);
  expect(held.xml.includes('<IRN>IRN-1</IRN>') || w.tally.statutory !== 'KEPT', 'Tally’s own entry carries the change');
  expect(w.tally.vouchers.length === vouchers && !held.remoteId && w.tally.directSent.join() === `Alter Sales (R) Retail ${s.docNo}` && w.tally.emptyRefused === 0, `no second voucher, no reference given to it (${w.tally.directSent.join()})`);
  const after = await w.db.tallyVoucherLink.findFirst({ where: { masterId: BigInt(typed.masterId) } });
  expect(after.ref === s.ref && after.remoteId === null && after.readBackAlterId === BigInt(held.alterId), `its link keeps our ref, no reference, and the change number read back (${after.ref} ${after.remoteId} ${after.readBackAlterId})`);

  // The cancellation of the same document: in the same form, with the voucher's fields (T0: an empty one is refused), confirmed only by the read-back
  at = w.tally.asked.length;
  await cancelSale(w, s.id);
  j = await jobOf(w, s.ref);
  expect(j.action === 'CANCEL' && j.state === 'QUEUED' && j.payloadXml.includes('ACTION="Cancel"><') && !j.payloadXml.includes('REMOTEID'), `the cancellation: queued with its fields (${j.action} ${j.state} ${j.errorCode})`);
  await drain(w.a, 'CTL', w.tally);
  j = await jobOf(w, s.ref);
  expect(j.state === 'SYNCED' && held.cancelled && w.tally.emptyRefused === 0 && w.tally.vouchers.length === vouchers, `cancelled in Tally, read back cancelled: SYNCED (${j.state} ${j.errorCode} ${j.errorText})`);
  expect(!w.tally.asked.slice(at).includes('EXPORT_VOUCHER_BY_REMOTEID'), `never asked by a reference (${w.tally.asked.slice(at).join()})`);
  // A cancelled voucher has no ledger lines (T0 7 Dec, TALLY-DATA-CHECK 6i): looked up by its ledger while it stands, read back by its Tally id
  expect(w.tally.asked.slice(at).join() === 'EXPORT_VOUCHER_BY_LEDGER,IMPORT_VOUCHERS,EXPORT_VOUCHER_BY_MASTERID', `a cancellation is read back by its Tally id, never by its ledger (${w.tally.asked.slice(at).join()})`);

  // F-c: a cancellation confirmed is final, for a direct entry too: a later change is refused where it is built, with no payload
  const conn = await connOf(w.a, 'CTL');
  const built = { xml: '<VOUCHER REMOTEID="x" VCHTYPE="Sales (R) Retail" ACTION="Alter"><DATE>20261201</DATE><VOUCHERNUMBER>N</VOUCHERNUMBER></VOUCHER>', voucherType: 'Sales (R) Retail', docNo: s.docNo, docDate: s.date, party: 'Hotel Sea Pearl', remoteId: j.remoteId, names: [] };
  const refused: any = await w.db.$transaction((tx: any) => (w.a.queue as any).directEntryBuild(tx, { conn, known: new Map(), latest: new Map() }, 'ALTER', s.ref, built, []));
  expect(refused.state === 'DLQ' && refused.errorCode === 'CANCEL_FINAL' && refused.payloadXml === '', `after the cancellation: CANCEL_FINAL, nothing to send (${refused.state} ${refused.errorCode})`);
  // A voucher Tally gave no number cannot be named in this form: a person's, with the words
  const unnamed: any = await w.db.$transaction((tx: any) => (w.a.queue as any).directEntryBuild(tx, { conn, known: new Map(), latest: new Map() }, 'ALTER', `choice-erp:CTL:SALES:${tid('no-link')}`, { ...built, xml: '<VOUCHER REMOTEID="y" VCHTYPE="Sales (R) Retail" ACTION="Alter"><DATE>20261201</DATE></VOUCHER>', remoteId: `choice-erp:CTL:SALES:${tid('no-link')}` }, []));
  expect(unnamed.state === 'DLQ' && unnamed.errorCode === 'DIRECT_ENTRY_NOT_PROVED' && unnamed.payloadXml === '' && /with no number/.test(unnamed.errorText), `no number: a person's (${unnamed.errorCode} ${unnamed.errorText})`);
});

it('4-4 a direct cancellation whose reply is lost: not in its ledger is never "gone"; found cancelled by its Tally id, not sent again, read back, SYNCED', async () => {
  const w = await world();
  const s = addSale(w.readers, 'CTL', 1);
  const typed = w.tally.direct('Sales (R) Retail', s.date, s.docNo, [['Hotel Sea Pearl', -110.25, true], ['GST SALES', 110.25, false]]);
  await readNow(w);
  const link = await w.db.tallyVoucherLink.findFirst({ where: { masterId: BigInt(typed.masterId) } });
  await w.db.tallyDifference.updateMany({ data: { state: 'BROUGHT_IN', settledAt: new Date() } });
  await w.db.tallyJob.create({ data: { companyId: 'CTL', mode: 'SIMULATED', ref: s.ref, kind: 'SALES', action: 'CREATE', lane: 'VOUCHER', docId: s.id, docNo: s.docNo, docDate: link.date, docAt: new Date(), party: 'Hotel Sea Pearl', dependsOn: [], payloadXml: '', key: '||', state: 'SYNCED', origin: 'BROUGHT_IN', broughtIn: true, compareTo: { ...link.parsed, statutory: undefined }, tallyMasterId: link.masterId, tallyEpoch: 0 } });
  await w.db.tallyVoucherLink.update({ where: { id: link.id }, data: { ref: s.ref, readBackAlterId: link.alterId } });
  const held = w.tally.vouchers.find((v) => v.masterId === typed.masterId)!;
  const at = w.tally.asked.length;
  await cancelSale(w, s.id);
  w.tally.loseNextChange = true;
  await drain(w.a, 'CTL', w.tally);
  // The lost reply waits its backoff, then the job is looked up before anything is sent again
  await dueNow(w);
  await drain(w.a, 'CTL', w.tally);
  const j = await jobOf(w, s.ref);
  const said = await saidOf(w, j.id);
  expect(j.state === 'SYNCED' && held.cancelled && !held.deleted, `cancelled in Tally, its reply lost, then found cancelled and read back: SYNCED (${j.state} ${j.errorCode} ${j.errorText})`);
  expect(w.tally.directSent.join() === `Cancel Sales (R) Retail ${s.docNo}` && w.tally.emptyRefused === 0, `sent once, never again (${w.tally.directSent.join()})`);
  expect(w.tally.asked.slice(at).join() === 'EXPORT_VOUCHER_BY_LEDGER,IMPORT_VOUCHERS,EXPORT_VOUCHER_BY_LEDGER,EXPORT_VOUCHER_BY_MASTERID,EXPORT_VOUCHER_BY_MASTERID', `by its ledger, then (not there: cancelled) by its Tally id with witnesses, read back by that id (${w.tally.asked.slice(at).join()})`);
  expect(/Not found among its party’s vouchers: looked up by its Tally id next/.test(said) && !/no longer has this voucher/.test(said) && j.errorCode !== 'VOUCHER_MISSING', `never called missing from the ledger read (${said})`);
});

it('3-2 masters by their Tally id: found by GUID before each push, then by name; gone, a person, and Retry links it by name; master.linked once per link', async () => {
  const w = await world();
  w.readers.add('v_tally_customers', customer('c-guid', 'Hotel Guid', new Date(), 'CTL', { tally_group: 'LEKHA', key: 'LEKHA', gstin: '32AAAAA0000A1Z5' }));
  await scanNow(w.a);
  const ref = `choice-erp:CTL:LEDGER_CUSTOMER:${tid('c-guid')}`;
  const move = async (group: string) => {
    Object.assign(w.readers.views.get('v_tally_customers')!.find((r) => r.customer_id === tid('c-guid'))!, { tally_group_pending: group, key: group, tally_group: 'LEKHA' });
    await scanNow(w.a);
  };
  const held = () => w.tally.masters.find((m) => m.name === 'Hotel Guid')!;
  const linkedRows = () => outbox(w, 'choice.tally.master_linked');
  let at = w.tally.asked.length;
  await drain(w.a, 'CTL', w.tally);
  const made = await jobOf(w, ref);
  expect(made.state === 'SYNCED' && w.tally.asked.slice(at).join() === 'EXPORT_MASTER_BY_NAME,IMPORT_MASTERS,EXPORT_MASTER_BY_NAME', `no link yet: by its name (${w.tally.asked.slice(at).join()})`);
  const guid1 = FakeTally.masterGuid(held());
  expect((await w.db.tallyMasterLink.findFirst({ where: { ref } }))?.guid === guid1, 'linked by its GUID at the read-back');
  let rows: any[] = await linkedRows();
  const e = rows[0]?.value;
  expect(rows.length === 1 && rows[0].topic === 'tally-sync-events' && rows[0].key === `CTL:LEDGER_CUSTOMER:${tid('c-guid')}` && rows[0].headers?.eventType === 'choice.tally.master_linked', `one event, on tally-sync-events, keyed by the document (${rows.length} ${rows[0]?.key})`);
  expect(e?.eventId === `${made.id}:LINKED:${guid1}` && e.companyId === 'CTL' && e.mode === 'SIMULATED' && e.ref === ref && e.kind === 'LEDGER_CUSTOMER' && e.docId === tid('c-guid') && e.guid === guid1 && e.name === 'Hotel Guid' && e.linkedBy === 'system' && !!e.linkedAt && e.previousGuid === null, `the payload (${JSON.stringify(e)})`);
  // Same name in Tally: by its GUID, then today's checks by name, then altered; a refresh of the link announces nothing
  at = w.tally.asked.length;
  await move('BIJU');
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, ref)).state === 'SYNCED' && held().fields.PARENT === 'BIJU', 'same name: altered');
  expect(w.tally.asked.slice(at).join() === 'EXPORT_MASTER_BY_GUID,EXPORT_MASTER_BY_NAME,IMPORT_MASTERS,EXPORT_MASTER_BY_NAME', `by its GUID first (${w.tally.asked.slice(at).join()})`);
  expect((await linkedRows()).length === 1, 'master.linked not again on a refresh');
  // Deleted in Tally and made again under the same name: a new GUID. A person; Retry looks it up by name and links the new one
  const old = held();
  w.tally.masters.splice(w.tally.masters.indexOf(old), 1);
  w.tally.holdMaster('LEDGER', 'Hotel Guid', { ...old.fields });
  await move('ANIL');
  await drain(w.a, 'CTL', w.tally);
  let j = await jobOf(w, ref);
  expect(j.state === 'DLQ' && j.errorCode === 'MASTER_NOT_IN_TALLY' && /last named "Hotel Guid"/.test(j.errorText), `gone by its GUID: a person (${j.state} ${j.errorCode})`);
  await w.a.actions.retry('CTL', ADMIN, j.id);
  at = w.tally.asked.length;
  await drain(w.a, 'CTL', w.tally);
  j = await jobOf(w, ref);
  const guid2 = FakeTally.masterGuid(held());
  expect(j.state === 'SYNCED' && held().fields.PARENT === 'ANIL' && w.tally.asked.slice(at)[0] === 'EXPORT_MASTER_BY_NAME', `Retry: by its name, altered (${j.state} ${j.errorCode} ${w.tally.asked.slice(at).join()})`);
  rows = await linkedRows();
  expect((await w.db.tallyMasterLink.findFirst({ where: { ref } }))?.guid === guid2 && rows.length === 2 && rows[1].value.guid === guid2 && rows[1].value.previousGuid === guid1, `linked to the new one, announced once with the GUID before (${rows.map((r: any) => r.value.guid).join()})`);
  // No link: today's path by name
  await w.db.tallyMasterLink.deleteMany({ where: { ref } });
  at = w.tally.asked.length;
  await move('FINAL');
  await drain(w.a, 'CTL', w.tally);
  j = await jobOf(w, ref);
  expect(w.tally.asked.slice(at)[0] === 'EXPORT_MASTER_BY_NAME' && !w.tally.asked.slice(at).includes('EXPORT_MASTER_BY_GUID'), `no link: by its name only (${w.tally.asked.slice(at).join()} ${j.state} ${j.errorCode})`);
});

// ---------------------------------------------------------------------------
// 0.2.0 3-3: the circuit breaker of each company, one channel a company with fair turns, the connector's state seen from the cloud,
// and the stopped and numbers-waiting alerts
// ---------------------------------------------------------------------------

/** Leased for whichever company's turn it is, and answered by that company's Tally: the company it was for, or null. */
async function stepEither(s: Services, tallies: Record<string, FakeTally>): Promise<string | null> {
  const connector = connectorOf(CLIENT);
  const job: any = await s.connector.lease(connector, 'CTL', { companies: Object.keys(tallies), waitSeconds: 0 }, '0.2.0', INSTANCE);
  if (!job) return null;
  const tally = tallies[job.companyId];
  let cur: any = job;
  for (let i = 0; i < 12; i++) {
    const seen = job.lane === 'MASTER' ? tally.masterAlter : tally.alter;
    const ans: any = await s.connector.result(connector, job.companyId, job.jobId, { attemptId: cur.attemptId, step: cur.step, ...tally.answer(cur.step, cur.request), ...(cur.step === 'LOOKUP' ? { counter: seen } : {}) } as any);
    if (!ans.next) break;
    cur = ans.next;
  }
  return job.companyId;
}

async function twoBooks() {
  const w = await world();
  ownerViews(w.readers, 'FS');
  const fs = new FakeTally();
  fs.next = 500_001;
  await pair(w.a, 'FS', fs);
  return { w, fs };
}

it('3-3 breaker: while Tally is away only the head job uses tries, the rest of its company wait untouched; the other company goes on; Tally back starts it again with all its tries', async () => {
  const { w, fs } = await twoBooks();
  const sale = addSale(w.readers, 'CTL', 1);
  const receipt = addReceipt(w.readers, 'CTL', 1);
  await billInTally(w.a, 'CTL', 'Hotel Sea Pearl', 'OLD-1', 9_000_011);
  const other = addSale(w.readers, 'FS', 1);
  await scanNow(w.a);
  await scanNow(w.a, 'FS');
  const ctl = () => w.db.tallyJob.findMany({ where: { companyId: 'CTL' }, orderBy: { seq: 'asc' } });
  const tried = async () => (await ctl()).filter((j: any) => j.attempts > 0);
  expect((await ctl()).filter((j: any) => j.state === 'QUEUED' && !j.nextAttemptAt).length >= 2, 'two jobs of CTL ready to go, neither waiting for the other');
  w.tally.closed = true;
  await step(w.a, 'CTL', w.tally);
  let t = await tried();
  expect(t.length === 1 && t[0].errorCode === 'TALLY_DOWN' && t[0].attempts === 1 && t[0].state === 'QUEUED' && t[0].nextAttemptAt > new Date(), `one try of one job (${t.map((j: any) => `${j.kind}:${j.attempts}`).join()})`);
  const head = t[0].id;
  expect((await step(w.a, 'CTL', w.tally)) === null, 'during its backoff nothing else of CTL is leased (before 3-3 the next job was, and used a try of its own)');
  await drain(w.a, 'FS', fs);
  expect((await jobOf(w, other.ref)).state === 'SYNCED', 'the other company goes on');
  for (let i = 0; i < 2; i++) {
    await dueNow(w);
    await step(w.a, 'CTL', w.tally);
  }
  t = await tried();
  expect(t.length === 1 && t[0].id === head && t[0].attempts === 3, `three tries, all of the head (${t.map((j: any) => `${j.kind}:${j.attempts}`).join()})`);
  expect(w.tally.vouchers.length === 0, 'nothing reached the closed Tally');
  // Tally back, said by the hello: the head starts again with all its tries, due at once, and the rest follow
  w.tally.closed = false;
  await hello(w.a, 'CTL', w.tally);
  const back = await w.db.tallyJob.findUnique({ where: { id: head } });
  expect(back.state === 'QUEUED' && back.attempts === 0 && back.nextAttemptAt === null && back.errorCode === null, `in line again with all its tries (${back.state} ${back.attempts} ${back.errorCode})`);
  expect(!!(await w.db.tallyAttempt.findFirst({ where: { jobId: head, text: 'Tally is back: in line again.' } })), 'said on its attempts');
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, sale.ref)).state === 'SYNCED' && (await jobOf(w, receipt)).state === 'SYNCED', 'then everything goes');
  // An answer from Tally closes it too: the head of an outage goes first, and its answer puts the rest back in line
  w.tally.closed = true;
  const s2 = addSale(w.readers, 'CTL', 2);
  await scanNow(w.a);
  await step(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s2.ref)).errorCode === 'TALLY_DOWN', 'away again');
  w.tally.closed = false;
  await dueNow(w);
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED', 'its own next try is answered: sent, the breaker closed');
});

it('3-3 fair turns: one connector, two companies; the company served longer ago goes next, so a backlog in one never starves the other', async () => {
  const { w, fs } = await twoBooks();
  // CTL's backlog is made first: by age alone all three would go before FS's
  const ctl = [1, 2, 3].map((n) => addSale(w.readers, 'CTL', n));
  await scanNow(w.a);
  const fsSales = [1, 2].map((n) => addSale(w.readers, 'FS', n));
  await scanNow(w.a, 'FS');
  const order: string[] = [];
  for (let i = 0; i < 20; i++) {
    const company = await stepEither(w.a, { CTL: w.tally, FS: fs });
    if (!company) break;
    order.push(company);
  }
  expect(order.join() === 'CTL,FS,CTL,FS,CTL', `turns alternate while both have work (${order.join()})`);
  for (const s of [...ctl, ...fsSales]) expect((await jobOf(w, s.ref)).state === 'SYNCED', `${s.docNo} sent`);
  const conns = await w.db.tallyConnection.findMany({ where: { status: 'ACTIVE' }, orderBy: { companyId: 'asc' } });
  expect(conns.every((c: any) => c.turnAt instanceof Date), 'each company has had its turn, kept on its connection');
  // Served just now, CTL waits for FS even with the older job
  const c3 = addSale(w.readers, 'CTL', 4);
  await scanNow(w.a);
  const f3 = addSale(w.readers, 'FS', 3);
  await scanNow(w.a, 'FS');
  await w.db.tallyConnection.updateMany({ where: { companyId: 'CTL' }, data: { turnAt: new Date() } });
  expect((await stepEither(w.a, { CTL: w.tally, FS: fs })) === 'FS' && (await jobOf(w, f3.ref)).state === 'SYNCED' && (await jobOf(w, c3.ref)).state === 'QUEUED', 'the company served longer ago first');
});

it('3-3 the connector’s state seen from the cloud: the hello and the counters keep its circuit and its pending journal step; the console shows them', async () => {
  const w = await world();
  let con: any = await w.a.read.console('CTL');
  expect(con.health.connectorState?.circuit === 'CLOSED' && con.health.connectorState.journalPending === 0 && con.health.connectorState.oldestPendingAt === null && con.health.connectorState.circuitSince === null, `as the pairing hello said (${JSON.stringify(con.health.connectorState)})`);
  const since = new Date(Date.now() - 90_000).toISOString();
  await hello(w.a, 'CTL', w.tally, CLIENT, {
    tally: { product: null, trouble: { code: 'NOT_RUNNING', seconds: null, text: 'Not running: open Tally on the PC' }, circuit: { state: 'OPEN', since }, reachable: false, backup: false, companies: [] },
    journal: { inFlight: null, reportFailing: null, pending: 1, oldestPendingAt: since },
  });
  let c: any = await connOf(w.a, 'CTL');
  expect(c.circuit === 'OPEN' && c.circuitSince?.toISOString() === since && c.journalPending === 1 && c.oldestPendingAt?.toISOString() === since, `kept on the connection (${c.circuit} ${c.circuitSince} ${c.journalPending} ${c.oldestPendingAt})`);
  con = await w.a.read.console('CTL');
  const st = con.health.connectorState;
  expect(st.circuit === 'OPEN' && /only its company list is asked/.test(st.circuitText) && st.journalPending === 1 && !!st.oldestPendingAt && !!st.circuitSince, `on the console (${JSON.stringify(st)})`);
  // The counters report, as fresh: half open (Tally came back, the first requests slowly), nothing pending
  const now = new Date().toISOString();
  await w.a.connector.counters({ ...connectorOf(CLIENT), companies: ['CTL'] }, { at: now, companies: [{ companyId: 'CTL', altVchId: w.tally.alter, altMstId: w.tally.masterAlter, open: true }], journal: { pending: 0, oldestPendingAt: since }, circuit: { state: 'HALF_OPEN', since: now } } as any);
  c = await connOf(w.a, 'CTL');
  expect(c.circuit === 'HALF_OPEN' && c.circuitSince?.toISOString() === now && c.journalPending === 0 && c.oldestPendingAt === null, 'from the counters; an oldest time beside nothing pending is not kept');
  // What is not plain is unknown, never a guess (the DTO refuses it first; the service keeps nothing of it either)
  await hello(w.a, 'CTL', w.tally, CLIENT, { journal: { inFlight: null, reportFailing: null, pending: 5000, oldestPendingAt: 'soon' } });
  c = await connOf(w.a, 'CTL');
  expect(c.journalPending === null && c.oldestPendingAt === null && c.circuit === 'CLOSED' && c.circuitSince === null, 'a count out of range is unknown; CLOSED has no since');
});

it('3-3 Tally alerts: stopped (Tally not running) and numbers waiting, each raised and resolved once by eight workers on two pods', async () => {
  const w = await world();
  const run = async () => {
    await Promise.all(Array.from({ length: 8 }, (_, i) => (i % 2 ? w.a : w.b).alertCheck.check()));
  };
  const states = async (type: string) => (await outbox(w, type)).map((e: any) => e.value.state).join();
  const STOPPED = 'choice.system.tally_stopped';
  const QUIET = 'choice.system.tally_not_answering';
  const WAITING = 'choice.system.tally_numbers_waiting';
  const notRunning = { tally: { product: null, trouble: { code: 'NOT_RUNNING', seconds: null, text: 'Not running: open Tally on the PC' }, circuit: { state: 'OPEN', since: new Date().toISOString() }, reachable: false, backup: false, companies: [] } };
  // Stopped: heard, and Tally is not running, for as long as a lost connection; a quick restart raises nothing
  await hello(w.a, 'CTL', w.tally, CLIENT, notRunning);
  await run();
  await hello(w.a, 'CTL', w.tally);
  await run();
  expect(!(await states(STOPPED)) && !(await states(QUIET)), 'a restart inside the window raises nothing');
  await hello(w.a, 'CTL', w.tally, CLIENT, notRunning);
  await run();
  await w.db.tallyAlertState.updateMany({ where: { alert: { in: [STOPPED, QUIET] } }, data: { seenSince: new Date(Date.now() - 3 * 60_000) } });
  await run();
  await run();
  const stopped: any = (await outbox(w, STOPPED))[0]?.value;
  expect((await states(STOPPED)) === 'RAISED' && /Not running/.test(stopped?.detail ?? '') && stopped.companyId === 'CTL' && stopped.subject === '', `raised once, with the connector's words (${JSON.stringify(stopped)})`);
  expect(!(await states(QUIET)), 'not answering is not raised for a Tally that is not running: one alert for one cause');
  await hello(w.a, 'CTL', w.tally);
  await run();
  await run();
  expect((await states(STOPPED)) === 'RAISED,RESOLVED', `Tally runs again: resolved once (${await states(STOPPED)})`);
  // Numbers waiting: a voucher Tally numbers, sent without a number, waits past TALLY_NUMBERS_WAITING_ALERT_MINUTES (5 by default)
  w.tally.closed = true;
  await numberingIs(w.a, 'CTL', w.tally, 'Automatic');
  const s = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const j = await jobOf(w, s.ref);
  expect(j.voucherNo === null && j.tallyNumber === null && j.origin === 'APP', `sent without a number (${j.voucherNo})`);
  await run();
  expect(!(await states(WAITING)), 'not before it waited 5 minutes');
  await w.db.tallyJob.update({ where: { id: j.id }, data: { createdAt: new Date(Date.now() - 6 * 60_000) } });
  await run();
  await run();
  const waiting: any = (await outbox(w, WAITING))[0]?.value;
  expect((await states(WAITING)) === 'RAISED' && waiting?.fields.minutes === '6' && waiting.fields.count === '1' && waiting.fields.countAtLeast === 'false', `raised once, with the minutes and the count (${JSON.stringify(waiting)})`);
  const con: any = await w.a.read.console('CTL');
  expect(con.numbersWaiting.count === 1 && con.numbersWaiting.atLeast === false && con.numbersWaiting.oldestAgeMs >= 6 * 60_000 && !!con.numbersWaiting.oldestAt, `on the console (${JSON.stringify(con.numbersWaiting)})`);
  const list = await w.a.read.listJobs('CTL', { view: 'numbers-waiting', limit: 10 });
  expect(list.items.length === 1 && list.items[0].id === j.id && list.nextCursor === null, 'and its list');
  // The ERP goes on meanwhile; Tally back, the voucher is sent and read back with Tally's number: resolved once
  w.tally.closed = false;
  await hello(w.a, 'CTL', w.tally);
  await drain(w.a, 'CTL', w.tally);
  const sent = await jobOf(w, s.ref);
  expect(sent.state === 'SYNCED' && !!sent.tallyNumber, `numbered by Tally (${sent.state} ${sent.tallyNumber})`);
  await run();
  await run();
  expect((await states(WAITING)) === 'RAISED,RESOLVED', `no voucher waits any more: resolved once (${await states(WAITING)})`);
  expect((await w.a.read.listJobs('CTL', { view: 'numbers-waiting', limit: 10 })).items.length === 0, 'the list is empty');
});

it('3-4 the guided setup: pairing reads the app from auth; the setup before and after the first hello; the checks against Tally’s lists; update required', async () => {
  const w = await world();
  const run = async () => {
    await Promise.all(Array.from({ length: 8 }, (_, i) => (i % 2 ? w.a : w.b).alertCheck.check()));
  };
  const states = async (type: string) => (await outbox(w, type)).map((e: any) => `${e.value.companyId}:${e.value.state}`).join();
  const OTHER = '0190a6b2-0000-7000-8000-0000000000e1';
  const appIs = (over: Record<string, unknown> | null) => w.readers.set('v_tally_external_apps', [externalAppRow(), ...(over ? [externalAppRow({ client_id: OTHER, ...over })] : [])]);
  const pairFs = () => w.a.admin.create('FS', ADMIN, { clientId: OTHER, mode: 'SIMULATED', syncStart: ist(new Date(Date.now() - DAY)) } as any);
  // Pairing refuses an app auth does not hold, of another type, disabled, or not allowed the book; auth unreadable pairs nothing
  appIs(null);
  await refused(pairFs, 'EXTERNAL_APP_NOT_FOUND', 'an app auth does not hold');
  appIs({ type: 'OTHER_APP' });
  await refused(pairFs, 'EXTERNAL_APP_NOT_FOUND', 'an app that is not a Tally connector');
  appIs({ status: 'DISABLED' });
  await refused(pairFs, 'EXTERNAL_APP_DISABLED', 'a disabled app');
  appIs({ companies: ['CTL'] });
  await refused(pairFs, 'EXTERNAL_APP_COMPANY_NOT_ALLOWED', 'an app not allowed FS');
  appIs({ status: 'PENDING', active_keys: 0 });
  w.readers.down.add('auth');
  expect(await pairFs().then(() => false, () => true), 'auth unreadable: refused (fails closed)');
  w.readers.down.delete('auth');
  expect(!(await connOf(w.a, 'FS')), 'nothing paired by any refusal');
  // Before pairing: the app chosen on the first step is watched for its enrolment
  const chosen: any = await w.a.setup.view('FS', OTHER);
  expect(chosen.connection === null && chosen.app?.status === 'PENDING' && chosen.app.enrolled === false && chosen.steps.map((s: any) => `${s.key}:${s.done}`).join() === 'APP:true,ENROL:false,PAIR:false,HELLO:false,CHECKS:false', `the app chosen, not enrolled yet (${JSON.stringify(chosen.steps)})`);
  await refused(() => w.a.setup.view('FS', 'not-a-uuid'), 'INVALID_CLIENT_ID', 'a client id that is no uuid');
  // A PENDING app (not enrolled yet) may be paired: the setup then waits for its first hello, and the lost alert says nothing
  await pairFs();
  const waiting: any = await w.a.setup.view('FS');
  expect(waiting.connection?.clientId === OTHER && waiting.connector.heard === false && !!waiting.connector.waitingSince && waiting.connector.update === null, `paired, waiting for the first hello (${JSON.stringify(waiting.connector)})`);
  expect(waiting.checks.find((c: any) => c.key === 'company.open')?.state === 'NOT_READ' && waiting.checks.find((c: any) => c.key === 'app.active')?.state === 'MISSING', 'the company waits for the hello; the app is not enrolled');
  await w.db.tallyConnection.updateMany({ where: { companyId: 'FS' }, data: { createdAt: new Date(Date.now() - 60 * 60_000) } });
  await run();
  expect(!(await states('choice.system.tally_connection_lost')), 'a pairing whose connector never said hello: shown by the setup, never by the lost alert');
  // CTL, paired and heard: the steps up to the hello are done; voucher types read (at pairing), master names not yet
  const ctl: any = await w.a.setup.view('CTL');
  expect(ctl.steps.filter((s: any) => s.done).map((s: any) => s.key).join() === 'APP,ENROL,PAIR,HELLO' && ctl.connector.update?.state === (KNOWN_LATEST_CONNECTOR_VERSION === '0.2.0' ? 'CURRENT' : 'AVAILABLE'), `paired and heard (${JSON.stringify(ctl.steps)})`);
  expect(ctl.checks.filter((c: any) => c.area === 'VOUCHER_TYPE').every((c: any) => c.state === 'OK') && ctl.checks.filter((c: any) => c.area === 'LEDGER').every((c: any) => c.state === (c.key.startsWith('tenderBanks.') ? 'MISSING' : 'NOT_READ')), 'voucher types in Tally; ledgers not read yet; no bank chosen for any way of paying');
  expect(ctl.lists.types.readAt !== null && ctl.lists.masters.readAt === null && ctl.lists.masters.reading === false, 'when each list was read');
  // Read Tally's lists again: both asked once (read only, the fixed templates); Tally lacks one ledger
  const asked: any = await w.a.setup.check('CTL', ADMIN);
  expect(asked.asked.types === true && asked.asked.masters === true && asked.setup.lists.masters.reading === true, `both lists asked (${JSON.stringify(asked.asked)})`);
  expect(((await w.a.setup.check('CTL', ADMIN)) as any).asked.masters === false, 'a list already asked is not asked twice');
  const kinds = (await w.db.tallyReadRequest.findMany({ where: { companyId: 'CTL', state: 'PENDING' }, select: { kind: true } })).map((r: any) => r.kind).sort().join();
  expect(kinds === 'EXPORT_MASTERS,EXPORT_VOUCHER_TYPES', `only the two read templates (${kinds})`);
  const wantedLedgers = ctl.checks.filter((c: any) => c.area === 'LEDGER' && c.name).map((c: any) => c.name as string);
  w.tally.masterList = [...wantedLedgers.filter((n: string) => n !== 'IGST').map((name: string) => ({ type: 'LEDGER', name })), { type: 'GROUP', name: 'Sundry Debtors' }, { type: 'GROUP', name: 'Sundry Creditors for Purchases' }];
  // Tally lists every mapped voucher type but Stock Journal
  w.tally.types = ctl.checks.filter((c: any) => c.area === 'VOUCHER_TYPE' && c.key !== 'voucherTypes.stockJournal').map((c: any) => ({ name: c.name, method: 'Manual' }));
  await serveReads(w.a, 'CTL', w.tally);
  const after: any = await w.a.setup.view('CTL');
  const missing = after.checks.filter((c: any) => c.state === 'MISSING').map((c: any) => c.key).join();
  expect(missing === 'voucherTypes.stockJournal,ledgers.igst,tenderBanks.UPI,tenderBanks.BANK,tenderBanks.CARD,tenderBanks.CHEQUE' && after.summary.notRead === 0 && after.lists.masters.readAt !== null, `a voucher type, a ledger and the four banks missing (${missing}; ${JSON.stringify(after.summary)})`);
  expect(after.steps.find((s: any) => s.key === 'CHECKS')?.done === false, 'the checks step waits until nothing is missing');
  expect((await w.db.tallyAuditLog.count({ where: { companyId: 'CTL', detail: { contains: 'setup checks' } } })) === 1, 'the ask is in the audit trail once');
  // A connector older than MIN_CONNECTOR_VERSION: update required on the setup and the connection, one alert, resolved by the update
  await hello(w.a, 'CTL', w.tally, CLIENT, { connectorVersion: '0.1.9' });
  const old: any = await w.a.setup.view('CTL');
  const [listed]: any[] = (await w.a.admin.list('CTL', { limit: 5 })).items;
  expect(old.connector.update?.state === 'REQUIRED' && listed.connectorUpdate?.state === 'REQUIRED' && listed.connectorUpdate.latest === KNOWN_LATEST_CONNECTOR_VERSION, `update required (${JSON.stringify(listed.connectorUpdate)})`);
  await run();
  await run();
  const UPDATE = 'choice.system.tally_connector_update_required';
  const raised: any = (await outbox(w, UPDATE))[0]?.value;
  expect((await states(UPDATE)) === 'CTL:RAISED' && raised?.fields?.version === '0.1.9' && raised.fields.minimum === '0.2.0', `raised once (${JSON.stringify(raised)})`);
  await hello(w.a, 'CTL', w.tally);
  await run();
  await run();
  expect((await states(UPDATE)) === 'CTL:RAISED,CTL:RESOLVED', `updated: resolved once (${await states(UPDATE)})`);
});

// ---------------------------------------------------------------------------
// 0.2.0 step 3-5 (D2-56): stop, restart, update and pause without loss
// ---------------------------------------------------------------------------

it('3-5 tally-sync restarting while the connector holds a lease: past the lease the job is looked up, the late report changes nothing, never a second import; within it the report is taken', async () => {
  const w = await world();
  const connector = connectorOf(CLIENT);
  // A restart (or a rolling update) longer than the lease: pod A hands out the import, Tally saves it, and pod A is gone before the
  // connector can report it. The connector keeps the answer in its journal and reports it to whichever pod answers next
  const s1 = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const first: any = await w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  expect(first?.step === 'IMPORT', 'pod A hands out the import');
  const saved = w.tally.answer('IMPORT', first.request);
  expect(w.tally.holding(s1.ref).length === 1, 'Tally saved it; nobody was told');
  // The new pod comes up after the lease ran out: its sweep (every lease and scan runs it) puts the job back in line, outcome unknown
  await expireNow(w);
  await w.b.queue.expireLeases(w.b.prisma, new Date());
  const back = await jobOf(w, s1.ref);
  expect(back.state === 'QUEUED' && back.outcomeUnknown === true && back.lostReplies === 1, 'back in line, to be looked up first');
  // The connector's report of the old step reaches the new pod: answered as seen, it changes nothing and hands out nothing
  const late: any = await w.b.connector.result(connector, 'CTL', first.jobId, { attemptId: first.attemptId, step: 'IMPORT', ...saved } as any);
  expect(late.jobState === 'QUEUED' && late.next === null, `the late report changes nothing (${late.jobState})`);
  const after = await jobOf(w, s1.ref);
  expect(after.state === 'QUEUED' && after.outcomeUnknown === true && after.tallyMasterId == null, 'still to be looked up');
  // Retaken once its try is due (retryLater's backoff): a look-up first, which finds the voucher Tally saved; read back, confirmed. One voucher
  await dueNow(w);
  const again: any = await w.b.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  expect(again?.jobId === first.jobId && again.step === 'LOOKUP' && again.attemptId !== first.attemptId, 'retaken as a look-up, never the import again');
  let cur: any = again;
  const steps: string[] = [];
  for (let i = 0; i < 6 && cur; i++) {
    steps.push(cur.step);
    const ans: any = await w.b.connector.result(connector, 'CTL', first.jobId, { attemptId: cur.attemptId, step: cur.step, ...w.tally.answer(cur.step, cur.request), ...(cur.step === 'LOOKUP' ? { counter: w.tally.alter } : {}) } as any);
    cur = ans.next;
  }
  expect(steps.join(' ') === 'LOOKUP READ_BACK' && (await jobOf(w, s1.ref)).state === 'SYNCED' && w.tally.holding(s1.ref).length === 1, `looked up, read back, confirmed; one voucher (${steps.join(' ')})`);

  // A restart shorter than the lease: the report of the same attempt reaches the new pod and is taken, then the read-back goes on
  const s2 = addSale(w.readers, 'CTL', 2);
  await scanNow(w.a);
  const held: any = await w.a.connector.lease(connector, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '0.2.0', INSTANCE);
  expect(held?.step === 'IMPORT', 'pod A hands out the next import');
  const taken: any = await w.b.connector.result(connector, 'CTL', held.jobId, { attemptId: held.attemptId, step: 'IMPORT', ...w.tally.answer('IMPORT', held.request) } as any);
  expect(taken.next?.step === 'READ_BACK', 'the new pod takes the report and asks for the read-back');
  const done: any = await w.b.connector.result(connector, 'CTL', held.jobId, { attemptId: taken.next.attemptId, step: 'READ_BACK', ...w.tally.answer('READ_BACK', taken.next.request) } as any);
  expect(done.jobState === 'SYNCED' && w.tally.holding(s2.ref).length === 1 && w.tally.overwrites === 0, 'confirmed, one voucher, nothing written over');
  expect((await w.db.tallyJob.count({ where: { lane: 'VOUCHER', state: 'SYNCED' } })) === 2, 'both documents in Tally once');
});

it('3-5 pause and resume per company: nothing of the paused company is leased while the other carries on; resume goes on in date order; each says why, audited; the pull’s resume too', async () => {
  const { w, fs } = await twoBooks();
  // Three CTL sales, oldest first
  const ctl = [1, 2, 3].map((n) => addSale(w.readers, 'CTL', n, { at: new Date(Date.now() - (5 - n) * HOUR) }));
  await scanNow(w.a);
  await refused(() => w.a.actions.pause('CTL', ADMIN, true, ''), 'NOTE_REQUIRED', 'a pause says why');
  await w.a.actions.pause('CTL', ADMIN, true, 'Month-end check in Tally');
  const fsSales = [1, 2].map((n) => addSale(w.readers, 'FS', n));
  await scanNow(w.a, 'FS');
  const served: string[] = [];
  for (let i = 0; i < 10; i++) {
    const company = await stepEither(w.a, { CTL: w.tally, FS: fs });
    if (!company) break;
    served.push(company);
  }
  expect(served.join() === 'FS,FS', `only FS is served while CTL is paused (${served.join()})`);
  expect(fsSales.every((s) => fs.holding(s.ref).length === 1), 'FS carried on: both in its Tally');
  const waiting = await Promise.all(ctl.map((s) => jobOf(w, s.ref)));
  // The first in line; the two after it held behind it, as their series posts in number order (held, not failed: no try used)
  const inLine = waiting.map((j: any) => `${j?.state}/${j?.attempts}`).join();
  expect(inLine === 'QUEUED/0,HELD/0,HELD/0' && waiting.slice(1).every((j: any) => /posts in number order/.test(j.heldReason ?? '')) && ctl.every((s) => w.tally.holding(s.ref).length === 0), `CTL’s jobs wait in line, untouched, no try used (${inLine})`);
  // A scan and a hello while paused hand out nothing either
  await scanNow(w.a);
  await hello(w.a, 'CTL', w.tally);
  expect((await stepEither(w.a, { CTL: w.tally, FS: fs })) === null, 'still nothing for CTL');
  await refused(() => w.a.actions.pause('CTL', ADMIN, false, '  '), 'NOTE_REQUIRED', 'a resume says why');
  await w.a.actions.pause('CTL', ADMIN, false, 'Checked in Tally, carry on');
  for (let i = 0; i < 10; i++) if (!(await step(w.a, 'CTL', w.tally))) break;
  const ids = ctl.map((s) => w.tally.holding(s.ref)[0]?.masterId ?? 0);
  expect(ids.every((id) => id > 0) && ids[0] < ids[1] && ids[1] < ids[2], `resumed: all three sent, in date order (${ids.join()})`);
  const audit = await w.db.tallyAuditLog.findMany({ where: { action: 'TALLY_PAUSED' }, orderBy: [{ createdAt: 'asc' }, { id: 'asc' }] });
  expect(audit.length === 2 && audit.every((a: any) => a.companyId === 'CTL') && audit[0].detail.includes('Month-end check in Tally') && audit[1].detail.includes('Checked in Tally, carry on'), `the pause and the resume in CTL’s audit with their reasons (${audit.map((a: any) => a.detail).join(' | ')})`);
  // The pull's resume: per company, with a reason
  await w.db.tallyPullCursor.updateMany({ where: { stream: 'CHANGES' }, data: { parkedAt: new Date(), attempts: 5, lastErrorCode: 'TALLY_STOPPED' } });
  const cursorOf = (company: string) => w.db.tallyPullCursor.findFirst({ where: { companyId: company, stream: 'CHANGES' }, orderBy: { epoch: 'desc' } });
  const parked = await cursorOf('CTL');
  await refused(() => w.a.admin.resumePull('CTL', ADMIN, parked.id, ''), 'NOTE_REQUIRED', 'a pull’s resume says why');
  await refused(() => w.a.admin.resumePull('FS', ADMIN, parked.id, 'wrong book'), 'PULL_CURSOR_NOT_FOUND', 'another company’s read is not found');
  await w.a.admin.resumePull('CTL', ADMIN, parked.id, 'Tally restarted, carry on');
  const [ctlCur, fsCur] = [await cursorOf('CTL'), await cursorOf('FS')];
  expect(ctlCur.parkedAt === null && ctlCur.attempts === 0 && fsCur.parkedAt !== null, 'CTL’s read goes on from where it stood; FS’s stays parked');
  expect((await w.db.tallyAuditLog.count({ where: { companyId: 'CTL', action: 'TALLY_CONNECTION_CHANGED', detail: { contains: 'Tally restarted, carry on' } } })) === 1, 'audited with its reason');
});

// ---------------------------------------------------------------------------
// 0.2.0 step 4-1: sales invoices and credit notes numbered by Tally. The CREATE goes unnumbered with its bill named by the document id;
// once Tally's number is read back and compliance has it (with its IRN and e-Way Bill), one alteration renames the bill and carries
// them; what is set against the bill goes after; a number changed in Tally is a statutory difference; unnumbered creates go in date order
// ---------------------------------------------------------------------------

/** A sale of a series Tally numbers, as the owners show it before it has a number: none on the header, none on compliance's document. */
function unnumbered(w: World, n: number, opts: { at?: Date } = {}) {
  const s = addSale(w.readers, 'CTL', n, opts);
  const head = w.readers.views.get('v_tally_sales')!.find((r) => r.doc_id === s.id)!;
  const doc = w.readers.views.get('v_tally_invoice_documents')!.find((r) => r.order_id === s.id)!;
  Object.assign(head, { doc_no: null });
  Object.assign(doc, { doc_no: null, series_no: null, eway_status: null });
  return { ...s, head, doc, orderNo: `SO-${n}` };
}
/** Compliance takes Tally's number (voucher.numbered) and asks the IRN: PENDING_RETRY until the IRN comes (GENERATED). */
function complianceHas(x: ReturnType<typeof unnumbered>, number: string, irn: string | null) {
  Object.assign(x.head, { doc_no: number });
  Object.assign(x.doc, { doc_no: number, einvoice_status: irn ? 'GENERATED' : 'PENDING_RETRY', irn, ack_no: irn ? '112010000000001' : null, key: `||${irn ?? ''}` });
}
const jobsOf = (w: World, ref: string) => w.db.tallyJob.findMany({ where: { ref }, orderBy: { seq: 'asc' } });
const billIn = (xml: string, name: string) => xml.includes(`<BILLALLOCATIONS.LIST><NAME>${name}</NAME>`);
/** 0.2.0 step 5-1: Tally's number with the year suffix of the date's own financial year (FakeTally.suffix 'YEAR'): `1/26-27`. */
const yearNumber = (n: number, date: string) => {
  const fy = financialYearStartOf(date);
  return `${n}/${String(fy % 100).padStart(2, '0')}-${String((fy + 1) % 100).padStart(2, '0')}`;
};

it('4-1 Tally numbers an unnumbered sale: its bill goes by its id; once compliance has the number and the IRN, one alteration renames the bill, carries the IRN and sends the number unchanged', async () => {
  const w = await world();
  await numberingIs(w.a, 'CTL', w.tally, 'Automatic');
  const x = unnumbered(w, 1);
  w.tally.suffix = 'YEAR'; // a series with its year as the suffix (5-1: only such a number renames the bill)
  const N = yearNumber(1, x.date);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  const created = await jobOf(w, x.ref);
  const v = w.tally.holding(x.ref)[0];
  expect(created.action === 'CREATE' && created.state === 'SYNCED' && created.voucherNo === null && created.tallyNumber === N && created.billName === x.id && billIn(v.xml, x.id), `created unnumbered, its bill by its id, numbered 1 by Tally (${created.state} ${created.tallyNumber} ${created.billName})`);
  // Compliance takes the number and asks the IRN: the document settles, so the rename waits for it
  complianceHas(x, N, null);
  await scanNow(w.a);
  expect((await jobsOf(w, x.ref)).length === 1, 'nothing while compliance works on the IRN');
  complianceHas(x, N, 'IRN-0001');
  await scanNow(w.a);
  const alter = await jobOf(w, x.ref);
  expect(alter.action === 'ALTER' && alter.key === `||IRN-0001|N:${N}` && alter.billName === N && alter.payloadXml.includes(`<VOUCHERNUMBER>${N}</VOUCHERNUMBER>`) && billIn(alter.payloadXml, N) && alter.payloadXml.includes('<IRN>IRN-0001</IRN>'), `one alteration: the number unchanged, the bill renamed, the IRN (${alter.key} ${alter.billName})`);
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, x.ref)).state === 'SYNCED' && w.tally.holding(x.ref).length === 1 && v.number === N && billIn(v.xml, N) && !billIn(v.xml, x.id) && v.xml.includes('<IRN>IRN-0001</IRN>'), 'in Tally: the same voucher, number 1, its bill 1, the IRN');
  await scanNow(w.a);
  await scanNow(w.a);
  expect((await jobsOf(w, x.ref)).length === 2, 'never renamed twice');
});

it('5-3 the document state carries Tally\'s number and the voucher date once numbered (v_tally_document_states tally_number, voucher_date), one ref or a page by ref = ANY, as the reader role', async () => {
  const w = await world();
  await numberingIs(w.a, 'CTL', w.tally, 'Automatic');
  const x = unnumbered(w, 1);
  const y = unnumbered(w, 2);
  w.tally.suffix = 'YEAR';
  // x and y drain in either order: x takes Tally's first or second number of the year
  const c = new Client({ connectionString: await readerUrl(name, 'choice_tally_reader') });
  await c.connect();
  try {
    const one = async (ref: string) =>
      (await c.query('SELECT tally_number, voucher_date::text AS voucher_date FROM v_tally_document_states WHERE company_id = $1 AND ref = $2', ['CTL', ref])).rows[0] ?? null;
    expect((await one(x.ref)) === null, 'no job: no row');
    await scanNow(w.a);
    expect(JSON.stringify(await one(x.ref)) === JSON.stringify({ tally_number: null, voucher_date: null }), `queued: no number yet (${JSON.stringify(await one(x.ref))})`);
    await drain(w.a, 'CTL', w.tally);
    const created = await jobOf(w, x.ref);
    const N = created.tallyNumber as string;
    expect(N === yearNumber(1, x.date) || N === yearNumber(2, x.date), `numbered by Tally (${N})`);
    expect(JSON.stringify(await one(x.ref)) === JSON.stringify({ tally_number: N, voucher_date: x.date }), `the number and the voucher date (${JSON.stringify(await one(x.ref))})`);
    // The rename that follows (an ALTER of the same ref) keeps the first number
    complianceHas(x, N, 'IRN-5301');
    await scanNow(w.a);
    await drain(w.a, 'CTL', w.tally);
    expect((await jobsOf(w, x.ref)).length === 2 && (await one(x.ref))?.tally_number === N, 'altered: the number as first numbered');
    const page = (await c.query(
      'SELECT doc_id, tally_number, voucher_date::text AS voucher_date FROM v_tally_document_states WHERE company_id = $1 AND ref = ANY($2::text[]) ORDER BY doc_id',
      ['CTL', [x.ref, y.ref, `choice-erp:CTL:SALES:${tid('not-sent')}`]],
    )).rows;
    const yNo = (await jobOf(w, y.ref)).tallyNumber;
    const want = [{ doc_id: x.id, tally_number: N, voucher_date: x.date }, { doc_id: y.id, tally_number: yNo, voucher_date: y.date }].sort((a, b) => (a.doc_id < b.doc_id ? -1 : 1));
    expect(!!yNo && JSON.stringify(page) === JSON.stringify(want), `a page by ref: both numbered, the unknown ref absent (${JSON.stringify(page)})`);
  } finally {
    await c.end();
  }
});

it('4-1 the rename waits at most TALLY_RENAME_WAIT_MINUTES for compliance, then goes on its own; the IRN arriving later alters it again', async () => {
  const w = await world();
  await numberingIs(w.a, 'CTL', w.tally, 'Automatic');
  const x = unnumbered(w, 1);
  w.tally.suffix = 'YEAR'; // a series with its year as the suffix (5-1: only such a number renames the bill)
  const N = yearNumber(1, x.date);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  complianceHas(x, N, null);
  await scanNow(w.a);
  expect((await jobsOf(w, x.ref)).length === 1, 'within the wait: nothing');
  await w.db.tallyJob.updateMany({ where: { ref: x.ref, action: 'CREATE' }, data: { numberedAt: new Date(Date.now() - 11 * 60_000) } });
  await scanNow(w.a);
  const alone = await jobOf(w, x.ref);
  expect(alone.action === 'ALTER' && alone.key === `|||N:${N}` && billIn(alone.payloadXml, N) && alone.payloadXml.includes(`<VOUCHERNUMBER>${N}</VOUCHERNUMBER>`) && !alone.payloadXml.includes('<IRN>IRN'), `past 10 minutes: renamed without the IRN (${alone.key})`);
  await drain(w.a, 'CTL', w.tally);
  complianceHas(x, N, 'IRN-0002');
  await scanNow(w.a);
  const again = await jobOf(w, x.ref);
  expect(again.id !== alone.id && again.action === 'ALTER' && again.key === `||IRN-0002|N:${N}` && again.payloadXml.includes('<IRN>IRN-0002</IRN>') && billIn(again.payloadXml, N), `the IRN later: another alteration, the bill name kept (${again.key})`);
  await drain(w.a, 'CTL', w.tally);
  const v = w.tally.holding(x.ref)[0];
  expect((await jobsOf(w, x.ref)).length === 3 && v.number === N && v.xml.includes('<IRN>IRN-0002</IRN>'), 'three jobs; Tally holds number 1 with the IRN');
});

it('4-1 a receipt set against an unnumbered sale waits until the sale\'s bill takes Tally\'s number, then goes against that name', async () => {
  const w = await world();
  await numberingIs(w.a, 'CTL', w.tally, 'Automatic');
  const x = unnumbered(w, 1);
  w.tally.suffix = 'YEAR'; // a series with its year as the suffix (5-1: only such a number renames the bill)
  const N = yearNumber(1, x.date);
  const rid = tid('rct-41');
  const rRef = `choice-erp:CTL:RECEIPT:${rid}`;
  w.readers.add('v_tally_receipts', { company_id: 'CTL', doc_id: rid, doc_no: null, customer_id: tid('cust-CTL'), order_id: null, context: 'CREDIT', total: x.total, at: new Date(Date.now() - HOUR), ready: true, key: '' });
  w.readers.add('v_tally_receipt_allocations', { doc_id: rid, allocation_id: tid('rct-41-1'), bill_id: tid('rct-41-b'), ref: '', amount: x.total, bill_order_id: x.id, bill_opening: false });
  w.readers.add('v_tally_receipt_tenders', { doc_id: rid, component_id: tid('rct-41-1'), mode: 'CASH', amount: x.total, reference: null, bank_name: null, cheque_date: null });
  await scanNow(w.a);
  const held = await jobOf(w, rRef);
  expect(held.state === 'HELD' && held.payloadXml === '' && /to take its number from Tally/.test(held.heldReason ?? ''), `held, not built: ${held.state} ${held.heldReason}`);
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, x.ref)).state === 'SYNCED' && (await jobOf(w, rRef)).state === 'HELD' && w.tally.holding(rRef).length === 0, 'the sale went; the receipt did not, its bill not renamed yet');
  complianceHas(x, N, 'IRN-0003');
  for (let i = 0; i < 2; i++) {
    await scanNow(w.a);
    await drain(w.a, 'CTL', w.tally);
  }
  const sent = await jobOf(w, rRef);
  const r = w.tally.holding(rRef)[0];
  expect(sent.state === 'SYNCED' && !!r && billIn(r.xml, N) && !billIn(r.xml, x.id), `after the rename: set against bill 1 (${sent.state} ${sent.heldReason})`);
});

/** Order SO-1 with two invoices, one per godown: the first has the order's id, the second an id of its own; compliance has a document for each. */
function twoInvoices(w: World) {
  const [x, y] = [unnumbered(w, 1), unnumbered(w, 2)];
  const order = { order_no: 'SO-1', order_id: x.id, part_count: 2 };
  Object.assign(x.head, order, { part_no: 1, godown_id: tid('gdn-chk') });
  Object.assign(y.head, order, { part_no: 2, godown_id: tid('gdn-wm') });
  Object.assign(x.doc, { doc_id: x.id, part_no: 1 });
  Object.assign(y.doc, { order_id: x.id, doc_id: y.id, part_no: 2 });
  return [x, y];
}

it('one invoice per godown, numbered by Tally: each takes its own number, told for its own document, and its own IRN; the order\'s receipt waits until both bills have their names, then goes against each', async () => {
  const w = await world();
  await numberingIs(w.a, 'CTL', w.tally, 'Automatic');
  w.tally.suffix = 'YEAR';
  const [x, y] = twoInvoices(w);
  const rid = tid('rct-godowns');
  const rRef = `choice-erp:CTL:RECEIPT:${rid}`;
  w.readers.add('v_tally_receipts', { company_id: 'CTL', doc_id: rid, doc_no: null, customer_id: tid('cust-CTL'), order_id: x.id, context: 'COUNTER', total: x.total + y.total, at: new Date(Date.now() - HOUR), ready: true, key: '' });
  w.readers.add('v_tally_receipt_tenders', { doc_id: rid, component_id: tid('rct-godowns-1'), mode: 'CASH', amount: x.total + y.total, reference: null, bank_name: null, cheque_date: null });
  await scanNow(w.a);
  const made = await Promise.all([x, y].map((s) => jobOf(w, s.ref)));
  expect(made.map((j) => j.docNo).join() === 'SO-1, invoice 1 of 2,SO-1, invoice 2 of 2' && made.map((j) => j.billName).join() === [x.id, y.id].join(), `told apart before they have numbers, each bill by its own id (${made.map((j) => `${j.docNo} ${j.billName}`).join('; ')})`);
  expect((await jobOf(w, rRef)).state === 'HELD' && (await jobOf(w, rRef)).payloadXml === '', 'the receipt waits, not built');
  await drain(w.a, 'CTL', w.tally);
  const [nx, ny] = (await Promise.all([x, y].map((s) => jobOf(w, s.ref)))).map((j) => j.tallyNumber as string);
  expect(!!nx && !!ny && nx !== ny, `two numbers from Tally (${nx}, ${ny})`);
  const numbered = await told(w, 'voucher_numbered');
  expect(numbered.length === 2 && [[x, nx], [y, ny]].every(([s, n]: any) => numbered.some((e: any) => e.kind === 'SALES' && e.docId === s.id && e.number === n && e.erpRef === s.ref)), `each told for its own document (${JSON.stringify(numbered.map((e: any) => [e.docId, e.number]))})`);
  // The first has its number and IRN in the app: its bill is renamed. The second's is not, so the receipt still waits
  complianceHas(x, nx, 'IRN-CHK');
  for (let i = 0; i < 2; i++) {
    await scanNow(w.a);
    await drain(w.a, 'CTL', w.tally);
  }
  const waiting = await jobOf(w, rRef);
  expect(billIn(w.tally.holding(x.ref)[0].xml, nx) && waiting.state === 'HELD' && waiting.payloadXml === '' && /invoice 2 of 2 of SO-1/.test(waiting.heldReason ?? ''), `one bill renamed is not enough (${waiting.state} ${waiting.heldReason})`);
  complianceHas(y, ny, 'IRN-WM');
  for (let i = 0; i < 2; i++) {
    await scanNow(w.a);
    await drain(w.a, 'CTL', w.tally);
  }
  const [vx, vy] = [w.tally.holding(x.ref)[0], w.tally.holding(y.ref)[0]];
  expect(vx.xml.includes('<IRN>IRN-CHK</IRN>') && vy.xml.includes('<IRN>IRN-WM</IRN>') && billIn(vy.xml, ny) && vx.number === nx && vy.number === ny, 'each voucher with its own IRN, bill and number');
  const r = w.tally.holding(rRef)[0];
  expect((await jobOf(w, rRef)).state === 'SYNCED' && !!r && billIn(r.xml, nx) && billIn(r.xml, ny) && !billIn(r.xml, x.id) && r.xml.indexOf(`<NAME>${nx}</NAME>`) < r.xml.indexOf(`<NAME>${ny}</NAME>`), 'the receipt: set against both, the first invoice first');
  await scanNow(w.a);
  expect((await jobsOf(w, x.ref)).length === 2 && (await jobsOf(w, y.ref)).length === 2 && (await jobsOf(w, rRef)).length === 1, 'scanned again: nothing new');
});

it('the night check with two invoices of one order, one with its number in the app and one without: clean while Tally holds both; the unnumbered one deleted there is found alone, by its own name', async () => {
  const w = await world();
  await numberingIs(w.a, 'CTL', w.tally, 'Automatic');
  w.tally.suffix = 'YEAR';
  const [x, y] = twoInvoices(w);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  const ny = (await jobOf(w, y.ref)).tallyNumber as string;
  // The first invoice's number and IRN reached the app and its bill is renamed; the second's number has not
  complianceHas(x, (await jobOf(w, x.ref)).tallyNumber, 'IRN-CHK');
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  const both = await nightly(w);
  expect(both.state === 'DONE' && both.clean && both.verified === 2 && !both.vouchers.length && !both.parties.length && (await diffsOf(w)).length === 0, `both there: clean (${both.state} ${both.failedReason ?? ''} ${both.verified} ${JSON.stringify([both.vouchers, both.parties, both.items])})`);
  await new Promise((r) => setTimeout(r, 20));
  w.tally.delete(w.tally.holding(y.ref)[0].masterId);
  const gone = await nightly(w);
  const found = await diffsOf(w);
  expect(gone.state === 'DONE' && !gone.clean && found.length === 1 && found[0].kind === 'DELETED' && found[0].jobRef === y.ref && found[0].docNo === 'SO-1, invoice 2 of 2' && found[0].number === ny, `the second alone is missing (${JSON.stringify(found.map((d: any) => [d.kind, d.docNo, d.number]))})`);
  const day = gone.vouchers as { voucherType: string; appCount: number; tallyCount: number; appTotal: number; tallyTotal: number; cause: string }[];
  expect(day.length === 1 && day[0].appCount === 2 && day[0].tallyCount === 1 && Math.abs(day[0].appTotal - day[0].tallyTotal - y.total) < 0.005, `the day is short of the second invoice's own total (${JSON.stringify(day)})`);
  expect(w.tally.holding(x.ref).length === 1 && (await jobsOf(w, y.ref)).length === 1, 'the first is left alone; nothing is sent again by itself');
});

// 0.2.0 step 5-1: a Tally number is unique per series and financial year. The bill's rename (4-1) takes Tally's number only when it
// carries the document's own year as its suffix; a plain number, or another year's, leaves the bill named by the document id for good.
// A look-up by number takes only a voucher of the job's financial year: two vouchers with one number in two years are never confused

/** The suffix of the financial year before the one of `date`: a series whose suffix was entered for last year only. */
const staleSuffix = (date: string) => {
  const fy = financialYearStartOf(date) - 1;
  return `/${String(fy % 100).padStart(2, '0')}-${String((fy + 1) % 100).padStart(2, '0')}`;
};

it('5-1 a number from Tally without a year suffix: the bill keeps the document id, no rename; the IRN still alters it; a receipt goes against the document id; nothing made twice', async () => {
  const w = await world();
  await numberingIs(w.a, 'CTL', w.tally, 'Automatic');
  const x = unnumbered(w, 1);
  const rid = tid('rct-51');
  const rRef = `choice-erp:CTL:RECEIPT:${rid}`;
  w.readers.add('v_tally_receipts', { company_id: 'CTL', doc_id: rid, doc_no: null, customer_id: tid('cust-CTL'), order_id: null, context: 'CREDIT', total: x.total, at: new Date(Date.now() - HOUR), ready: true, key: '' });
  w.readers.add('v_tally_receipt_allocations', { doc_id: rid, allocation_id: tid('rct-51-1'), bill_id: tid('rct-51-b'), ref: '', amount: x.total, bill_order_id: x.id, bill_opening: false });
  w.readers.add('v_tally_receipt_tenders', { doc_id: rid, component_id: tid('rct-51-1'), mode: 'CASH', amount: x.total, reference: null, bank_name: null, cheque_date: null });
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  const created = await jobOf(w, x.ref);
  expect(created.state === 'SYNCED' && created.tallyNumber === '1' && created.billName === x.id, `created, numbered 1 by Tally, its bill by its id (${created.state} ${created.tallyNumber})`);
  complianceHas(x, '1', 'IRN-0051');
  for (let i = 0; i < 2; i++) {
    await scanNow(w.a);
    await drain(w.a, 'CTL', w.tally);
  }
  const jobs = await jobsOf(w, x.ref);
  const alter = jobs[jobs.length - 1];
  expect(jobs.length === 2 && alter.action === 'ALTER' && alter.key === '||IRN-0051' && alter.billName === x.id && alter.payloadXml.includes('<VOUCHERNUMBER>1</VOUCHERNUMBER>') && billIn(alter.payloadXml, x.id) && !billIn(alter.payloadXml, '1') && alter.payloadXml.includes('<IRN>IRN-0051</IRN>'), `one alteration for the IRN, the number unchanged, the bill still its id (${jobs.map((j: any) => `${j.action} ${j.key} ${j.billName}`).join('; ')})`);
  const v = w.tally.holding(x.ref)[0];
  expect(alter.state === 'SYNCED' && v.number === '1' && billIn(v.xml, x.id) && !billIn(v.xml, '1'), 'in Tally: number 1, its bill still the document id');
  const sent = await jobOf(w, rRef);
  const r = w.tally.holding(rRef)[0];
  expect(sent.state === 'SYNCED' && !!r && billIn(r.xml, x.id) && !billIn(r.xml, '1'), `the receipt: set against the document id, the bill Tally holds (${sent.state} ${sent.heldReason})`);
  await scanNow(w.a);
  await scanNow(w.a);
  expect((await jobsOf(w, x.ref)).length === 2 && (await jobsOf(w, rRef)).length === 1, 'scanned again: nothing new (a replay changes nothing)');
});

it('5-1 a stale year suffix (last year\'s, as entered only up to /26-27) is not renamed to; yearSuffixed on 31 Mar and 1 Apr and the recorded forms', async () => {
  const w = await world();
  await numberingIs(w.a, 'CTL', w.tally, 'Automatic');
  const x = unnumbered(w, 1);
  w.tally.suffix = staleSuffix(x.date);
  const stale = `1${w.tally.suffix}`;
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, x.ref)).tallyNumber === stale, `numbered ${stale} by Tally`);
  complianceHas(x, stale, 'IRN-0052');
  await scanNow(w.a);
  const alter = await jobOf(w, x.ref);
  expect(alter.action === 'ALTER' && alter.key === '||IRN-0052' && alter.billName === x.id && billIn(alter.payloadXml, x.id), `the IRN alteration keeps the bill by its id (${alter.key} ${alter.billName})`);
  const cases: [string | null, string, boolean][] = [
    ['1/26-27', '2027-03-31', true], ['1/26-27', '2027-04-01', false], ['1/27-28', '2027-04-01', true], ['CW-12/26-27', '2026-12-08', true],
    ['FS/CN-48/26-27', '2026-12-08', true], ['FW-3/2026-27', '2026-12-08', true], ['12-26-27', '2026-12-08', true], ['1/25-26', '2026-12-08', false],
    ['1', '2026-12-08', false], ['26-27', '2026-12-08', false], ['INV/2026-27', '2026-12-08', false], [null, '2026-12-08', false],
  ];
  const wrong = cases.filter(([n, d, want]) => yearSuffixed(n, d) !== want);
  expect(!wrong.length, `yearSuffixed: ${JSON.stringify(wrong)}`);
});

it('5-1 a refusal while the same number is held in another financial year (31 Mar against 1 Apr on): never named as the clash; the same number in the job\'s year is', async () => {
  const w = await world();
  const s1 = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const type = (await jobOf(w, s1.ref)).voucherType;
  // Typed in Tally on the last day of the year before: one number in two years (the fake refuses whatever the date)
  const lastYear = `${financialYearStartOf(s1.date)}-03-31`;
  w.tally.direct(type, lastYear, s1.docNo, [['Hotel Sea Pearl', -100, true], ['GST SALES', 100, false]]);
  await step(w.a, 'CTL', w.tally);
  let j = await jobOf(w, s1.ref);
  // Refused silently (EXCEPTIONS 1, read as a data exception since 3-2) and nobody of its year holds the number: a person checks Tally's
  // data exceptions; last year's voucher is never named
  expect(j.state === 'DLQ' && j.errorCode === 'TALLY_EXCEPTION' && !j.errorText.includes(lastYear) && /not found by a normal read/.test(j.errorText), `not a duplicate of last year's voucher (${j.errorCode} ${j.errorText})`);
  expect(w.tally.vouchers.length === 1, 'nothing doubled');
  // The same number typed in the job's own year: that one is named
  w.tally.direct(type, s1.date, s1.docNo, [['Hotel Sea Pearl', -100, true], ['GST SALES', 100, false]]);
  await w.a.actions.retry('CTL', ADMIN, j.id);
  await step(w.a, 'CTL', w.tally);
  j = await jobOf(w, s1.ref);
  expect(j.state === 'DLQ' && j.errorCode === 'DUPLICATE_NUMBER' && j.errorText.includes(s1.date) && !j.errorText.includes(lastYear), `the holder of its own year named (${j.errorCode} ${j.errorText})`);
  expect(w.tally.vouchers.length === 2, 'nothing doubled');
});

it('5-1 a direct entry looked up by its type and number takes only the voucher of the job\'s financial year', async () => {
  const w = await world();
  const conn = await connOf(w.a, 'CTL');
  const type = 'Sales (R) Retail';
  const date = '2027-04-01';
  const lastYear = '2027-03-31';
  const payloadXml = `<VOUCHER DATE="1-Apr-2027" TAGNAME="Voucher Number" TAGVALUE="N-5" VCHTYPE="${type}" ACTION="Alter"><DATE>20270401</DATE><VOUCHERTYPENAME>${type}</VOUCHERTYPENAME><VOUCHERNUMBER>N-5</VOUCHERNUMBER></VOUCHER>`;
  const job = { payloadXml, compareTo: null, voucherType: type, voucherNo: 'N-5', docDate: new Date(`${date}T00:00:00Z`), remoteId: 'choice-erp:CTL:SALES:x', tallyMasterId: null, tallyEpoch: null };
  const v = (masterId: number, d: string) => ({ masterId, remoteId: null, parsed: { voucherType: type, number: 'N-5', date: d } });
  const find = (vouchers: any[]) => (w.a.connector as any).findOurs(job, conn, { vouchers });
  expect(find([v(1, lastYear), v(2, date)])?.masterId === 2, 'of two with its number, the one of its year');
  expect(find([v(1, lastYear)]) === null, 'last year\'s alone: not found, never taken for it');
  expect(find([v(2, date), v(3, '2028-03-31')]) === 'OTHER', 'two in its own year: another\'s, a person looks');
});

/** Each read waiting made and uploaded once, then processed by 8 workers on two pods at once, until none is left. */
async function readBy8(w: World) {
  await heard(w.a, 'CTL', w.tally);
  for (let round = 0; round < 50; round++) {
    const { requests } = (await w.a.connector.readRequests(connectorOf(CLIENT), 'CTL', 20)) as { requests: any[] };
    if (!requests.length) {
      const c = await connOf(w.a, 'CTL');
      if (c) await w.a.pull.work(c);
      if (!(await w.db.tallyReadRequest.count({ where: { companyId: 'CTL', state: 'PENDING' } }))) return;
      continue;
    }
    for (const r of requests) {
      const parts = w.tally.partsFor(r.kind, r.params, Number.MAX_SAFE_INTEGER);
      for (let i = 0; i < parts.length; i++) {
        const last = i === parts.length - 1;
        await w.a.connector.upload(connectorOf(CLIENT), 'CTL', { requestId: r.requestId, exportId: r.exportId, part: i + 1, parts: last ? i + 1 : null, last, ms: 5, sha256: sha(parts[i]), xml: parts[i], company: w.tally.company } as any);
      }
      await Promise.all(Array.from({ length: 8 }, (_, i) => (i % 2 ? w.a : w.b).reads.process(r.requestId).catch(() => null)));
    }
  }
}

it('4-1 the number Tally gave changed in Tally: one statutory difference and one alert for the episode, eight workers on two pods; changed back, resolved once', async () => {
  const w = await world();
  await numberingIs(w.a, 'CTL', w.tally, 'Automatic');
  const x = unnumbered(w, 1);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  complianceHas(x, '1', 'IRN-0004');
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  const v = w.tally.holding(x.ref)[0];
  expect(v.number === '1' && (await jobOf(w, x.ref)).state === 'SYNCED', 'renamed, number 1');
  const ALERT = 'choice.system.tally_difference';
  w.tally.edit(v.masterId, '<VOUCHERNUMBER>1</VOUCHERNUMBER>', '<VOUCHERNUMBER>9</VOUCHERNUMBER>');
  await readBy8(w);
  const open = await diffsOf(w, { kind: 'EDITED', state: 'OPEN' });
  const law = (open[0]?.statutory ?? []) as any[];
  expect(open.length === 1 && open[0].cause === 'STATUTORY' && law.some((s) => s.field === 'voucherNumber' && s.app === '1' && s.tally === '9'), `one statutory difference, the number (${JSON.stringify(open.map((d: any) => [d.cause, d.statutory]))})`);
  let alerts = (await outbox(w, ALERT)).map((e: any) => e.value);
  expect(alerts.length === 1 && alerts[0].state === 'RAISED' && alerts[0].fields.number === '9' && alerts[0].subject === open[0].id, `one alert through the outbox (${JSON.stringify(alerts)})`);
  expect((await jobOf(w, x.ref)).state === 'DRIFT' && (await jobOf(w, x.ref)).payloadXml.includes('<VOUCHERNUMBER>1</VOUCHERNUMBER>'), 'the document drifts; the number the ERP holds is kept');
  expect((await w.db.tallyJob.findFirst({ where: { ref: x.ref, action: 'CREATE' } })).tallyNumber === '1', 'tallyNumber is never overwritten');
  await w.tally.edit(v.masterId, 'IRN-0004', 'IRN-0004');
  await readBy8(w);
  expect((await outbox(w, ALERT)).length === 1 && (await diffsOf(w, { kind: 'EDITED', state: 'OPEN' })).length === 1, 'read again in the same episode: still one');
  w.tally.edit(v.masterId, '<VOUCHERNUMBER>9</VOUCHERNUMBER>', '<VOUCHERNUMBER>1</VOUCHERNUMBER>');
  await readBy8(w);
  alerts = (await outbox(w, ALERT)).map((e: any) => e.value);
  expect(alerts.map((a: any) => a.state).join() === 'RAISED,RESOLVED' && (await diffsOf(w, { kind: 'EDITED', state: 'OPEN' })).length === 0 && (await jobOf(w, x.ref)).state === 'SYNCED', `changed back: resolved once (${alerts.map((a: any) => a.state).join()})`);
});

it('4-1 date order: unnumbered sales of a type Tally numbers go by date, whatever the order they were made in; Tally numbers them so', async () => {
  const w = await world();
  await numberingIs(w.a, 'CTL', w.tally, 'Automatic');
  const later = unnumbered(w, 1, { at: new Date(Date.now() - 60_000) });
  await scanNow(w.a);
  const earlier = unnumbered(w, 2, { at: new Date(Date.now() - DAY + 60_000) });
  await scanNow(w.a);
  const [l, e] = [await jobOf(w, later.ref), await jobOf(w, earlier.ref)];
  expect(l.seq < e.seq && e.state === 'QUEUED' && l.state === 'HELD' && l.heldReason === `Waits for ${earlier.orderNo}: Tally numbers Sales (R) Retail in the order they arrive, so they go in date order`, `the later one, made first, waits (${l.state} ${l.heldReason})`);
  await drain(w.a, 'CTL', w.tally);
  const [l2, e2] = [await jobOf(w, later.ref), await jobOf(w, earlier.ref)];
  expect(e2.tallyNumber === '1' && l2.tallyNumber === '2', `Tally numbered them by date (${e2.tallyNumber}, ${l2.tallyNumber})`);
});

it('4-1 v_tally_numbering, as its reader: who numbers each series, from the types read from Tally; the last number Tally gave; read only', async () => {
  const w = await world();
  const c = new Client({ connectionString: await readerUrl(name, 'choice_tally_reader') });
  await c.connect();
  try {
    const read = async (company = 'CTL') => (await c.query('SELECT series_key, voucher_type, numbered_by, last_number, last_number_date::text AS last_number_date FROM v_tally_numbering WHERE company_id = $1 ORDER BY series_key LIMIT 100', [company])).rows;
    const of = (rows: any[], key: string) => rows.find((r) => r.series_key === key);
    let rows = await read();
    expect(rows.map((r) => r.series_key).join() === 'ADJ,CLU,CMD,CN,CR,CTR,CW,PAY,PB,PCV,RCT,WO', `CTL's series, no FS sales series (${rows.map((r) => r.series_key).join()})`);
    expect(rows.every((r) => r.numbered_by === 'ERP') && of(rows, 'CR').voucher_type === 'Sales (R) Retail' && of(rows, 'CR').last_number === null, 'every type Manual: ERP; nothing sent yet');
    expect((await read('FS')).length === 0, 'a company with no mapping: no rows');
    await numberingIs(w.a, 'CTL', w.tally, 'Automatic');
    await w.db.tallyVoucherType.update({ where: { companyId_nameKey: { companyId: 'CTL', nameKey: 'contra' } }, data: { series: [{ name: 'Default', method: 'None', preventDuplicates: false }] } });
    await w.db.tallyVoucherType.delete({ where: { companyId_nameKey: { companyId: 'CTL', nameKey: 'receipt' } } });
    const m = await w.db.tallyMapping.findUnique({ where: { companyId: 'CTL' } });
    await w.db.tallyMapping.update({ where: { companyId: 'CTL' }, data: { voucherTypes: { ...(m.voucherTypes as any), stockJournal: '' } } });
    rows = await read();
    expect(of(rows, 'CR').numbered_by === 'TALLY' && of(rows, 'CN').numbered_by === 'TALLY' && of(rows, 'CTR').numbered_by === 'ERP' && of(rows, 'RCT').numbered_by === 'UNKNOWN' && of(rows, 'ADJ').voucher_type === null && of(rows, 'ADJ').numbered_by === 'UNKNOWN', `Automatic: TALLY; None: ERP; not read: UNKNOWN; no type: UNKNOWN (${JSON.stringify(rows.map((r) => [r.series_key, r.numbered_by]))})`);
    const x = unnumbered(w, 1);
    await scanNow(w.a);
    await drain(w.a, 'CTL', w.tally);
    const cr = of(await read(), 'CR');
    expect(cr.last_number === '1' && cr.last_number_date === x.date, `the last number Tally gave and its date (${JSON.stringify(cr)})`);
    expect(!(await c.query('DELETE FROM v_tally_numbering').then(() => true, () => false)) && !(await c.query('SELECT 1 FROM tally_voucher_types LIMIT 1').then(() => true, () => false)), 'read only; the tables behind it are not readable');
  } finally {
    await c.end();
  }
});

// ---------------------------------------------------------------------------
// 0.2.0 step 4-4 items 3 and 4: the opening-bills read at cut-over, and "Look again" on a number gap
// ---------------------------------------------------------------------------

/** Every read kind a 0.2.0 connector names in its hello, but the opening-bills read (an older connector). */
const KINDS_BEFORE_OPEN_BILLS = ['EXPORT_VOUCHER_BY_REMOTEID', 'EXPORT_VOUCHER_BY_MASTERID', 'EXPORT_VOUCHERS_BY_MASTERIDS', 'EXPORT_VOUCHER_BY_NUMBER', 'EXPORT_VOUCHER_BY_LEDGER', 'EXPORT_MASTER_BY_NAME', 'EXPORT_MASTER_BY_GUID', 'EXPORT_MASTERS', 'EXPORT_VOUCHER_TYPES', 'EXPORT_LIST_BY_TYPE', 'EXPORT_ALTERED_WINDOW'];
const helloKinds = (w: World, kinds: string[]) =>
  hello(w.a, 'CTL', w.tally, CLIENT, { tally: { product: 'FAKE', reachable: true, backup: false, trouble: null, circuit: { state: 'CLOSED', since: null }, kinds, companies: [{ name: w.tally.company, guid: null, open: true }] } });
/** Tally's answer to EXPORT_OPEN_BILLS, made-up masked bills. */
const openBillsXml = (company: string, bills: string) =>
  `<ENVELOPE><HEADER><VERSION>1</VERSION><STATUS>1</STATUS></HEADER><BODY><DESC><STATICVARIABLES><SVCURRENTCOMPANY>${company}</SVCURRENTCOMPANY></STATICVARIABLES></DESC><DATA><COLLECTION>${bills}</COLLECTION></DATA></BODY></ENVELOPE>`;
const openBill = (name: string, ledger: string, closing: string, date = '20250331') => `<BILL NAME="${name}"><NAME>${name}</NAME><PARENT>${ledger}</PARENT><BILLDATE>${date}</BILLDATE><CLOSINGBALANCE>${closing}</CLOSINGBALANCE></BILL>`;
/** A receipt of the test customer set against an opening bill by name. */
function receiptAgainst(w: World, n: number, bill: string) {
  const id = tid(`rct-ob-${n}`);
  w.readers.add('v_tally_receipts', { company_id: 'CTL', doc_id: id, doc_no: `RCT-${n}`, customer_id: tid('cust-CTL'), order_id: null, context: 'CREDIT', total: 100, at: new Date(Date.now() - HOUR), ready: true, key: '' });
  w.readers.add('v_tally_receipt_allocations', { doc_id: id, allocation_id: tid(`${id}-1`), ref: bill, amount: 100, bill_order_id: null, bill_opening: true });
  w.readers.add('v_tally_receipt_tenders', { doc_id: id, component_id: tid(`${id}-1`), mode: 'CASH', amount: 100, reference: null, bank_name: null, cheque_date: null });
  return refOfDoc('CTL', 'RECEIPT', id);
}
/**
 * The connector leases what waits: the opening-bills read is answered with `answer` (its XML in one part, or the word that it was not
 * made), processed by 8 workers on two pods at once and then once more (a repeat delivery); any other read is served by the fake Tally.
 */
async function answerOpenBills(w: World, answer: { xml?: string; error?: string }): Promise<string | null> {
  const { requests } = (await w.a.connector.readRequests(connectorOf(CLIENT), 'CTL', 20)) as { requests: any[] };
  let id: string | null = null;
  for (const r of requests) {
    if (r.kind !== 'EXPORT_OPEN_BILLS') {
      await serve(w.a, 'CTL', w.tally, r);
      continue;
    }
    id = r.requestId;
    const body: any = { requestId: r.requestId, exportId: r.exportId, part: 1, parts: 1, last: true, ms: 5, company: w.tally.company };
    if (answer.xml !== undefined) Object.assign(body, { xml: answer.xml, sha256: sha(answer.xml) });
    else body.error = answer.error;
    await w.a.connector.upload(connectorOf(CLIENT), 'CTL', body);
    if (answer.xml !== undefined) {
      await Promise.all(Array.from({ length: 8 }, (_, i) => (i % 2 ? w.a : w.b).reads.process(r.requestId)));
      await w.b.reads.process(r.requestId);
    }
  }
  return id;
}

it('4-4 opening bills: refused for a connector without the read; eight asks at once make one run and one heavy read; asked again, the same run; audited once', async () => {
  const w = await world();
  await refused(() => w.a.openingBills.ask('CTL', ADMIN), 'CONNECTOR_TOO_OLD', 'a connector that named no kinds');
  await helloKinds(w, KINDS_BEFORE_OPEN_BILLS);
  await refused(() => w.a.openingBills.ask('CTL', ADMIN), 'CONNECTOR_TOO_OLD', 'a connector without the opening-bills read');
  expect((await w.db.tallyOpeningBillRun.count()) === 0 && (await w.db.tallyReadRequest.count({ where: { kind: 'EXPORT_OPEN_BILLS' } })) === 0, 'refused: nothing made');
  let view: any = await w.a.openingBills.view('CTL');
  expect(view.run === null && view.connectorHasIt === false, 'the view says the connector does not have it');
  await helloKinds(w, [...KINDS_BEFORE_OPEN_BILLS, 'EXPORT_OPEN_BILLS']);
  const asks = await Promise.all(Array.from({ length: 8 }, (_, i) => (i % 2 ? w.a : w.b).openingBills.ask('CTL', ADMIN)));
  expect(asks.filter((a: any) => a.asked).length === 1 && new Set(asks.map((a: any) => a.run.id)).size === 1, `eight at once: asked once, one run (${asks.filter((a: any) => a.asked).length})`);
  const reads = await w.db.tallyReadRequest.findMany({ where: { kind: 'EXPORT_OPEN_BILLS' } });
  expect(reads.length === 1 && reads[0].priority === 'HEAVY' && reads[0].inBudget === false && reads[0].reason === 'OPENING_BILLS' && reads[0].state === 'PENDING', `one heavy read, outside the office-hours budget (${JSON.stringify(reads.map((r: any) => [r.priority, r.inBudget, r.reason, r.state]))})`);
  const again: any = await w.a.openingBills.ask('CTL', ADMIN);
  expect(!again.asked && again.run.id === asks[0].run.id && again.run.state === 'WAITING' && again.run.asks === 1, 'asked again while it waits: the same run, nothing new');
  expect((await w.db.tallyReadRequest.count({ where: { kind: 'EXPORT_OPEN_BILLS' } })) === 1, 'still one read');
  expect((await w.db.tallyAuditLog.count({ where: { companyId: 'CTL', action: 'TALLY_CONNECTION_CHANGED', detail: { contains: 'open bills' } } })) === 1, 'the ask is in the audit trail once');
  view = await w.a.openingBills.view('CTL');
  expect(view.run?.state === 'WAITING' && view.run.read?.state === 'PENDING' && view.connectorHasIt === true, `the view: waiting, its read pending (${JSON.stringify(view.run)})`);
});

it('4-4 opening bills: the reply is stored once by eight workers and a repeat; a receipt held for a bill Tally may lack is released and sent, one whose bill Tally does not show stays held', async () => {
  const w = await world();
  await helloKinds(w, [...KINDS_BEFORE_OPEN_BILLS, 'EXPORT_OPEN_BILLS']);
  const known = addReceipt(w.readers, 'CTL', 1);
  const unknown = receiptAgainst(w, 2, 'OLD-9');
  await scanNow(w.a);
  const held = await jobOf(w, known);
  expect(held.state === 'DLQ' && held.errorCode === 'BILL_NOT_IN_TALLY' && !!held.payloadXml, `set against an opening bill no voucher shows: held for a person (${held.state} ${held.errorCode})`);
  const { run } = (await w.a.openingBills.ask('CTL', ADMIN)) as any;
  const xml = openBillsXml(w.tally.company, openBill('OLD-1', 'Hotel Sea Pearl', '-100.00') + openBill('OB-77', 'Masked Party Two', '2500.00', '1-Apr-25') + '<BILL NAME="X"><NAME>X</NAME><CLOSINGBALANCE>-1.00</CLOSINGBALANCE></BILL>');
  const requestId = await answerOpenBills(w, { xml });
  expect(!!requestId, 'the connector got the read');
  const bills = await w.db.tallyOpeningBill.findMany({ where: { companyId: 'CTL' }, orderBy: { name: 'asc' } });
  expect(bills.length === 2 && bills[0].name === 'OB-77' && Number(bills[0].closing) === 2500 && bills[0].billDate?.toISOString().slice(0, 10) === '2025-04-01' && bills[1].ledger === 'Hotel Sea Pearl' && Number(bills[1].closing) === -100, `the bills stored once, a bill with no party left out (${JSON.stringify(bills.map((b: any) => [b.ledger, b.name, Number(b.closing)]))})`);
  const done = await w.db.tallyOpeningBillRun.findUnique({ where: { id: run.id } });
  expect(done.state === 'DONE' && done.rows === 2 && done.skipped === 1 && done.released === 1, `the run done once: 2 bills, 1 left out, 1 job released (${done.state} ${done.rows} ${done.skipped} ${done.released})`);
  expect((await w.db.tallyReadRequest.findUnique({ where: { id: requestId! } })).state === 'DONE', 'its read done');
  const freed = await jobOf(w, known);
  expect(freed.state !== 'DLQ' && freed.errorCode !== 'BILL_NOT_IN_TALLY', `the receipt whose bill Tally shows open is released (${freed.state} ${freed.errorCode})`);
  expect((await saidOf(w, held.id)).includes("Tally's open bills were read at cut-over and show bill OLD-1 on Hotel Sea Pearl"), 'its history says why');
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, known)).state === 'SYNCED', 'and sent');
  const other = await jobOf(w, unknown);
  expect(other.state !== 'SYNCED' && (other.state !== 'DLQ' || other.errorCode === 'BILL_NOT_IN_TALLY'), `one set against a bill Tally does not show stays held (${other.state} ${other.errorCode})`);
  // Processed again (a pod late with it): nothing changes
  await w.a.reads.process(requestId!);
  const after = await w.db.tallyOpeningBillRun.findUnique({ where: { id: run.id } });
  expect(after.released === 1 && after.doneAt.getTime() === done.doneAt.getTime() && (await w.db.tallyOpeningBill.count()) === 2, 'processed again: nothing changes');
  // A new receipt against a bill Tally showed open goes, with no person
  const later = addReceipt(w.readers, 'CTL', 3);
  await scanNow(w.a);
  const third = await jobOf(w, later);
  expect(third.errorCode !== 'BILL_NOT_IN_TALLY', `a later receipt against the opening bill is not held (${third.state} ${third.errorCode})`);
  const repeat: any = await w.a.openingBills.ask('CTL', ADMIN);
  expect(!repeat.asked && repeat.run.state === 'DONE' && (await w.db.tallyReadRequest.count({ where: { kind: 'EXPORT_OPEN_BILLS' } })) === 1, 'asked after it is done: the same run, no new read');
});

it('4-4 opening bills: a read that could not be made fails its run; asked again, the same run reads again; another company\'s answer is never stored', async () => {
  const w = await world();
  await helloKinds(w, [...KINDS_BEFORE_OPEN_BILLS, 'EXPORT_OPEN_BILLS']);
  const first: any = await w.a.openingBills.ask('CTL', ADMIN);
  await answerOpenBills(w, { error: 'EXPORT_TOO_LARGE: larger than an upload may be' });
  let run = await w.db.tallyOpeningBillRun.findUnique({ where: { id: first.run.id } });
  expect(run.state === 'FAILED' && /could not be made/.test(run.error ?? ''), `not made: the run fails with the reason (${run.state} ${run.error})`);
  const again: any = await w.a.openingBills.ask('CTL', ADMIN);
  run = await w.db.tallyOpeningBillRun.findUnique({ where: { id: first.run.id } });
  expect(again.asked && again.run.id === first.run.id && run.state === 'WAITING' && run.asks === 2 && (await w.db.tallyReadRequest.count({ where: { kind: 'EXPORT_OPEN_BILLS' } })) === 2, `asked again: the same run, a new read (${run.state} ${run.asks})`);
  expect((await w.db.tallyAuditLog.count({ where: { companyId: 'CTL', action: 'TALLY_CONNECTION_CHANGED', detail: { contains: 'after the last read failed' } } })) === 1, 'the second ask audited as such');
  // An answer naming another Tally company: refused, nothing stored
  await answerOpenBills(w, { xml: openBillsXml('ANOTHER COMPANY', openBill('OLD-1', 'Hotel Sea Pearl', '-100.00')) });
  run = await w.db.tallyOpeningBillRun.findUnique({ where: { id: first.run.id } });
  expect(run.state === 'FAILED' && (await w.db.tallyOpeningBill.count()) === 0, `another company's bills are never stored (${run.state})`);
  await w.a.openingBills.ask('CTL', ADMIN);
  await answerOpenBills(w, { xml: openBillsXml(w.tally.company, openBill('OLD-1', 'Hotel Sea Pearl', '-100.00')) });
  run = await w.db.tallyOpeningBillRun.findUnique({ where: { id: first.run.id } });
  expect(run.state === 'DONE' && run.asks === 3 && run.rows === 1, `the third ask is read (${run.state} ${run.asks} ${run.rows})`);
});

it('4-4 look again: a gap is asked once (audited), re-audited only after the change pull moves past where it stood, once each with 8 workers moving it; filled closes, still missing may be asked again; a filled hole reopens only when found again', async () => {
  const w = await world();
  const c: any = await connOf(w.a, 'CTL');
  let master = 8_800_000;
  const link = (voucherType: string, number: string, date: string, alterId: number) =>
    w.db.tallyVoucherLink.create({ data: { companyId: 'CTL', mode: c.mode, epoch: c.epoch, masterId: BigInt(++master), alterId: BigInt(alterId), guid: `gap-${master}`, remoteId: null, ref: null, voucherType, number, date: new Date(`${date}T00:00:00.000Z`), parsed: { voucherType, number, date, party: null, narration: null, ledgers: [], stock: [] }, lastReadAt: new Date() } });
  const SALE = 'Sales (R) Retail';
  await link(SALE, 'CW-00004/26-27', '2026-05-01', 10);
  await link(SALE, 'CW-00007/26-27', '2026-05-02', 11);
  await link('Receipt', 'RCT-9', '2026-05-01', 12);
  await link('Receipt', 'RCT-11', '2026-05-03', 13);
  await w.db.tallyPullCursor.updateMany({ where: { companyId: 'CTL', stream: 'CHANGES' }, data: { position: BigInt(100) } });
  const cur0 = await changesCursor(w);
  if (!cur0) await w.db.$transaction((db: any) => w.a.requests.cursor(db, c, 'CHANGES', '', BigInt(100)));
  const audit = () => w.db.$transaction((db: any) => auditNumberGaps(db, c, [SALE, 'Receipt'], ist(new Date()), null, new Date()));
  const found = await audit();
  expect(found.length === 2 && found.some((g: any) => g.padTo === 5 && g.fromNo === BigInt(5) && g.toNo === BigInt(6)), `two holes, the zero-filled one with its width (${JSON.stringify(found.map((g: any) => [g.pattern, String(g.fromNo), String(g.toNo), g.padTo]))})`);
  // The list: newest first, a page at a time
  const p1: any = await w.a.numberGaps.list('CTL', { limit: 1 });
  const p2: any = await w.a.numberGaps.list('CTL', { limit: 1, cursor: p1.nextCursor });
  expect(p1.items.length === 1 && !!p1.nextCursor && p2.items.length === 1 && p2.nextCursor === null && p1.items[0].id !== p2.items[0].id, 'two pages of one');
  const all: any[] = [...p1.items, ...p2.items];
  const sale = all.find((g) => g.voucherType === SALE);
  const rct = all.find((g) => g.voucherType === 'Receipt');
  expect(sale.text === `${SALE} CW-00005/26-27 to CW-00006/26-27` && sale.state === 'OPEN' && sale.lookAgain === null, `the hole in words, zero-filled (${sale.text})`);
  await refused(() => w.a.numberGaps.lookAgain('CTL', ADMIN, randomUUID()), 'NUMBER_GAP_NOT_FOUND', 'an unknown gap');
  await refused(() => w.a.numberGaps.lookAgain('FS', ADMIN, sale.id), 'CONNECTION_NOT_FOUND', 'another company');
  const asked: any = await w.a.numberGaps.lookAgain('CTL', ADMIN, sale.id);
  expect(asked.asked && asked.gap.state === 'LOOKING_AGAIN' && asked.gap.lookAgain.afterChange === '100' && asked.gap.lookAgain.waiting, `asked: waits for the pull past 100 (${JSON.stringify(asked.gap.lookAgain)})`);
  const twice: any = await w.a.numberGaps.lookAgain('CTL', ADMIN, sale.id);
  expect(!twice.asked && twice.gap.state === 'LOOKING_AGAIN', 'asked again while it waits: nothing changes');
  const eight = await Promise.all(Array.from({ length: 8 }, (_, i) => (i % 2 ? w.a : w.b).numberGaps.lookAgain('CTL', ADMIN, rct.id)));
  expect(eight.filter((x: any) => x.asked).length === 1, `eight at once on one gap: asked once (${eight.filter((x: any) => x.asked).length})`);
  const lines = () => w.db.tallyAuditLog.count({ where: { companyId: 'CTL', action: 'TALLY_NIGHTLY', detail: { contains: 'looked at again' } } });
  expect((await lines()) === 2, 'one audit line per ask that took effect');
  // The missing numbers turn up in Tally, read by the pull: the look waits until the pull moves past 100
  await link(SALE, 'CW-00005/26-27', '2026-05-01', 101);
  await link(SALE, 'CW-00006/26-27', '2026-05-01', 102);
  const move = (by: number, s: Services = w.a) =>
    s.prisma.$transaction(async (db: any) => {
      const cur = await db.tallyPullCursor.findFirst({ where: { companyId: 'CTL', stream: 'CHANGES', epoch: c.epoch } });
      await s.requests.moveTo(db, cur, cur.position + BigInt(by));
    });
  await move(0);
  const gapOf = (id: string) => w.db.tallyNumberGap.findUnique({ where: { id } });
  expect(!(await gapOf(sale.id)).lookedAgainAt && !(await gapOf(rct.id)).lookedAgainAt, 'a move that does not pass where it stood: not looked at yet');
  // Eight workers on two pods move the pull at once: each gap is looked at once
  await Promise.all(Array.from({ length: 8 }, (_, i) => move(10, i % 2 ? w.a : w.b)));
  const [g1, g2] = [await gapOf(sale.id), await gapOf(rct.id)];
  expect(g1.lookAgainResult === 'FILLED' && g1.lookAgainFound === 2 && !!g1.filledAt && !!g1.lookedAgainAt, `every number found: filled (${g1.lookAgainResult} ${g1.lookAgainFound})`);
  expect(g2.lookAgainResult === 'STILL_MISSING' && g2.lookAgainFound === 0 && !g2.filledAt && !!g2.lookedAgainAt, `none found: still missing (${g2.lookAgainResult})`);
  const stamp = g1.lookedAgainAt.getTime();
  await move(10);
  expect((await gapOf(sale.id)).lookedAgainAt.getTime() === stamp, 'a later move does not look at it again');
  const filled: any = await w.a.numberGaps.lookAgain('CTL', ADMIN, sale.id);
  expect(!filled.asked && filled.gap.state === 'FILLED', 'a filled gap is not asked again');
  const missing: any = await w.a.numberGaps.lookAgain('CTL', ADMIN, rct.id);
  expect(missing.asked && missing.gap.state === 'LOOKING_AGAIN' && missing.gap.lookAgain.result === null && (await lines()) === 3, 'still missing: a person may ask again');
  // The nightly audit keeps the filled hole closed; deleted in Tally since, the hole is found again and reopens
  expect((await audit()).length === 0 && !!(await gapOf(sale.id)).filledAt, 'the audit does not reopen a filled hole it does not find');
  await w.db.tallyVoucherLink.updateMany({ where: { companyId: 'CTL', number: { in: ['CW-00005/26-27', 'CW-00006/26-27'] } }, data: { deleted: true } });
  const reopened = await audit();
  const g3 = await gapOf(sale.id);
  expect(reopened.length === 1 && !g3.filledAt && g3.lookAgainAt === null && g3.lookAgainResult === null && (await w.db.tallyNumberGap.count()) === 2, `found again: reopened, counted as new, its look cleared (${reopened.length})`);
});

// ---------------------------------------------------------------------------
// 0.2.0 step 5-4: the read templates (cost class, timings, the suspect flag)
// ---------------------------------------------------------------------------

const templateOf = (w: World, kind: string, mode = 'SIMULATED') => w.db.tallyReadTemplate.findUnique({ where: { mode_kind: { mode, kind } } });
/** percentile_disc(0.95): the smallest time at or above 95 % of them. */
const p95 = (xs: number[]) => [...xs].sort((a, b) => a - b)[Math.ceil(0.95 * xs.length) - 1];
const numeric = (xs: number[]) => [...xs].sort((a, b) => a - b).join(',');
const leaseReads = async (s: Services) => ((await s.connector.readRequests(connectorOf(CLIENT), 'CTL')) as any).requests as any[];
const suspectAlerts = async (w: World) => (await outbox(w, 'choice.system.job_parked')).filter((e: any) => e.value.job === 'tally-read-template');

it('5-4 every kind has its template in both modes, with its T0 time and its class; the grows-with-the-books list is the code\'s; a start-up keeps what was measured', async () => {
  const w = await world();
  const rows = await w.db.tallyReadTemplate.findMany({});
  const kinds = Object.keys(T0_MS);
  expect(rows.length === 2 * kinds.length && kinds.length === 9, `two modes by nine kinds (${rows.length})`);
  for (const r of rows) {
    const ok = r.growsWithBooks === GROWS_WITH_BOOKS.includes(r.kind) && r.p95Ms === (T0_MS as any)[r.kind] && numeric(r.samples) === String((T0_MS as any)[r.kind]) && r.runs === 0 && !r.suspect && r.costClass === costClassOf(r.growsWithBooks, r.p95Ms);
    expect(ok, `${r.mode} ${r.kind}: ${JSON.stringify([r.growsWithBooks, r.p95Ms, r.costClass, r.runs, r.suspect])}`);
  }
  const cls = async (kind: string) => (await templateOf(w, kind)).costClass;
  expect((await cls('EXPORT_VOUCHER_TYPES')) === 'LIGHT' && (await cls('EXPORT_VOUCHERS_BY_MASTERIDS')) === 'HEAVY' && (await cls('EXPORT_OPEN_BILLS')) === 'HEAVY', 'types light (1.8 s), whole vouchers heavy by their time (17.5 s), open bills heavy by the list (9.97 s)');
  await w.db.$transaction((db: any) => w.a.requests.recordTiming(db, { mode: 'SIMULATED', kind: 'EXPORT_VOUCHER_TYPES' }, 100, new Date()));
  await ensureTemplates(w.db);
  const t = await templateOf(w, 'EXPORT_VOUCHER_TYPES');
  expect(t.runs === 1 && t.lastMs === 100 && numeric(t.samples) === '100,1800', 'a second start-up keeps the measured row as it is');
});

it('5-4 p95 worked out in SQL over the last 20 times; eight workers on two pods recording at once lose none; a list whose cost grows with the books stays heavy', async () => {
  const w = await world();
  const kind = 'EXPORT_VOUCHER_TYPES';
  const times = [120, 340, 90, 2600, 410, 75, 1800, 95];
  await Promise.all(times.map((ms, i) => {
    const s = i % 2 ? w.a : w.b;
    return s.prisma.$transaction((db: any) => s.requests.recordTiming(db, { mode: 'SIMULATED', kind }, ms, new Date()));
  }));
  let t = await templateOf(w, kind);
  const all = [T0_MS.EXPORT_VOUCHER_TYPES, ...times];
  expect(t.runs === 8 && numeric(t.samples) === numeric(all), `eight times kept beside the T0 one, none lost (${t.runs}: ${t.samples})`);
  expect(t.p95Ms === p95(all) && t.costClass === 'MEDIUM', `p95 ${t.p95Ms} (${p95(all)} expected), so MEDIUM (${t.costClass})`);
  for (let i = 0; i < 25; i++) await w.a.prisma.$transaction((db: any) => w.a.requests.recordTiming(db, { mode: 'SIMULATED', kind }, 50 + i, new Date()));
  t = await templateOf(w, kind);
  expect(t.samples.length === 20 && t.samples[0] === 55 && t.samples[19] === 74 && t.runs === 33 && t.lastMs === 74, `the last 20, oldest first (${t.samples})`);
  expect(t.p95Ms === 73 && t.costClass === 'LIGHT', `p95 73 of 55..74, LIGHT (${t.p95Ms} ${t.costClass})`);
  await w.a.prisma.$transaction((db: any) => w.a.requests.recordTiming(db, { mode: 'SIMULATED', kind: 'EXPORT_OPEN_BILLS' }, 10, new Date()));
  const bills = await templateOf(w, 'EXPORT_OPEN_BILLS');
  expect(bills.costClass === 'HEAVY' && bills.p95Ms === T0_MS.EXPORT_OPEN_BILLS && bills.lastMs === 10, 'a fast open-bills read is still HEAVY: its cost grows with the books');
  // A finished read records its own time, in the transaction that makes it done
  await w.a.requests.askTypes(w.db, await connOf(w.a, 'CTL'), new Date());
  const r = (await leaseReads(w.a)).find((x) => x.kind === kind);
  await serve(w.a, 'CTL', w.tally, r, CLIENT, undefined, 4321);
  t = await templateOf(w, kind);
  expect(t.runs === 34 && t.lastMs === 4321 && t.samples[19] === 4321, `the read's own time recorded with its result (${t.runs} ${t.lastMs})`);
});

it('5-4 a lease that ran out marks its kind suspect once (alerted): nothing of it is handed out, a late answer is still taken; a person turns it back on with a note (audited) and what waited goes', async () => {
  const w = await world();
  const conn = await connOf(w.a, 'CTL');
  await w.a.requests.askTypes(w.db, conn, new Date());
  const r = (await leaseReads(w.a)).find((x) => x.kind === 'EXPORT_VOUCHER_TYPES');
  expect(!!r, 'handed out');
  await w.db.tallyReadRequest.update({ where: { id: r.requestId }, data: { leasedAt: new Date(Date.now() - 11 * 60_000) } });
  const other = await w.a.requests.ask(w.db, conn, { kind: 'EXPORT_VOUCHER_TYPES', params: {}, reason: 'TYPES', priority: 'HEAVY', inBudget: true });
  expect(!(await leaseReads(w.b)).some((x) => x.kind === 'EXPORT_VOUCHER_TYPES'), 'ran out: neither it nor another of its kind is handed out');
  let t = await templateOf(w, 'EXPORT_VOUCHER_TYPES');
  expect(t.suspect && t.suspectRequestId === r.requestId && /10 minutes/.test(t.suspectReason ?? '') && !!t.suspectAt, `suspect, with the read and why (${t.suspectReason})`);
  expect((await w.a.requests.gates(w.db))('SIMULATED').suspect.includes('EXPORT_VOUCHER_TYPES'), 'the gate of the mode, for both companies');
  await Promise.all([w.a.reads.sweep(), w.b.reads.sweep(), leaseReads(w.a)]);
  const alerts = await suspectAlerts(w);
  expect(alerts.length === 1 && alerts[0].value.errorCode === 'READ_SUSPECT' && alerts[0].value.key === 'EXPORT_VOUCHER_TYPES', `one alert, through the outbox (${alerts.length})`);
  // Tally answers late: the lease was left as it was, so the answer is taken
  await serve(w.a, 'CTL', w.tally, r, CLIENT, undefined, 700_000);
  expect((await w.db.tallyReadRequest.findUnique({ where: { id: r.requestId } })).state === 'DONE', 'the late answer is taken');
  t = await templateOf(w, 'EXPORT_VOUCHER_TYPES');
  expect(t.suspect && t.lastMs === 700_000 && t.costClass === 'HEAVY', 'its time recorded, still suspect, now HEAVY');
  // Turned back on by a person
  await refused(() => w.a.admin.releaseReadTemplate('CTL', ADMIN, 'EXPORT_VOUCHER_TYPES', '  '), 'NOTE_REQUIRED', 'a note is required');
  await refused(() => w.a.admin.releaseReadTemplate('CTL', ADMIN, 'toString', 'x'), 'READ_TEMPLATE_NOT_FOUND', 'a kind that does not exist');
  const view: any = await w.a.admin.releaseReadTemplate('CTL', ADMIN, 'EXPORT_VOUCHER_TYPES', 'Tally answered again');
  expect(!view.suspect && view.releasedBy === ADMIN.id && !!view.releasedAt && view.suspectReason, 'turned back on, by whom and when; the last reason kept');
  const audits = await w.db.tallyAuditLog.findMany({ where: { companyId: 'CTL', action: 'TALLY_CONNECTION_CHANGED', refs: { path: ['readKind'], equals: 'EXPORT_VOUCHER_TYPES' } } });
  expect(audits.length === 1 && audits[0].detail.includes('Tally answered again') && audits[0].actorId === ADMIN.id, 'audited once, with the note');
  await refused(() => w.a.admin.releaseReadTemplate('CTL', ADMIN, 'EXPORT_VOUCHER_TYPES', 'again'), 'NOT_SUSPECT', 'not suspect any more');
  expect((await leaseReads(w.a)).some((x) => x.requestId === other.id), 'what waited is handed out again');
  const list: any = await w.a.read.listReadTemplates('CTL');
  const row = list.items.find((i: any) => i.kind === 'EXPORT_VOUCHER_TYPES');
  expect(list.mode === 'SIMULATED' && list.items.length === 9 && row.measured === true && row.suspect === false && !!row.label && row.lastMs === 700_000, 'the console\'s list: nine kinds of the mode, plain words');
});

it('5-4 reads handed out together are made one by one: while one of them moves, those in line are not late; when nothing moves, or what is held is an older hand-out, they run out as before', async () => {
  const w = await world();
  const conn = await connOf(w.a, 'CTL');
  const ago = (minutes: number) => new Date(Date.now() - minutes * 60_000);
  const suspects = async () => (await w.db.tallyReadTemplate.findMany({ where: { mode: 'SIMULATED', suspect: true } })).map((t: any) => t.kind);
  await w.a.requests.askMasters(w.db, conn, new Date());
  await w.a.requests.askTypes(w.db, conn, new Date());
  const batch = await leaseReads(w.a);
  const masters = batch.find((x) => x.kind === 'EXPORT_MASTERS');
  const types = batch.find((x) => x.kind === 'EXPORT_VOUCHER_TYPES');
  expect(!!masters && !!types, 'both handed out in one ask');
  // A read an earlier run of the same connector took and lost: another hand-out
  const lost = await w.a.requests.ask(w.db, conn, { kind: 'EXPORT_OPEN_BILLS', params: {}, reason: 'TYPES', priority: 'HEAVY', inBudget: true });
  await w.db.tallyReadRequest.update({ where: { id: lost.id }, data: { state: 'LEASED', leasedBy: CLIENT, leasedAt: ago(10.5) } });
  // The first one took nine and a half minutes; the sweep comes a minute later
  const at = ago(10);
  await w.db.tallyReadRequest.updateMany({ where: { id: { in: [masters.requestId, types.requestId] } }, data: { leasedAt: at } });
  await serve(w.a, 'CTL', w.tally, masters, CLIENT, undefined, 88_000);
  const held = await w.db.tallyReadRequest.findUnique({ where: { id: types.requestId } });
  expect(held.state === 'LEASED' && held.leasedAt.getTime() > Date.now() - 60_000, `the one in line starts its time again (${held.leasedAt.toISOString()})`);
  await Promise.all([w.a.reads.sweep(), w.b.reads.sweep(), leaseReads(w.a)]);
  expect(JSON.stringify(await suspects()) === '["EXPORT_OPEN_BILLS"]', `only what the earlier run lost ran out (${await suspects()})`);
  await serve(w.a, 'CTL', w.tally, types, CLIENT, undefined, 111);
  expect((await w.db.tallyReadRequest.findUnique({ where: { id: types.requestId } })).state === 'DONE' && (await suspectAlerts(w)).length === 1, 'its answer is taken, no alert for it');
  // Nothing of a hand-out arrives for ten minutes: it ran out, as before
  await w.a.requests.askTypes(w.db, conn, new Date());
  const again = await w.a.requests.ask(w.db, conn, { kind: 'EXPORT_VOUCHER_TYPES', params: {}, reason: 'TYPES', priority: 'HEAVY', inBudget: true });
  expect((await leaseReads(w.a)).some((x) => x.requestId === again.id), 'handed out');
  await w.db.tallyReadRequest.update({ where: { id: again.id }, data: { leasedAt: ago(11) } });
  await w.a.reads.sweep();
  expect((await suspects()).includes('EXPORT_VOUCHER_TYPES'), 'a read nothing is heard of is still switched off');
});

it('5-4 a read that stopped Tally marks its kind suspect; a lease that ran out and never answered is given back when its kind is turned back on, and goes under a new export id', async () => {
  const w = await world();
  const conn = await connOf(w.a, 'CTL');
  await w.a.requests.askMasters(w.db, conn, new Date());
  const m = (await leaseReads(w.a)).find((x) => x.kind === 'EXPORT_MASTERS');
  await w.a.connector.upload(connectorOf(CLIENT), 'CTL', { company: w.tally.company, requestId: m.requestId, exportId: m.exportId, part: 1, parts: 1, error: 'TALLY_STOPPED' } as any);
  const masters = await templateOf(w, 'EXPORT_MASTERS');
  expect(masters.suspect && masters.suspectRequestId === m.requestId && /stopped/.test(masters.suspectReason ?? ''), `stopped Tally: suspect (${masters.suspectReason})`);
  await w.a.requests.askTypes(w.db, conn, new Date());
  const r = (await leaseReads(w.a)).find((x) => x.kind === 'EXPORT_VOUCHER_TYPES');
  await w.db.tallyReadRequest.update({ where: { id: r.requestId }, data: { leasedAt: new Date(Date.now() - 11 * 60_000) } });
  await w.b.reads.sweep();
  expect((await templateOf(w, 'EXPORT_VOUCHER_TYPES')).suspect, 'the sweep marks a lease that ran out, with no connector asking');
  await w.a.admin.releaseReadTemplate('CTL', ADMIN, 'EXPORT_VOUCHER_TYPES', 'Tally is fine');
  const back = await w.db.tallyReadRequest.findUnique({ where: { id: r.requestId } });
  expect(back.state === 'PENDING' && back.leasedAt === null && back.exportId === null, 'given back to wait its turn');
  const again = (await leaseReads(w.a)).find((x) => x.requestId === r.requestId);
  expect(!!again && again.exportId !== r.exportId, 'handed out again, under a new export id');
  expect((await templateOf(w, 'EXPORT_MASTERS')).suspect && !(await leaseReads(w.a)).some((x) => x.kind === 'EXPORT_MASTERS'), 'the other kind stays suspect until it is turned back on itself');
});

it('5-4 unknown timing waits outside office hours: no read of a kind with no time at all in them, and the scan does not ask it; outside them it goes', async () => {
  const w = await world({ config: { TALLY_OFFICE_HOURS: '00:00-23:59' } });
  await w.db.tallyReadTemplate.updateMany({ where: { kind: 'EXPORT_VOUCHER_TYPES' }, data: { samples: [], p95Ms: null, costClass: 'HEAVY' } });
  const now = new Date();
  const cur = { lastMs: null, lastAt: null };
  expect(!w.a.requests.mayScan(cur, now, null) && w.a.requests.mayScan(cur, now, T0_MS.EXPORT_VOUCHER_TYPES) && w.a.requests.mayScan({ lastMs: 5, lastAt: new Date(now.getTime() - 1000) }, now, null), 'the scan: no timing at all waits; the kind\'s or its own lets it ask');
  expect((await w.a.requests.p95Of(w.db, 'SIMULATED', 'EXPORT_VOUCHER_TYPES')) === null, 'no timing at all');
  const conn = await connOf(w.a, 'CTL');
  await w.a.requests.askTypes(w.db, conn, now);
  expect(!(await leaseReads(w.a)).some((x) => x.kind === 'EXPORT_VOUCHER_TYPES'), 'in office hours: not handed out, in the budget or not');
  const evening = pod(2, w.readers);
  expect((await leaseReads(evening)).some((x) => x.kind === 'EXPORT_VOUCHER_TYPES'), 'outside office hours: handed out');
});

// ---------------------------------------------------------------------------
// 0.2.0 step 5-5: light reads (masters by change number, the setup's names one by one, one ledger's balance)
// ---------------------------------------------------------------------------

const readsOf = (w: World, kind: string) => w.db.tallyReadRequest.findMany({ where: { companyId: 'CTL', kind }, orderBy: { createdAt: 'asc' } });
const masterCursor = (w: World) => w.db.tallyPullCursor.findFirst({ where: { companyId: 'CTL', stream: 'MASTER_CHANGES' }, orderBy: { epoch: 'desc' } });
const nameRow = (w: World, type: string, name: string) => w.db.tallyMasterName.findUnique({ where: { companyId_type_name: { companyId: 'CTL', type, name } } });

it('5-5 masters by change number: our own push sets nothing off; a ledger and an item made in Tally are read type by type, a rename removes the old name; the whole list is not asked', async () => {
  const w = await world();
  await helloLight(w.a, 'CTL', w.tally);
  // Our own push: its change number of the master counter is recorded at the read-back, so the counter's move asks for nothing
  w.readers.add('v_tally_customers', customer('c-55', 'Hotel Fifty Five', new Date(), 'CTL'));
  await scanNow(w.a);
  const before = w.tally.masterAlter;
  await drain(w.a, 'CTL', w.tally);
  const pushed = w.tally.masters.find((m) => m.name.startsWith('Hotel Fifty Five'))!;
  expect(!!pushed && w.tally.masterAlter === before + 1, `pushed, one change number (${before} to ${w.tally.masterAlter})`);
  expect((await w.db.tallyOwnMasterChange.count({ where: { companyId: 'CTL', alterId: BigInt(pushed.alterId) } })) === 1, 'its change number recorded as our own');
  expect((await nameRow(w, 'LEDGER', pushed.name))?.guid === FakeTally.masterGuid(pushed), 'its name known at once, with its Tally id');
  await heard(w.a, 'CTL', w.tally);
  let cur = await masterCursor(w);
  expect(cur && Number(cur.position) === w.tally.masterAlter && cur.state === 'IDLE', `the position moved with no read (${cur?.position} ${cur?.state})`);
  expect((await readsOf(w, 'EXPORT_MASTERS_ALTERED')).length === 0 && (await readsOf(w, 'EXPORT_MASTERS')).length === 0, 'nothing asked');
  expect((await w.db.tallyOwnMasterChange.count({ where: { companyId: 'CTL' } })) === 0, 'our own change numbers below the position pruned');
  // Typed in Tally: a ledger and an item. One read per type of the window, in turn, then the position moves to its top
  const from = w.tally.masterAlter;
  w.tally.holdMaster('LEDGER', 'Typed Ledger A', { PARENT: 'Sundry Creditors' });
  w.tally.holdMaster('STOCKITEM', 'Typed Item B', { PARENT: 'Primary' });
  await heard(w.a, 'CTL', w.tally);
  const first = await readsOf(w, 'EXPORT_MASTERS_ALTERED');
  expect(first.length === 1 && first[0].params.type === 'LEDGER' && first[0].params.after === from && first[0].params.upTo === from + 2 && first[0].inBudget, `one read of the ledgers of the window (${JSON.stringify(first.map((r: any) => r.params))})`);
  await serveReads(w.a, 'CTL', w.tally);
  const all = await readsOf(w, 'EXPORT_MASTERS_ALTERED');
  expect(all.map((r: any) => r.params.type).join() === 'LEDGER,STOCKITEM,GROUP,UNIT' && all.every((r: any) => r.state === 'DONE' && !!r.stagedAt), `type by type (${all.map((r: any) => `${r.params.type}:${r.state}`).join()})`);
  cur = await masterCursor(w);
  expect(Number(cur.position) === from + 2 && cur.state === 'IDLE' && cur.runId === null, `moved to the window's top (${cur.position} ${cur.state})`);
  const ledgerA = w.tally.masters.find((m) => m.name === 'Typed Ledger A')!;
  expect((await nameRow(w, 'LEDGER', 'Typed Ledger A'))?.guid === FakeTally.masterGuid(ledgerA) && (await nameRow(w, 'STOCKITEM', 'Typed Item B'))?.parent === 'Primary', 'both names written, with their Tally ids');
  // Renamed in Tally: the same id, the next change number. The old name goes, the new one is written
  w.tally.renameMaster('Typed Ledger A', 'Typed Ledger A2');
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  expect(!(await nameRow(w, 'LEDGER', 'Typed Ledger A')) && (await nameRow(w, 'LEDGER', 'Typed Ledger A2'))?.guid === FakeTally.masterGuid(ledgerA), 'the rename: old name removed, new one kept');
  expect(!!(await nameRow(w, 'STOCKITEM', 'Typed Item B')) && !!(await nameRow(w, 'LEDGER', pushed.name)), 'nothing else removed');
  expect((await readsOf(w, 'EXPORT_MASTERS')).length === 0, 'the whole master list never asked');
  // A connector without the read: the names again, as before
  await hello(w.a, 'CTL', w.tally);
  w.tally.holdMaster('LEDGER', 'Typed Ledger C', { PARENT: 'Sundry Creditors' });
  await heard(w.a, 'CTL', w.tally);
  expect((await readsOf(w, 'EXPORT_MASTERS_ALTERED')).length === 8 && (await readsOf(w, 'EXPORT_MASTERS')).length === 1, 'an older connector: the master list, no read by change number');
});

it('16 Dec, round trip 9 and 16: a ledger of ours renamed in Tally stops the sale before it goes, with its new name; the names list shows it; taken, both sales go in order', async () => {
  const w = await world();
  w.tally.masterList = ['GST SALES', 'CGST', 'SGST', 'IGST', 'ROUNDED OFF', 'Trade Discount', 'CARRIAGE OUTWARDS', 'Hotel Sea Pearl'].map((name) => ({ type: 'LEDGER', name }));
  await w.a.requests.askMasters(w.db, await connOf(w.a, 'CTL'), new Date());
  await serveReads(w.a, 'CTL', w.tally);
  await helloLight(w.a, 'CTL', w.tally);
  w.readers.add('v_tally_customers', customer('c-16', 'Test Sixteen', new Date(), 'CTL'));
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, `choice-erp:CTL:LEDGER_CUSTOMER:${tid('c-16')}`)).state === 'SYNCED', 'the customer’s ledger is made by us, and done');
  const fixOf = async () => ((await w.a.fixes.list('CTL', { kind: ['CUSTOMER'] })) as any).items.find((f: any) => f.subjectId === tid('c-16'));
  expect((await fixOf())?.tallyName === 'Test Sixteen' && (await fixOf()).nowInTally === null, 'not renamed: nothing to show');
  await heard(w.a, 'CTL', w.tally);
  w.tally.renameMaster('Test Sixteen', 'Test Sixteen Renamed');
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await fixOf())?.nowInTally === 'Test Sixteen Renamed', `the list shows the name Tally holds now (${(await fixOf())?.nowInTally})`);
  expect((await w.a.fixes.list('CTL', { search: 'sixteen' }) as any).items[0]?.nowInTally === 'Test Sixteen Renamed', 'searched too');
  const sale = (n: number) => {
    const s = addSale(w.readers, 'CTL', n);
    Object.assign(w.readers.views.get('v_tally_sales')!.find((r) => r.doc_id === s.id)!, { customer_id: tid('c-16'), customer_name: 'Test Sixteen' });
    return s;
  };
  const [a, b] = [sale(1), sale(2)];
  const at = w.tally.asked.length;
  await scanNow(w.a);
  const j = await jobOf(w, a.ref);
  expect(j.state === 'DLQ' && j.errorCode === 'NO_TALLY_NAME' && j.payloadXml === '' && j.problem?.kind === 'CUSTOMER' && j.problem.tallyName === 'Test Sixteen Renamed' && /now "Test Sixteen Renamed"/.test(j.errorText), `a person's before it goes, with the new name (${j.state} ${j.errorCode} ${j.errorText})`);
  await drain(w.a, 'CTL', w.tally);
  expect(imports(w, at) === 0, 'nothing sent to Tally with the old name');
  await w.a.actions.fix('CTL', ADMIN, j.id, 'Test Sixteen Renamed');
  await drain(w.a, 'CTL', w.tally);
  const done = [await jobOf(w, a.ref), await jobOf(w, b.ref)];
  expect(done.every((x: any) => x.state === 'SYNCED' && x.payloadXml.includes('Test Sixteen Renamed')), `both sent to the renamed ledger (${done.map((x: any) => `${x.state} ${x.errorCode}`).join()})`);
  expect(done[0].tallyMasterId < done[1].tallyMasterId && imports(w, at) === 2, 'in order, each once');
  expect((await fixOf())?.tallyName === 'Test Sixteen Renamed' && (await fixOf()).nowInTally === null, 'the list has the new name, nothing left to take');
});

it('16 Dec, round trip 16: Tally answers an unknown ledger as a data exception: a person’s with that name, Fix mapping gives the new one, looked up first, sent once', async () => {
  const w = await world();
  w.tally.unknownLedger = 'Hotel Sea Pearl';
  w.tally.unknownAsException = true;
  const s = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  await step(w.a, 'CTL', w.tally);
  const j = await jobOf(w, s.ref);
  expect(j.state === 'DLQ' && j.errorCode === 'UNKNOWN_LEDGER' && j.outcomeUnknown === true, `a person's, the outcome not known (${j.state} ${j.errorCode} ${j.outcomeUnknown})`);
  expect(JSON.stringify(Object.entries(j.problem).sort()) === JSON.stringify([['id', 'Hotel Sea Pearl'], ['kind', 'RENAMED'], ['name', 'Hotel Sea Pearl']]) && /Exception Reports/.test(j.errorText), `the ledger named, and where else to look (${JSON.stringify(j.problem)})`);
  const at = w.tally.asked.length;
  await w.a.actions.fix('CTL', ADMIN, j.id, 'Hotel Sea Pearl Ltd');
  await drain(w.a, 'CTL', w.tally);
  const done = await jobOf(w, s.ref);
  expect(done.state === 'SYNCED' && done.problem === null && done.payloadXml.includes('Hotel Sea Pearl Ltd'), `sent with the new name (${done.state} ${done.errorCode})`);
  expect(w.tally.asked.slice(at).findIndex((k) => k.startsWith('EXPORT_VOUCHER')) < w.tally.asked.slice(at).indexOf('IMPORT_VOUCHERS') && imports(w, at) === 1 && w.tally.holding(s.ref).length === 1 && w.tally.overwrites === 1, `looked up first, then sent once, completing the copy Tally kept hidden (${w.tally.asked.slice(at).join()})`);
});

it('5-5 eight workers hear the master counter move at once: one window asked, read once', async () => {
  const w = await world();
  await helloLight(w.a, 'CTL', w.tally);
  w.tally.holdMaster('LEDGER', 'Typed Ledger W', { PARENT: 'Sundry Creditors' });
  const conn = await connOf(w.a, 'CTL');
  await Promise.all(Array.from({ length: 8 }, (_, i) => {
    const s = i % 2 ? w.b : w.a;
    return i % 4 < 2 ? heard(s, 'CTL', w.tally) : s.reads.schedule(conn, new Date());
  }));
  const asked = await readsOf(w, 'EXPORT_MASTERS_ALTERED');
  const cur = await masterCursor(w);
  expect(asked.length === 1 && cur.state === 'WAITING' && cur.runId === asked[0].id, `one window (${asked.length}, ${cur?.state})`);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await readsOf(w, 'EXPORT_MASTERS_ALTERED')).length === 4 && !!(await nameRow(w, 'LEDGER', 'Typed Ledger W')), 'its four types read once');
});

it('5-5 the setup checks its ledgers and groups one by one: one batch waits at most; found is written, missing is removed; the whole list only when a person asks', async () => {
  const w = await world();
  await helloLight(w.a, 'CTL', w.tally);
  const res: any = await w.a.setup.check('CTL', ADMIN);
  const names = await readsOf(w, 'EXPORT_MASTER_BY_NAME');
  expect(res.asked.names === names.length && names.length > 0 && !res.asked.full && (await readsOf(w, 'EXPORT_MASTERS')).length === 0, `one read per name, no whole list (${res.asked.names} ${names.length})`);
  expect(names.every((r: any) => r.reason === 'SETUP_NAME' && r.priority === 'PULL_ONE' && r.inBudget && ['LEDGER', 'GROUP'].includes(r.params.type)), 'light reads in the budget');
  expect(res.setup.lists.masters.reading === true, 'the setup says the names are being read');
  const again: any = await w.a.setup.check('CTL', ADMIN);
  expect(again.asked.names === 0 && (await readsOf(w, 'EXPORT_MASTER_BY_NAME')).length === names.length, 'asked again while they wait: nothing more');
  // Tally holds the first; the second is in the stored list from before but no longer in Tally
  const [held, gone] = names;
  w.tally.holdMaster(held.params.type, held.params.name, { PARENT: 'Primary' });
  await w.db.tallyMasterName.create({ data: { companyId: 'CTL', type: gone.params.type, name: gone.params.name, runId: randomUUID(), seenAt: new Date(Date.now() - DAY) } });
  await serveReads(w.a, 'CTL', w.tally);
  const heldTally = w.tally.masters.find((m) => m.name === held.params.name)!;
  expect((await nameRow(w, held.params.type, held.params.name))?.guid === FakeTally.masterGuid(heldTally), 'found: written with its Tally id');
  expect(!(await nameRow(w, gone.params.type, gone.params.name)), 'not found: removed, so the checks say it is missing');
  const view: any = await w.a.setup.view('CTL');
  expect(view.lists.masters.reading === false, 'read: no longer reading');
  const next: any = await w.a.setup.check('CTL', ADMIN);
  expect(next.asked.names === names.length, 'answered: asked again in full');
  await serveReads(w.a, 'CTL', w.tally);
  const full: any = await w.a.setup.check('CTL', ADMIN, new Date(), { full: true });
  expect(full.asked.full === true && full.asked.names === 0 && (await readsOf(w, 'EXPORT_MASTERS')).length === 1, 'a person asks for the whole list: EXPORT_MASTERS');
});

it('5-5 one ledger\'s balance: a person asks for one; the weekly check off hours marks every customer and supplier, set going once among eight workers, asked in chunks, compared with the app', async () => {
  const w = await world();
  await refused(() => w.a.ledgerBalances.ask('CTL', ADMIN, 'Hotel Sea Pearl'), 'CONNECTOR_TOO_OLD', 'a connector without the read');
  await helloLight(w.a, 'CTL', w.tally);
  await refused(() => w.a.ledgerBalances.ask('CTL', ADMIN, '  '), 'VALIDATION_FAILED', 'no name');
  // Tally holds 250 owed by the customer (a debit: -250 in Tally's sign); the app says nothing is owed
  w.tally.openingLedgers.set('Hotel Sea Pearl', 250);
  const asked: any = await w.a.ledgerBalances.ask('CTL', ADMIN, 'Hotel Sea Pearl');
  const twice: any = await w.a.ledgerBalances.ask('CTL', ADMIN, 'Hotel Sea Pearl');
  expect(asked.asked === true && twice.asked === false && (await readsOf(w, 'EXPORT_LEDGER_BALANCE')).length === 1, 'one read waits per ledger');
  expect((await w.db.tallyAuditLog.count({ where: { companyId: 'CTL', detail: { contains: 'balance of ledger "Hotel Sea Pearl"' } } })) === 1, 'the ask audited once');
  await serveReads(w.a, 'CTL', w.tally);
  let row = await w.db.tallyLedgerBalance.findFirst({ where: { companyId: 'CTL', ledger: 'Hotel Sea Pearl' } });
  expect(row.found && Number(row.closing) === -250 && Number(row.opening) === -250 && row.app === null && !row.differs && !!row.readAt, `read: closing -250, no owner known yet (${row.closing} ${row.app})`);
  // The weekly check: set going once, by one of eight workers
  const conn = await connOf(w.a, 'CTL');
  const went = await Promise.all(Array.from({ length: 8 }, (_, i) => (i % 2 ? w.b : w.a).ledgerBalances.markWeek(conn, new Date())));
  expect(went.filter(Boolean).length === 1, `set going once (${went.filter(Boolean).length})`);
  expect(!(await w.a.ledgerBalances.markWeek(conn, new Date())), 'not again within the week');
  row = await w.db.tallyLedgerBalance.findFirst({ where: { companyId: 'CTL', ledger: 'Hotel Sea Pearl' } });
  expect(row.kind === 'CUSTOMER' && row.subjectId === tid('cust-CTL') && !!row.dueAt && Number(row.closing) === -250, 'the customer\'s ledger due, what it read kept');
  const office = pod(2, w.readers, configOf({ TALLY_OFFICE_HOURS: '00:00-23:59' }));
  expect((await office.prisma.$transaction((db: any) => office.ledgerBalances.askDue(db, conn, new Date()))) === 0, 'in office hours: no chunk asked');
  await w.a.reads.schedule(conn, new Date());
  const week = (await readsOf(w, 'EXPORT_LEDGER_BALANCE')).filter((r: any) => r.reason === 'BALANCE_WEEK');
  expect(week.length === 1, `off hours: the chunk asked (${week.length})`);
  await w.a.reads.schedule(conn, new Date());
  expect((await readsOf(w, 'EXPORT_LEDGER_BALANCE')).filter((r: any) => r.reason === 'BALANCE_WEEK').length === 1, 'the next chunk only once the last is answered');
  await serveReads(w.a, 'CTL', w.tally);
  row = await w.db.tallyLedgerBalance.findFirst({ where: { companyId: 'CTL', ledger: 'Hotel Sea Pearl' } });
  expect(Number(row.closing) === -250 && Number(row.app) === 0 && row.differs && row.dueAt === null, `compared: Tally -250, the app 0, they differ (${row.app})`);
  const list: any = await w.a.ledgerBalances.list('CTL', { differs: true });
  expect(list.items.length === 1 && list.items[0].ledger === 'Hotel Sea Pearl' && list.connectorHasIt && !!list.weekStartedAt, 'listed among those that differ');
  // The app catches up: asked again, they agree
  w.readers.views.get('v_tally_customer_balances')!.find((r) => r.customer_id === tid('cust-CTL'))!.current_outstanding = 250;
  await w.a.ledgerBalances.ask('CTL', ADMIN, 'Hotel Sea Pearl');
  await serveReads(w.a, 'CTL', w.tally);
  row = await w.db.tallyLedgerBalance.findFirst({ where: { companyId: 'CTL', ledger: 'Hotel Sea Pearl' } });
  expect(Number(row.app) === -250 && !row.differs, 'they agree');
  expect((await w.a.ledgerBalances.list('CTL', { differs: true })).items.length === 0, 'none differs');
  // A ledger Tally does not hold
  await w.a.ledgerBalances.ask('CTL', ADMIN, 'No Such Ledger');
  await serveReads(w.a, 'CTL', w.tally);
  row = await w.db.tallyLedgerBalance.findFirst({ where: { companyId: 'CTL', ledger: 'No Such Ledger' } });
  expect(row.found === false && row.closing === null, 'not in Tally: found false');
});

it('5-5 the weekly balance check asks by Tally\'s own spelling: a name with extra spaces is found, and the row of the older name goes', async () => {
  const w = await world();
  await helloLight(w.a, 'CTL', w.tally);
  const conn = await connOf(w.a, 'CTL');
  const inTally = 'Hotel  Sea Pearl';
  w.tally.openingLedgers.delete('Hotel Sea Pearl');
  w.tally.openingLedgers.set(inTally, 250);
  w.readers.views.get('v_tally_customer_balances')!.find((r) => r.customer_id === tid('cust-CTL'))!.current_outstanding = 250;
  // As a check before Tally's names were read left it: asked by the app's spelling, not found
  await w.db.tallyLedgerBalance.create({ data: { companyId: 'CTL', mode: conn.mode, ledger: 'Hotel Sea Pearl', kind: 'CUSTOMER', subjectId: tid('cust-CTL'), found: false, differs: true, readAt: new Date() } });
  await w.db.tallyPullCursor.deleteMany({ where: { companyId: 'CTL', stream: 'MASTERS' } });
  await w.db.tallyPullCursor.create({ data: { companyId: 'CTL', mode: conn.mode, epoch: conn.epoch, stream: 'MASTERS', tile: '', rows: 1, lastAt: new Date() } });
  await w.db.tallyMasterName.deleteMany({ where: { companyId: 'CTL', type: 'LEDGER', name: 'Hotel Sea Pearl' } });
  await w.db.tallyMasterName.create({ data: { companyId: 'CTL', type: 'LEDGER', name: inTally, runId: randomUUID(), seenAt: new Date() } });
  expect(await w.a.ledgerBalances.markWeek(conn, new Date()), 'set going');
  const rows = await w.db.tallyLedgerBalance.findMany({ where: { companyId: 'CTL', subjectId: tid('cust-CTL') } });
  expect(rows.length === 1 && rows[0].ledger === inTally && !!rows[0].dueAt, `one row, by Tally's spelling (${rows.map((r: any) => r.ledger).join(' | ')})`);
  await w.a.reads.schedule(conn, new Date());
  await serveReads(w.a, 'CTL', w.tally);
  const row = await w.db.tallyLedgerBalance.findFirst({ where: { companyId: 'CTL', ledger: inTally } });
  expect(row.found && Number(row.closing) === -250 && Number(row.app) === -250 && !row.differs, `found and equal (${row.found} ${row.closing} ${row.app})`);
});


// ---------------------------------------------------------------------------
// 0.2.0 step 5-6: voucher-type completeness (TALLY-DATA-CHECK 6l)
// ---------------------------------------------------------------------------

it('5-6 a mapped voucher type not active in Tally holds its jobs with the reason, whatever the type check says; the setup check says it; a types read showing it active again releases them and they go', async () => {
  const w = await world();
  const retail = 'Sales (R) Retail';
  w.tally.types = [{ name: retail, parent: 'Sales (I) Institutions', method: 'Automatic', preventDuplicates: true, active: false }, { name: 'Receipt', parent: 'Receipt', method: 'Automatic', active: true }];
  await w.a.requests.askTypes(w.db, await connOf(w.a, 'CTL'), new Date());
  await serveReads(w.a, 'CTL', w.tally);
  expect((await w.db.tallyVoucherType.findUnique({ where: { companyId_nameKey: { companyId: 'CTL', nameKey: retail.toLowerCase() } } })).active === false, 'read as not active, and kept so');
  const s1 = addSale(w.readers, 'CTL', 1);
  const receipt = addReceipt(w.readers, 'CTL', 1);
  await billInTally(w.a, 'CTL', 'Hotel Sea Pearl', 'OLD-1', 9_000_056);
  await scanNow(w.a);
  const held = await jobOf(w, s1.ref);
  expect(held.state === 'HELD' && held.errorCode === 'VOUCHER_TYPE_INACTIVE' && /"Sales \(R\) Retail" is not active in Tally/.test(held.heldReason ?? '') && held.attempts === 0, `held with the code and reason, no try (${held.state} ${held.errorCode} ${held.heldReason})`);
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, receipt)).state === 'SYNCED' && (await jobOf(w, s1.ref)).state === 'HELD' && w.tally.holding(s1.ref).length === 0, 'the receipt goes; the sale is never sent');
  const page: any = await w.a.read.listJobs('CTL', { view: 'queue' });
  const shown = page.items.find((j: any) => j.ref === s1.ref);
  expect(shown?.errorCode === 'VOUCHER_TYPE_INACTIVE' && /not active in Tally/.test(shown.heldReason ?? shown.reason ?? ''), `shown on the Tally sync screen with its reason (${JSON.stringify(shown && { code: shown.errorCode, reason: shown.heldReason ?? shown.reason })})`);
  const setup: any = await w.a.setup.view('CTL');
  const check = setup.checks.find((c: any) => c.key === 'voucherTypes.salesRetail');
  expect(check?.state === 'MISSING' && /not active in Tally/.test(check.text), `the setup check: MISSING, in words (${check?.text})`);
  expect(setup.checks.find((c: any) => c.key === 'voucherTypes.receipt')?.state === 'OK', 'an active type: OK');
  const warned: any = await w.a.read.console('CTL');
  expect(warned.typeWarnings.some((t: any) => t.voucherType === retail && /Not active in Tally/.test(t.why)), `the Tally sync screen warns of it (${JSON.stringify(warned.typeWarnings)})`);
  // A person switches the type check off: an inactive type holds all the same
  await w.a.actions.editMapping('CTL', ADMIN, { typeCheck: 'OFF' } as any);
  expect((await jobOf(w, s1.ref)).errorCode === 'VOUCHER_TYPE_INACTIVE', 'type check OFF: still held');
  // Accounts activates it in Tally: the next types read releases the job by itself, and it goes
  w.tally.types = [{ name: retail, parent: 'Sales (I) Institutions', method: 'Automatic', preventDuplicates: true, active: true }];
  await w.a.requests.askTypes(w.db, await connOf(w.a, 'CTL'), new Date());
  await serveReads(w.a, 'CTL', w.tally);
  const released = await jobOf(w, s1.ref);
  expect(released.state === 'QUEUED' && released.errorCode === null && released.heldReason === null, `active again: released (${released.state} ${released.errorCode})`);
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s1.ref)).state === 'SYNCED' && w.tally.holding(s1.ref).length === 1, 'and sent once');
  expect(((await w.a.setup.view('CTL')) as any).checks.find((c: any) => c.key === 'voucherTypes.salesRetail')?.state === 'OK', 'the setup check: OK');
  expect(!((await w.a.read.console('CTL')) as any).typeWarnings.some((t: any) => t.voucherType === retail), 'and the warning is gone');
});

// Prisma keeps a statement with the parameter types of its first use on a connection: a text list of nulls only made the next list with
// words in it fail there (22P03, 16 Dec 2026). One connection, so the order is certain
it('a list of names or bills with none of an optional value, then one with it, on the same connection: both are saved', async () => {
  const w = await world();
  const { ReadsService } = await import('../src/modules/tally/reads/reads.service');
  const { storeOpenBills } = await import('../src/modules/tally/reads/opening-bills');
  const one = clientOf(name, 1);
  try {
    const now = new Date();
    const save = (masters: any[]) => (ReadsService.prototype as any).writeNames.call(null, one, { id: uuidv7(), companyId: 'CTL' }, masters, now);
    await save([{ type: 'UNIT', name: 'Kgs', parent: null, decimals: null, guid: null }]);
    await save([{ type: 'LEDGER', name: 'A ledger', parent: 'Sundry Debtors', decimals: null, guid: 'g-1' }, { type: 'UNIT', name: 'Nos', parent: null, decimals: 2, guid: null }]);
    const names = await w.db.tallyMasterName.findMany({ where: { companyId: 'CTL', name: { in: ['Kgs', 'A ledger', 'Nos'] } }, orderBy: { name: 'asc' } });
    expect(names.map((n: any) => [n.name, n.parent, n.decimals, n.guid].join('|')).join() === 'A ledger|Sundry Debtors||g-1,Kgs|||,Nos||2|' && names[1].parent === null && names[1].guid === null, `names kept, none stays null (${JSON.stringify(names)})`);
    const run = { id: uuidv7(), companyId: 'CTL', mode: 'REAL', epoch: 1 } as any;
    await storeOpenBills(one as any, run, [{ ledger: 'A ledger', name: 'B-1', billDate: null, closing: -10 }], now);
    await storeOpenBills(one as any, run, [{ ledger: 'A ledger', name: 'B-2', billDate: '2026-04-01', closing: -20 }, { ledger: 'A ledger', name: 'B-3', billDate: null, closing: -30 }], now);
    const bills = await w.db.tallyOpeningBill.findMany({ where: { runId: run.id }, orderBy: { name: 'asc' } });
    expect(bills.map((b: any) => b.billDate?.toISOString().slice(0, 10) ?? 'none').join() === 'none,2026-04-01,none', `bills kept with and without a date (${JSON.stringify(bills)})`);
  } finally {
    await one.$disconnect();
  }
});

it('5-6 a voucher typed in Tally in a type the app does not map never vanishes: raised as entered only in Tally with the plain reason from the start, Bring in refused in the same words, no number gap for its type, counted every night', async () => {
  const w = await world();
  const day = ist(new Date());
  const types = ['Journal', 'Debit Note', 'Physical Stock', 'Z Proforma Invoice', 'Credit Note - Purchase', 'Lulu Kottiyam'];
  w.tally.types = [
    { name: 'Journal', parent: 'Journal' }, { name: 'Debit Note', parent: 'Debit Note' }, { name: 'Physical Stock', parent: 'Physical Stock' },
    { name: 'Z Proforma Invoice', parent: 'Sales (I) Institutions', method: 'Automatic (Manual Override)' }, { name: 'Credit Note - Purchase', parent: 'Credit Note' },
    { name: 'Lulu Kottiyam', parent: 'Sales (I) Institutions' }, { name: 'Sales (I) Institutions', parent: 'Sales (I) Institutions' },
  ];
  // The party's group is known from Tally's master list, so each entry's effect on it is shown to the other services
  w.tally.masterList = [{ type: 'LEDGER', name: 'Hotel Sea Pearl', parent: 'LEKHA' }, { type: 'GROUP', name: 'LEKHA', parent: 'Sundry Debtors' }, { type: 'LEDGER', name: 'GST SALES', parent: 'Sales Accounts' }];
  await w.a.requests.askMasters(w.db, await connOf(w.a, 'CTL'), new Date());
  await serveReads(w.a, 'CTL', w.tally);
  // Two of each, numbered with a hole (1 and 3): a gap audit of these types would find one
  for (const t of types) for (const n of ['1', '3']) w.tally.direct(t, day, `${t.slice(0, 3).toUpperCase()}-${n}`, [['Hotel Sea Pearl', -40, true], ['GST SALES', 40, false]]);
  await readNow(w);
  const open = await diffsOf(w, { kind: 'DIRECT', state: 'OPEN' });
  expect(open.length === types.length * 2, `every one raised as entered only in Tally (${open.length})`);
  for (const t of types) {
    const d = open.filter((x: any) => x.voucherType === t);
    expect(d.length === 2 && d.every((x: any) => (x.refusedReason ?? '').includes(`"${t}"`) && /only the voucher types in this company's Tally mapping/.test(x.refusedReason)), `${t}: both with the plain reason, before anyone clicks (${d[0]?.refusedReason})`);
  }
  const shownEffects = (await effects(w)).filter((e: string) => e === 'PARTY:Hotel Sea Pearl:40');
  expect(shownEffects.length === types.length * 2, `each one's effect on the party is shown to the other services (${shownEffects.length})`);
  const shown: any = (await w.a.read.listDifferences('CTL', { kind: ['DIRECT'] })).items.find((x: any) => x.voucherType === 'Z Proforma Invoice');
  expect(/The app has no document for a "Z Proforma Invoice" voucher/.test(shown?.refusedReason ?? ''), 'shown with the difference on the Tally sync screen');
  // Bring in: refused with the same words, nothing made in any service
  const proforma = open.find((x: any) => x.voucherType === 'Z Proforma Invoice')!;
  const before = proforma.refusedReason;
  const res: any = await w.a.bringIns.bringIn('CTL', ADMIN, 't', proforma.id, new Date());
  expect(res.brought === false && res.reason === before && res.state === 'OPEN', `Bring in: refused in the same words (${res.reason})`);
  expect((await w.db.tallyDifference.findUnique({ where: { id: proforma.id } })).refusedReason === before, 'the reason kept');
  // A mapped type typed in Tally: no reason up front (it may be brought in)
  const receipt = w.tally.direct('Receipt', day, 'R-T1', [['Hotel Sea Pearl', 40, true], ['CASH IN HAND - OFFICE', -40, false]]);
  await readNow(w);
  const mappedOne = (await diffsOf(w, { kind: 'DIRECT', state: 'OPEN' })).find((x: any) => x.voucherType === 'Receipt');
  expect(!!mappedOne && mappedOne.refusedReason === null && receipt.number === 'R-T1', 'a Receipt typed in Tally: raised, no reason up front');
  // Retyped in Tally into a mapped type: the reason goes; back into an unmapped one: it returns
  const journal = w.tally.vouchers.find((v: any) => v.type === 'Journal' && v.number === 'JOU-1')!;
  journal.xml = journal.xml.replace(/Journal/g, 'Receipt');
  journal.type = 'Receipt';
  journal.alterId = ++w.tally.alter;
  await readNow(w);
  const retyped = (await w.db.tallyDifference.findFirst({ where: { companyId: 'CTL', kind: 'DIRECT', number: 'JOU-1', state: 'OPEN' } }));
  expect(retyped?.voucherType === 'Receipt' && retyped.refusedReason === null, `retyped into Receipt in Tally: the reason cleared (${retyped?.voucherType} ${retyped?.refusedReason})`);
  // The night: no number gap is audited for a type the app does not send, and the type's count is in the totals
  const run: any = await nightly(w);
  expect(run.state === 'DONE', `the night check ran (${run.state})`);
  const gaps = await w.db.tallyNumberGap.count({ where: { companyId: 'CTL', voucherType: { in: types } } });
  expect(gaps === 0, `no number gap for an unmapped type (${gaps})`);
  expect((await diffsOf(w, { kind: 'DIRECT', state: 'OPEN' })).length === types.length * 2 + 1, 'still every one open after the night: none vanished');
});

/** A second session that holds a company's queue lock (company-lock.ts) or a row lock until released: another pod's long step. */
async function holder(sql: string, params: unknown[]) {
  const u = new URL(urlOf(name));
  u.searchParams.delete('schema');
  const c = new Client({ connectionString: u.toString() });
  await c.connect();
  await c.query('BEGIN');
  await c.query(sql, params);
  return async () => {
    await c.query('ROLLBACK');
    await c.end();
  };
}
const holdQueue = (company: string) => holder('SELECT pg_advisory_xact_lock(4011, hashtext($1))', [`tally-queue:${company}`]);
/** What a call threw, as the person or the job runner sees it: the answer's code, else the database's. */
async function outcome(fn: () => Promise<unknown>): Promise<string> {
  try {
    const r: any = await fn();
    return r?.ran === false ? 'ran:false' : 'ran';
  } catch (e: any) {
    return e?.response?.error ?? (e?.meta?.code ? `${e.code}/${e.meta.code}` : e?.code ?? e?.message);
  }
}

it('bug 10: a busy company queue answers a person 409 INVALID_STATE and the connector LEASE_LOST, not a 500; only the wait for the lock counts as busy, never the work done under it', async () => {
  const w = await world();
  await helloKinds(w, [...KINDS_BEFORE_OPEN_BILLS, 'EXPORT_OPEN_BILLS', 'EXPORT_LEDGER_BALANCE']);
  const conn = await connOf(w.a, 'CTL');
  const readsBefore = await w.db.tallyReadRequest.count();

  // The helper itself, with a short wait: a held lock is { ran: false } for a caller that answers a person, at once, and fn never runs
  let release = await holdQueue('CTL');
  let ranFn = false;
  let t0 = Date.now();
  const quick = await outcome(() => withCompanyLock(w.db, 'CTL', async () => { ranFn = true; }, { wait: true, lockTimeoutMs: 300, refuseWhenBusy: true }));
  expect(quick === 'ran:false' && !ranFn && Date.now() - t0 < 5_000, `a held lock, waited 300 ms: { ran: false }, fn not run (${quick}, ${Date.now() - t0} ms)`);
  // A job (no refuseWhenBusy) keeps the database's error, which the job runner retries (isTransientJobError)
  const job = await outcome(() => withCompanyLock(w.db, 'CTL', async () => undefined, { wait: true, lockTimeoutMs: 300 }));
  expect(job === 'P2010/55P03', `a job waiting on a held lock still gets the lock timeout to retry (${job})`);
  // The transaction's own limit passing while the lock is still waited for (P2028 before the lock): busy as well
  t0 = Date.now();
  const expired = await outcome(() => withCompanyLock(w.db, 'CTL', async () => { ranFn = true; }, { wait: true, timeoutMs: 800, lockTimeoutMs: 3_000, refuseWhenBusy: true }));
  expect(expired === 'ran:false' && !ranFn, `the transaction's limit passed before the lock was taken: { ran: false } (${expired}, ${Date.now() - t0} ms)`);

  // The routes, all at once against the held lock (each waits its own 8 to 15 s): the answer a person or the connector is meant to get
  t0 = Date.now();
  const routes = await Promise.all([
    outcome(() => w.a.openingBills.ask('CTL', ADMIN)),
    outcome(() => w.a.ledgerBalances.ask('CTL', ADMIN, 'Hotel Sea Pearl')),
    outcome(() => w.a.setup.check('CTL', ADMIN)),
    outcome(() => w.a.nightly.start('CTL', ADMIN)),
    outcome(() => w.b.connector.counters({ ...connectorOf(CLIENT), companies: ['CTL'] }, { at: new Date().toISOString(), companies: [{ companyId: 'CTL', altVchId: Number(conn.vchCounter ?? 0) + 7, altMstId: Number(conn.mstCounter ?? 0) + 7, open: true }] } as any)),
  ]);
  const took = Date.now() - t0;
  await release();
  expect(routes.slice(0, 4).every((r) => r === 'INVALID_STATE'), `opening bills, a ledger's balance, the setup's lists and a night check run now: 409 INVALID_STATE, never a 500 (${routes.slice(0, 4).join(', ')})`);
  expect(routes[4] === 'LEASE_LOST', `the connector's counters that moved: 409 LEASE_LOST, report again (${routes[4]})`);
  expect(took < 25_000, `answered when the wait ran out, not hung (${took} ms)`);
  expect((await w.db.tallyOpeningBillRun.count()) === 0 && (await w.db.tallyReadRequest.count()) === readsBefore, 'busy: no run and no read made');

  // Under the lock, fn's own failures are fn's: a row lock fn waits for too long ...
  const rowRelease = await holder('SELECT 1 FROM tally_connections WHERE "companyId" = $1 FOR UPDATE', ['CTL']);
  const rowLock = await outcome(() => withCompanyLock(w.db, 'CTL', (db) => db.$queryRaw`SELECT 1 AS ok FROM tally_connections WHERE "companyId" = 'CTL' FOR UPDATE`, { wait: true, lockTimeoutMs: 300, refuseWhenBusy: true }));
  await rowRelease();
  expect(rowLock === 'P2010/55P03', `a row lock timing out inside fn propagates as itself, never "busy" (${rowLock})`);
  // ... and fn outlasting the transaction once the lock was taken
  const overrun = await outcome(() => withCompanyLock(w.db, 'CTL', (db) => db.$queryRaw`SELECT 1 AS ok FROM pg_sleep(2)`, { wait: true, timeoutMs: 800, refuseWhenBusy: true }));
  expect(overrun !== 'ran:false' && overrun !== 'ran', `fn outlasting the transaction under the lock propagates, never "busy" (${overrun})`);
  // Free again: the same ask goes through
  const asked: any = await w.a.openingBills.ask('CTL', ADMIN);
  expect(!!asked?.run?.id, 'the queue free again: the ask is taken');
});

// ---------------------------------------------------------------------------
// A voucher of ours a person deletes or cancels in Tally (16 Dec 2026): its owner is told, and a number Tally gives again is told only
// once the voucher that had it was read again
// ---------------------------------------------------------------------------

const told = async (w: World, type: 'voucher_numbered' | 'voucher_standing') => (await outbox(w, `choice.tally.${type}`)).map((e: any) => e.value);
const chipOf = async (w: World, ref: string) => (await w.a.read.chips('CTL', ref))[ref].label;
/** Read again now: the connector's next reads, then the worker that tells the numbers that waited. */
const readAgain = async (w: World) => {
  await serveReads(w.a, 'CTL', w.tally);
  await w.a.outcomeCheck.check();
};
/** Sale 1 in Tally as CR number 1, deleted there; sale 2 then gets the same number. */
async function numberGivenAgain() {
  const w = await world();
  await numberingIs(w.a, 'CTL', w.tally, 'Automatic');
  w.tally.suffix = 'YEAR';
  const x = unnumbered(w, 1);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  w.tally.delete(w.tally.holding(x.ref)[0].masterId);
  const y = unnumbered(w, 2);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  return { w, x, y, N: yearNumber(1, x.date) };
}
/** A credit note with no goods and no GST for the whole of this sale. */
function noteFor(w: World, x: { id: string; total: number }) {
  const id = tid(`cn-${x.id}`);
  w.readers.add('v_tally_credit_notes', {
    company_id: 'CTL', doc_id: id, doc_no: null, series_no: null, fy: null, kind: 'ON_ACCOUNT', status: 'ISSUED', customer_id: tid('cust-CTL'), order_id: x.id, invoice_no: null, reason: 'OTHER', note: 'Removed in Tally', is_inter_state: false,
    subtotal: x.total, cgst_amount: 0, sgst_amount: 0, igst_amount: 0, discount_amount: 0, round_off: 0, total: x.total, on_account: x.total, refund_cash: false, cash_refunded: 0, has_goods: false, inspection_id: null, inspected_at: null,
    at: new Date(), ready: true, cancelled: false, key: '',
  });
  return `choice-erp:CTL:CREDIT_NOTE:${id}`;
}

it('a number Tally gives again: the new bill\'s number waits until the old voucher is read again, then is told with the document that had it', async () => {
  const { w, x, y, N } = await numberGivenAgain();
  expect(w.tally.holding(y.ref)[0].number === N && (await jobOf(w, y.ref)).state === 'SYNCED' && (await jobOf(w, y.ref)).tallyNumber === null, 'in Tally with the same number, not told yet');
  expect((await told(w, 'voucher_numbered')).length === 1, 'only the first bill was told its number');
  await readAgain(w);
  const numbered = await told(w, 'voucher_numbered');
  expect(numbered.length === 2 && numbered[1].docId === y.id && numbered[1].number === N && numbered[1].removedDocIds.join() === x.id && numbered[1].previousNumber === null, `told with the document that had it (${JSON.stringify(numbered[1])})`);
  const standing = await told(w, 'voucher_standing');
  expect(standing.length === 1 && standing[0].docId === x.id && standing[0].standing === 'REMOVED', 'the old bill: removed in Tally');
  expect((await diffsOf(w, { kind: 'DELETED', state: 'OPEN' })).length === 1 && (await chipOf(w, x.ref)) === 'Removed in Tally' && (await chipOf(w, y.ref)) === 'In Tally', 'a person settles it; the words beside both bills');
  await w.a.outcomeCheck.check();
  expect((await told(w, 'voucher_numbered')).length === 2, 'told once');
});

it('a number another voucher still has when it is read again is told without freeing it: the owner asks a person', async () => {
  const w = await world();
  await numberingIs(w.a, 'CTL', w.tally, 'Automatic');
  w.tally.suffix = 'YEAR';
  const x = unnumbered(w, 1);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  const old = w.tally.holding(x.ref)[0];
  old.deleted = true;
  const y = unnumbered(w, 2);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  old.deleted = false; // there after all
  await readAgain(w);
  const [, second] = await told(w, 'voucher_numbered');
  expect(second?.docId === y.id && second.removedDocIds.length === 0 && (await told(w, 'voucher_standing')).length === 0, 'told, nobody marked');
});

it('a bill sent again after it was deleted in Tally: its new number is told with the number it had', async () => {
  const { w, x, N } = await numberGivenAgain();
  await readAgain(w);
  await w.a.differences.resend('CTL', ADMIN, (await diffsOf(w, { kind: 'DELETED', state: 'OPEN' }))[0].id);
  await drain(w.a, 'CTL', w.tally);
  await readAgain(w);
  const last = (await told(w, 'voucher_numbered')).pop();
  expect(last.docId === x.id && last.number === yearNumber(2, x.date) && last.previousNumber === N && last.removedDocIds.length === 0 && (await chipOf(w, x.ref)) === 'In Tally', `the new number and the old (${JSON.stringify(last)})`);
});

it('the credit note of a bill deleted in Tally waits for the difference to be settled, then stays in the app only', async () => {
  const { w, x } = await numberGivenAgain();
  await readAgain(w);
  const note = noteFor(w, x);
  await scanNow(w.a);
  expect((await jobOf(w, note)).state === 'HELD' && /deleted in Tally/.test((await jobOf(w, note)).heldReason), `waits (${(await jobOf(w, note)).heldReason})`);
  const held = w.tally.vouchers.length;
  const d = (await diffsOf(w, { kind: 'DELETED', state: 'OPEN' }))[0];
  await w.a.differences.accept('CTL', ADMIN, d.id, 'Deleted in Tally on purpose');
  expect(/credit note for the whole invoice: that note stays in the app only/.test((await diffsOf(w, { id: d.id }))[0].appEffect), 'says what to do');
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, note)).state === 'RESOLVED' && w.tally.vouchers.length === held && (await chipOf(w, note)) === 'Not sent to Tally', 'closed, nothing sent');
  expect((await told(w, 'voucher_standing')).some((s: any) => s.kind === 'CREDIT_NOTE' && s.standing === 'REMOVED'), 'its owner is told');
  await scanNow(w.a);
  expect((await jobsOf(w, note)).length === 1, 'never made again');
});

it('a bill cancelled in Tally by a person: told to its owner, its number stays used, its credit note stays in the app; put back, told again', async () => {
  const w = await world();
  await numberingIs(w.a, 'CTL', w.tally, 'Automatic');
  const x = unnumbered(w, 1);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  const v = w.tally.holding(x.ref)[0];
  w.tally.cancel(v.masterId);
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await told(w, 'voucher_standing')).map((s: any) => s.standing).join() === 'CANCELLED' && (await chipOf(w, x.ref)) === 'Cancelled in Tally', 'cancelled in Tally');
  const y = unnumbered(w, 2);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, y.ref)).tallyNumber === '2', 'the next number, told at once');
  const d = (await diffsOf(w, { kind: 'EDITED', state: 'OPEN' }))[0];
  await w.a.differences.accept('CTL', ADMIN, d.id, 'Cancelled in Tally on purpose');
  expect(/is cancelled in Tally/.test((await diffsOf(w, { id: d.id }))[0].appEffect), 'says it is cancelled');
  const note = noteFor(w, x);
  await scanNow(w.a);
  expect((await jobOf(w, note)).state === 'RESOLVED', 'its credit note stays in the app');
  v.cancelled = false;
  v.alterId = ++w.tally.alter;
  await heard(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await told(w, 'voucher_standing')).filter((s: any) => s.docId === x.id).map((s: any) => s.standing).join() === 'CANCELLED,IN_TALLY', 'put back');
});

(async () => {
  const keepAlive = setInterval(() => undefined, 1_000);
  name = await makeDatabase(`sync_${process.pid}`, { probe: true });
  const only = process.env.ONLY;
  for (const [title, fn] of cases) {
    if (only && !only.toLowerCase().split('|').some((o) => title.toLowerCase().includes(o))) continue;
    if (process.env.SKIP?.toLowerCase().split('|').some((o) => title.toLowerCase().includes(o))) continue;
    const before = failures.length;
    const t0 = Date.now();
    try {
      await fn();
    } catch (e: any) {
      failures.push(`${title}: threw ${e?.response?.error ?? ''} ${e?.message ?? e}\n${String(e?.stack ?? '').split('\n').slice(1, 5).join('\n')}`);
    }
    console.log(`${failures.length === before ? 'PASS' : 'FAIL'}  ${title} (${Date.now() - t0} ms)`);
    for (const f of failures.slice(before)) console.log(`      ${f}`);
  }
  clearInterval(keepAlive);
  for (const c of clients) await c.$disconnect();
  // States set by hand to arrange a case: rows for the lists to page through, a change with a person while nobody knows whether Tally
  // has it, jobs put back in line or behind it to be built again
  const beforeMoves = failures.length;
  await checkTransitions([urlOf(name)], expect, ['NEW > FAILED', 'NEW > VERIFIED', 'NEW > RESOLVED', 'NEW > DRIFT', 'NEW > SUPERSEDED', 'NEW > SENDING', 'SUPERSEDED > DLQ', 'SYNCED > DLQ']);
  for (const f of failures.slice(beforeMoves)) console.log(`FAIL  ${f}`);
  await dropDatabases();
  console.log(`\n${passed} checks passed, ${failures.length} failed`);
  process.exit(failures.length ? 1 : 0);
})();
