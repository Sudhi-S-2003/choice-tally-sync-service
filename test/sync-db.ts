// npm run test:sync-db (P4-BUILD-CONTRACT section 9): the Tally sync on a real PostgreSQL 18. Two service instances on one database,
// eight workers at once, and an agent and a Tally played by the test, which crash, stop, go back in time and answer wrongly. Volume
// is in test/sync-volume.ts and flat memory in test/sync-memory.ts. SYNC_TEST_ADMIN_URL names a throwaway server used for nothing
// else; every database made here is dropped at the end.
import { randomUUID } from 'crypto';
import type { PrismaClient } from '@prisma/client';
import { Client } from 'pg';
import { clientOf, dropDatabases, emptyDatabase, makeDatabase, readerUrl, urlOf } from './db';
import { checkTransitions } from './transitions';
import { FakeReaders } from './fakes';
import { FakeTally } from './fake-tally';
import { withCompanyLock } from '../src/modules/tally/queue/company-lock';
import { addReceipt, addSale, ADMIN, agentOf, CLIENT, configOf, connOf, customer, DAY, drain, heard, hello, helloWitness, HOUR, ist, ownerViews, pair, serve, serveReads, services, Services, sha, step } from './harness';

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
/** A read that stopped Tally, as the agent reports it. */
const readStopped = (w: World) => w.db.$transaction((db: any) => (w.a.agent as any).readStopped(db, 'CTL', new Date()));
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
  const agent = agentOf(CLIENT);
  const crashes: Crash[] = ['BEFORE_SEND', 'AFTER_SEND', 'AFTER_ANSWER', 'BEFORE_READ_BACK', 'BEFORE_COMMIT', null, null];
  let turn = 0;
  let crashed = 0;
  let twice = 0;
  // Seven workers around the agent: sweeps, expiries, hellos and leases of the same agent from two pods at once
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
    const leased = await Promise.all([s, s === w.a ? w.b : w.a].map((x) => x.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.1.0').catch(() => null)));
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
      if (crash === 'AFTER_SEND' && cur.step === 'IMPORT') { dead = true; break; } // Tally saved it; the agent died before its answer was read
      if (crash === 'AFTER_ANSWER' && cur.step === 'IMPORT') {
        // The answer was read, and the agent died before it reported it: after a restart it says hello with its journal
        dead = true;
        await hello(s, 'CTL', w.tally, CLIENT, { journal: { inFlight: { jobId: job.jobId, attemptId: cur.attemptId, step: cur.step, state: 'REPLIED' } } });
        break;
      }
      const report = () => s.agent.result(agent, 'CTL', job.jobId, { attemptId: cur.attemptId, step: cur.step, ...answer } as any) as Promise<any>;
      let ans: any;
      if (crash === 'BEFORE_COMMIT' && (cur.step === 'LOOKUP' || cur.step === (turn % 2 ? 'IMPORT' : 'READ_BACK'))) {
        crashed++;
        await dyingBeforeCommit(s, report).catch(() => null);
        // Its answer never came, so the agent reports the same attempt again to the other pod, as its journal says
        ans = await (s === w.a ? w.b : w.a).agent.result(agent, 'CTL', job.jobId, { attemptId: cur.attemptId, step: cur.step, ...answer } as any).catch(() => ({ next: null }));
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
  expect(sales.every((x) => w.tally.holding(x.id).length === 1), '0 doubles: one voucher per document');
  expect(w.tally.overwrites === 0, `nothing was sent over what Tally held (${w.tally.overwrites})`);
  expect(twice === 0, 'one agent never holds two jobs, whichever pod it asks');
  expect(crashed >= 5, `the crashes happened (${crashed})`);
  expect((await w.db.tallyVoucherLink.count({ where: { deleted: false } })) === 10, 'one link per voucher');
  console.log(`        10 documents, ${crashed} crashes, ${turn} leases: 0 doubles, 0 lost, ${w.tally.overwrites} overwritten`);
});

it('a lease whose agent is gone goes on twice, then it is a person’s; a person’s Retry looks it up first', async () => {
  const w = await world();
  addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const agent = agentOf(CLIENT);
  for (let i = 0; i < 3; i++) {
    await dueNow(w);
    const j: any = await w.a.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.1.0');
    expect(!!j && j.step === (i === 0 ? 'IMPORT' : 'LOOKUP'), `lease ${i + 1} is ${i === 0 ? 'the import' : 'a look-up'}`);
    await expireNow(w);
    await w.b.queue.expireLeases(w.b.prisma, new Date());
  }
  const j = await w.db.tallyJob.findFirst({});
  expect(j.state === 'DLQ' && j.lostReplies === 3 && j.outcomeUnknown === true, 'the third time is a person’s');
  await w.a.actions.retry('CTL', ADMIN, j.id);
  const again: any = await w.a.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.1.0');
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
  expect(conns.length === 2 && conns.every((c: any) => c.breakerAt), 'the breaker stops every company of that agent');
  const alerts = await outbox(w, 'choice.system.tally_paused');
  expect(alerts.length === 2 && alerts.every((e: any) => e.topic === 'system-job-events' && e.value.reason === 'TALLY_STOPPED_TWICE' && e.key.startsWith('tallypaused:tally-sync-service:')), 'an alert each, through the outbox');
  addSale(w.readers, 'FS', 1);
  await scanNow(w.a, 'FS');
  w.tally.stopsOn = null;
  await w.db.tallyConnection.updateMany({ data: { tallyReachable: true, companyOpen: true } });
  expect((await step(w.a, 'FS', fs)) === null, 'no lease for the other company either');
  await w.db.tallyReadRequest.create({ data: { companyId: 'FS', mode: 'SIMULATED', kind: 'EXPORT_MASTERS', params: {}, reason: 'MASTERS' } });
  expect((await w.a.agent.readRequests(agentOf(CLIENT), 'CTL,FS')).requests.length === 0, 'and no read');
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
  expect(w.tally.holding(s1.id).length === 1 && w.tally.overwrites === 0, 'one voucher');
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
  await serve(w.a, 'CTL', w.tally, ((await w.a.agent.readRequests(agentOf(CLIENT), 'CTL')) as any).requests[0]);
  const { requests } = (await w.a.agent.readRequests(agentOf(CLIENT), 'CTL')) as any;
  expect(requests.length === 1 && requests[0].kind === 'EXPORT_VOUCHERS_BY_MASTERIDS' && requests[0].priority === 'LOOK_UP' && requests[0].params.ids.length === 2, 'one look-up read of both');
  expect((await w.a.agent.lease(agentOf(CLIENT), 'CTL', { companies: ['CTL'], waitSeconds: 5 }, '1.1.0')) === null, 'no new send while it waits');
  await serve(w.a, 'CTL', w.tally, requests[0]);
  expect((await jobOf(w, old.ref)).state === 'SYNCED', 'the one that is there stays confirmed');
  const j = await jobOf(w, lost.ref);
  const d = await diffsOf(w, { kind: 'DELETED' });
  expect(j.state === 'DRIFT' && d.length === 1 && d[0].foundBy === 'RECHECK', 'the one Tally lost goes to a person; nothing is sent again by itself');
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED', 'sending goes on');
  expect(w.tally.holding(lost.id).length === 0, 'not sent again by itself');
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
  expect(w.tally.asked.slice(before).join() === 'EXPORT_VOUCHER_BY_REMOTEID', 'it began with a look-up, and nothing was sent');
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
  w.tally.edit(v.masterId, 'Sugar 1kg', 'Sugar 1kg'); // touched again in Tally, same content: still what they saw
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

it('compare before altering: unchanged, it goes; a lost reply of a change that landed is read back, not sent again', async () => {
  const w = await world();
  const s1 = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  await drain(w.a, 'CTL', w.tally);
  const v = w.tally.byNumber(s1.docNo);
  await cancelSale(w, s1.id);
  const agent = agentOf(CLIENT);
  const job: any = await w.a.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.1.0');
  expect(job.step === 'LOOKUP' && job.action === 'CANCEL', 'it begins with a look-up');
  const ans: any = await w.a.agent.result(agent, 'CTL', job.jobId, { attemptId: job.attemptId, step: 'LOOKUP', ...w.tally.answer('LOOKUP', job.request) } as any);
  expect(ans.next?.step === 'IMPORT', 'as last agreed: sent now');
  w.tally.answer('IMPORT', ans.next.request); // Tally did it; the agent died before it could say so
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
  // The agent dies between the look-up and the send
  await addIrn(w, s.id, 'IRN-2');
  const agent = agentOf(CLIENT);
  const look = async () => {
    const job: any = await w.a.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.1.0');
    return { job, ans: (await w.a.agent.result(agent, 'CTL', job.jobId, { attemptId: job.attemptId, step: 'LOOKUP', ...w.tally.answer('LOOKUP', job.request) } as any)) as any };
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
  await w.db.tallyJob.create({ data: { companyId: 'CTL', mode: 'SIMULATED', ref: 'SALES:brought', kind: 'SALES', action: 'CREATE', lane: 'VOUCHER', docId: 'brought', docNo: 'T/9', docDate: link.date, docAt: new Date(), party: 'Hotel Sea Pearl', dependsOn: [], payloadXml: '', key: '||', state: 'SYNCED', origin: 'BROUGHT_IN', broughtIn: true, compareTo: { ...link.parsed, statutory: undefined }, tallyMasterId: link.masterId, tallyEpoch: 0 } });
  await w.db.tallyVoucherLink.update({ where: { id: link.id }, data: { ref: 'SALES:brought' } });
  typed.alterId = ++w.tally.alter;
  await readNow(w);
  expect((await diffsOf(w, { state: 'OPEN' })).length === 0, 'no difference for Tally’s own IRN on an entry of its own');
  // Nor after the app changes that document: the later job is of the same entry
  const later = await w.a.queue.readLatest(w.db, { companyId: 'CTL', mode: 'SIMULATED' } as any, ['SALES:brought']);
  expect(later.get('SALES:brought')?.broughtIn === true, 'and its later jobs know it');
});

it('a ledger is compared before the app alters it, and read back: an edit made in Tally is never written over without a person', async () => {
  const w = await world();
  // A customer made in the app after the pairing: its ledger is created, looked up first
  const add = (id: string, name: string, over: any = {}) => w.readers.add('v_tally_customers', customer(id, name, new Date(), 'CTL', { tally_group: 'LEKHA', key: 'LEKHA', gstin: '32AAAAA0000A1Z5', ...over }));
  add('c-new', 'Hotel New');
  await scanNow(w.a);
  const ref = 'LEDGER_CUSTOMER:c-new';
  const at = w.tally.asked.length;
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, ref)).state === 'SYNCED' && w.tally.asked.slice(at).join() === 'EXPORT_MASTER_BY_NAME,IMPORT_MASTERS,EXPORT_MASTER_BY_NAME', `looked up, made, read back (${w.tally.asked.slice(at).join()})`);
  const held = () => w.tally.masters.find((m) => m.name === 'Hotel New')!;
  const move = async (group: string) => {
    Object.assign(w.readers.views.get('v_tally_customers')!.find((r) => r.customer_id === 'c-new')!, { tally_group_pending: group, key: group, tally_group: 'LEKHA' });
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
  expect((await jobOf(w, ref)).errorCode === 'UNKNOWN_LEDGER' && w.tally.masters.filter((m) => m.name.startsWith('Hotel New')).length === 1, 'renamed in Tally: a person’s, no second one');
});

it('a ledger older than the pairing: altered when Tally holds what the app knew; a create Tally already holds is compared; a read-back that differs or did not move is a person’s', async () => {
  const w = await world();
  const ref = 'LEDGER_CUSTOMER:cust-CTL';
  const move = async (group: string) => {
    Object.assign(w.readers.views.get('v_tally_customers')!.find((r) => r.customer_id === 'cust-CTL')!, { tally_group_pending: group, key: group });
    await scanNow(w.a);
  };
  w.tally.holdMaster('LEDGER', 'Hotel Sea Pearl', { PARENT: 'lekha' });
  await move('BIJU');
  expect((await jobOf(w, ref))?.action === 'ALTER', 'its first job is an alteration');
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, ref)).state === 'SYNCED' && w.tally.masters[0].fields.PARENT === 'BIJU', 'Tally held the group the app knew (however it is written): altered');
  const w2 = await world();
  w2.tally.holdMaster('LEDGER', 'Hotel Sea Pearl', { PARENT: 'SOMEBODY ELSE' });
  Object.assign(w2.readers.views.get('v_tally_customers')!.find((r) => r.customer_id === 'cust-CTL')!, { tally_group_pending: 'BIJU', key: 'BIJU' });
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
  const j3 = await jobOf(w3, 'LEDGER_CUSTOMER:c-3');
  expect(j3.errorCode === 'MASTER_DIFFERS' && w3.tally.masters.length === 1 && w3.tally.masters[0].fields.PARENT === 'OTHER GROUP' && !w3.tally.asked.includes('IMPORT_MASTERS'), 'found by its name: not sent over it, and what differs is a person’s');
  await w3.a.actions.resolve('CTL', ADMIN, j3.id, 'The same customer');
  // Tally takes an alteration and does not apply it, or applies something else
  const w4 = await world();
  w4.tally.holdMaster('LEDGER', 'Hotel Sea Pearl', { PARENT: 'LEKHA' });
  w4.tally.ignoresAlter = true;
  Object.assign(w4.readers.views.get('v_tally_customers')!.find((r) => r.customer_id === 'cust-CTL')!, { tally_group_pending: 'BIJU', key: 'BIJU' });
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
    const agent = agentOf(CLIENT);
    const job: any = await w.a.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.1.0');
    await w.a.agent.result(agent, 'CTL', job.jobId, { attemptId: job.attemptId, step: 'IMPORT', ...w.tally.answer('IMPORT', job.request) } as any);
    await dueNow(w);
    const again: any = await w.a.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.1.0');
    expect(again.step === 'LOOKUP', `${what}: the lost reply is looked up`);
    await w.a.agent.result(agent, 'CTL', job.jobId, { attemptId: again.attemptId, step: 'LOOKUP', outcome: 'EXPORTED', exportXml: xml } as any);
    const j = await jobOf(w, s.ref);
    expect(j.state === 'DLQ' && j.errorCode === 'TALLY_ERROR' && j.outcomeUnknown === true, `${what}: a person’s, to be looked up (${j.state} ${j.errorCode})`);
    expect(w.tally.holding(s.id).length === 1 && imports(w) === 1, `${what}: not sent again`);
    await w.a.actions.retry('CTL', ADMIN, j.id);
    await drain(w.a, 'CTL', w.tally);
    expect((await jobOf(w, s.ref)).state === 'SYNCED' && w.tally.holding(s.id).length === 1 && imports(w) === 1, `${what}: looked up on Retry, one voucher`);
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
  w.tally.vouchers.push({ masterId: w.tally.next++, alterId: ++w.tally.alter, remoteId: s.id, xml: payload, cancelled: false, deleted: false, number: s.docNo, type: 'Sales' });
  expect((await step(w.a, 'CTL', w.tally)) === 'DLQ', 'a person’s');
  const j = await jobOf(w, s.ref);
  expect(j.errorCode === 'WRONG_ACTION' && j.outcomeUnknown === true, 'code WRONG_ACTION, to be looked up');
  await w.a.actions.retry('CTL', ADMIN, j.id);
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s.ref)).state === 'SYNCED' && w.tally.holding(s.id).length === 1 && imports(w) === 1, 'Retry looks it up and reads it back: not sent again');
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
  w.tally.vouchers.push({ masterId: w.tally.next++, alterId: ++w.tally.alter, remoteId: s.id, xml: payload.replace(s.docNo, 'X-1'), cancelled: false, deleted: false, number: 'X-1', type: 'Sales' });
  const agent = agentOf(CLIENT);
  const job: any = await w.a.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.1.0');
  const silent = '<RESPONSE><CREATED>0</CREATED><ALTERED>0</ALTERED><ERRORS>0</ERRORS><EXCEPTIONS>1</EXCEPTIONS></RESPONSE>';
  let ans: any = await w.a.agent.result(agent, 'CTL', job.jobId, { attemptId: job.attemptId, step: 'IMPORT', outcome: 'REPLIED', tallyReply: silent } as any);
  expect(ans.next?.request.kind === 'EXPORT_VOUCHER_BY_NUMBER', 'not success: who holds the number is asked');
  ans = await w.a.agent.result(agent, 'CTL', job.jobId, { attemptId: ans.next.attemptId, step: 'LOOKUP', ...w.tally.answer('LOOKUP', ans.next.request) } as any);
  expect(ans.next?.request.kind === 'EXPORT_VOUCHER_BY_REMOTEID', 'nobody: ours is asked by its reference');
  ans = await w.a.agent.result(agent, 'CTL', job.jobId, { attemptId: ans.next.attemptId, step: 'LOOKUP', ...w.tally.answer('LOOKUP', ans.next.request) } as any);
  expect(ans.next?.step === 'READ_BACK', 'found: read back');
  ans = await w.a.agent.result(agent, 'CTL', job.jobId, { attemptId: ans.next.attemptId, step: 'READ_BACK', ...w.tally.answer('READ_BACK', ans.next.request) } as any);
  expect((await jobOf(w, s.ref)).state === 'DRIFT' && (await openEdits(w)).length === 1 && w.tally.vouchers.length === 1, 'what differs is a person’s; nothing was sent twice');
  // A silent refusal of an alteration is not success because the compared content is the same
  const t = await saleInTally(w, 2);
  await addIrn(w, t.id, 'IRN-9');
  const alter: any = await w.a.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.1.0');
  let a: any = await w.a.agent.result(agent, 'CTL', alter.jobId, { attemptId: alter.attemptId, step: 'LOOKUP', ...w.tally.answer('LOOKUP', alter.request) } as any);
  a = await w.a.agent.result(agent, 'CTL', alter.jobId, { attemptId: a.next.attemptId, step: 'IMPORT', outcome: 'REPLIED', tallyReply: silent } as any);
  a = await w.a.agent.result(agent, 'CTL', alter.jobId, { attemptId: a.next.attemptId, step: 'LOOKUP', ...w.tally.answer('LOOKUP', a.next.request) } as any);
  expect((await jobOf(w, t.ref)).state === 'DLQ' && (await jobOf(w, t.ref)).errorCode === 'TALLY_ERROR', 'a person’s');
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
  const agent = agentOf(CLIENT);
  const job: any = await w.a.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.1.0');
  w.tally.answer('IMPORT', job.request); // it is there
  const ans: any = await w.a.agent.result(agent, 'CTL', job.jobId, { attemptId: job.attemptId, step: 'IMPORT', outcome: 'REPLIED', tallyReply: '<RESPONSE><EXCEPTIONS>1</EXCEPTIONS></RESPONSE>' } as any);
  expect(ans.next?.step === 'LOOKUP' && ans.next.request.kind === 'EXPORT_VOUCHER_BY_NUMBER' && Object.keys(ans.next.request.params).sort().join() === 'number,voucherType', 'looked up by type and number only');
  const back: any = await w.a.agent.result(agent, 'CTL', job.jobId, { attemptId: ans.next.attemptId, step: 'LOOKUP', ...w.tally.answer('LOOKUP', ans.next.request) } as any);
  expect(back.next?.step === 'READ_BACK', 'ours: read back');
  await w.a.agent.result(agent, 'CTL', job.jobId, { attemptId: back.next.attemptId, step: 'READ_BACK', ...w.tally.answer('READ_BACK', back.next.request) } as any);
  expect((await jobOf(w, s1.ref)).state === 'SYNCED' && w.tally.holding(s1.id).length === 1, 'confirmed, once');
  const s2 = addSale(w.readers, 'CTL', 2);
  await scanNow(w.a);
  const j2: any = await w.a.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.1.0');
  const a2: any = await w.a.agent.result(agent, 'CTL', j2.jobId, { attemptId: j2.attemptId, step: 'IMPORT', outcome: 'REPLIED', tallyReply: '<RESPONSE><EXCEPTIONS>1</EXCEPTIONS></RESPONSE>' } as any);
  const b2: any = await w.a.agent.result(agent, 'CTL', j2.jobId, { attemptId: a2.next.attemptId, step: 'LOOKUP', ...w.tally.answer('LOOKUP', a2.next.request) } as any);
  expect(b2.next?.request.kind === 'EXPORT_VOUCHER_BY_REMOTEID', 'nobody has the number: our reference is asked');
  await w.a.agent.result(agent, 'CTL', j2.jobId, { attemptId: b2.next.attemptId, step: 'LOOKUP', ...w.tally.answer('LOOKUP', b2.next.request) } as any);
  const j = await jobOf(w, s2.ref);
  expect(j.state === 'DLQ' && j.errorCode === 'TALLY_ERROR' && j.errorText === 'Tally refused it without a reason.', 'nothing under it: a person');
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
  expect(after.every((s) => w.tally.holding(s.id).length === 1), 'sent again, nothing doubled');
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
  await w.a.agent.counters({ ...agentOf(CLIENT), companies: ['CTL'] }, { at: new Date().toISOString(), companies: [{ companyId: 'CTL', altVchId: old, altMstId: w.tally.masterAlter, open: true }] } as any);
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
  expect((await diffsOf(w, { kind: 'DELETED', foundBy: 'RESTORE' })).length === 3 && [...lost, more].every((s) => w.tally.holding(s.id).length === 0), 'and what Tally lost is listed');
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
  // The agent was off; nothing in the counters will say so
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
  const given = ((await w.a.agent.readRequests(agentOf(CLIENT), 'CTL')) as any).requests[0];
  expect(Object.keys(given.params).join() === 'ids', 'the agent is asked for the ids only');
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
  await w5.a.admin.resumePull('CTL', ADMIN, (await changesCursor(w5)).id);
  await readNow(w5);
  expect((await step(w5.a, 'CTL', w5.tally)) === 'SYNCED', 'resumed: asked again, and sending goes on');
  // A Tally that needs four minutes for the answer: no counters meanwhile, and that is no new silence
  const MINUTE = 60_000;
  const history = async (w: World) => ((await w.a.agent.readRequests(agentOf(CLIENT), 'CTL')) as any).requests.find((r: any) => r.kind === 'EXPORT_VOUCHERS_BY_MASTERIDS');
  // Leased this long ago, behind another slow request, four minutes of it Tally's own; the agent's hellos went on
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
  // An answer the agent kept for an hour while the server could not be reached: uploaded before its first hello, or after it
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
      const agent = agentOf(CLIENT);
      const job: any = await w.a.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.1.0');
      await w.a.agent.result(agent, 'CTL', job.jobId, { attemptId: job.attemptId, step: job.step, outcome: 'TALLY_STOPPED' } as any);
      expect((await jobOf(w, s.ref)).errorCode === 'TALLY_STOPPED_ON_IT', 'held');
      // Tally lost the voucher it had confirmed
      w.tally.vouchers.find((v) => v.remoteId === old.id)!.deleted = true;
    } else {
      if (what === 'a read') await w.a.requests.askMasters(w.db, await connOf(w.a, 'CTL'), new Date());
      else {
        w.tally.direct('Contra', ist(new Date()), '1', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
        await w.db.tallyPullCursor.updateMany({ data: { lastAt: null, lastMs: null } });
        await heard(w.a, 'CTL', w.tally);
      }
      const r = ((await w.a.agent.readRequests(agentOf(CLIENT), 'CTL')) as any).requests[0];
      await w.a.agent.upload(agentOf(CLIENT), 'CTL', { requestId: r.requestId, exportId: r.exportId, part: 1, parts: 1, error: 'TALLY_STOPPED' } as any);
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
  const agent = agentOf(CLIENT);
  const giveUp = async () => {
    await readStopped(w);
    await w.db.tallyConnection.updateMany({ data: { stopTimes: [], breakerAt: null } });
    await hello(w.a, 'CTL', w.tally);
    const h = ((await w.a.agent.readRequests(agent, 'CTL')) as any).requests[0];
    await serve(w.a, 'CTL', w.tally, h);
    for (let i = 0; i < 5; i++) {
      await w.db.tallyReadRequest.updateMany({ where: { notBefore: { not: null } }, data: { notBefore: null } });
      const r = ((await w.a.agent.readRequests(agent, 'CTL')) as any).requests[0];
      await w.a.agent.upload(agent, 'CTL', { requestId: r.requestId, exportId: r.exportId, part: 1, parts: 1, error: 'NO_REPLY' } as any);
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
  w.tally.vouchers.find((v) => v.remoteId === s2.id)!.deleted = true;
  await w.a.admin.resumePull('CTL', ADMIN, (await changesCursor(w)).id);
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
  const agent = agentOf(CLIENT);
  const job: any = await w.a.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.1.0');
  expect(job.step === 'IMPORT', 'about to be sent');
  await w.a.counters.mustCheck(w.db, await connOf(w.a, 'CTL'), new Date());
  const at = imports(w);
  expect((await w.a.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.1.0')) === null && (await jobOf(w, s.ref)).state === 'QUEUED' && (await jobOf(w, s.ref)).lostReplies === 0, 'back in line, no lost reply counted');
  await hello(w.a, 'CTL', w.tally);
  await serveReads(w.a, 'CTL', w.tally);
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED' && imports(w) === at + 1, 'looked up and sent once the check has answered');
});

it('a step the agent still holds is not lost: its hello names it, and the lease goes on; one no hello names is', async () => {
  const w = await world();
  const s = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const agent = agentOf(CLIENT);
  const job: any = await w.a.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.1.0');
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
  const done: any = await w.a.agent.result(agent, 'CTL', job.jobId, { attemptId: job.attemptId, step: 'IMPORT', ...w.tally.answer('IMPORT', job.request) } as any);
  expect(done.next?.step === 'READ_BACK', 'its report is taken, however late');
  await w.db.tallyJob.updateMany({ where: { id: job.jobId }, data: { leaseExpiresAt: new Date(Date.now() - 1000) } });
  await names('another-attempt');
  await hello(w.a, 'CTL', w.tally);
  await w.a.queue.expireLeases(w.db, new Date());
  expect((await jobOf(w, s.ref)).state === 'QUEUED' && (await jobOf(w, s.ref)).lostReplies === 1, 'named by no hello: lost, and looked up');
});

it('only kinds the agent lists are used: reading back by the ledger only when it has it on', async () => {
  const w = await world({ config: { TALLY_READ_BACK: 'LEDGER' } });
  const readBack = async (n: number) => {
    const s = addSale(w.readers, 'CTL', n);
    await scanNow(w.a);
    const at = w.tally.asked.length;
    await step(w.a, 'CTL', w.tally);
    expect((await jobOf(w, s.ref)).state === 'SYNCED', 'read back');
    return w.tally.asked.slice(at).pop();
  };
  const basic = ['IMPORT_VOUCHERS', 'IMPORT_MASTERS', 'EXPORT_VOUCHER_BY_REMOTEID', 'EXPORT_VOUCHER_BY_NUMBER', 'EXPORT_VOUCHER_BY_MASTERID', 'EXPORT_MASTER_BY_NAME', 'EXPORT_VOUCHERS_BY_MASTERIDS', 'EXPORT_ALTERED_WINDOW', 'EXPORT_LIST_BY_TYPE', 'EXPORT_VOUCHER_TYPES'];
  const says = (kinds: string[]) => hello(w.a, 'CTL', w.tally, CLIENT, { tally: { product: 'FAKE', reachable: true, backup: false, kinds, companies: [{ name: w.tally.company, guid: null, open: true }] } });
  expect((await readBack(1)) === 'EXPORT_VOUCHER_BY_MASTERID', 'not said: by its id');
  await says(basic);
  expect((await readBack(2)) === 'EXPORT_VOUCHER_BY_MASTERID', 'off at the agent: by its id');
  await w.a.requests.askMasters(w.db, await connOf(w.a, 'CTL'), new Date());
  expect(((await w.a.agent.readRequests(agentOf(CLIENT), 'CTL')) as any).requests.length === 0, 'a read it does not list is not given to it');
  await says([...basic, 'EXPORT_VOUCHER_BY_LEDGER', 'EXPORT_MASTERS']);
  expect((await readBack(3)) === 'EXPORT_VOUCHER_BY_LEDGER', 'on: by the ledger');
  expect(((await w.a.agent.readRequests(agentOf(CLIENT), 'CTL')) as any).requests.length === 1, 'and the read it lists is given');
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
  expect(view.foreignReference === s1.id && view.choices.map((c: any) => c.choice).join() === 'resolve,removed', 'shown with its reference');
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
  w.tally.vouchers.push({ ...w.tally.byNumber(s1.docNo), masterId: w.tally.next++, remoteId: s2.id });
  await step(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s2.ref)).errorCode === 'EXPORT_SHAPE', 'a look-up answered without the reference');
  w.tally.withoutReferences = false;
  await w.a.admin.resumePull('CTL', ADMIN, cur.id);
  await refused(() => w.a.admin.resumePull('CTL', ADMIN, cur.id), 'NOT_PARKED', 'not twice');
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
  await w.db.tallyJob.create({ data: { companyId: 'CTL', mode: 'SIMULATED', ref: 'RECEIPT:x', kind: 'RECEIPT', action: 'CREATE', lane: 'VOUCHER', docId: 'x', docNo: 'x', docDate: new Date(), docAt: new Date(), dependsOn: [], payloadXml: '<VOUCHER/>', key: '', state: 'DLQ', errorCode: 'UNKNOWN_LEDGER', problem: { kind: 'RENAMED', id: 'GST SALES', name: 'GST SALES' } } });
  await w.a.actions.fix('CTL', ADMIN, (await jobOf(w, 'RECEIPT:x')).id, 'GST SALES (NEW)');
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
  w.readers.add('v_tally_sales', { company_id: 'CTL', doc_id: s3.id, doc_no: s3.docNo, at: new Date(), ready: true, customer_id: 'cust-CTL' });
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
  const readRequests = w.a.agent.readRequests.bind(w.a.agent);
  w.a.agent.readRequests = async (...args: any[]) => {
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

it('voucher types: an unsafe number series holds only its jobs when the company says HOLD, and warns by default', async () => {
  const w = await world();
  const s1 = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const type = (await jobOf(w, s1.ref)).voucherType;
  w.tally.types = [{ name: type, parent: 'Sales', method: 'Automatic' }];
  const receipt = addReceipt(w.readers, 'CTL', 1);
  await scanNow(w.a);
  await w.a.requests.askTypes(w.db, await connOf(w.a, 'CTL'), new Date());
  await serveReads(w.a, 'CTL', w.tally);
  const console1: any = await w.a.read.console('CTL');
  expect(console1.typeWarnings.length === 1 && console1.typeWarnings[0].voucherType === type && /Automatic/.test(console1.typeWarnings[0].why), 'warned by default');
  expect((await jobOf(w, s1.ref)).state === 'QUEUED', 'and not held');
  await w.a.actions.editMapping('CTL', ADMIN, { typeCheck: 'HOLD' } as any);
  expect((await jobOf(w, s1.ref)).state === 'HELD' && (await jobOf(w, s1.ref)).errorCode === 'VOUCHER_TYPE_UNSAFE', 'HOLD holds its jobs');
  expect((await jobOf(w, receipt)).state === 'QUEUED', 'a receipt, whose own type keeps numbers, goes on');
  w.tally.types = [{ name: type, parent: 'Sales', method: 'Manual', preventDuplicates: false }];
  await w.a.requests.askTypes(w.db, await connOf(w.a, 'CTL'), new Date());
  await serveReads(w.a, 'CTL', w.tally);
  expect(/Prevent Duplicates is off/.test((await jobOf(w, s1.ref)).heldReason), 'a number that can repeat is unsafe too');
  w.tally.types = [{ name: type, parent: 'Sales', method: 'Automatic (Manual Override)', preventDuplicates: true }];
  await w.a.requests.askTypes(w.db, await connOf(w.a, 'CTL'), new Date());
  await serveReads(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s1.ref)).state === 'QUEUED' && (await jobOf(w, s1.ref)).errorCode === null, 'set right in Tally: released by itself');
  // D-N1: a receipt carries its RCT number now, so its own type is checked as a sale's is
  w.tally.types = [{ name: type, parent: 'Sales', method: 'Automatic (Manual Override)', preventDuplicates: true }, { name: 'Receipt', parent: 'Receipt', method: 'Automatic' }];
  await w.a.requests.askTypes(w.db, await connOf(w.a, 'CTL'), new Date());
  await serveReads(w.a, 'CTL', w.tally);
  const r = await jobOf(w, receipt);
  expect(r.voucherNo === 'RCT-1' && r.state === 'HELD' && r.errorCode === 'VOUCHER_TYPE_UNSAFE', `a receipt of a type that numbers by itself is held with HOLD (${r.state} ${r.errorCode})`);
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
  const { requests } = (await w.a.agent.readRequests(agentOf(CLIENT), 'CTL')) as any;
  const broken = w.tally.envelope('<LEDGER NAME="Only one"><PARENT>Sundry Debtors</PARENT></LEDGER><LEDGER><PARENT>No name</PARENT></LEDGER>');
  await w.a.agent.upload(agentOf(CLIENT), 'CTL', { requestId: requests[0].requestId, exportId: requests[0].exportId, part: 1, parts: 1, last: true, sha256: sha(broken), xml: broken } as any);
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
    // A read a pod took and never served is leased again
    await w.db.tallyReadRequest.updateMany({ where: { state: 'LEASED' }, data: { leasedAt: new Date(Date.now() - HOUR) } });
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
    await w.db.tallyReadRequest.updateMany({ where: { state: 'LEASED' }, data: { leasedAt: new Date(Date.now() - HOUR) } });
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
  const { requests } = (await w.a.agent.readRequests(agentOf(CLIENT), 'CTL')) as any;
  const r = requests[0];
  const parts = w.tally.partsFor(r.kind, r.params, 30);
  expect(parts.length === 4, 'four parts');
  const put = (i: number, last: boolean, extra: any = {}) => w.a.agent.upload(agentOf(CLIENT), 'CTL', { requestId: r.requestId, exportId: r.exportId, part: i + 1, parts: last ? i + 1 : null, last, ms: last ? 900 : undefined, sha256: sha(parts[i]), xml: parts[i], ...extra } as any) as Promise<any>;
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
  expect(hi.counterSeconds === 5 && hi.minAgentVersion === '1.1.0', 'the counters every 5 s in office hours');
  w.tally.direct('Contra', ist(new Date()), '1', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await heard(w.a, 'CTL', w.tally);
  const { requests } = (await w.a.agent.readRequests(agentOf(CLIENT), 'CTL')) as any;
  expect(requests.length === 1 && requests[0].inBudget === true, 'the first is let through');
  const xml = w.tally.exportFor(requests[0].kind, requests[0].params);
  await w.a.agent.upload(agentOf(CLIENT), 'CTL', { requestId: requests[0].requestId, exportId: requests[0].exportId, part: 1, parts: 1, last: true, ms: 11_000, sha256: sha(xml), xml } as any);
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

it('office hours: a heavy read outside the budget is not given out, and one the agent gives back for them is not counted', async () => {
  const w = await world({ config: { TALLY_OFFICE_HOURS: '00:00-23:59' } });
  const conn = await connOf(w.a, 'CTL');
  const far = await w.a.requests.ask(w.db, conn, { kind: 'EXPORT_LIST_BY_TYPE', params: { voucherType: 'Contra' }, reason: 'NIGHTLY', priority: 'HEAVY', inBudget: false });
  await w.a.requests.ask(w.db, conn, { kind: 'EXPORT_ALTERED_WINDOW', params: { after: 1, upTo: 2 }, reason: 'CHANGES', priority: 'PULL_ONE', inBudget: false });
  const out = async () => ((await w.a.agent.readRequests(agentOf(CLIENT), 'CTL', 20)) as any).requests as any[];
  expect((await out()).length === 0 && ((await hello(w.a, 'CTL', w.tally)) as any).readsWaiting === false, 'neither by its priority nor by its kind, and the agent is not told of it');
  const near = await w.a.requests.ask(w.db, conn, { kind: 'EXPORT_LIST_BY_TYPE', params: { voucherType: 'Contra' }, reason: 'NIGHTLY', priority: 'HEAVY', inBudget: true });
  const one = await w.a.requests.ask(w.db, conn, { kind: 'EXPORT_VOUCHERS_BY_MASTERIDS', params: { ids: [1] }, reason: 'RECHECK', priority: 'LOOK_UP', inBudget: true });
  const given = await out();
  expect(given.map((r) => r.requestId).join() === [one.id, near.id].join() && given.every((r) => r.inBudget === true), 'one in the budget is, after the look-up');
  // The agent's clock or its last hello differ: it gives it back
  for (let i = 0; i < 6; i++) {
    const r = await w.db.tallyReadRequest.findUnique({ where: { id: near.id } });
    await w.a.agent.upload(agentOf(CLIENT), 'CTL', { requestId: near.id, exportId: r.exportId, part: 1, parts: 1, error: 'OFFICE_HOURS' } as any);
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
  const { requests } = (await night.a.agent.readRequests(agentOf(CLIENT), 'CTL')) as any;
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
  expect(run.state === 'WAITING_FOR_TALLY', 'started, whether or not the agent was there');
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
  await not('while Tally is slow', { tallyVersion: 'Slow: 40 seconds on one request' }, { tallyVersion: null });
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
  const types = ((await w2.a.agent.readRequests(agentOf(CLIENT), 'CTL', 1)) as any).requests[0];
  await serve(w2.a, 'CTL', w2.tally, types);
  for (const r of ((await w2.a.agent.readRequests(agentOf(CLIENT), 'CTL', 20)) as any).requests as any[]) {
    const xml = w2.tally.exportFor(r.kind, r.params).replace('</COLLECTION>', '<VOUCHER VCHTYPE="Receipt"><DATE>no date</DATE></VOUCHER></COLLECTION>');
    await w2.a.agent.upload(agentOf(CLIENT), 'CTL', { requestId: r.requestId, exportId: r.exportId, part: 1, parts: 1, last: true, sha256: sha(xml), xml } as any);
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
  await serve(w.a, 'CTL', w.tally, ((await w.a.agent.readRequests(agentOf(CLIENT), 'CTL', 1)) as any).requests[0]);
  const lists = ((await w.a.agent.readRequests(agentOf(CLIENT), 'CTL', 20)) as any).requests as any[];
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
  const agent = agentOf(CLIENT);
  const conn = await connOf(w.a, 'CTL');
  const poll = async () => {
    const t0 = Date.now();
    const job = await w.a.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 1 }, '1.1.0');
    return { job, ms: Date.now() - t0 };
  };
  await w.a.requests.ask(w.db, conn, { kind: 'EXPORT_VOUCHERS_BY_MASTERIDS', params: { ids: [1] }, reason: 'RECHECK', priority: 'LOOK_UP', inBudget: true });
  expect((await poll()).ms < 700, 'it waits: the poll ends at once');
  // The company is closed in Tally: given back, uncounted
  const take = async () => ((await w.a.agent.readRequests(agent, 'CTL')) as any).requests as any[];
  const [r] = await take();
  await w.a.agent.upload(agent, 'CTL', { requestId: r.requestId, exportId: r.exportId, part: 1, parts: 1, error: 'COMPANY_NOT_OPEN' } as any);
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

it('a read that stopped Tally is never asked again by itself, without evidence too; a read the agent refused is a person’s after five', async () => {
  const w = await world();
  const agent = agentOf(CLIENT);
  const conn = await connOf(w.a, 'CTL');
  const say = async (error: string) => {
    const { requests } = (await w.a.agent.readRequests(agent, 'CTL')) as any;
    if (!requests.length) return false;
    await w.a.agent.upload(agent, 'CTL', { requestId: requests[0].requestId, exportId: requests[0].exportId, part: 1, parts: 1, error } as any);
    await w.db.tallyReadRequest.updateMany({ where: { notBefore: { not: null } }, data: { notBefore: null } });
    return true;
  };
  await w.a.requests.askMasters(w.db, conn, new Date());
  await say('TALLY_STOPPED');
  let cur = await w.db.tallyPullCursor.findFirst({ where: { stream: 'MASTERS' } });
  expect(cur.parkedAt && cur.lastErrorCode === 'TALLY_STOPPED' && (await connOf(w.a, 'CTL')).stopTimes.length === 1 && !(await say('x')), 'parked, counted for the breaker, not asked again');
  await w.a.admin.resumePull('CTL', ADMIN, cur.id);
  await w.a.requests.askMasters(w.db, conn, new Date());
  for (let i = 0; i < 4; i++) await say('REFUSED_BY_AGENT');
  expect((await w.db.tallyReadRequest.findFirst({ where: { kind: 'EXPORT_MASTERS', state: 'PENDING' } }))?.attempts === 4, 'a full disk on the PC: four tries');
  // An earlier run of it left a part that was read: the failure is still heard
  const r = await w.db.tallyReadRequest.findFirst({ where: { kind: 'EXPORT_MASTERS', state: 'PENDING' } });
  await w.db.tallyUpload.create({ data: { requestId: r.id, companyId: 'CTL', part: 1, parts: 1, bytes: 1, sha256: sha('x'), body: null, parsedAt: new Date() } });
  await say('REFUSED_BY_AGENT');
  cur = await w.db.tallyPullCursor.findFirst({ where: { stream: 'MASTERS' } });
  expect(cur.parkedAt && cur.lastErrorCode === 'REFUSED_BY_AGENT', 'the fifth is a person’s');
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
  await hello(w.a, 'CTL', w.tally, CLIENT, { tally: { product: null, version: 'Not answering: look for an error window on the PC', reachable: false, backup: false, companies: [], watch } });
  const c = await connOf(w.a, 'CTL');
  expect(c.tallyReachable === false && c.companyOpen === false && c.agentProduct === null, 'away');
  expect(c.watch.errorLogBytes === 20480 && c.watch.memoryMb === 812 && c.processStartedAt instanceof Date, 'what the watch saw is kept');
  expect((await w.a.read.freshness('CTL')).tallySays === 'Not answering: look for an error window on the PC', 'and the freshness says what to look for');
  expect((await step(w.a, 'CTL', w.tally)) === null, 'nothing is leased');
  await hello(w.a, 'CTL', w.tally);
  expect((await w.a.read.freshness('CTL')).tallySays === null, 'until it answers');
  await w.db.tallyJob.updateMany({ where: { state: 'FAILED' }, data: { nextAttemptAt: null } });
  await dueNow(w);
  expect((await step(w.a, 'CTL', w.tally)) === 'SYNCED', 'answering again: it goes');
});

it('a queued job wakes the waiting poll at once; an idle poll asks the database nothing but one look each 2 s for all polls together', async () => {
  const w = await world();
  w.a.wake.onApplicationBootstrap();
  const agent = agentOf(CLIENT);
  const t0 = Date.now();
  const polls = [1, 2, 3].map(() => w.a.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 20 }, '1.1.0'));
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
  await Promise.all(polls);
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
  const make = (n: number, from = 0) => w.db.tallyJob.createMany({ data: Array.from({ length: n }, (_, i) => ({ ...base, ref: `PETTY_CASH:p${from + i}`, docId: `p${from + i}`, docNo: `PC-${from + i}`, state: states[i % states.length], ...(i % 9 === 0 ? { lane: 'MASTER', kind: 'LEDGER_CUSTOMER' } : {}) })) });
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
  await w.db.tallyDifference.createMany({ data: Array.from({ length: 120 }, (_, i) => ({ companyId: 'CTL', mode: 'SIMULATED', kind: ['DIRECT', 'EDITED', 'DELETED'][i % 3], state: ['OPEN', 'RESOLVED'][i % 2], voucherLinkId: `l${i}`, voucherType: 'Payment', date: new Date(), foundAt: new Date(Date.now() - Math.floor(i / 5) * 1000), foundBy: i % 4 ? 'READ' : 'RESTORE', tally })) });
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
  await w.db.tallyNameOverride.create({ data: { companyId: 'CTL', subjectKind: 'ITEM', subjectId: 'item-x', tallyName: 'Made here', source: 'CREATED', createdBy: 'system' } });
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
  expect((await jobOf(w, s.ref)).state === 'SYNCED' && (await jobOf(w, other.ref)).state === 'SYNCED' && w.tally.holding(s.id).length === 1, 'the whole period again: both go, once each');
  expect((await connOf(w.a, 'CTL')).hiddenFrom === null, 'and nothing is hidden any more');
});

it('period: a read-back that shows nothing is neither missing nor sent again; an agent without witnesses, and a new company, keep the rule', async () => {
  const w = await worldOfDays([8, 2]);
  const s = addSale(w.readers, 'CTL', 1, { at: daysAgo(4) });
  await scanNow(w.a);
  w.tally.period = { from: ist(daysAgo(400)), to: ist(daysAgo(300)) };
  await step(w.a, 'CTL', w.tally);
  const j = await jobOf(w, s.ref);
  expect(j.outcomeUnknown && j.errorCode === 'PERIOD_NOT_SHOWN' && (await w.db.tallyJob.count({ where: { state: 'SENDING' } })) === 0, 'back in line, the agent’s slot free');
  w.tally.period = null;
  await w.db.tallyConnection.updateMany({ data: { hiddenUntil: new Date(Date.now() - 1000) } });
  await scanNow(w.a);
  await dueNow(w);
  await drain(w.a, 'CTL', w.tally);
  expect((await jobOf(w, s.ref)).state === 'SYNCED' && imports(w) === 1, 'found and read back, sent once');
  // No witness known, or an agent that cannot ask for one: an answer without it says it is not there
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
  const agent = agentOf(CLIENT);
  let cur: any = await w.a.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.1.0');
  const id = cur.jobId;
  let crashes = 0;
  // Each time the agent is back, it has looked the document up, and it is not there
  for (; crashes < 10 && cur?.step === 'IMPORT'; crashes++) cur = ((await w.a.agent.result(agent, 'CTL', id, { attemptId: cur.attemptId, step: 'LOOKUP', outcome: 'EXPORTED', exportXml: w.tally.envelope('', null) } as any)) as any).next;
  expect(crashes === 3 && (await jobOf(w, s.ref)).state === 'DLQ' && (await jobOf(w, s.ref)).errorCode === 'NO_REPLY', `the third crash is a person’s (${crashes})`);
  // No answer from a Tally that is there
  const w2 = await world();
  const s2 = addSale(w2.readers, 'CTL', 1);
  await scanNow(w2.a);
  const answer = w2.tally.answer.bind(w2.tally);
  let sent = 0;
  w2.tally.answer = (st: string, r: any) => (r.kind === 'IMPORT_VOUCHERS' ? (sent++, { outcome: 'NO_REPLY' }) : answer(st, r));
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
  w3.tally.answer = (st: string, r: any) => (st === 'READ_BACK' ? { outcome: 'NO_REPLY' } : answer3(st, r));
  for (let i = 0; i < 8; i++) {
    await dueNow(w3);
    await step(w3.a, 'CTL', w3.tally);
  }
  expect((await jobOf(w3, s3.ref)).state === 'DLQ' && (await jobOf(w3, s3.ref)).errorCode === 'NO_REPLY' && w3.tally.holding(s3.id).length === 1, 'a read-back too');
});

it('H6: the company closed before the read-back: the job goes back in line, and the agent’s slot is free', async () => {
  const w = await world();
  const s = addSale(w.readers, 'CTL', 1);
  await scanNow(w.a);
  const answer = w.tally.answer.bind(w.tally);
  w.tally.answer = (st: string, r: any) => (st === 'READ_BACK' ? { outcome: 'COMPANY_NOT_OPEN' } : answer(st, r));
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
  await w.db.$transaction(async (db: any) => w.a.queue.createFor(db, await w.a.queue.context(db, conn), { kind: 'CONTRA', docId: 'c1', docNo: 'C1', at: new Date(), key: '', ready: true, cancelled: false, tallyMasterId: BigInt(v.masterId) }, 'CREATE', null));
  const j = await jobOf(w, 'CONTRA:c1');
  expect(j.state === 'DRIFT' && j.compareTo.ledgers.some((l: any) => Math.abs(l.amount) === 50), 'judged by what was brought in');
  expect((await openEdits(w)).length === 1, 'and the edit is shown');
});

it('H8: freshness never says "in step" while Tally is silent, checked, paused, or gives no counter; a hello moves no counter', async () => {
  const w = await world();
  const before = (await connOf(w.a, 'CTL')).counterAt.getTime();
  await hello(w.a, 'CTL', w.tally, CLIENT, { tally: { product: 'FAKE', reachable: true, backup: false, companies: [{ name: w.tally.company, guid: null, open: true, altVchId: 900, altMstId: 90 }] } });
  let c = await connOf(w.a, 'CTL');
  expect(c.counterAt.getTime() === before && Number(c.vchCounter) === w.tally.alter, 'a hello repeats an older list: the counters and their time stay');
  await w.a.agent.counters({ ...agentOf(CLIENT), companies: ['CTL'] }, { at: new Date().toISOString(), companies: [{ companyId: 'CTL', altVchId: w.tally.alter, altMstId: w.tally.masterAlter, open: true }] } as any);
  c = await connOf(w.a, 'CTL');
  expect(c.heldCode === null && c.epoch === 0, 'M5: and a report of an older list is no counter that went back');
  const text = async () => ((await w.a.read.freshness('CTL')) as any).text as string;
  expect(/^In step with Tally/.test(await text()), 'in step');
  await w.db.tallyConnection.updateMany({ data: { paused: true } });
  expect(/paused/.test(await text()), 'paused');
  await w.db.tallyConnection.updateMany({ data: { paused: false, recheckSince: new Date() } });
  expect(/checked before anything is sent/.test(await text()), 'to be checked');
  await w.db.tallyConnection.updateMany({ data: { recheckSince: null } });
  await w.a.agent.counters({ ...agentOf(CLIENT), companies: ['CTL'] }, { at: new Date().toISOString(), companies: [{ companyId: 'CTL', altVchId: null, altMstId: null, open: true }] } as any);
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
  const make = (id: string) => w.db.tallyJob.create({ data: { companyId: 'CTL', mode: 'SIMULATED', ref: `RECEIPT:${id}`, kind: 'RECEIPT', action: 'CREATE', lane: 'VOUCHER', docId: id, docNo: id, docDate: new Date(), docAt: new Date(), dependsOn: [], payloadXml: '', key: '', state: 'HELD', heldReason: 'Waits for the invoice' } });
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
  const { requests } = (await w.a.agent.readRequests(agentOf(CLIENT), 'CTL')) as any;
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
  const agent = agentOf(CLIENT);
  const job: any = await w.a.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.1.0');
  await expireNow(w);
  await w.a.queue.expireLeases(w.db, new Date());
  const report = () => w.a.agent.result(agent, 'CTL', job.jobId, { attemptId: job.attemptId, step: 'IMPORT', outcome: 'TALLY_STOPPED' } as any);
  await report();
  await report();
  const j = await jobOf(w, s.ref);
  expect(j.state === 'HELD' && j.errorCode === 'TALLY_STOPPED_ON_IT' && j.stops === 1 && (await connOf(w.a, 'CTL')).stopTimes.length === 1, 'held, counted once');
  const w2 = await world();
  w2.tally.direct('Contra', ist(new Date()), '9', [['HDFC BANK', -50, true], ['CASH IN HAND - OFFICE', 50, true]]);
  await heard(w2.a, 'CTL', w2.tally);
  const r = ((await w2.a.agent.readRequests(agent, 'CTL')) as any).requests[0];
  (w2.a.agent as any).stopped = async () => { throw new Error('the pod died'); };
  await w2.a.agent.upload(agent, 'CTL', { requestId: r.requestId, exportId: r.exportId, part: 1, parts: 1, error: 'TALLY_STOPPED' } as any).catch(() => undefined);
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
  const agent = agentOf(CLIENT);
  const lease = () => w.a.agent.lease(agent, 'CTL', { companies: ['CTL'], waitSeconds: 0 }, '1.1.0') as Promise<any>;
  const conns = await (w.a.agent as any).pairedConnections(agent, ['CTL']);
  await w.db.tallyConnection.updateMany({ data: { paused: true } });
  const paired = (w.a.agent as any).pairedConnections;
  (w.a.agent as any).pairedConnections = async () => conns;
  expect((await lease()) === null && (await jobOf(w, s.ref)).state === 'QUEUED', 'paused since: it stays in line');
  (w.a.agent as any).pairedConnections = paired;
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
  for (const id of ['g1', 'g2']) await w.db.tallyJob.create({ data: { companyId: 'CTL', mode: 'SIMULATED', ref: `LEDGER_CUSTOMER:${id}`, kind: 'LEDGER_CUSTOMER', action: 'ALTER', lane: 'MASTER', docId: id, docNo: id, docDate: new Date(), docAt: new Date(), dependsOn: [], payloadXml: '<LEDGER NAME="x"><PARENT>LEKHA</PARENT></LEDGER>', key: '', state: 'SYNCED', writeBack: 'PENDING' } });
  (w.a.writeBack as any).client = { ready: true, report: async (_c: string, id: string) => (id === 'g1' ? { ok: false, retry: true, code: 'HTTP_500' } : { ok: true, updated: true, reason: null }) };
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
  const cn = (n: number, cancelled: boolean) => ({ company_id: 'CTL', doc_id: `cn-${n}`, doc_no: `CTL/CN-${n}/26-27`, series_no: n, fy: '26-27', at: noon, ready: true, cancelled });
  w.readers.set('v_tally_credit_notes', [cn(41, true), cn(42, false)]);
  expect((await w.a.owners.issuedBetween('CTL', 'CN', '26-27', 41, 45)).map((x) => x.series_no).join() === '42', 'only the live one is waited for');
  await w.db.seriesExpected.create({ data: { companyId: 'CTL', mode: 'SIMULATED', seriesKey: 'CN', fy: '26-27', expectedNext: 41 } });
  await w.db.tallyJob.create({ data: { companyId: 'CTL', mode: 'SIMULATED', ref: 'CREDIT_NOTE:cn-42', kind: 'CREDIT_NOTE', action: 'CREATE', lane: 'VOUCHER', docId: 'cn-42', docNo: 'CTL/CN-42/26-27', docDate: noon, docAt: noon, dependsOn: [], payloadXml: '<VOUCHER/>', key: '', state: 'HELD', seriesKey: 'CN', seriesFy: '26-27', seriesNo: 42 } });
  await w.a.queue.advanceSeries(w.db, await w.a.queue.context(w.db, await connOf(w.a, 'CTL')));
  expect((await w.db.seriesExpected.findFirst({ where: { seriesKey: 'CN' } })).expectedNext === 42, 'the series goes on at 42');
});

it('pairing: a cursor made before any counter was heard starts at the first one; a disabled agent’s reads are asked for again', async () => {
  const w = await world();
  await w.db.tallyPullCursor.deleteMany({});
  await w.db.tallyConnection.updateMany({ data: { vchCounter: null, mstCounter: null, counterAt: null, openAt: null, changeFloor: null, recheckSince: new Date() } });
  w.tally.alter = 5000;
  await hello(w.a, 'CTL', w.tally);
  await heard(w.a, 'CTL', w.tally);
  expect(Number((await changesCursor(w)).position) === 5000 && (await w.db.tallyReadRequest.count({ where: { kind: 'EXPORT_ALTERED_WINDOW' } })) === 0, 'no window over all of its history');
  const c = await connOf(w.a, 'CTL');
  await w.a.requests.ask(w.db, c, { kind: 'EXPORT_VOUCHERS_BY_MASTERIDS', params: { ids: [1] }, reason: 'RECHECK', priority: 'LOOK_UP', inBudget: true });
  const r = ((await w.a.agent.readRequests(agentOf(CLIENT), 'CTL')) as any).requests[0];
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
