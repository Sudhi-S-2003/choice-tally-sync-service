// Parked events (0.2.0 F8, N1), without Kafka or a database: what is parked at once, what is tried again, what waits out an
// outage, and that nothing is committed when the row cannot be written. The same file in every service that consumes Kafka.
//   npx ts-node test/parked-events.ts
import * as assert from 'assert';
import { BadRequestException, ConflictException, Logger, ServiceUnavailableException } from '@nestjs/common';
import { invalidReason, isRefusal, isTransient, PARK_AFTER_TRIES, parking, TRANSIENT_GIVE_UP_MS } from '../src/infrastructure/messaging/parked-events';

const results: [string, boolean, string?][] = [];
async function check(name: string, run: () => Promise<void> | void) {
  try {
    await run();
    results.push([name, true]);
  } catch (err: any) {
    results.push([name, false, err?.message ?? String(err)]);
  }
}

/** A database that records what would be written, or refuses to write. */
function fakeDb(down = false) {
  const rows: { values: unknown[] }[] = [];
  return {
    rows,
    $executeRaw: async (_strings: TemplateStringsArray, ...values: unknown[]) => {
      if (down) throw Object.assign(new Error('connect ECONNREFUSED'), { code: 'P1001' });
      rows.push({ values });
      return 1;
    },
  } as any;
}
const quiet = { error: () => undefined, warn: () => undefined, log: () => undefined } as unknown as Logger;
const message = (value: string | null, offset = '41') => ({
  topic: 'choice.test.events',
  partition: 2,
  message: { key: Buffer.from('k-1'), value: value === null ? null : Buffer.from(value), offset, headers: { eventType: Buffer.from('test.happened') }, timestamp: '0', attributes: 0, size: 0 },
  heartbeat: async () => undefined,
  pause: () => () => undefined,
}) as any;

async function main() {
  await check('what an error is: a refusal (4xx), an outage (5xx, the database away, a deadlock), or neither', () => {
    assert.ok(isRefusal(new BadRequestException('x')) && isRefusal(new ConflictException('x')) && !isRefusal(new ServiceUnavailableException('x')));
    for (const e of [new ServiceUnavailableException('down'), { code: 'P1001' }, { code: 'P2034' }, { code: 'ECONNRESET' }, { code: 'P2010', meta: { code: '40P01' } }, { code: '57014' }]) assert.ok(isTransient(e), JSON.stringify(e));
    for (const e of [new Error('bug'), new BadRequestException('x'), { code: 'P2002' }, { code: 'P2023' }]) assert.ok(!isTransient(e), JSON.stringify(e));
  });

  await check('a message that is not JSON, or names a company not ours, is INVALID; a missing or null company is the handler\x27s', () => {
    assert.strictEqual(invalidReason(Buffer.from('{oops')), 'The message is not JSON');
    assert.match(invalidReason(Buffer.from('{"companyId":"XYZ"}'))!, /no company of ours \(XYZ\)/);
    for (const ok of ['{"companyId":"CTL"}', '{"companyId":"FS"}', '{"companyId":null}', '{"orderId":"o"}', '[]']) assert.strictEqual(invalidReason(Buffer.from(ok)), null, ok);
    assert.strictEqual(invalidReason(null), null, 'a tombstone');
  });

  await check('a business refusal is parked at once, REFUSED, with its code; the stream moves on (the handler returns)', async () => {
    const db = fakeDb();
    let calls = 0;
    const handler = parking(async () => { calls += 1; throw new ConflictException({ error: 'ORDER_CLOSED', message: 'The order is closed' }); }, { groupId: 'g', db, logger: quiet, sleep: async () => undefined });
    await handler(message('{"companyId":"CTL"}'));
    assert.strictEqual(calls, 1, 'never tried again');
    assert.strictEqual(db.rows.length, 1);
    const v = db.rows[0].values;
    assert.deepStrictEqual([v[1], v[2], v[3], v[4], v[5], v[8], v[9], v[10], v[11]], ['g', 'choice.test.events', 2, '41', 'k-1', 'REFUSED', 'ORDER_CLOSED', 'The order is closed', 1]);
    assert.deepStrictEqual(JSON.parse(v[6] as string), { eventType: 'test.happened' }, 'its headers');
    assert.strictEqual(v[7], '{"companyId":"CTL"}', 'the message as it came');
  });

  await check(`another error is tried ${PARK_AFTER_TRIES} times, with waits, then parked FAILED; the alert hook hears it once`, async () => {
    const db = fakeDb();
    const waits: number[] = [];
    const told: string[] = [];
    let calls = 0;
    const handler = parking(async () => { calls += 1; throw new Error('cannot read property x'); }, { groupId: 'g', db, logger: quiet, sleep: async (ms) => void waits.push(ms), onParked: (e) => void told.push(`${e.kind}:${e.attempts}`) });
    await handler(message('{}'));
    assert.strictEqual(calls, PARK_AFTER_TRIES);
    assert.ok(waits.length > 0 && waits.every((ms) => ms <= 3_000), 'the waits come in slices, each with a heartbeat');
    assert.deepStrictEqual(told, [`FAILED:${PARK_AFTER_TRIES}`]);
    assert.strictEqual(db.rows[0].values[8], 'FAILED');
  });

  await check('an error that passes is not parked: the second try works', async () => {
    const db = fakeDb();
    let calls = 0;
    await parking(async () => { calls += 1; if (calls === 1) throw new Error('once'); }, { groupId: 'g', db, logger: quiet, sleep: async () => undefined })(message('{}'));
    assert.deepStrictEqual([calls, db.rows.length], [2, 0]);
  });

  await check('an outage is waited out for its whole time, never parked early, then parked FAILED', async () => {
    const db = fakeDb();
    let clock = 0;
    let calls = 0;
    const handler = parking(async () => { calls += 1; throw new ServiceUnavailableException({ error: 'DOWNSTREAM_UNAVAILABLE', message: 'Inventory is down' }); }, {
      groupId: 'g', db, logger: quiet, now: () => clock, sleep: async (ms) => void (clock += ms),
    });
    await handler(message('{}'));
    assert.ok(calls > PARK_AFTER_TRIES, `more than the ordinary tries (${calls})`);
    assert.ok(clock >= TRANSIENT_GIVE_UP_MS, 'the whole wait');
    assert.deepStrictEqual([db.rows.length, db.rows[0].values[9]], [1, 'DOWNSTREAM_UNAVAILABLE']);
  });

  await check('a heartbeat refused (a rebalance) ends the wait: nothing parked, the message comes again', async () => {
    const db = fakeDb();
    const payload = { ...message('{}'), heartbeat: async () => { throw Object.assign(new Error('rebalance'), { type: 'REBALANCE_IN_PROGRESS' }); } };
    await assert.rejects(parking(async () => { throw new Error('bug'); }, { groupId: 'g', db, logger: quiet, sleep: async () => undefined })(payload), /rebalance/);
    assert.strictEqual(db.rows.length, 0);
  });

  await check('INVALID is parked without calling the handler', async () => {
    const db = fakeDb();
    let calls = 0;
    await parking(async () => { calls += 1; }, { groupId: 'g', db, logger: quiet })(message('{"companyId":"ACME"}'));
    assert.deepStrictEqual([calls, db.rows[0].values[8], db.rows[0].values[11]], [0, 'INVALID', 0]);
  });

  await check('this database down: the park fails, so nothing is committed and the message comes again', async () => {
    await assert.rejects(parking(async () => { throw new BadRequestException('x'); }, { groupId: 'g', db: fakeDb(true), logger: quiet })(message('{}')), /ECONNREFUSED/);
  });

  await check('an alert hook that fails never undoes the park', async () => {
    const db = fakeDb();
    await parking(async () => { throw new BadRequestException('x'); }, { groupId: 'g', db, logger: quiet, onParked: () => { throw new Error('broker down'); } })(message('{}'));
    assert.strictEqual(db.rows.length, 1);
  });

  for (const [name, ok, detail] of results) console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${detail ? `\n      ${detail}` : ''}`);
  const passed = results.filter(([, ok]) => ok).length;
  console.log(`\n${passed} of ${results.length} checks passed`);
  process.exitCode = passed === results.length ? 0 : 1;
}

void main();
