// GET /metrics (0.2.0 step 5-19, PLATFORM.md section 2) without a database or Kafka: 401 with a wrong or missing token, 200 with
// the right one, every family rendered, a figure that fails left out and counted (never failing the scrape), the route open when
// METRICS_TOKEN is unset, and the consumers' readiness and lag as kafkajs reports them, and the time to number observed once where the number comes back. The database plans are in test/index-plans-db.ts.
//   npx ts-node test/metrics-exercise.ts
import 'reflect-metadata';
import * as assert from 'assert';
import { createHash } from 'crypto';
import { readFileSync } from 'fs';
import { join } from 'path';
import { KafkaConsumerService } from '../src/infrastructure/messaging/kafka-consumer.service';
import { METRICS, METRICS_CONTENT_TYPE, metricsAllowed } from '../src/infrastructure/metrics/metrics';
import { OutboxService } from '../src/infrastructure/messaging/outbox.service';
import { OutcomesService } from '../src/modules/tally/outcomes/outcomes.service';
import fastify from 'fastify';
import { gzipSync } from 'zlib';
import { registerZippedBodies } from '../src/common/utils/zipped-body.util';
import { MetricsController } from '../src/modules/health/metrics.controller';

const results: [string, boolean, string?][] = [];
async function check(name: string, run: () => Promise<void> | void) {
  try {
    await run();
    results.push([name, true]);
  } catch (err: any) {
    results.push([name, false, err?.stack?.split('\n').slice(0, 4).join(' | ') ?? String(err)]);
  }
}

const TOKEN = 'test-metrics-token-0123';

/** What each named statement of the scrape answers (gauge-reads.ts names them /* metrics: <name> *\/). */
const ROWS: Record<string, unknown[]> = {
  outbox: [{ n: 3, at: new Date(Date.now() - 90_000) }],
  parked: [{ n: 2 }],
  'tally jobs': [{ lane: 4, person: 1, oldest: new Date(Date.now() - 120_000) }],
  'tally night check': [{ mismatches: 3 }],
  'tally read templates': [
    { mode: 'REAL', kind: 'EXPORT_MASTERS', costClass: 'HEAVY', p95Ms: 2500, suspect: true },
    { mode: 'REAL', kind: 'EXPORT_VOUCHER_TYPES', costClass: 'LIGHT', p95Ms: null, suspect: false },
  ],
};

/** A database whose transactions answer ROWS by the statement's name; the names in `failing` time out. */
function fakeDb(failing: string[] = []) {
  const seen: string[] = [];
  return {
    seen,
    $transaction: async (fn: (tx: any) => Promise<unknown>) =>
      fn({
        $executeRaw: async () => 0,
        $queryRaw: async (strings: TemplateStringsArray) => {
          const name = /\/\* metrics: ([^*]+?) \*\//.exec(strings.join('$'))?.[1] ?? '';
          seen.push(name);
          if (failing.includes(name)) throw Object.assign(new Error('canceling statement due to statement timeout'), { code: 'P2010' });
          return ROWS[name] ?? [];
        },
      }),
  };
}

function fakeReply() {
  const r: any = { status: 0, headers: {} as Record<string, string>, body: '' };
  r.code = (status: number) => ((r.status = status), r);
  r.header = (key: string, value: string) => ((r.headers[key.toLowerCase()] = value), r);
  r.send = (body: string) => ((r.body = body), r);
  return r;
}

const config = (token?: string) => ({ get: (key: string) => (key === 'METRICS_TOKEN' ? token : undefined) }) as any;
const controller = (db: ReturnType<typeof fakeDb>, token: string | undefined = TOKEN, readiness: 'ok' | 'down' | 'off' = 'ok') =>
  new MetricsController(db as any, { readiness: () => readiness } as any, config(token));
const scrape = async (c: MetricsController, authorization?: string) => {
  const reply = fakeReply();
  await c.metrics(authorization, reply);
  return reply;
};

async function main() {
  await check('the guard: a wrong or missing bearer token is 401 and reads nothing; with no METRICS_TOKEN set, any caller', async () => {
    const db = fakeDb();
    for (const auth of [undefined, 'Bearer wrong-token', `Bearer ${TOKEN}x`, TOKEN]) {
      const reply = await scrape(controller(db), auth);
      assert.strictEqual(reply.status, 401, String(auth));
      assert.strictEqual(reply.body, 'unauthorized\n');
    }
    assert.deepStrictEqual(db.seen, [], 'nothing read for a refused scrape');
    assert.ok(metricsAllowed('', undefined) && metricsAllowed(TOKEN, `Bearer ${TOKEN}`) && !metricsAllowed(TOKEN, 'Bearer other'));
    const open = await scrape(controller(fakeDb(), '   '));
    assert.strictEqual(open.status, 200, 'METRICS_TOKEN blank: inside the cluster only, no token asked');
  });

  await check('200 with the right token: the text format, every family of tally with HELP and TYPE once', async () => {
    const reply = await scrape(controller(fakeDb()), `Bearer ${TOKEN}`);
    assert.strictEqual(reply.status, 200);
    assert.strictEqual(reply.headers['content-type'], METRICS_CONTENT_TYPE);
    const text: string = reply.body;
    for (const [family, line] of [
      ['tally_outbox_unpublished', /^tally_outbox_unpublished 3$/m],
      ['tally_outbox_oldest_seconds', /^tally_outbox_oldest_seconds (89|9[0-2])$/m],
      ['tally_failed_events_parked', /^tally_failed_events_parked 2$/m],
      ['tally_kafka_ready', /^tally_kafka_ready 1$/m],
      ['tally_invoice_lane_depth', /^tally_invoice_lane_depth\{company="CTL",mode="REAL"\} 4$/m],
      ['tally_needs_person_jobs', /^tally_needs_person_jobs\{company="FS",mode="SIMULATED"\} 1$/m],
      ['tally_needs_person_oldest_seconds', /^tally_needs_person_oldest_seconds\{company="CTL",mode="REAL"\} (119|12[0-2])$/m],
      ['tally_reconcile_mismatches', /^tally_reconcile_mismatches\{company="CTL",mode="REAL"\} 3$/m],
      ['tally_read_template_p95_seconds', /^tally_read_template_p95_seconds\{template="EXPORT_MASTERS",cost_class="heavy",mode="REAL"\} 2\.5$/m],
      ['tally_read_template_suspect', /^tally_read_template_suspect\{template="EXPORT_MASTERS",mode="REAL"\} 1$/m],
      ['tally_metrics_read_errors', /^tally_metrics_read_errors 0$/m],
    ] as [string, RegExp][]) {
      assert.match(text, line, family);
      assert.strictEqual(text.split(`# TYPE ${family} `).length - 1, 1, `TYPE ${family} once`);
      assert.ok(text.includes(`# HELP ${family} `), `HELP ${family}`);
    }
    assert.ok(text.endsWith('\n'));
    assert.ok(!/[A-Z][a-z]+ [A-Z][a-z]+ Ltd|@|\d{2}[A-Z]{5}\d{4}/.test(text), 'codes only, never data');
  });

  await check('a figure that fails (a statement timeout) is left out and counted; the scrape still answers 200', async () => {
    const db = fakeDb(['parked']);
    const reply = await scrape(controller(db), `Bearer ${TOKEN}`);
    assert.strictEqual(reply.status, 200);
    assert.ok(!reply.body.includes('tally_failed_events_parked '), 'the failed family is left out');
    assert.match(reply.body, /^tally_metrics_read_errors 1$/m);
    assert.ok(db.seen.length > 1, 'the other figures were still read');
  });

  await check('Kafka: tally_kafka_ready is 0 while no consumer is in its group, 1 otherwise', async () => {
    const down = await scrape(controller(fakeDb(), TOKEN, 'down'), `Bearer ${TOKEN}`);
    assert.match(down.body, /^tally_kafka_ready 0$/m);
    const off = await scrape(controller(fakeDb(), TOKEN, 'off'), `Bearer ${TOKEN}`);
    assert.match(off.body, /^tally_kafka_ready 1$/m);
  });

  await check('the consumers: readiness off with none, down until a group is joined, ok once joined, down after a disconnect; lag after each batch', async () => {
    const handlers = new Map<string, (event: any) => void>();
    const consumer: any = {
      events: { GROUP_JOIN: 'join', CRASH: 'crash', DISCONNECT: 'disconnect', END_BATCH_PROCESS: 'batch' },
      on: (event: string, handler: (e: any) => void) => handlers.set(event, handler),
      connect: async () => undefined,
      subscribe: async () => undefined,
      run: async () => undefined,
      disconnect: async () => undefined,
    };
    const service = new KafkaConsumerService({ get: (_k: string, d?: string) => d } as any);
    assert.strictEqual(service.readiness(), 'off', 'consumes nothing yet');
    (service as any).createConsumer = () => consumer;
    const started = service.startConsumer({ groupId: 'metrics-test', topics: ['test.topic'], eachMessage: async () => undefined });
    await new Promise((r) => setTimeout(r, 10));
    assert.strictEqual(service.readiness(), 'down', 'not in its group yet');
    handlers.get('join')!({});
    assert.strictEqual(service.readiness(), 'ok');
    handlers.get('batch')!({ payload: { topic: 'test.topic', partition: 0, offsetLag: '7' } });
    assert.match(METRICS.render(), /^tally_kafka_consumer_lag\{topic="test.topic",partition="0"\} 7$/m);
    handlers.get('disconnect')!({});
    assert.strictEqual(service.readiness(), 'down');
    await started.stop();
  });

  await check('time to number: observed once when the number is first stored, for a sale or credit note, from the document\'s own time', async () => {
    const before = (METRICS.render().match(/^tally_time_to_number_seconds_count\{kind="SALES",mode="REAL"\} (\d+)$/m)?.[1]) ?? '0';
    let stored = 1;
    const db: any = { tallyJob: { updateMany: async () => ({ count: stored }) }, outboxEvent: { create: async () => ({}) } };
    const outbox: any = { add: async () => undefined };
    const outcomes = new OutcomesService(outbox);
    const job: any = { id: 'j1', companyId: 'CTL', kind: 'SALES', docId: 'd1', docNo: 'd1', ref: 'r', remoteId: 'd1', voucherType: 'Sales', action: 'CREATE', lane: 'VOUCHER', mode: 'REAL', origin: 'APP', docAt: new Date(Date.now() - 4_000) };
    const voucher = { number: '7', voucherType: 'Sales', date: '2026-12-01', masterId: 1, alterId: 1, guid: 'g', epoch: 0 };
    assert.strictEqual(await outcomes.numbered(db, job, voucher), true);
    stored = 0;
    assert.strictEqual(await outcomes.numbered(db, job, voucher), false, 'a second read-back stores nothing');
    await outcomes.numbered(db, { ...job, kind: 'RECEIPT' }, voucher);
    const text = METRICS.render();
    assert.match(text, /^# TYPE tally_time_to_number_seconds histogram$/m);
    assert.strictEqual(text.match(/^tally_time_to_number_seconds_count\{kind="SALES",mode="REAL"\} (\d+)$/m)?.[1], String(Number(before) + 1), 'once');
    assert.match(text, /^tally_time_to_number_seconds_bucket\{kind="SALES",mode="REAL",le="5"\} 1$/m, 'four seconds: in the 5 s bucket');
    assert.match(text, /^tally_time_to_number_seconds_bucket\{kind="SALES",mode="REAL",le="1"\} 0$/m);
    assert.ok(!/tally_time_to_number_seconds_count\{kind="RECEIPT"/.test(text), 'a receipt is not an invoice');
  });

  await check('a zipped body is read as an unzipped one; one that unpacks past the limit, or is broken, is refused', async () => {
    const app = fastify({ bodyLimit: 1000 });
    registerZippedBodies(app);
    app.post('/', async (req) => req.body);
    const post = (payload: Buffer | string, zipped = true) => app.inject({ method: 'POST', url: '/', headers: { 'content-type': 'application/json', ...(zipped ? { 'content-encoding': 'gzip' } : {}) }, payload });
    const body = JSON.stringify({ xml: '<A>Café &amp; "B"</A>' });
    assert.strictEqual((await post(gzipSync(body))).body, body);
    assert.strictEqual((await post(body, false)).body, body);
    assert.strictEqual((await post(gzipSync(JSON.stringify({ xml: 'x'.repeat(5_000_000) })))).statusCode, 413);
    assert.strictEqual((await post('not zipped')).statusCode, 400);
    assert.strictEqual((await post(gzipSync(body).subarray(0, 20))).statusCode, 400, 'cut off in the middle');
    await app.close();
  });

  await check('the house module metrics-registry.ts is the shared file, byte for byte (md5 a9c7d3f4a1b4f4bf376aac68fe442078)', () => {
    const bytes = readFileSync(join(__dirname, '..', 'src', 'infrastructure', 'metrics', 'metrics-registry.ts'));
    assert.strictEqual(createHash('md5').update(bytes).digest('hex'), 'a9c7d3f4a1b4f4bf376aac68fe442078');
  });

  for (const [name, ok, err] of results) console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${err ? `\n      ${err}` : ''}`);
  const failed = results.filter(([, ok]) => !ok).length;
  console.log(`${results.length - failed} of ${results.length} checks passed`);
  if (failed) process.exit(1);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
