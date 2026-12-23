/**
 * kafka-idle.ts against kafkajs' own request queue, without a broker: an idle connection keeps no timer, and a request that has
 * to wait (one already in flight, or the broker asked for a pause) is still sent. The same file in every service with Kafka.
 *
 *   npx ts-node test/kafka-idle.ts
 */
import * as assert from 'assert';
import '../src/infrastructure/messaging/kafka-security';

const RequestQueue = require('kafkajs/src/network/requestQueue');
const wait = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

function connection() {
  const sent: number[] = [];
  const logger = { debug: () => undefined, warn: () => undefined, error: () => undefined };
  const queue = new RequestQueue({ maxInFlightRequests: 1, requestTimeout: 1000, enforceRequestTimeout: false, clientId: 'test', broker: 'test', logger });
  const push = (correlationId: number) =>
    queue.push({ entry: { correlationId, resolve: () => undefined, reject: () => undefined }, expectResponse: true, sendRequest: () => sent.push(correlationId) });
  const answer = (correlationId: number) => queue.fulfillRequest({ correlationId, payload: null, size: 0 });
  return { queue, sent, push, answer };
}

async function main() {
  const idle = connection();
  idle.push(1);
  idle.answer(1);
  assert.strictEqual(idle.queue.throttleCheckTimeoutId, null, 'an idle connection keeps no timer');

  const full = connection();
  full.push(1);
  full.push(2);
  assert.deepStrictEqual(full.sent, [1], 'one request in flight at a time');
  full.answer(1);
  assert.deepStrictEqual(full.sent, [1, 2], 'the waiting request goes with the first answer');
  full.queue.destroy();

  const paused = connection();
  paused.queue.maybeThrottle(50);
  paused.push(1);
  assert.deepStrictEqual(paused.sent, [], 'nothing is sent during the pause');
  await wait(150);
  assert.deepStrictEqual(paused.sent, [1], 'the waiting request goes when the pause ends');
  paused.queue.destroy();

  console.log('PASS  an idle Kafka connection rests, and no waiting request is held back');
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
