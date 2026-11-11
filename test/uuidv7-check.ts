/**
 * Check that the row ids made in code are UUIDv7 and sort by creation time. No database, Redis or Kafka. Runs on staging or
 * in CI, not on a developer machine. Identical in every service.
 *
 *   npx ts-node test/uuidv7-check.ts
 */
import * as assert from 'assert';
import { uuidv7 } from '../src/common/utils/uuidv7.util';

const before = Date.now();
const ids = Array.from({ length: 1000 }, () => uuidv7());
const after = Date.now();

for (const id of ids) assert.match(id, /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/, `not a v7 id: ${id}`);
const ms = parseInt(ids[0].replace(/-/g, '').slice(0, 12), 16);
assert.ok(ms >= before && ms <= after, 'the id carries the creation time');
for (let i = 1; i < ids.length; i++) assert.ok(ids[i - 1] < ids[i], `out of order: ${ids[i - 1]} then ${ids[i]}`);

console.log('uuidv7 check passed');
