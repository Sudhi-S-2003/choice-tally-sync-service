/**
 * Fixed ids for seeded rows (D2-22b: ids are native uuid, so a seed can no longer use readable ids such as "usr-rajesh").
 * seedId(name) is a UUIDv7 from the `uuid` package (as src/common/utils/uuidv7.util.ts), made with a fixed time (1 Nov 2026,
 * so seeded rows sort before anything made later) and with the random part taken from SHA-256 of the name: the same name
 * gives the same id in every service, in the API tests and on every run. A service that points at another service's
 * seeded row (an order's customer, a document's uploader) writes seedId of the same name. The same file in every service;
 * the API tests carry the same function (choice-doc api-integration/tools/lib.mjs).
 *
 * Demo and test rows only. These ids can be worked out by anyone who has this file and the names, which is fine for demo data
 * (an id is never what protects a record: every route checks the permission and the book) and the demo seed never runs in
 * production. Real data, the real staff file of STAFF-RECORDS included, takes a random uuidv7() (src/common/utils/uuidv7.util.ts).
 */
import { createHash } from 'crypto';
import { v7 } from 'uuid';

const SEED_TIME_MS = Date.UTC(2026, 10, 1); // 1 Nov 2026, 00:00 UTC

export function seedId(name: string): string {
  const random = createHash('sha256').update(`choice-seed:${name}`).digest().subarray(0, 16);
  return v7({ msecs: SEED_TIME_MS, random: new Uint8Array(random), seq: random.readUInt32BE(0) & 0x7fffffff });
}
