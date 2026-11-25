// Throwaway databases for the suites: made from this repository's own init and views, on the server SYNC_TEST_ADMIN_URL names
// (an admin address of a PostgreSQL used for nothing else), and dropped at the end. Never a real database: a name that is not
// ours is refused.
import { PrismaClient } from '@prisma/client';
import { readdirSync, readFileSync } from 'fs';
import { randomUUID } from 'crypto';
import { join } from 'path';
import { Client } from 'pg';
import { PROBE_SQL } from './transitions';

/** Compiled elsewhere by test/run-memory.js, which says where this repository is. */
const ROOT = process.env.TALLY_TEST_ROOT ?? join(__dirname, '..');
const MIGRATION = join(ROOT, 'prisma', 'migrations', '20261108000000_init', 'migration.sql');
const VIEWS = join(ROOT, 'prisma', 'sql', 'contract-views.sql');
const NAME = /^choice_tally_test_[a-z0-9_]+$/;

export function adminUrl(): string {
  const url = process.env.SYNC_TEST_ADMIN_URL;
  if (!url) throw new Error('SYNC_TEST_ADMIN_URL is not set: an admin address of a throwaway PostgreSQL (postgres:18-alpine), where the test makes and drops its own databases');
  return url;
}

export function urlOf(name: string): string {
  const u = new URL(adminUrl());
  u.pathname = `/${name}`;
  u.searchParams.set('schema', 'public');
  return u.toString();
}

async function admin<T>(fn: (c: Client) => Promise<T>): Promise<T> {
  const c = new Client({ connectionString: adminUrl() });
  await c.connect();
  try {
    return await fn(c);
  } finally {
    await c.end();
  }
}

const made = new Set<string>();

/** A new database with the init and the views applied. The views name the database, which is this one's. */
export async function makeDatabase(suffix: string, opts: { probe?: boolean } = {}): Promise<string> {
  const name = `choice_tally_test_${suffix.toLowerCase().replace(/[^a-z0-9_]/g, '_')}`;
  if (!NAME.test(name)) throw new Error(`not a test database name: ${name}`);
  await admin(async (c) => {
    await c.query(`DROP DATABASE IF EXISTS "${name}" WITH (FORCE)`);
    await c.query(`CREATE DATABASE "${name}"`);
  });
  made.add(name);
  const c = new Client({ connectionString: urlOf(name) });
  await c.connect();
  try {
    await c.query(readFileSync(MIGRATION, 'utf8').replace(/\r\n/g, '\n'));
    await c.query(readFileSync(VIEWS, 'utf8').replace(/\r\n/g, '\n').replace('GRANT CONNECT ON DATABASE choice_tally_db', `GRANT CONNECT ON DATABASE "${name}"`));
    if (opts.probe) await c.query(PROBE_SQL);
  } finally {
    await c.end();
  }
  return name;
}

/** A sibling service's database: its own migrations and contract views, from its repository. */
export async function makeOwnerDatabase(suffix: string, repository: string): Promise<string> {
  const name = `choice_tally_test_${suffix}`;
  if (!NAME.test(name)) throw new Error(`not a test database name: ${name}`);
  await admin(async (c) => {
    await c.query(`DROP DATABASE IF EXISTS "${name}" WITH (FORCE)`);
    await c.query(`CREATE DATABASE "${name}"`);
  });
  made.add(name);
  const c = new Client({ connectionString: urlOf(name) });
  await c.connect();
  try {
    const dir = join(repository, 'prisma', 'migrations');
    for (const m of readdirSync(dir, { withFileTypes: true }).filter((d) => d.isDirectory()).map((d) => d.name).sort()) await c.query(readFileSync(join(dir, m, 'migration.sql'), 'utf8').replace(/\r\n/g, '\n'));
    await c.query(readFileSync(join(repository, 'prisma', 'sql', 'contract-views.sql'), 'utf8').replace(/\r\n/g, '\n').replace(/ON DATABASE choice_\w+_db\b/g, `ON DATABASE "${name}"`));
  } finally {
    await c.end();
  }
  return name;
}

/** The address a reader role signs in with on a test database. Its password exists on this throwaway server only. */
export async function readerUrl(name: string, role: string): Promise<string> {
  if (!/^choice_[a-z]+_reader$/.test(role)) throw new Error(`not a reader role: ${role}`);
  const password = randomUUID();
  await admin((c) => c.query(`ALTER ROLE "${role}" LOGIN PASSWORD '${password}'`));
  const u = new URL(urlOf(name));
  u.username = role;
  u.password = password;
  u.searchParams.delete('schema');
  return u.toString();
}

export async function dropDatabases(): Promise<void> {
  await admin(async (c) => {
    for (const name of made) await c.query(`DROP DATABASE IF EXISTS "${name}" WITH (FORCE)`);
  });
  made.clear();
}

export function clientOf(name: string, connections = 10): PrismaClient {
  const u = new URL(urlOf(name));
  u.searchParams.set('connection_limit', String(connections));
  u.searchParams.set('pool_timeout', '60');
  return new PrismaClient({ datasourceUrl: u.toString() });
}

const TABLES = `SELECT string_agg(format('%I', tablename), ', ') AS names FROM pg_tables WHERE schemaname = 'public'`;

/** Every table empty, seq counted from 1 again. */
export async function emptyDatabase(prisma: PrismaClient): Promise<void> {
  const [{ names }] = await prisma.$queryRawUnsafe<{ names: string }[]>(TABLES);
  await prisma.$executeRawUnsafe(`TRUNCATE ${names} RESTART IDENTITY CASCADE`);
}
