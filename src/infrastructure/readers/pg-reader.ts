import { Logger, ServiceUnavailableException } from '@nestjs/common';
import { Pool, PoolClient, types } from 'pg';
import { ERROR_CODES } from '../../common/constants/business.constants';

// Prisma DateTime columns are timestamp(3) without time zone holding UTC: parse them as UTC
types.setTypeParser(1114, (value: string) => new Date(`${value.replace(' ', 'T')}Z`));
// DATE columns are business dates: keep the text, a Date would pick up the server's time zone
types.setTypeParser(1082, (value: string) => value);
// NUMERIC money and quantities as numbers: the voucher builders recompute them to the paisa with the demo's round2, as the
// demo does with its own numbers. Counts (bigint) as numbers too
types.setTypeParser(1700, (value: string) => Number(value));
types.setTypeParser(20, (value: string) => Number(value));

export interface ReadPoolOptions {
  connectionString?: string;
  appName: string;
  max: number;
  statementTimeoutMs: number;
  connectionTimeoutMs: number;
}

/**
 * The statement limit every reader role carries as its own default (set by its owner in contract-views.sql). Connections
 * go through PgBouncer in transaction mode, which passes no startup setting to PostgreSQL, so a longer limit is set
 * inside a short transaction (set_config(..., true) ends with it and never reaches the next client of the connection).
 */
const READER_ROLE_STATEMENT_MS = 2_000;

const statementLimitOf = new WeakMap<Pool, number>();

/**
 * Read-only pg pool onto another service's contract views (AGENT.md 3.5). A request that cannot get a connection within
 * connectionTimeoutMs fails, so a slow report cannot queue the whole service behind it.
 */
export function createReadPool(logger: Logger, options: ReadPoolOptions): Pool {
  const pool = new Pool({
    connectionString: options.connectionString,
    max: options.max,
    idleTimeoutMillis: 30_000,
    connectionTimeoutMillis: options.connectionTimeoutMs,
    // The client's own wait, a little past the server's limit, so the server's own error arrives first
    query_timeout: options.statementTimeoutMs + 1_000,
    application_name: options.appName,
  });
  statementLimitOf.set(pool, options.statementTimeoutMs);
  pool.on('error', (err) => logger.error(`Read pool error: ${err.message}`));
  return pool;
}

const logger = new Logger('ContractViewReader');

export function downstreamUnavailable(source: string): ServiceUnavailableException {
  return new ServiceUnavailableException({
    error: ERROR_CODES.DOWNSTREAM_UNAVAILABLE,
    message: `${source} is temporarily unavailable`,
  });
}

export async function readQuery<T>(pool: Pool, source: string, sql: string, params: unknown[]): Promise<T[]> {
  const limitMs = statementLimitOf.get(pool);
  if (limitMs === undefined || limitMs <= READER_ROLE_STATEMENT_MS) {
    try {
      const { rows } = await pool.query(sql, params);
      return rows as T[];
    } catch (err: any) {
      logger.error(`${source} read failed: ${err.message}`);
      throw downstreamUnavailable(source);
    }
  }

  // Longer than the role's default: one short read-only transaction carrying this pool's own limit
  let client: PoolClient;
  try {
    client = await pool.connect();
  } catch (err: any) {
    logger.error(`${source} could not get a connection: ${err.message}`);
    throw downstreamUnavailable(source);
  }
  let broken = false;
  try {
    await client.query('BEGIN READ ONLY');
    await client.query(`SELECT set_config('statement_timeout', $1, true)`, [`${Math.trunc(limitMs)}ms`]);
    const { rows } = await client.query(sql, params);
    await client.query('COMMIT');
    return rows as T[];
  } catch (err: any) {
    try {
      await client.query('ROLLBACK');
    } catch {
      broken = true;
    }
    logger.error(`${source} read failed: ${err.message}`);
    throw downstreamUnavailable(source);
  } finally {
    // A connection whose transaction state is unknown is thrown away, never handed to the next request
    client.release(broken ? true : undefined);
  }
}
