import { Logger, ServiceUnavailableException } from '@nestjs/common';
import { Pool, PoolClient, types } from 'pg';
import { ERROR_CODES } from '../../common/constants/business.constants';
import { noRowForNonUuid } from '../../common/utils/uuidv7.util';

// The pg-reader pattern (P9, choice-doc plans/DATES-AND-TIME.md section 12):
// - DATE (1082) columns are business dates: kept as YYYY-MM-DD text, never a Date, which would pick up a zone;
// - timestamptz (1184), every owner's instant column since 0.1.0: a Date for the exact moment. The text pg sends carries its
//   offset, so the moment does not depend on the session's zone or the machine's. pg's own parser (postgres-date) reads it;
// - instants go into SQL as RFC 3339 text cast with ::timestamptz.
// No view read here returns timestamp without time zone (1114) any more, so it has no parser of its own.
types.setTypeParser(1082, (value: string) => value);
const parseTimestamptz = types.getTypeParser(1184, 'text');
types.setTypeParser(1184, (value: string) => parseTimestamptz(value));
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
  return noRowForNonUuid(pool, logger);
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
