// Database primary keys made in code or raw SQL: UUIDv7 (RFC 9562, monotonic within a millisecond) from the `uuid` package, so
// they sort like Prisma's `@default(uuid(7))`. Tokens, nonces, jti, idempotency and request keys stay `randomUUID()` (v4).
export { v7 as uuidv7 } from 'uuid';

/** The smallest uuid: where a keyset over a uuid column starts (D2-22b; an empty string is no uuid). */
export const NIL_UUID = '00000000-0000-0000-0000-000000000000';

const UUID_TEXT = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/** True for a uuid in its text form. Actor columns also hold "system" and "customer", which are no uuid and name nobody. */
export const isUuid = (value: unknown): value is string => typeof value === 'string' && UUID_TEXT.test(value);

/** A raw read refused a value that is not a uuid (22P02, "invalid input syntax for type uuid"). */
export function notAUuid(err: unknown): boolean {
  const e = err as { code?: unknown; message?: unknown } | null;
  return e?.code === '22P02' && /type uuid/.test(String(e?.message ?? ''));
}

/**
 * Makes a read pool answer no rows for an id that is not a uuid (D2-22b). With text ids such a value ("system", "", a
 * mistyped id in a link) matched nothing; a uuid column refuses it with 22P02, which a reader would report as the owner
 * being down. The pool is changed in place and returned; the log says what was read as no row. A list of ids that mixes
 * in such values would read nothing at all: filter it with isUuid first, as the staff name readers do.
 */
export function noRowForNonUuid<P extends { query: (...args: any[]) => any }>(pool: P, logger?: { warn(message: string): void }): P {
  const query = pool.query.bind(pool) as (...args: any[]) => Promise<unknown>;
  (pool as { query: unknown }).query = async (...args: any[]) => {
    try {
      return await query(...args);
    } catch (err) {
      if (!notAUuid(err)) throw err;
      logger?.warn(`${(err as Error).message}: read as no row`);
      return { rows: [], rowCount: 0, fields: [], command: 'SELECT', oid: 0 };
    }
  };
  return pool;
}
