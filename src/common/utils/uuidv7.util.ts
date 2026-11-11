// Database primary keys made in code or raw SQL: UUIDv7 (RFC 9562, monotonic within a millisecond) from the `uuid` package, so
// they sort like Prisma's `@default(uuid(7))`. Tokens, nonces, jti, idempotency and request keys stay `randomUUID()` (v4).
export { v7 as uuidv7 } from 'uuid';
