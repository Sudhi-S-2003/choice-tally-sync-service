import { Prisma } from '@prisma/client';
import { PrismaService } from '../../../infrastructure/database/prisma.service';

type Db = Prisma.TransactionClient;

/** This service's advisory lock namespace (its port), so its keys never meet another service's in a shared server. */
const LOCK_NAMESPACE = 4011;
const lockKey = (companyId: string) => `tally-queue:${companyId}`;
/** How long a waiting caller waits for the lock (and any row lock in its transaction) before it fails. */
export const DEFAULT_LOCK_WAIT_MS = 15_000;

export interface LockOptions {
  wait: boolean;
  /** The transaction's whole time limit. */
  timeoutMs?: number;
  /** SET LOCAL lock_timeout: the longest the advisory lock, or a row lock taken inside, is waited for. */
  lockTimeoutMs?: number;
  /** The caller looks at the queue again itself right after: nobody else is woken. */
  quiet?: boolean;
  /**
   * Bug 10 (13 Dec 2026): a waiting caller whose wait for the lock runs out (lock_timeout, 55P03, or the transaction's own limit,
   * P2028, before the lock was taken) gets { ran: false }, so it answers the person "the queue is busy" (409), instead of the
   * database error (a 500). Only for callers that answer a person; jobs keep the error, which the job runner retries
   * (isTransientJobError). Once the lock is held, fn's own lock timeouts and an overrun are fn's failure and propagate.
   */
  refuseWhenBusy?: boolean;
}

type QueueChanged = (companyId: string) => void;
const listeners = new Set<QueueChanged>();

/**
 * Called after a transaction under a company's lock has committed: every change to its queue is made under that lock, so the
 * connector's waiting long poll is told here and nowhere else (wake.service.ts, fault F15).
 */
export function onQueueChanged(fn: QueueChanged): () => void {
  listeners.add(fn);
  return () => listeners.delete(fn);
}

/**
 * One company's queue is changed by one transaction at a time, on every pod (the service may run more than one): the scan's
 * decide-and-create step for each page, a person's step on the console and the connector's results all take this
 * transaction-scoped advisory lock. Holders keep it for short, local work only: anything read from an owner's database is
 * read before it is taken (scan.service.ts, nightly.service.ts). A caller that waits gives up after `lockTimeoutMs`, so a
 * long holder makes the others fail fast instead of piling up.
 */
export async function withCompanyLock<T>(
  prisma: PrismaService,
  companyId: string,
  fn: (db: Db) => Promise<T>,
  opts: LockOptions = { wait: true },
): Promise<{ ran: true; value: T } | { ran: false }> {
  const res = await withNamedLock(prisma, lockKey(companyId), fn, opts);
  if (res.ran && !opts.quiet) for (const tell of listeners) tell(companyId);
  return res;
}

/** The same transaction-scoped advisory lock under any name: the scheduled nightly check starts once across pods with it. */
export async function withNamedLock<T>(
  prisma: PrismaService,
  name: string,
  fn: (db: Db) => Promise<T>,
  opts: LockOptions = { wait: true },
): Promise<{ ran: true; value: T } | { ran: false }> {
  // Where the transaction got to: a wait that ran out before the lock was taken is "busy"; anything after it is fn's own
  let waiting = false;
  let locked = false;
  try {
    return await prisma.$transaction(
      async (db) => {
        // SET LOCAL lock_timeout, as set_config(…, true) so the value is a bound parameter: it ends with the transaction
        await db.$queryRaw`SELECT set_config('lock_timeout', ${`${opts.lockTimeoutMs ?? DEFAULT_LOCK_WAIT_MS}ms`}, true) AS lock_timeout`;
        if (opts.wait) {
          waiting = true;
          // The function sits in FROM: its void result is never read, which Prisma could not deserialise
          await db.$queryRaw`SELECT 1 AS ok FROM pg_advisory_xact_lock(${LOCK_NAMESPACE}::int, hashtext(${name}))`;
          locked = true;
        } else {
          const rows = await db.$queryRaw<{ locked: boolean }[]>`SELECT pg_try_advisory_xact_lock(${LOCK_NAMESPACE}::int, hashtext(${name})) AS locked`;
          if (!rows[0]?.locked) return { ran: false as const };
        }
        return { ran: true as const, value: await fn(db) };
      },
      { maxWait: 10_000, timeout: opts.timeoutMs ?? 30_000 },
    );
  } catch (err) {
    if (opts.refuseWhenBusy && waiting && !locked && lockWaitRanOut(err)) return { ran: false as const };
    throw err;
  }
}

/** The advisory lock was not taken in time: PostgreSQL's lock_timeout (55P03, raised by a raw query as P2010), or Prisma's own
 * transaction limit passing while the lock was still being waited for (P2028). */
function lockWaitRanOut(err: unknown): boolean {
  const e = err as { code?: string; meta?: { code?: string; message?: string } } | null;
  if (e?.code === 'P2028') return true;
  return e?.code === 'P2010' && (e.meta?.code === '55P03' || /lock timeout/i.test(String(e.meta?.message ?? '')));
}
