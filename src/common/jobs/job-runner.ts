import { uuidv7 } from '../utils/uuidv7.util';

/**
 * The job runner (choice-doc system-architecture/architecture/background-jobs.md): every background job's mechanics, the same
 * file in every service that runs jobs, as date.util.ts is. A job supplies only its queries and its work; this module makes it
 * run exactly once however many copies of the service tick (4 or 8): the database coordinates, never memory or timers.
 *
 *  - The run gate: a run is a row of job_runs, unique on (job, runKey). Inserting it is the gate, so a daily run (runKey = the
 *    business date) or a one-time backlog happens once.
 *  - Cursors (job_cursors): a run's cursor is claimed by one worker at a time with FOR UPDATE SKIP LOCKED; one step reads the
 *    next chunk after it, writes the effects and moves it, in one short transaction. A watermark run keeps one cursor per
 *    source, never ends, and re-reads a short overlap window behind each watermark once per interval (watermarkRun below).
 *  - A chunk queue (job_chunks) for a large backlog, made on demand: the run records its end key and a frontier (job_frontier);
 *    a worker that finds no PENDING chunk cuts the next one (the next chunkSize keys after the frontier, through the source's
 *    index), and every free worker claims PENDING chunks with SKIP LOCKED. Nothing counts or reads the whole backlog first.
 *  - Failures: a failed step rolls back whole. A failure that is not the work's fault (an owner down, a lock or statement
 *    timeout, a deadlock) is not counted: the worker ends its tick. Any other failure is counted in its own small
 *    transaction; the fifth in a row parks the cursor or chunk. Nothing parked is skipped.
 *  - The park alert, at least once: each tick ends by finding the job's parked work whose alert is not yet delivered
 *    ("alertedAt" null, a small partial index), claiming one at a time with SKIP LOCKED, calling onPark and setting alertedAt
 *    only after onPark resolves. A throw (Kafka down) or a crash leaves it null, and the next tick tries again. onPark sends the
 *    house event (JOB_PARKED_EVENT on JOB_EVENTS_TOPIC, jobParkedMessage below), through the service's outbox with the alert's
 *    tx or directly; its key names the park, so a repeat after a crash is dropped by the consumer. A resume clears alertedAt,
 *    so the next park alerts again.
 *  - Every transaction sets SET LOCAL lock_timeout and statement_timeout. Locks are transaction-scoped only, taken in one
 *    order: the run's cursor or chunk row first, then the job's own rows (which the job locks by id).
 *  - One worker loop per job per process; a fixed share of the process's database connections for all its jobs (a
 *    Semaphore, JOB_DB_CONNECTIONS, 2 by default); stop() finishes the step in hand and starts no other.
 *  - status() gives each run's rows, chunks, parked work and, for a watermark, its lag.
 *
 * The tables are fixed by this module: copy the block in job-runner.md into the service's schema.prisma and its init.
 */

/** The owner's chunk size (background-jobs.md section 7): transactions near 0.1 to 0.5 s. A job changes it only with a reason. */
export const JOB_CHUNK_SIZE = 100;
/** Failures in a row before a cursor or chunk is parked. */
export const JOB_MAX_ATTEMPTS = 5;

/** What the runner needs of a Prisma client (or its transaction client): raw statements, and interactive transactions. */
export interface JobTx {
  $queryRawUnsafe<T = unknown>(query: string, ...values: any[]): Promise<T>;
  $executeRawUnsafe(query: string, ...values: any[]): Promise<number>;
}
export interface JobDb extends JobTx {
  $transaction<R>(fn: (tx: any) => Promise<R>, options?: { maxWait?: number; timeout?: number }): Promise<R>;
}

export interface JobLogger {
  log(message: string): void;
  warn(message: string): void;
  error(message: string): void;
}

/** A counting lock: at most `size` holders at once, the rest wait in order. */
export class Semaphore {
  private active = 0;
  private readonly waiting: (() => void)[] = [];

  constructor(readonly size: number) {}

  async run<T>(work: () => Promise<T>): Promise<T> {
    if (this.active >= this.size) await new Promise<void>((resolve) => this.waiting.push(resolve));
    else this.active += 1;
    try {
      return await work();
    } finally {
      const next = this.waiting.shift();
      if (next) next();
      else this.active -= 1;
    }
  }
}

/** The share of this process's database connections all its jobs together may hold at once. */
export const JOB_CONNECTIONS = new Semaphore(Math.max(1, Math.trunc(Number(process.env.JOB_DB_CONNECTIONS ?? 2)) || 2));

/** One loop per job per process: the jobs (by worker and job name) whose loop is running here. */
const LOOPS = new Set<string>();

// ---------------------------------------------------------------------------------------------------------------
// What a job supplies
// ---------------------------------------------------------------------------------------------------------------

/** What one step on a cursor did: its new position, the rows it took, and whether it is finished (done) or caught up (idle). */
export interface CursorStep<C> {
  cursor: C;
  rows: number;
  /** No more work for this cursor in this run (a non-continuous run closes when every cursor is done). */
  done?: boolean;
  /** Caught up for now: left alone for the rest of this tick (a watermark at the end of its source). */
  idle?: boolean;
}

/** A run of cursors: one for a daily keyset scan, one per source for a watermark sweep. */
export interface CursorRunSpec<C = any> {
  kind: 'cursors';
  runKey: string;
  /** The run's cursors when it is created; partition = position. */
  initial: () => C[] | Promise<C[]>;
  /** One step on a claimed cursor: read up to `limit` rows after it, write their effects through `tx`, return the new cursor. */
  step: (tx: JobTx, cursor: C, limit: number, partition: number) => Promise<CursorStep<C>>;
  /** Never finished (a watermark sweep). */
  continuous?: boolean;
  /** The time of the oldest source row the cursor has not taken yet (null when none), for the lag in status(). */
  lag?: (cursor: C) => Promise<Date | null>;
}

/** A backlog worked as a chunk queue made on demand, over the source's sorted keys. */
export interface ChunkRunSpec {
  kind: 'chunks';
  runKey: string;
  /** The last source key that exists when the run is created; null when there is nothing to do. */
  endKey: () => Promise<string | null>;
  /** The next `limit` keys after `after`, up to `endKey` (included), in key order: one index range, never a scan. */
  keysAfter: (after: string, endKey: string, limit: number) => Promise<string[]>;
  /** One chunk's work: the keys from startKey to endKey, both included. Returns the rows it wrote. */
  work: (tx: JobTx, startKey: string, endKey: string) => Promise<number>;
}

export type RunSpec = CursorRunSpec | ChunkRunSpec;

export interface ParkEvent {
  job: string;
  runId: string;
  runKey: string;
  kind: 'cursor' | 'chunk';
  /** The cursor's partition, or the chunk's start key. */
  key: number | string;
  attempts: number;
  errorCode: string;
  /** When it parked (RFC 3339, milliseconds, from the row): the same on every try of the same park. */
  parkedAt: string;
}

// ---------------------------------------------------------------------------------------------------------------
// The house alert for parked work: one event, one topic, one payload in every service. Each service's onPark sends it
// (through its outbox, or with its own Kafka client when it has none); this module only names it, so every copy agrees.
// ---------------------------------------------------------------------------------------------------------------

export const JOB_PARKED_EVENT = 'choice.system.job_parked';
export const JOB_EVENTS_TOPIC = 'system-job-events';

export interface JobParkedPayload {
  eventType: typeof JOB_PARKED_EVENT;
  /** The service that runs the job, as its Kafka client id names it (analytics-reporting-service). */
  service: string;
  job: string;
  runId: string;
  runKey: string;
  kind: 'cursor' | 'chunk';
  /** The cursor's partition or the chunk's start key, as text. */
  key: string;
  attempts: number;
  errorCode: string;
  parkedAt: string;
}

export interface JobParkedMessage {
  topic: typeof JOB_EVENTS_TOPIC;
  /** jobparked:<service>:<runId>:<kind>:<key>:<parkedAt>: one park, one key, however often it is sent. */
  key: string;
  headers: { eventType: typeof JOB_PARKED_EVENT };
  value: JobParkedPayload;
}

/** The message for one park: what onPark sends, whatever carries it. */
export function jobParkedMessage(service: string, event: ParkEvent): JobParkedMessage {
  const key = String(event.key);
  return {
    topic: JOB_EVENTS_TOPIC,
    key: `jobparked:${service}:${event.runId}:${event.kind}:${key}:${event.parkedAt}`,
    headers: { eventType: JOB_PARKED_EVENT },
    value: {
      eventType: JOB_PARKED_EVENT,
      service,
      job: event.job,
      runId: event.runId,
      runKey: event.runKey,
      kind: event.kind,
      key,
      attempts: event.attempts,
      errorCode: event.errorCode,
      parkedAt: event.parkedAt,
    },
  };
}

/** Parks one tick alerts at most: the rest wait for the next tick. */
export const JOB_ALERTS_PER_TICK = 50;

export interface JobRunnerOptions {
  job: string;
  /** JOB_CHUNK_SIZE unless a measured reason is given. */
  chunkSize?: number;
  chunkSizeReason?: string;
  lockTimeoutMs?: number;
  statementTimeoutMs?: number;
  /** Steps one tick takes at most in this process. */
  maxStepsPerTick?: number;
  /**
   * The alert, at least once per park: called by the alert pass at the end of a tick, inside the transaction that holds the
   * parked row (`tx`), so among many workers one calls it at a time. It sends the house event (jobParkedMessage) and keeps
   * its own log line: a service with an outbox writes the event with `tx`, so the outbox row and alertedAt commit together;
   * one without sends it directly. A throw leaves the park unalerted and the next tick calls it again. Without onPark the
   * runner's error log line at the park is the alert.
   */
  onPark?: (event: ParkEvent, tx: JobTx) => void | Promise<void>;
  /** Failures not counted against the work (default isTransientJobError). */
  isTransient?: (err: unknown) => boolean;
  logger?: JobLogger;
  /** The connection share (default JOB_CONNECTIONS, the process's). */
  connections?: Semaphore;
  /** Names this worker's loop (default the process): a test that runs several workers in one process gives each its own. */
  worker?: string;
}

export type StepOutcome = 'worked' | 'idle' | 'failed' | 'transient' | 'none';

export interface TickResult {
  steps: number;
  outcomes: Record<StepOutcome, number>;
  /** Parks whose alert this tick delivered. */
  alerts: number;
}

/** The code a failure is recorded under: the service's own code, a database code, or the error's name. Never data. */
export const jobErrorCode = (err: any): string => String(err?.response?.error ?? err?.meta?.code ?? err?.code ?? err?.name ?? 'ERROR').slice(0, 100);

/**
 * Not the work's fault, so not counted against it: an owner that is down (503 DOWNSTREAM_UNAVAILABLE), a lock or statement
 * timeout (55P03, 57014), a deadlock (40P01) or serialization failure (40001), Prisma's transaction timeouts (P2028, P2034).
 */
export function isTransientJobError(err: unknown): boolean {
  const code = jobErrorCode(err);
  const message = String((err as any)?.message ?? '');
  return (
    code === 'DOWNSTREAM_UNAVAILABLE' ||
    ['55P03', '57014', '40P01', '40001', 'P2028', 'P2034'].includes(code) ||
    /lock timeout|statement timeout|canceling statement|deadlock detected|could not serialize|Transaction already closed/i.test(message)
  );
}

interface RunRow {
  id: string;
  runKey: string;
  status: string;
}

/** Keys a worker leaves alone for the rest of its tick: cursors caught up or failed, chunks failed. */
interface TickSkip {
  partitions: Map<string, Set<number>>;
  chunks: Map<string, Set<string>>;
}

export class JobRunner {
  readonly job: string;
  readonly chunkSize: number;
  private readonly lockTimeoutMs: number;
  private readonly statementTimeoutMs: number;
  private readonly maxSteps: number;
  private readonly transient: (err: unknown) => boolean;
  private readonly logger: JobLogger;
  private readonly connections: Semaphore;
  private readonly loopKey: string;
  private stopping = false;

  constructor(
    private readonly db: JobDb,
    private readonly options: JobRunnerOptions,
  ) {
    this.job = options.job;
    this.chunkSize = options.chunkSize ?? JOB_CHUNK_SIZE;
    if (this.chunkSize !== JOB_CHUNK_SIZE && !options.chunkSizeReason) {
      throw new Error(`Job ${options.job}: a chunk size other than ${JOB_CHUNK_SIZE} needs its measured reason (chunkSizeReason)`);
    }
    this.lockTimeoutMs = options.lockTimeoutMs ?? 2_000;
    this.statementTimeoutMs = options.statementTimeoutMs ?? 15_000;
    this.maxSteps = options.maxStepsPerTick ?? 1_000;
    this.transient = options.isTransient ?? isTransientJobError;
    this.logger = options.logger ?? { log: () => undefined, warn: (m) => console.warn(m), error: (m) => console.error(m) };
    this.connections = options.connections ?? JOB_CONNECTIONS;
    this.loopKey = `${options.worker ?? 'process'}:${options.job}`;
  }

  /** Graceful stop: the step in hand finishes, no new one starts. */
  stop() {
    this.stopping = true;
  }

  // -------------------------------------------------------------------------------------------------------------
  // Runs
  // -------------------------------------------------------------------------------------------------------------

  /**
   * The run gate: each spec's run is created once, with its cursors or its frontier, all in one transaction (so runs opened
   * together, such as a backlog and the watermark that follows it, start at the same moment). Returns the runs this call made.
   */
  async open(specs: RunSpec[]): Promise<string[]> {
    const existing = await this.runs(specs.map((s) => s.runKey), false);
    const missing = specs.filter((s) => !existing.some((r) => r.runKey === s.runKey));
    if (!missing.length) return [];
    // Read before the transaction: a backlog's end key, a cursor run's starting cursors
    const prepared = await Promise.all(missing.map(async (spec) => ({ spec, endKey: spec.kind === 'chunks' ? await spec.endKey() : null, cursors: spec.kind === 'cursors' ? await spec.initial() : [] })));
    return this.transaction(async (tx) => {
      const made: string[] = [];
      for (const { spec, endKey, cursors } of prepared) {
        const created = await tx.$queryRawUnsafe<{ id: string }[]>(
          `INSERT INTO job_runs (id, job, "runKey", status, "startedAt", rows) VALUES ($1::uuid, $2, $3, 'RUNNING', now(), 0)
           ON CONFLICT (job, "runKey") DO NOTHING RETURNING id`,
          uuidv7(),
          this.job,
          spec.runKey,
        );
        if (!created.length) continue; // another copy opened it first
        const runId = created[0].id;
        made.push(spec.runKey);
        if (spec.kind === 'chunks') {
          await tx.$executeRawUnsafe(`INSERT INTO job_frontier ("runId", "nextKey", "endKey", exhausted) VALUES ($1::uuid, '', $2, $3)`, runId, endKey, endKey === null);
        } else {
          for (let partition = 0; partition < cursors.length; partition++) {
            await tx.$executeRawUnsafe(`INSERT INTO job_cursors ("runId", partition, cursor, rows, done, attempts) VALUES ($1::uuid, $2, $3::jsonb, 0, false, 0)`, runId, partition, JSON.stringify(cursors[partition]));
          }
        }
      }
      return made;
    });
  }

  /** This job's runs with these run keys (only the running ones unless asked). job_runs (job, "runKey") unique. */
  private runs(runKeys: string[], runningOnly = true): Promise<RunRow[]> {
    return this.connections.run(() =>
      this.db.$queryRawUnsafe<RunRow[]>(
        `SELECT id, "runKey", status FROM job_runs WHERE job = $1 AND "runKey" = ANY($2::text[]) ${runningOnly ? `AND status = 'RUNNING'` : ''}`,
        this.job,
        runKeys,
      ),
    );
  }

  /** Runs whose work is all done: a cursor run (not continuous) when every cursor is done, a backlog when its queue is empty. */
  private async close(specs: RunSpec[]) {
    const cursorKeys = specs.filter((s): s is CursorRunSpec => s.kind === 'cursors' && !s.continuous).map((s) => s.runKey);
    const chunkKeys = specs.filter((s) => s.kind === 'chunks').map((s) => s.runKey);
    await this.connections.run(async () => {
      if (cursorKeys.length) {
        await this.db.$executeRawUnsafe(
          `UPDATE job_runs r SET status = 'DONE', "finishedAt" = now(), rows = (SELECT COALESCE(SUM(c.rows), 0)::int FROM job_cursors c WHERE c."runId" = r.id)
           WHERE r.job = $1 AND r."runKey" = ANY($2::text[]) AND r.status = 'RUNNING'
             AND EXISTS (SELECT 1 FROM job_cursors c WHERE c."runId" = r.id) AND NOT EXISTS (SELECT 1 FROM job_cursors c WHERE c."runId" = r.id AND NOT c.done)`,
          this.job,
          cursorKeys,
        );
      }
      if (chunkKeys.length) {
        await this.db.$executeRawUnsafe(
          `UPDATE job_runs r SET status = 'DONE', "finishedAt" = now(), rows = (SELECT COALESCE(SUM(c.rows), 0)::int FROM job_chunks c WHERE c."runId" = r.id)
           WHERE r.job = $1 AND r."runKey" = ANY($2::text[]) AND r.status = 'RUNNING'
             AND EXISTS (SELECT 1 FROM job_frontier f WHERE f."runId" = r.id AND f.exhausted)
             AND NOT EXISTS (SELECT 1 FROM job_chunks c WHERE c."runId" = r.id AND c.status <> 'DONE')`,
          this.job,
          chunkKeys,
        );
      }
    });
  }

  // -------------------------------------------------------------------------------------------------------------
  // The worker loop
  // -------------------------------------------------------------------------------------------------------------

  /**
   * One tick of this worker: open the runs, then take steps (backlog chunks before cursors, in the specs' order) until no work
   * is free, the step budget is spent, or a transient failure ends the tick; then alert the job's parks not yet alerted (even
   * when the steps stopped on a failure). A second tick of the same job in the same process while one runs returns at once.
   */
  async tick(specs: RunSpec[], maxSteps = this.maxSteps): Promise<TickResult> {
    const outcomes: Record<StepOutcome, number> = { worked: 0, idle: 0, failed: 0, transient: 0, none: 0 };
    if (LOOPS.has(this.loopKey)) return { steps: 0, outcomes, alerts: 0 };
    LOOPS.add(this.loopKey);
    let steps = 0;
    let alerts = 0;
    try {
      await this.open(specs);
      await this.close(specs);
      const skip: TickSkip = { partitions: new Map(), chunks: new Map() };
      // `steps` counts the steps that did work (or failed at it); a caught-up cursor's look is not one, so a tick that only
      // finds every watermark caught up returns steps 0. Each such cursor is skipped, so the loop always reaches 'none'
      while (!this.stopping && steps < maxSteps) {
        const outcome = await this.step(specs, skip);
        outcomes[outcome] += 1;
        if (outcome === 'none' || outcome === 'transient') break;
        if (outcome !== 'idle') steps += 1;
      }
      await this.close(specs);
    } catch (err) {
      outcomes.transient += 1;
      this.logger.warn(`Job ${this.job}: tick stopped (${jobErrorCode(err)})`);
    }
    try {
      alerts = await this.alertParked();
    } finally {
      LOOPS.delete(this.loopKey);
    }
    return { steps, outcomes, alerts };
  }

  /** One step of the first run that has free work. */
  async step(specs: RunSpec[], skip: TickSkip = { partitions: new Map(), chunks: new Map() }): Promise<StepOutcome> {
    const running = await this.runs(specs.map((s) => s.runKey));
    for (const spec of specs) {
      const run = running.find((r) => r.runKey === spec.runKey);
      if (!run) continue;
      const outcome = spec.kind === 'chunks' ? await this.backlogStep(run, spec, skip) : await this.cursorStep(run, spec, skip);
      if (outcome !== 'none') return outcome;
    }
    return 'none';
  }

  /** One transaction with the timeouts, inside the process's connection share. */
  private transaction<T>(work: (tx: JobTx) => Promise<T>): Promise<T> {
    return this.connections.run(() =>
      this.db.$transaction(
        async (tx: JobTx) => {
          await tx.$executeRawUnsafe(`SET LOCAL lock_timeout = '${Math.trunc(this.lockTimeoutMs)}ms'`);
          await tx.$executeRawUnsafe(`SET LOCAL statement_timeout = '${Math.trunc(this.statementTimeoutMs)}ms'`);
          return work(tx);
        },
        { maxWait: 10_000, timeout: this.statementTimeoutMs * 4 },
      ),
    );
  }

  /** The next free cursor of a run: claimed with SKIP LOCKED (job_cursors_claim_idx), one step, moved, committed. */
  private async cursorStep(run: RunRow, spec: CursorRunSpec, skip: TickSkip): Promise<StepOutcome> {
    const skipped = skip.partitions.get(run.id) ?? new Set<number>();
    let claimed: number | null = null;
    try {
      const outcome = await this.transaction(async (tx) => {
        const [row] = await tx.$queryRawUnsafe<{ partition: number; cursor: any }[]>(
          `SELECT partition, cursor FROM job_cursors
           WHERE "runId" = $1::uuid AND done = false AND "parkedAt" IS NULL AND NOT (partition = ANY($2::int[]))
           ORDER BY partition LIMIT 1 FOR UPDATE SKIP LOCKED`,
          run.id,
          [...skipped],
        );
        if (!row) return 'none' as const;
        claimed = row.partition;
        const result = await spec.step(tx, row.cursor, this.chunkSize, row.partition);
        const done = !spec.continuous && !!result.done;
        await tx.$executeRawUnsafe(
          `UPDATE job_cursors SET cursor = $3::jsonb, rows = rows + $4, done = $5, attempts = 0, "lastErrorCode" = NULL WHERE "runId" = $1::uuid AND partition = $2`,
          run.id,
          row.partition,
          JSON.stringify(result.cursor),
          result.rows,
          done,
        );
        return { finished: done || !!result.idle, rows: result.rows };
      });
      if (outcome === 'none') return 'none';
      // A finished or caught-up cursor is left alone for the rest of the tick; the step was work when it took rows
      if (outcome.finished) skip.partitions.set(run.id, skipped.add(claimed!));
      return outcome.finished && outcome.rows === 0 ? 'idle' : 'worked';
    } catch (err) {
      return this.failed(err, claimed === null ? null : () => {
        skip.partitions.set(run.id, skipped.add(claimed!));
        return this.recordFailure(run, 'cursor', claimed!, err);
      });
    }
  }

  /**
   * A backlog: work the next PENDING chunk; with none pending, cut the next one at the frontier (a step of its own: another
   * free worker may take that chunk first, and the next step works whatever is pending). 'none' only when nothing is pending
   * and every key is cut, so a worker stays busy while the backlog lasts.
   */
  private async backlogStep(run: RunRow, spec: ChunkRunSpec, skip: TickSkip): Promise<StepOutcome> {
    const worked = await this.workChunk(run, spec, skip);
    if (worked !== 'none') return worked;
    try {
      return (await this.makeChunk(run.id, spec)) === 'made' ? 'worked' : 'none';
    } catch (err) {
      return this.failed(err, null);
    }
  }

  /**
   * Cuts the next chunk, in one short transaction: lock the frontier, read the next chunkSize keys after it up to the end key,
   * insert the chunk (ON CONFLICT DO NOTHING), move the frontier, commit. A worker that dies here rolls it all back, and the
   * next cuts the same chunk. `afterInsert` lets a test stop it at the worst moment.
   */
  async makeChunk(runId: string, spec: ChunkRunSpec, afterInsert?: () => void): Promise<'made' | 'exhausted'> {
    return this.transaction(async (tx) => {
      const [frontier] = await tx.$queryRawUnsafe<{ nextKey: string; endKey: string | null; exhausted: boolean }[]>(
        `SELECT "nextKey", "endKey", exhausted FROM job_frontier WHERE "runId" = $1::uuid FOR UPDATE`,
        runId,
      );
      if (!frontier || frontier.exhausted || frontier.endKey === null) return 'exhausted' as const;
      const keys = await spec.keysAfter(frontier.nextKey, frontier.endKey, this.chunkSize);
      if (!keys.length) {
        await tx.$executeRawUnsafe(`UPDATE job_frontier SET exhausted = true WHERE "runId" = $1::uuid`, runId);
        return 'exhausted' as const;
      }
      await tx.$executeRawUnsafe(
        `INSERT INTO job_chunks ("runId", "startKey", "endKey", status, rows, attempts) VALUES ($1::uuid, $2, $3, 'PENDING', 0, 0) ON CONFLICT ("runId", "startKey") DO NOTHING`,
        runId,
        keys[0],
        keys[keys.length - 1],
      );
      afterInsert?.();
      await tx.$executeRawUnsafe(`UPDATE job_frontier SET "nextKey" = $2, exhausted = $3 WHERE "runId" = $1::uuid`, runId, keys[keys.length - 1], keys.length < this.chunkSize);
      return 'made' as const;
    });
  }

  /** Claims the next PENDING chunk (job_chunks_claim_idx), works it and marks it DONE, in one transaction. */
  private async workChunk(run: RunRow, spec: ChunkRunSpec, skip: TickSkip): Promise<StepOutcome> {
    const skipped = skip.chunks.get(run.id) ?? new Set<string>();
    let claimed: string | null = null;
    try {
      return await this.transaction(async (tx) => {
        const [chunk] = await tx.$queryRawUnsafe<{ startKey: string; endKey: string }[]>(
          `SELECT "startKey", "endKey" FROM job_chunks
           WHERE "runId" = $1::uuid AND status = 'PENDING' AND NOT ("startKey" = ANY($2::text[]))
           ORDER BY "startKey" LIMIT 1 FOR UPDATE SKIP LOCKED`,
          run.id,
          [...skipped],
        );
        if (!chunk) return 'none' as const;
        claimed = chunk.startKey;
        const rows = await spec.work(tx, chunk.startKey, chunk.endKey);
        await tx.$executeRawUnsafe(`UPDATE job_chunks SET status = 'DONE', rows = $3, attempts = 0, "lastErrorCode" = NULL WHERE "runId" = $1::uuid AND "startKey" = $2`, run.id, chunk.startKey, rows);
        return 'worked' as const;
      });
    } catch (err) {
      return this.failed(err, claimed === null ? null : () => {
        skip.chunks.set(run.id, skipped.add(claimed!));
        return this.recordFailure(run, 'chunk', claimed!, err);
      });
    }
  }

  /** A failed step: transient ends the tick, uncounted; otherwise counted against the claimed work (when there is any). */
  private async failed(err: unknown, record: (() => Promise<void>) | null): Promise<StepOutcome> {
    if (this.transient(err)) {
      this.logger.warn(`Job ${this.job}: step waits (${jobErrorCode(err)})`);
      return 'transient';
    }
    if (!record) throw err;
    await record();
    return 'failed';
  }

  /** One more failure, in its own small transaction; the JOB_MAX_ATTEMPTS-th in a row parks the work (alertParked tells). */
  private async recordFailure(run: RunRow, kind: 'cursor' | 'chunk', key: number | string, err: unknown) {
    const code = jobErrorCode(err);
    try {
      const [row] = await this.connections.run(() =>
        kind === 'chunk'
          ? this.db.$queryRawUnsafe<{ attempts: number; parked: boolean }[]>(
              `UPDATE job_chunks SET attempts = attempts + 1, "lastErrorCode" = $3,
                 status = CASE WHEN attempts + 1 >= $4 THEN 'PARKED' ELSE status END,
                 "parkedAt" = CASE WHEN attempts + 1 >= $4 THEN now() ELSE "parkedAt" END
               WHERE "runId" = $1::uuid AND "startKey" = $2 AND status = 'PENDING'
               RETURNING attempts, status = 'PARKED' AS parked`,
              run.id,
              key,
              code,
              JOB_MAX_ATTEMPTS,
            )
          : this.db.$queryRawUnsafe<{ attempts: number; parked: boolean }[]>(
              `UPDATE job_cursors SET attempts = attempts + 1, "lastErrorCode" = $3,
                 "parkedAt" = CASE WHEN attempts + 1 >= $4 THEN now() ELSE "parkedAt" END
               WHERE "runId" = $1::uuid AND partition = $2 AND "parkedAt" IS NULL
               RETURNING attempts, "parkedAt" IS NOT NULL AS parked`,
              run.id,
              key,
              code,
              JOB_MAX_ATTEMPTS,
            ),
      );
      const where = `run ${run.id} (${run.runKey}), ${kind} ${key}`;
      if (row?.parked) {
        this.logger.error(`Job ${this.job}: ${where} parked after ${row.attempts} failures (${code})`);
      } else {
        this.logger.warn(`Job ${this.job}: ${where} failed, attempt ${row?.attempts ?? '?'} (${code})`);
      }
    } catch (recordErr) {
      this.logger.warn(`Job ${this.job}: a failure of run ${run.id}, ${kind} ${key} was not recorded (${jobErrorCode(recordErr)})`);
    }
  }

  /**
   * The park alerts, at least once: this job's parked cursors and chunks whose alert is not delivered yet (job_cursors_alert_idx,
   * job_chunks_alert_idx, empty while none waits), the oldest park first, one at a time. Each in its own transaction: claim the
   * row (FOR UPDATE SKIP LOCKED, so another worker passes it by), call onPark, set alertedAt, commit. Among 8 workers onPark
   * succeeds once per park; it runs again only when the commit after it is lost (a crash, a timeout), with the same message key.
   * The first throw ends the pass (Kafka down fails them all alike); the next tick tries again. Returns the alerts delivered.
   */
  private async alertParked(): Promise<number> {
    let delivered = 0;
    let waiting: { cursor: boolean; chunk: boolean };
    try {
      // One look, outside any transaction, on the two empty indexes: the usual tick ends here
      [waiting] = await this.connections.run(() =>
        this.db.$queryRawUnsafe<{ cursor: boolean; chunk: boolean }[]>(
          `SELECT EXISTS (SELECT 1 FROM job_cursors c JOIN job_runs r ON r.id = c."runId" WHERE r.job = $1 AND c."parkedAt" IS NOT NULL AND c."alertedAt" IS NULL) AS cursor,
                  EXISTS (SELECT 1 FROM job_chunks c JOIN job_runs r ON r.id = c."runId" WHERE r.job = $1 AND c.status = 'PARKED' AND c."alertedAt" IS NULL) AS chunk`,
          this.job,
        ),
      );
    } catch (err) {
      this.logger.warn(`Job ${this.job}: the park alerts were not looked for (${jobErrorCode(err)}); the next tick looks again`);
      return 0;
    }
    for (const kind of (['cursor', 'chunk'] as const).filter((k) => waiting[k])) {
      while (delivered < JOB_ALERTS_PER_TICK) {
        let event: ParkEvent | null = null;
        try {
          event = await this.transaction(async (tx) => {
            const [row] = await tx.$queryRawUnsafe<{ runId: string; runKey: string; key: number | string; attempts: number; lastErrorCode: string | null; parkedAt: Date }[]>(
              kind === 'cursor'
                ? `SELECT c."runId", r."runKey", c.partition AS key, c.attempts, c."lastErrorCode", c."parkedAt"
                     FROM job_cursors c JOIN job_runs r ON r.id = c."runId"
                    WHERE r.job = $1 AND c."parkedAt" IS NOT NULL AND c."alertedAt" IS NULL
                    ORDER BY c."parkedAt" LIMIT 1 FOR UPDATE OF c SKIP LOCKED`
                : `SELECT c."runId", r."runKey", c."startKey" AS key, c.attempts, c."lastErrorCode", c."parkedAt"
                     FROM job_chunks c JOIN job_runs r ON r.id = c."runId"
                    WHERE r.job = $1 AND c.status = 'PARKED' AND c."alertedAt" IS NULL
                    ORDER BY c."parkedAt" LIMIT 1 FOR UPDATE OF c SKIP LOCKED`,
              this.job,
            );
            if (!row) return null;
            const park: ParkEvent = {
              job: this.job,
              runId: row.runId,
              runKey: row.runKey,
              kind,
              key: row.key,
              attempts: row.attempts,
              errorCode: row.lastErrorCode ?? 'ERROR',
              parkedAt: row.parkedAt.toISOString(),
            };
            await this.options.onPark?.(park, tx);
            await tx.$executeRawUnsafe(
              kind === 'cursor'
                ? `UPDATE job_cursors SET "alertedAt" = now() WHERE "runId" = $1::uuid AND partition = $2`
                : `UPDATE job_chunks SET "alertedAt" = now() WHERE "runId" = $1::uuid AND "startKey" = $2`,
              row.runId,
              row.key,
            );
            return park;
          });
        } catch (err) {
          this.logger.warn(`Job ${this.job}: a park alert was not delivered (${jobErrorCode(err)}); the next tick tries again`);
          return delivered;
        }
        if (!event) break;
        delivered += 1;
      }
    }
    return delivered;
  }

  // -------------------------------------------------------------------------------------------------------------
  // Watching and resuming
  // -------------------------------------------------------------------------------------------------------------

  /**
   * This job's runs, newest first (at most `limit`): rows taken, a backlog's chunks by status and its frontier, the cursors
   * with their attempts and parking, and each watermark's lag (the age in seconds of the oldest source row not yet taken).
   */
  async status(specs: RunSpec[] = [], limit = 20) {
    const runs = await this.connections.run(() =>
      this.db.$queryRawUnsafe<{ id: string; runKey: string; status: string; startedAt: Date; finishedAt: Date | null; rows: number }[]>(
        `SELECT id, "runKey", status, "startedAt", "finishedAt", rows FROM job_runs WHERE job = $1 ORDER BY "startedAt" DESC LIMIT ${Math.trunc(limit)}`,
        this.job,
      ),
    );
    const now = Date.now();
    return Promise.all(
      runs.map(async (run) => {
        const spec = specs.find((s) => s.runKey === run.runKey);
        const base = { id: run.id, job: this.job, runKey: run.runKey, status: run.status, startedAt: run.startedAt.toISOString(), finishedAt: run.finishedAt?.toISOString() ?? null };
        const [cursors, chunks, frontier, parkedChunks] = await this.connections.run(() =>
          Promise.all([
            this.db.$queryRawUnsafe<{ partition: number; cursor: any; rows: number; done: boolean; attempts: number; lastErrorCode: string | null; parkedAt: Date | null; alertedAt: Date | null }[]>(
              `SELECT partition, cursor, rows, done, attempts, "lastErrorCode", "parkedAt", "alertedAt" FROM job_cursors WHERE "runId" = $1::uuid ORDER BY partition`,
              run.id,
            ),
            this.db.$queryRawUnsafe<{ status: string; n: number; rows: number }[]>(`SELECT status, COUNT(*)::int AS n, COALESCE(SUM(rows), 0)::int AS rows FROM job_chunks WHERE "runId" = $1::uuid GROUP BY status`, run.id),
            this.db.$queryRawUnsafe<{ nextKey: string; endKey: string | null; exhausted: boolean }[]>(`SELECT "nextKey", "endKey", exhausted FROM job_frontier WHERE "runId" = $1::uuid`, run.id),
            this.db.$queryRawUnsafe<{ startKey: string; endKey: string; attempts: number; lastErrorCode: string | null; parkedAt: Date | null; alertedAt: Date | null }[]>(
              `SELECT "startKey", "endKey", attempts, "lastErrorCode", "parkedAt", "alertedAt" FROM job_chunks WHERE "runId" = $1::uuid AND status = 'PARKED' ORDER BY "startKey" LIMIT 50`,
              run.id,
            ),
          ]),
        );
        const cursorStatus = await Promise.all(
          cursors.map(async (c) => {
            let lagSeconds: number | null = null;
            if (spec?.kind === 'cursors' && spec.lag && !c.done) {
              const oldest = await spec.lag(c.cursor).catch(() => undefined);
              lagSeconds = oldest === undefined ? null : oldest === null ? 0 : Math.max(0, Math.round((now - oldest.getTime()) / 1000));
            }
            return { partition: c.partition, cursor: c.cursor, rows: c.rows, done: c.done, attempts: c.attempts, lastErrorCode: c.lastErrorCode, parkedAt: c.parkedAt?.toISOString() ?? null, alertedAt: c.alertedAt?.toISOString() ?? null, lagSeconds };
          }),
        );
        return {
          ...base,
          rows: run.status === 'DONE' ? run.rows : cursors.reduce((s, c) => s + c.rows, 0) + chunks.reduce((s, c) => s + c.rows, 0),
          cursors: cursorStatus,
          chunks: Object.fromEntries(chunks.map((c) => [c.status, c.n])),
          frontier: frontier[0] ?? null,
          parked: [...cursorStatus.filter((c) => c.parkedAt).map((c) => ({ kind: 'cursor', key: c.partition, attempts: c.attempts, lastErrorCode: c.lastErrorCode, parkedAt: c.parkedAt, alertedAt: c.alertedAt })),
            ...parkedChunks.map((c) => ({ kind: 'chunk', key: c.startKey, attempts: c.attempts, lastErrorCode: c.lastErrorCode, parkedAt: c.parkedAt?.toISOString() ?? null, alertedAt: c.alertedAt?.toISOString() ?? null }))],
        };
      }),
    );
  }

  /** A parked cursor back to work after the fix: its attempts and its alert cleared, so a next park alerts again. */
  async resumeCursor(runId: string, partition: number): Promise<number> {
    return this.connections.run(() =>
      this.db.$executeRawUnsafe(
        `UPDATE job_cursors SET "parkedAt" = NULL, "alertedAt" = NULL, attempts = 0, "lastErrorCode" = NULL WHERE "runId" = $1::uuid AND partition = $2 AND "parkedAt" IS NOT NULL`,
        runId,
        partition,
      ),
    );
  }

  /** A parked chunk back to the queue after the fix: PENDING again, its attempts and its alert cleared. */
  async resumeChunk(runId: string, startKey: string): Promise<number> {
    return this.connections.run(() =>
      this.db.$executeRawUnsafe(
        `UPDATE job_chunks SET status = 'PENDING', "parkedAt" = NULL, "alertedAt" = NULL, attempts = 0, "lastErrorCode" = NULL WHERE "runId" = $1::uuid AND "startKey" = $2 AND status = 'PARKED'`,
        runId,
        startKey,
      ),
    );
  }
}

// ---------------------------------------------------------------------------------------------------------------
// Watermark sweeps: one cursor per source, a (time, id) watermark read in its index's order, with an overlap re-read
// ---------------------------------------------------------------------------------------------------------------

export interface Mark {
  /** RFC 3339 instant. */
  at: string;
  id: string;
}

export interface WatermarkRow {
  t: Date;
  id: string;
}

/**
 * A source of a watermark sweep. `read` must use WHERE (t, id) > (after) [AND (t, id) <= (upTo)] ORDER BY t, id LIMIT n, and
 * `t` must be a millisecond-precision instant (timestamptz(3), as every Prisma DateTime column is): the cursor keeps
 * milliseconds, so a finer time would compare past it. A watermark that does not move fails with WATERMARK_STUCK.
 */
export interface WatermarkSource<R extends WatermarkRow = WatermarkRow> {
  name: string;
  read: (after: Mark, upTo: Mark | null, limit: number) => Promise<R[]>;
  /** The rows' effects, idempotent by the job's unique keys. Returns the rows it wrote. */
  apply: (tx: JobTx, rows: R[]) => Promise<number>;
}

export interface WatermarkCursor extends Mark {
  source: string;
  /** The overlap re-read in progress: from a little behind the watermark up to it. */
  recheck: Mark | null;
  recheckedAt: string | null;
  /** The last step finished a re-read: the next one goes forward, so re-reads never crowd out progress. */
  rechecked?: boolean;
}

const instantOf = (at: string) => new Date(at).getTime();

/**
 * A never-ending run with one cursor per source. A step takes the next chunk past the watermark; once per `recheckEveryMs`
 * it first re-reads the window `overlapMs` behind it (a chunk at a time, up to the watermark), for rows that committed after
 * a later one was taken. The watermarks start at `startAt()`, by default now less the overlap.
 */
export function watermarkRun(runKey: string, sources: WatermarkSource<any>[], options: { overlapMs: number; recheckEveryMs: number; startAt?: () => Date }): CursorRunSpec<WatermarkCursor> {
  const byName = new Map(sources.map((s) => [s.name, s]));
  return {
    kind: 'cursors',
    runKey,
    continuous: true,
    initial: () => {
      const at = (options.startAt?.() ?? new Date(Date.now() - options.overlapMs)).toISOString();
      return sources.map((s) => ({ source: s.name, at, id: '', recheck: null, recheckedAt: null }));
    },
    step: async (tx, cursor, limit) => {
      const source = byName.get(cursor.source);
      if (!source) throw new Error(`Unknown watermark source ${cursor.source}`);
      const c: WatermarkCursor = { ...cursor };
      const now = Date.now();
      if (!c.recheck && !c.rechecked && (!c.recheckedAt || now - instantOf(c.recheckedAt) >= options.recheckEveryMs)) {
        c.recheck = { at: new Date(instantOf(c.at) - options.overlapMs).toISOString(), id: '' };
        c.recheckedAt = new Date(now).toISOString();
      }
      if (c.recheck) {
        const rows = await source.read(c.recheck, { at: c.at, id: c.id }, limit);
        if (rows.length) await source.apply(tx, rows);
        const last = rows[rows.length - 1];
        c.recheck = rows.length < limit ? null : { at: last.t.toISOString(), id: last.id };
        c.rechecked = c.recheck === null;
        return { cursor: c, rows: 0 };
      }
      c.rechecked = false;
      const rows = await source.read({ at: c.at, id: c.id }, null, limit);
      if (rows.length) {
        await source.apply(tx, rows);
        const last = rows[rows.length - 1];
        // A watermark only moves forward. One that would not (a source time finer than the millisecond the cursor keeps, or a
        // read that ignores `after`) would re-read the same rows for ever: it fails, and parks after five tries, visibly
        if (last.t.toISOString() < c.at || (last.t.toISOString() === c.at && last.id <= c.id)) {
          throw Object.assign(new Error(`Watermark ${cursor.source} did not move past ${c.at} ${c.id}`), { code: 'WATERMARK_STUCK' });
        }
        c.at = last.t.toISOString();
        c.id = last.id;
      }
      return { cursor: c, rows: rows.length, idle: rows.length < limit };
    },
    lag: async (cursor) => {
      const source = byName.get(cursor.source);
      if (!source) return null;
      const [next] = await source.read({ at: cursor.at, id: cursor.id }, null, 1);
      return next ? next.t : null;
    },
  };
}
