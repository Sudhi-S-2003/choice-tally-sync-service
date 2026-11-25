# The job runner: how to use it

`job-runner.ts` is the house mechanics for background jobs (choice-doc
`system-architecture/architecture/background-jobs.md`). It is the same file in every service that runs jobs, like
`src/common/utils/date.util.ts`: copy it byte for byte, never edit it in one service. Its test is
`test/job-runner-exercise.ts`, the same file in every service, run against a throwaway PostgreSQL. The reference copy is
analytics-reporting's (the `sale_line_facts` sweep uses every part).

## 1. The tables

Copy both blocks unchanged into the service:

- **`prisma/schema.prisma`:** the block between `===== The job runner's tables` and `===== End of the job runner's tables`
  (models `JobRun`, `JobCursor`, `JobChunk`, `JobFrontier`; tables `job_runs`, `job_cursors`, `job_chunks`, `job_frontier`),
  with the indexes Prisma describes: `job_runs_job_runKey_key` (the run gate, unique `(job, runKey)`) and
  `job_runs_job_startedAt_idx` (`(job, "startedAt" DESC)`, for `status()`: `WHERE job = $1 ORDER BY "startedAt" DESC LIMIT n`).
- **The `init` migration's hand-kept part:** the block between `===== The job runner's claim indexes` and
  `===== End of the job runner's claim indexes` (the two partial claim indexes and the two partial alert indexes).
  Regenerate the `init` from the schema, then append the hand-kept part; prove it as usual (applied to an empty database,
  diffed empty against the schema).

The service needs `src/common/utils/uuidv7.util.ts` (every service has it) and Prisma 5.

## 2. A job

A job gives the runner its queries and its work; the runner does the claiming, the transactions, the timeouts, the
parking, the park alerts and the status.

```ts
const runner = new JobRunner(prisma as unknown as JobDb, {
  job: 'expiry_reminder',
  // The alert, at least once per park (section 5). Keep the log line; send the house event (here through an outbox, with tx)
  onPark: async (e, tx) => {
    logger.error(`ALERT ${e.job} ${e.kind} ${e.key} parked at ${e.parkedAt} (${e.errorCode})`);
    await outbox.add(tx, jobParkedMessage('inventory-godown-service', e));
  },
  logger: { log: (m) => logger.log(m), warn: (m) => logger.warn(m), error: (m) => logger.error(m) },
});

// Every timer tick, in every copy (unref the timer; call runner.stop() on shutdown):
await runner.tick([spec]);
```

Three kinds of run:

| Kind | Use | The job supplies |
| :--- | :--- | :--- |
| A cursor run, `kind: 'cursors'` | A daily scan: `runKey` = the business date, one cursor that walks a keyset | `initial()` (the starting cursors) and `step(tx, cursor, limit)`: read the next `limit` rows after the cursor, write their effects with `tx`, return `{ cursor, rows, done }` |
| A watermark run, `watermarkRun(runKey, sources, { overlapMs, recheckEveryMs })` | An incremental fill that never ends | Per source: `read(after, upTo, limit)` (`WHERE (t, id) > after [AND (t, id) <= upTo] ORDER BY t, id LIMIT limit`, through the source's index; `t` at millisecond precision) and `apply(tx, rows)` |
| A chunk queue, `kind: 'chunks'` | A large backlog of unknown size | `endKey()` (the last key now), `keysAfter(after, endKey, limit)` (the next keys through the index) and `work(tx, startKey, endKey)` |

Runs passed to one `tick` are opened together in one transaction the first time, so a backlog and the watermark that
follows it start at the same moment.

## 3. The rules the job keeps

- **Writes go through `tx`** (the step's transaction) and are idempotent by a unique key (`ON CONFLICT`), so a re-read or
  a retry changes nothing.
- **The job locks its own rows by id order** before writing them (rule 9: the runner's row first, then the job's by id).
- **No outside side effect inside a step:** events go through the outbox, written with `tx`.
- **Every query has its index,** matching its `WHERE` and `ORDER BY` exactly; prove it with `EXPLAIN` on volume.
- **Reads of other services** (pg readers) may run inside a step; they are read-only and bounded by the chunk size.

## 4. What the runner guarantees

- A run row (`job_runs`, unique `(job, runKey)`) is the gate: once per period, once ever for a backlog.
- One worker at a time per cursor (`FOR UPDATE SKIP LOCKED`); a chunk queue shares its chunks among every free worker.
- Chunks of `JOB_CHUNK_SIZE` (100); another size only with `chunkSizeReason`.
- Each transaction: `SET LOCAL lock_timeout` (2 s) and `statement_timeout` (15 s by default).
- A failure that is not the work's fault (`isTransientJobError`: an owner down, a lock or statement timeout, a deadlock) is
  not counted: the worker ends its tick. Any other failure is counted; the fifth in a row parks the cursor or chunk. Parked
  work stays in `status()` (with `parkedAt` and `alertedAt`) until `resumeCursor` or `resumeChunk`.
- Every park is alerted at least once (section 5).
- One loop per job per process; all jobs of a process share `JOB_CONNECTIONS` (`JOB_DB_CONNECTIONS`, default 2).
- `status()`: each run's rows, chunks by status, frontier, parked work, and each watermark's lag in seconds; the newest runs
  first, through `job_runs_job_startedAt_idx`.

## 5. The park alert

- **At least once, made by the runner.** `job_cursors` and `job_chunks` carry `"alertedAt"` (null). Each tick ends with the
  alert pass: one look (`EXISTS`, outside a transaction) on the two partial indexes `job_cursors_alert_idx` and
  `job_chunks_alert_idx`, which hold only parks not yet alerted, so it costs nothing while none waits. For each waiting park,
  oldest first, at most `JOB_ALERTS_PER_TICK` (50) a tick: one transaction claims the row (`FOR UPDATE OF c SKIP LOCKED`),
  calls `onPark`, sets `alertedAt`, commits.
- **A throw leaves it null**, and the next tick calls `onPark` again; the first throw ends the pass (a broker that is down
  fails every send alike). A process that dies before the commit leaves it null too.
- **Once per park among many workers.** The row is held while `onPark` runs, so another worker passes it by, and after the
  commit it is no longer waiting. `onPark` runs a second time for the same park only when the commit after it is lost (a
  crash, a timeout); then the message key is the same, and the consumer drops the repeat.
- **A resume clears `alertedAt`**, so the next park of the same cursor or chunk alerts again, under its own key (its own
  `parkedAt`).
- **The house event**, the same in every service, named in `job-runner.ts` so every copy agrees: `JOB_PARKED_EVENT`
  (`choice.system.job_parked`) on `JOB_EVENTS_TOPIC` (`system-job-events`), built by `jobParkedMessage(service, event)`:
  - payload (`JobParkedPayload`): `{ eventType, service, job, runId, runKey, kind, key, attempts, errorCode, parkedAt }`;
    `key` is text (a cursor's partition or a chunk's start key); `parkedAt` is RFC 3339 with milliseconds, from the row;
  - Kafka key: `jobparked:<service>:<runId>:<kind>:<key>:<parkedAt>`;
  - header `eventType`.
- **Each service's `onPark(event, tx)` sends it.** A service with an outbox writes the message with `tx` (the alert's
  transaction): the outbox row and `alertedAt` commit together, so the event is queued exactly once per park. Analytics,
  which has no outbox, sends directly with its Kafka client (`JobAlertsProducer`, the consumers' brokers and security); a
  failed send throws. Keep the `ALERT` log line too.
- `onPark` runs inside the alert's transaction (which holds a connection of the share), so it should finish in seconds: a
  direct send has a timeout well under the runner's transaction limit (`statementTimeoutMs` x 4).
