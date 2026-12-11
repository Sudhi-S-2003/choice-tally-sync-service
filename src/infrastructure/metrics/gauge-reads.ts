import { MetricsRegistry } from './metrics-registry';

/**
 * The database gauges of GET /metrics (0.2.0 step 5-19, PLATFORM.md section 2), read when the scraper asks: every count capped at
 * COUNT_CAP along the index its filter has, every read in its own transaction under a 2 s statement timeout, and a read that fails
 * left out and counted (the route's <prefix>_metrics_read_errors), never failing the scrape. The same file in every service of step
 * 5-19b. Each statement names itself (`/* metrics: <name> *\/`) so test/index-plans-db.ts finds and plans it.
 */

/** A count stops here: past it, the gauge says "at least" (the house capped count). */
export const COUNT_CAP = 100_000;

/** What the reader needs of PrismaService: an interactive transaction whose client runs tagged raw SQL. */
export interface GaugeDb {
  $transaction(fn: (tx: any) => Promise<any>): Promise<any>;
}

/** One scrape's reads: each in its own transaction under SET LOCAL statement_timeout = '2s'; a failure is null and counted. */
export class GaugeReader {
  /** Gauges of this scrape that could not be read. */
  errors = 0;

  constructor(
    private readonly db: GaugeDb,
    private readonly logger: { debug(message: string): void },
  ) {}

  async read<T>(run: (tx: any) => Promise<T>): Promise<T | null> {
    try {
      return (await this.db.$transaction(async (tx: any) => {
        await tx.$executeRaw`SET LOCAL statement_timeout = '2s'`;
        return run(tx);
      })) as T;
    } catch (err: any) {
      this.errors += 1;
      this.logger.debug(`A metric was not read: ${err?.code ?? err?.name}`);
      return null;
    }
  }
}

/** Whole seconds since `at`, never below 0; 0 when there is none. */
export const ageSeconds = (at: Date | string | null | undefined, now = Date.now()): number =>
  at ? Math.max(0, Math.floor((now - new Date(at).getTime()) / 1000)) : 0;

/**
 * The outbox: events not yet published, capped, read along outbox_events_publishedAt_nextAttemptAt_idx ("publishedAt" IS NULL; a
 * service with a partial index of the unpublished events may read that one), and the age of the oldest of them (of the first
 * COUNT_CAP read, when there are more).
 */
export async function outboxGauges(g: MetricsRegistry, r: GaugeReader, prefix: string): Promise<void> {
  const row = await r.read(async (tx) => {
    const rows = (await tx.$queryRaw`/* metrics: outbox */
      SELECT count(*)::int AS n, min(t."createdAt") AS at
        FROM (SELECT o."createdAt" FROM outbox_events o WHERE o."publishedAt" IS NULL LIMIT ${COUNT_CAP}::int) t`) as { n: number; at: Date | null }[];
    return rows[0] ?? { n: 0, at: null };
  });
  if (!row) return;
  g.set(`${prefix}_outbox_unpublished`, 'Events in the outbox not yet published to Kafka, capped at 100000', {}, Number(row.n));
  g.set(`${prefix}_outbox_oldest_seconds`, 'Age of the oldest event in the outbox not yet published, 0 when none', {}, ageSeconds(row.at));
}

/** Kafka messages parked and not yet replayed or dismissed, capped, along failed_events_status_parkedAt_id_idx. */
export async function parkedGauge(g: MetricsRegistry, r: GaugeReader, prefix: string): Promise<void> {
  const n = await r.read(async (tx) => {
    const rows = (await tx.$queryRaw`/* metrics: parked */
      SELECT count(*)::int AS n FROM (SELECT 1 FROM failed_events f WHERE f.status = 'PARKED' LIMIT ${COUNT_CAP}::int) t`) as { n: number }[];
    return Number(rows[0]?.n ?? 0);
  });
  if (n !== null) g.set(`${prefix}_failed_events_parked`, 'Kafka messages parked and not yet replayed or dismissed, capped at 100000', {}, n);
}

/**
 * The job runner's work (background-jobs.md): cursors and chunks parked after their fifth failure in a row (job_cursors_parked_idx,
 * job_chunks_parked_idx, step 5-19b), and those still at work with a failure counted (failing: on the claim indexes, which hold only
 * the work not done and not parked). Each capped. Two statements, one a table.
 */
export async function jobGauges(g: MetricsRegistry, r: GaugeReader, prefix: string): Promise<void> {
  const cursors = await r.read(async (tx) => {
    const rows = (await tx.$queryRaw`/* metrics: job cursors */
      SELECT (SELECT count(*)::int FROM (SELECT 1 FROM job_cursors c WHERE c."parkedAt" IS NOT NULL LIMIT ${COUNT_CAP}::int) p) AS parked,
             (SELECT count(*)::int FROM (SELECT 1 FROM job_cursors c WHERE c.done = false AND c."parkedAt" IS NULL AND c.attempts > 0 LIMIT ${COUNT_CAP}::int) f) AS failing`) as { parked: number; failing: number }[];
    return rows[0] ?? { parked: 0, failing: 0 };
  });
  const chunks = await r.read(async (tx) => {
    const rows = (await tx.$queryRaw`/* metrics: job chunks */
      SELECT (SELECT count(*)::int FROM (SELECT 1 FROM job_chunks c WHERE c.status = 'PARKED' LIMIT ${COUNT_CAP}::int) p) AS parked,
             (SELECT count(*)::int FROM (SELECT 1 FROM job_chunks c WHERE c.status = 'PENDING' AND c.attempts > 0 LIMIT ${COUNT_CAP}::int) f) AS failing`) as { parked: number; failing: number }[];
    return rows[0] ?? { parked: 0, failing: 0 };
  });
  if (cursors === null || chunks === null) return;
  g.set(`${prefix}_jobs_parked`, 'Background job cursors and chunks parked after 5 failures in a row, waiting for a person, capped at 100000 each', {}, Number(cursors.parked) + Number(chunks.parked));
  g.set(`${prefix}_jobs_failing`, 'Background job cursors and chunks still at work with a failure counted, capped at 100000 each', {}, Number(cursors.failing) + Number(chunks.failing));
}

/** Kafka for readiness, as a gauge: 1 while a consumer is in its group, or when this copy consumes nothing. */
export function kafkaReadyGauge(g: MetricsRegistry, prefix: string, readiness: 'ok' | 'down' | 'off'): void {
  g.set(`${prefix}_kafka_ready`, '1 while a Kafka consumer of this copy is in its group (or this copy consumes nothing)', {}, readiness === 'down' ? 0 : 1);
}

/** The scrape's own count of what it could not read. */
export function readErrorsGauge(g: MetricsRegistry, prefix: string, r: GaugeReader): void {
  g.set(`${prefix}_metrics_read_errors`, 'Gauges of this scrape that could not be read', {}, r.errors);
}
