/**
 * The house metrics module (0.2.0 step 5-19, PLATFORM.md section 2, CACHING.md C5), copied byte for byte into every service as
 * src/infrastructure/metrics/metrics-registry.ts (md5 checked across the services, like job-runner.ts). Counters, gauges and
 * histograms in the Prometheus text format with no library, the guard every GET /metrics uses, and the one log line per cache
 * read. Each service keeps its own figures beside it (its METRIC names and its metrics controller); this file holds nothing of
 * any one service. Labels are codes and names, never data.
 */
import { timingSafeEqual } from 'crypto';

type Labels = Record<string, string>;

interface Family {
  type: 'counter' | 'gauge' | 'histogram';
  help: string;
  values: Map<string, { labels: Labels; value: number }>;
  /** Histograms only: the upper bounds, ascending, and per label set the count in each bucket, the sum and the count. */
  buckets?: number[];
  observed?: Map<string, { labels: Labels; counts: number[]; sum: number; count: number }>;
}

const labelKey = (labels: Labels) => JSON.stringify(Object.entries(labels).sort(([a], [b]) => a.localeCompare(b)));
const escape = (value: string) => value.replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n');
const labelText = (labels: Labels) => Object.entries(labels).map(([k, v]) => `${k}="${escape(v)}"`).join(',');
const num = (value: number) => (Number.isFinite(value) ? value : 0);

/** Seconds, for a wait measured in seconds to hours (a document reaching Tally, a job's run). */
export const SECONDS_BUCKETS = [1, 5, 15, 30, 60, 120, 300, 600, 1800, 3600, 7200, 21600] as const;
/** Milliseconds, for a read or a call. */
export const MS_BUCKETS = [5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000] as const;

export class MetricsRegistry {
  private readonly families = new Map<string, Family>();

  private family(name: string, type: Family['type'], help: string): Family {
    let family = this.families.get(name);
    if (!family) {
      family = { type, help, values: new Map() };
      this.families.set(name, family);
    }
    return family;
  }

  /** A counter: only goes up, for this copy of the service. */
  inc(name: string, help: string, labels: Labels = {}, by = 1): void {
    const family = this.family(name, 'counter', help);
    const key = labelKey(labels);
    const entry = family.values.get(key) ?? { labels, value: 0 };
    entry.value += by;
    family.values.set(key, entry);
  }

  /** A gauge: the value now. */
  set(name: string, help: string, labels: Labels, value: number): void {
    this.family(name, 'gauge', help).values.set(labelKey(labels), { labels, value });
  }

  /** A histogram: one observation. The buckets are fixed by the first call for the name. */
  observe(name: string, help: string, labels: Labels, value: number, buckets: readonly number[] = MS_BUCKETS): void {
    const family = this.family(name, 'histogram', help);
    family.buckets ??= [...buckets].sort((a, b) => a - b);
    family.observed ??= new Map();
    const key = labelKey(labels);
    const entry = family.observed.get(key) ?? { labels, counts: family.buckets.map(() => 0), sum: 0, count: 0 };
    const v = num(value);
    family.buckets.forEach((le, i) => {
      if (v <= le) entry.counts[i] += 1;
    });
    entry.sum += v;
    entry.count += 1;
    family.observed.set(key, entry);
  }

  /** The text format: HELP and TYPE once a family, a line a series; a histogram's buckets are cumulative, then +Inf, sum, count. */
  render(extra: MetricsRegistry[] = []): string {
    const lines: string[] = [];
    for (const registry of [this, ...extra]) {
      for (const [name, family] of registry.families) {
        lines.push(`# HELP ${name} ${family.help}`, `# TYPE ${name} ${family.type}`);
        if (family.type === 'histogram') {
          const buckets = family.buckets ?? [];
          for (const { labels, counts, sum, count } of family.observed?.values() ?? []) {
            const base = labelText(labels);
            buckets.forEach((le, i) => lines.push(`${name}_bucket{${base ? `${base},` : ''}le="${le}"} ${counts[i]}`));
            lines.push(`${name}_bucket{${base ? `${base},` : ''}le="+Inf"} ${count}`);
            lines.push(`${name}_sum${base ? `{${base}}` : ''} ${sum}`, `${name}_count${base ? `{${base}}` : ''} ${count}`);
          }
          continue;
        }
        for (const { labels, value } of family.values.values()) {
          const text = labelText(labels);
          lines.push(`${name}${text ? `{${text}}` : ''} ${num(value)}`);
        }
      }
    }
    return `${lines.join('\n')}\n`;
  }
}

/** This copy's counters and histograms, for the whole process. */
export const METRICS = new MetricsRegistry();

/**
 * The guard of every GET /metrics: with METRICS_TOKEN set the scraper sends it as a bearer token, compared in constant time;
 * unset, the route answers inside the cluster only (the gateway routes no /metrics path, the network policy names the callers).
 */
export function metricsAllowed(token: string, authorization: string | undefined): boolean {
  if (!token) return true;
  const want = Buffer.from(`Bearer ${token}`);
  const got = Buffer.from(authorization ?? '');
  return got.length === want.length && timingSafeEqual(got, want);
}

/** The content type of the text format. */
export const METRICS_CONTENT_TYPE = 'text/plain; version=0.0.4; charset=utf-8';

export type CacheOutcome = 'hit' | 'miss' | 'error';

/**
 * CACHING.md C5: one log line per cache read, `cache <name> <hit|miss|error> <ms>ms`, and the same read counted and timed for
 * GET /metrics (`cache_reads_total`, `cache_read_ms`). `name` is the cache's code (dashboard, unread_badge, session), never a key.
 */
export function cacheRead(logger: { log(message: string): void }, name: string, outcome: CacheOutcome, ms: number): void {
  const rounded = Math.max(0, Math.round(ms));
  logger.log(`cache ${name} ${outcome} ${rounded}ms`);
  METRICS.inc('cache_reads_total', 'Cache reads by cache and outcome (this copy)', { cache: name, outcome });
  METRICS.observe('cache_read_ms', 'Cache read time in milliseconds (this copy)', { cache: name }, rounded, MS_BUCKETS);
}
