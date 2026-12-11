/**
 * tally-sync-service's names for GET /metrics (0.2.0 step 5-19, PLATFORM.md section 2): the house module (metrics-registry.ts, the
 * same file in every service, its md5 checked across them) re-exported, and this service's own families. Every family starts with
 * METRIC_PREFIX. Labels are codes and names, never data.
 */
export { cacheRead, METRICS, METRICS_CONTENT_TYPE, MetricsRegistry, metricsAllowed, MS_BUCKETS, SECONDS_BUCKETS } from './metrics-registry';
export type { CacheOutcome } from './metrics-registry';

/** Every family of this service starts with it. */
export const METRIC_PREFIX = 'tally';

export const METRIC = {
  LAG: ['tally_kafka_consumer_lag', 'Messages behind the newest, per topic and partition, after the last batch (this copy)'],
  PARKED: ['tally_events_parked_total', 'Kafka messages this copy parked in failed_events'],
  TIME_TO_NUMBER: ['tally_time_to_number_seconds', 'From an invoice or credit note (its own time, as the owner view gives it) to Tally\'s number stored at its read-back, seconds (this copy)'],
} as const;
