import { Controller, Get, Headers, Logger, Res } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { ApiExcludeController } from '@nestjs/swagger';
import { TallyMode } from '@prisma/client';
import { FastifyReply } from 'fastify';
import { COMPANIES } from '../../common/constants/business.constants';
import { Public } from '../../common/decorators/public.decorator';
import { PrismaService } from '../../infrastructure/database/prisma.service';
import { KafkaConsumerService } from '../../infrastructure/messaging/kafka-consumer.service';
import { ageSeconds, COUNT_CAP, GaugeReader, kafkaReadyGauge, outboxGauges, parkedGauge, readErrorsGauge } from '../../infrastructure/metrics/gauge-reads';
import { METRIC_PREFIX, METRICS, METRICS_CONTENT_TYPE, MetricsRegistry, metricsAllowed } from '../../infrastructure/metrics/metrics';
import { PERSON_STATES } from '../tally/domain/rules';

/**
 * GET /metrics (0.2.0 step 5-19, PLATFORM.md section 2), in the Prometheus text format: the outbox's depth and the age of its
 * oldest unpublished event, the Kafka messages parked, the consumers' lag (counted after each batch) and readiness, and the Tally
 * figures: the time from invoice to Tally's number (a histogram), the invoice lane's depth, the oldest needs-a-person job, each
 * read template's p95 and suspect flag, the night check's mismatches. Counts and codes only, never data.
 *
 * Reached as the probes are (public to the JWT guard, outside Swagger), and guarded as notification's: the gateway routes no
 * /metrics path and the network policy admits only the callers it names; with METRICS_TOKEN set the scraper must also send it as a
 * bearer token (metricsAllowed). Every database figure is bounded (gauge-reads.ts): capped, along its index, under a 2 s statement
 * timeout; a figure that fails is left out and counted in tally_metrics_read_errors, never failing the scrape.
 */
@ApiExcludeController()
@Public()
@Controller()
export class MetricsController {
  private readonly logger = new Logger(MetricsController.name);
  private readonly token: string;

  constructor(
    private readonly prisma: PrismaService,
    private readonly kafka: KafkaConsumerService,
    config: ConfigService,
  ) {
    this.token = (config.get<string>('METRICS_TOKEN') ?? '').trim();
  }

  @Get('metrics')
  async metrics(@Headers('authorization') authorization: string | undefined, @Res() reply: FastifyReply) {
    if (!metricsAllowed(this.token, authorization)) {
      reply.code(401).header('content-type', 'text/plain').send('unauthorized\n');
      return;
    }
    const gauges = await this.collect();
    reply.code(200).header('content-type', METRICS_CONTENT_TYPE).send(METRICS.render([gauges]));
  }

  /** The gauges read now (this copy's counters are in METRICS). */
  async collect(): Promise<MetricsRegistry> {
    const g = new MetricsRegistry();
    const r = new GaugeReader(this.prisma, this.logger);
    await outboxGauges(g, r, METRIC_PREFIX);
    await parkedGauge(g, r, METRIC_PREFIX);
    await this.tally(g, r);
    kafkaReadyGauge(g, METRIC_PREFIX, this.kafka.readiness());
    readErrorsGauge(g, METRIC_PREFIX, r);
    return g;
  }

  /**
   * The Tally rows of PLATFORM.md section 2, per company and mode: the invoice lane's depth (tally_jobs_invoice_next, its very
   * predicate), the needs-a-person list's size and its oldest job's age (the first of each person state by seq on
   * tally_jobs_companyId_mode_state_seq_idx; a job keeps no time it reached a person, so the age is from the job's making), and the
   * latest finished night check's mismatches (tally_nightly_runs_companyId_mode_at_id_idx, at most 30 runs kept a company); then each
   * read template's p95 and suspect flag (tally_read_templates, a fixed set, by its primary key). The time to number is a histogram
   * this copy observes where the number comes back (outcomes.service.ts numbered).
   */
  private async tally(g: MetricsRegistry, r: GaugeReader): Promise<void> {
    for (const companyId of COMPANIES) {
      for (const mode of Object.values(TallyMode)) {
        const labels = { company: companyId, mode };
        const row = await r.read(async (tx) => {
          const rows = (await tx.$queryRaw`/* metrics: tally jobs */
            SELECT (SELECT count(*)::int FROM (SELECT 1 FROM tally_jobs t
                     WHERE t."companyId" = ${companyId} AND t.mode = ${mode}::"TallyMode" AND t.state = 'QUEUED' AND t.kind IN ('SALES', 'CREDIT_NOTE') LIMIT ${COUNT_CAP}::int) l) AS lane,
                   (SELECT count(*)::int FROM (SELECT 1 FROM tally_jobs t
                     WHERE t."companyId" = ${companyId} AND t.mode = ${mode}::"TallyMode" AND t.state = ANY(${PERSON_STATES}::text[]::"TallyJobState"[]) LIMIT ${COUNT_CAP}::int) p) AS person,
                   (SELECT min(f."createdAt") FROM unnest(${PERSON_STATES}::text[]) AS s(state)
                     CROSS JOIN LATERAL (SELECT t."createdAt" FROM tally_jobs t
                       WHERE t."companyId" = ${companyId} AND t.mode = ${mode}::"TallyMode" AND t.state = s.state::"TallyJobState" ORDER BY t.seq LIMIT 1) f) AS oldest`) as { lane: number; person: number; oldest: Date | null }[];
          return rows[0] ?? { lane: 0, person: 0, oldest: null };
        });
        if (row) {
          g.set('tally_invoice_lane_depth', 'Sales and credit notes queued for Tally (the invoice lane), capped at 100000', labels, Number(row.lane));
          g.set('tally_needs_person_jobs', 'Jobs waiting for a person (FAILED or DLQ), capped at 100000', labels, Number(row.person));
          g.set('tally_needs_person_oldest_seconds', 'Age of the oldest job waiting for a person, from its making; 0 when none', labels, ageSeconds(row.oldest));
        }
        const night = await r.read(async (tx) => {
          const rows = (await tx.$queryRaw`/* metrics: tally night check */
            SELECT (SELECT coalesce(sum(jsonb_array_length(x)), 0) FROM unnest(ARRAY[n.vouchers, n.parties, n.items]) AS l(x) WHERE jsonb_typeof(x) = 'array')::int AS mismatches
              FROM tally_nightly_runs n
             WHERE n."companyId" = ${companyId} AND n.mode = ${mode}::"TallyMode" AND n.state = 'DONE'
             ORDER BY n.at DESC, n.id DESC LIMIT 1`) as { mismatches: number }[];
          return Number(rows[0]?.mismatches ?? 0);
        });
        if (night !== null) g.set('tally_reconcile_mismatches', 'Differences the latest finished night check found (vouchers by type and day, parties, items); 0 before any', labels, night);
      }
    }
    const templates = await r.read(async (tx) => (await tx.$queryRaw`/* metrics: tally read templates */
      SELECT t.mode::text AS mode, t.kind::text AS kind, t."costClass"::text AS "costClass", t."p95Ms", t.suspect
        FROM tally_read_templates t ORDER BY t.mode, t.kind LIMIT 100`) as { mode: string; kind: string; costClass: string; p95Ms: number | null; suspect: boolean }[]);
    for (const t of templates ?? []) {
      if (t.p95Ms != null) g.set('tally_read_template_p95_seconds', 'A read template\'s p95 over its latest 20 times, seconds (none before its first timing)', { template: t.kind, cost_class: t.costClass.toLowerCase(), mode: t.mode }, t.p95Ms / 1000);
      g.set('tally_read_template_suspect', '1 while a read template is suspect (a read timed out or stopped Tally) until a person turns it back on', { template: t.kind, mode: t.mode }, t.suspect ? 1 : 0);
    }
  }
}
