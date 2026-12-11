import { Injectable, Logger, OnApplicationBootstrap, OnModuleDestroy } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Prisma, TallyConnection } from '@prisma/client';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { PERSON_STATES } from '../domain/rules';
import { NUMBERS_WAITING } from '../domain/numbers-waiting';
import { reportFailingOf, reportFailingText } from '../domain/report-failing';
import { tallyAlertSettings, TallyAlertSettings } from './alert-settings';
import { AlertsService, TALLY_ALERTS, TallyConditionAlert } from './alerts.service';
import { connectorTooOld, minConnectorVersionOf } from '../connector/connector-version';

type Db = Prisma.TransactionClient;

/** How often each copy looks: well inside the 2 minutes a connection may be silent before it is lost. */
const EVERY_MS = 30_000;

/**
 * The Tally condition alerts (0.2.0 piece 12; stopped and numbers waiting since step 3-3, from the connector's `tally.trouble` and the
 * app's vouchers that wait for a Tally number). A difference with Tally is raised where it is found (reconcile, piece 11).
 */
export const RAISED_ALERTS: TallyConditionAlert[] = [
  TALLY_ALERTS.CONNECTION_LOST,
  TALLY_ALERTS.NOT_ANSWERING,
  TALLY_ALERTS.STOPPED,
  TALLY_ALERTS.NEEDS_PERSON,
  TALLY_ALERTS.NUMBERS_WAITING,
  TALLY_ALERTS.RESULT_NOT_REPORTED,
  TALLY_ALERTS.UPDATE_REQUIRED,
];

/** The numbers-waiting alert's count stops here: one indexed read answers it, however many wait. */
const NUMBERS_CAP = 1000;

/** Whether an alert's condition holds now, how long it must have held before it is raised, and the short facts it carries. */
interface Condition {
  holds: boolean;
  afterMs: number;
  fields?: Record<string, string>;
  detail?: string | null;
}

/**
 * The alert check: every 30 seconds in every copy, each company's Tally alerts looked at against what the database holds now. A
 * condition alert is raised when its condition starts (or has held long enough) and resolved when it ends, each once however many
 * copies run (background-jobs.md): one row per company and alert (tally_alert_states) is claimed with FOR UPDATE SKIP LOCKED in a
 * short transaction, which writes the event through the outbox only when the state changes. A copy that finds the row taken skips it.
 */
@Injectable()
export class TallyAlertsWorker implements OnApplicationBootstrap, OnModuleDestroy {
  private readonly logger = new Logger(TallyAlertsWorker.name);
  private readonly enabled: boolean;
  private readonly settings: TallyAlertSettings;
  private readonly minimum: string;
  private timer?: NodeJS.Timeout;
  private running = false;
  private lastError: string | null = null;

  constructor(
    config: ConfigService,
    private readonly prisma: PrismaService,
    private readonly alerts: AlertsService,
  ) {
    this.enabled = config.get<string>('TALLY_SCAN_ENABLED', 'true') !== 'false';
    this.settings = tallyAlertSettings(config);
    this.minimum = minConnectorVersionOf(config);
  }

  onApplicationBootstrap() {
    if (!this.enabled) return;
    this.timer = setInterval(() => void this.tick(), EVERY_MS);
    this.timer.unref();
  }

  onModuleDestroy() {
    clearInterval(this.timer);
  }

  async tick(now = new Date()) {
    if (this.running) return;
    this.running = true;
    try {
      await this.check(now);
      if (this.lastError) this.logger.log('Tally alert check recovered');
      this.lastError = null;
    } catch (err) {
      const msg = (err as Error).message;
      if (msg !== this.lastError) this.logger.warn(`Tally alert check failed: ${msg}`);
      this.lastError = msg;
    } finally {
      this.running = false;
    }
  }

  /**
   * One pass: each company with an active connection, and each company with an alert still raised (its connection may be gone, which
   * resolves it). Returns the events written by this copy.
   */
  async check(now = new Date()): Promise<number> {
    const conns = await this.prisma.tallyConnection.findMany({ where: { status: 'ACTIVE' }, orderBy: { companyId: 'asc' }, take: 20, select: { companyId: true } });
    const raised = await this.prisma.tallyAlertState.findMany({ where: { raisedAt: { not: null } }, orderBy: [{ companyId: 'asc' }, { alert: 'asc' }], take: 100, select: { companyId: true } });
    const companies = [...new Set([...conns.map((c) => c.companyId), ...raised.map((r) => r.companyId)])];
    if (!companies.length) return 0;
    await this.prisma.tallyAlertState.createMany({ data: companies.flatMap((companyId) => RAISED_ALERTS.map((alert) => ({ companyId, alert }))), skipDuplicates: true });
    let written = 0;
    for (const companyId of companies) for (const alert of RAISED_ALERTS) written += await this.one(companyId, alert, now);
    return written;
  }

  /** One company's alert, in one short transaction under its row's lock. */
  private async one(companyId: string, alert: TallyConditionAlert, now: Date): Promise<number> {
    return this.prisma.$transaction(
      async (db) => {
        await db.$queryRaw`SELECT set_config('lock_timeout', '2s', true) AS lock_timeout, set_config('statement_timeout', '10s', true) AS statement_timeout`;
        const rows = await db.$queryRaw<{ seenSince: Date | null; raisedAt: Date | null }[]>`
          SELECT "seenSince", "raisedAt" FROM tally_alert_states WHERE "companyId" = ${companyId} AND alert = ${alert} LIMIT 1 FOR UPDATE SKIP LOCKED`;
        // Another copy is looking at it now
        if (!rows.length) return 0;
        const { seenSince, raisedAt } = rows[0];
        const where = { companyId_alert: { companyId, alert } };
        const conn = await db.tallyConnection.findFirst({ where: { companyId, status: 'ACTIVE' } });
        const c = await this.condition(db, alert, conn, now);
        if (!c.holds) {
          if (!seenSince && !raisedAt) return 0;
          await db.tallyAlertState.update({ where, data: { seenSince: null, raisedAt: null } });
          if (!raisedAt) return 0;
          await this.alerts.condition(db, alert, companyId, 'RESOLVED', raisedAt, now);
          return 1;
        }
        const since = seenSince ?? now;
        if (raisedAt) {
          if (!seenSince) await db.tallyAlertState.update({ where, data: { seenSince: since } });
          return 0;
        }
        if (now.getTime() - since.getTime() < c.afterMs) {
          if (!seenSince) await db.tallyAlertState.update({ where, data: { seenSince: since } });
          return 0;
        }
        await db.tallyAlertState.update({ where, data: { seenSince: since, raisedAt: now } });
        await this.alerts.condition(db, alert, companyId, 'RAISED', now, now, c.fields ?? {}, c.detail ?? null);
        return 1;
      },
      { maxWait: 5_000, timeout: 15_000 },
    );
  }

  /** What each alert looks at: the connection's own health fields and the queue, as the database holds them. */
  private async condition(db: Db, alert: TallyConditionAlert, conn: TallyConnection | null, now: Date): Promise<Condition> {
    const lostMs = this.settings.lostMinutes * 60_000;
    // A connector that has said hello at least once (a pairing not yet set up is the guided setup's to say)
    const heardAgo = conn?.clientId && conn.lastHelloAt ? now.getTime() - conn.lastHelloAt.getTime() : null;
    switch (alert) {
      case TALLY_ALERTS.CONNECTION_LOST:
        return { holds: heardAgo !== null && heardAgo >= lostMs, afterMs: 0, fields: { minutes: String(Math.floor((heardAgo ?? 0) / 60_000)) } };
      case TALLY_ALERTS.NOT_ANSWERING: {
        // Heard from the connector, which says Tally does not answer or the company is not open in it, for as long as a lost connection.
        // Tally not running at all (its port refused) is the stopped alert's, not this one's (0.2.0 3-3)
        const holds = heardAgo !== null && heardAgo < lostMs && !!conn && conn.tallyTrouble !== 'NOT_RUNNING' && (!conn.tallyReachable || !conn.companyOpen);
        // The connector's own words while Tally does not answer ("Not running: open Tally on the PC"); a company loaded with another GUID
        const detail = conn?.guidRefused ? 'Its company in Tally is loaded with another GUID than the one this connection learned' : conn && !conn.tallyReachable && conn.tallyTroubleText ? conn.tallyTroubleText.slice(0, 100) : null;
        return { holds, afterMs: lostMs, detail };
      }
      case TALLY_ALERTS.STOPPED: {
        // Tally stopped (0.2.0 3-3): heard from the connector, whose hello says Tally is not running on the PC (its port refused: closed
        // or crashed), for as long as a lost connection, so a quick restart by the accountant raises nothing. Resolved by the hello that
        // says it runs again, or when the connector itself is lost (its own alert). The connector's words only
        const holds = heardAgo !== null && heardAgo < lostMs && conn?.tallyTrouble === 'NOT_RUNNING';
        return { holds, afterMs: lostMs, detail: holds && conn?.tallyTroubleText ? conn.tallyTroubleText.slice(0, 100) : null };
      }
      case TALLY_ALERTS.NUMBERS_WAITING: {
        // The oldest of the app's vouchers still waiting for Tally's number has waited TALLY_NUMBERS_WAITING_ALERT_MINUTES (0.2.0 3-3):
        // raised at once then, held while any one waits that long, resolved when none does. On tally_jobs_numbers_waiting: the oldest by
        // seq, and how many wait (up to NUMBERS_CAP)
        if (!conn) return { holds: false, afterMs: 0 };
        const [w] = await db.$queryRaw<{ n: number; oldest: Date | null }[]>`/* alert-numbers-waiting */
          SELECT (SELECT COUNT(*)::int FROM (SELECT 1 FROM tally_jobs t WHERE t."companyId" = ${conn.companyId} AND t.mode = ${conn.mode}::"TallyMode" AND ${NUMBERS_WAITING} LIMIT ${NUMBERS_CAP}::int) x) AS n,
                 (SELECT t."createdAt" FROM tally_jobs t WHERE t."companyId" = ${conn.companyId} AND t.mode = ${conn.mode}::"TallyMode" AND ${NUMBERS_WAITING} ORDER BY t.seq LIMIT 1) AS oldest`;
        const ageMs = w?.oldest ? now.getTime() - w.oldest.getTime() : null;
        if (ageMs === null || ageMs < this.settings.numbersWaitingMinutes * 60_000) return { holds: false, afterMs: 0 };
        return { holds: true, afterMs: 0, fields: { minutes: String(Math.floor(ageMs / 60_000)), count: String(w.n), countAtLeast: String(w.n >= NUMBERS_CAP) } };
      }
      case TALLY_ALERTS.NEEDS_PERSON: {
        if (!conn) return { holds: false, afterMs: 0 };
        const waiting = await db.tallyJob.findFirst({ where: { companyId: conn.companyId, mode: conn.mode, state: { in: PERSON_STATES } }, select: { id: true } });
        return { holds: !!waiting, afterMs: 0 };
      }
      case TALLY_ALERTS.RESULT_NOT_REPORTED: {
        // The connector names a result it could not report (0.2.0 3-2): raised at once, held while every hello names one (whichever
        // job), resolved by the hello that carries null. The job id and the tries only: never what was sent
        const failing = reportFailingOf(conn?.reportFailing ?? null);
        if (!failing) return { holds: false, afterMs: 0 };
        return { holds: true, afterMs: 0, fields: { jobId: failing.jobId, step: failing.step, tries: String(failing.tries) }, detail: reportFailingText(failing) };
      }
      case TALLY_ALERTS.UPDATE_REQUIRED: {
        // The connector heard (within the lost window) is older than MIN_CONNECTOR_VERSION (0.2.0 step 3-4): the lease refuses it every
        // job (426), so a person must install the new one. Its version and the minimum only
        const holds = heardAgo !== null && heardAgo < lostMs && !!connectorTooOld(conn?.connectorVersion, this.minimum);
        return { holds, afterMs: 0, fields: holds ? { version: (conn?.connectorVersion ?? '').slice(0, 30), minimum: this.minimum } : {} };
      }
      default:
        return { holds: false, afterMs: 0 };
    }
  }
}
