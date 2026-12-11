import { Injectable } from '@nestjs/common';
import { TallyConnection, TallyDifference, TallyNightlyRun, TallyPullCursor } from '@prisma/client';
import { JOB_EVENTS_TOPIC, jobParkedMessage } from '../../../common/jobs/job-runner';
import { SERVICE_METADATA } from '../../../common/constants/service.constant';
import { fromDbDate } from '../../../common/utils/date.util';
import { OutboxClient, OutboxService } from '../../../infrastructure/messaging/outbox.service';

/**
 * The event for a company whose Tally work stopped as a whole, on the jobs topic with the jobs consumer's rules. Not the park
 * event: that one names a run, a cursor or chunk and its attempts, and nothing here has any of them. It is a connection that
 * stopped, for a reason a person must look at in Tally.
 */
export const TALLY_PAUSED_EVENT = 'choice.system.tally_paused';

export type TallyPausedReason = 'TALLY_STOPPED_TWICE' | 'TALLY_WENT_BACK';

/**
 * The system alert on every difference with Tally (D2-49, piece 11): raised when an EDITED or DELETED difference is found, resolved
 * when it closes (accepted, re-sent, resolved with a note, or the voucher put back as the ERP has it). Notification keeps one alert
 * per difference, to system:alerts_receive and tally:manage, with the e-mail to EMAIL_SYSTEM_ALERTS_TO (its catalogue).
 */
export const TALLY_DIFFERENCE_EVENT = 'choice.system.tally_difference';

/**
 * The Tally condition alerts (0.2.0 piece 12), listed in notification's catalogue (system-alerts/catalogue.ts) and raised by the alert
 * check (tally-alerts.worker.ts). Stopped (the connector's `tally.trouble` NOT_RUNNING) and numbers waiting (the app's vouchers that
 * wait for a Tally number) are raised since step 3-3.
 */
export const TALLY_ALERTS = {
  CONNECTION_LOST: 'choice.system.tally_connection_lost',
  NOT_ANSWERING: 'choice.system.tally_not_answering',
  NEEDS_PERSON: 'choice.system.tally_needs_person',
  STOPPED: 'choice.system.tally_stopped',
  NUMBERS_WAITING: 'choice.system.tally_numbers_waiting',
  // A result Tally answered that the connector could not report after 10 tries (hello journal.reportFailing, 0.2.0 3-2): one alert an
  // episode, resolved by the hello that carries null. Notification's catalogue needs this type to send it (part of 3-2's other half)
  RESULT_NOT_REPORTED: 'choice.system.tally_result_not_reported',
  // The connector heard is older than MIN_CONNECTOR_VERSION (0.2.0 step 3-4): it gets no job until it is updated. Raised at once while it
  // says hello, resolved by a hello from a version that may have jobs (or when it is lost: that alert's)
  UPDATE_REQUIRED: 'choice.system.tally_connector_update_required',
} as const;
export type TallyConditionAlert = (typeof TALLY_ALERTS)[keyof typeof TALLY_ALERTS];

/** Alerts through the outbox, in the caller's transaction: the alert exists exactly when what it announces does. */
@Injectable()
export class AlertsService {
  constructor(private readonly outbox: OutboxService) {}

  /** Sending (and, for a breaker, reading) stopped for this connection. No business data: ids, a reason and times. */
  async paused(db: OutboxClient, conn: Pick<TallyConnection, 'id' | 'companyId' | 'clientId'>, reason: TallyPausedReason, at: Date, stops: Date[] = []) {
    const when = at.toISOString();
    await this.outbox.add(db, {
      topic: JOB_EVENTS_TOPIC,
      key: `tallypaused:${SERVICE_METADATA.name}:${conn.id}:${reason}:${when}`,
      headers: { eventType: TALLY_PAUSED_EVENT },
      value: {
        eventType: TALLY_PAUSED_EVENT,
        service: SERVICE_METADATA.name,
        companyId: conn.companyId,
        connectionId: conn.id,
        clientId: conn.clientId,
        reason,
        at: when,
        stops: stops.map((s) => s.toISOString()),
      },
    });
  }

  /**
   * A difference raised or closed (D2-49): the generic system alert, in the caller's transaction. Our numbers and Tally's voucher
   * type, number and date only: never the party, an amount or what was changed. Only EDITED and DELETED: the accountant changed
   * or removed one of our vouchers; an entry made only in Tally is the console's own work.
   */
  async difference(db: OutboxClient, d: Pick<TallyDifference, 'id' | 'companyId' | 'kind' | 'docNo' | 'voucherType' | 'number' | 'date'>, state: 'RAISED' | 'RESOLVED', at: Date, closedAs?: string) {
    if (d.kind !== 'EDITED' && d.kind !== 'DELETED') return;
    const when = at.toISOString();
    await this.outbox.add(db, {
      topic: JOB_EVENTS_TOPIC,
      key: `${TALLY_DIFFERENCE_EVENT}:${d.id}:${state}`,
      headers: { eventType: TALLY_DIFFERENCE_EVENT },
      value: {
        eventType: TALLY_DIFFERENCE_EVENT,
        service: SERVICE_METADATA.name,
        state,
        companyId: d.companyId,
        subject: d.id,
        at: when,
        fields: {
          kind: d.kind,
          differenceId: d.id,
          ...(d.docNo ? { docNo: d.docNo } : {}),
          voucherType: d.voucherType,
          ...(d.number ? { number: d.number } : {}),
          date: fromDbDate(d.date),
          ...(closedAs ? { closedAs } : {}),
        },
      },
    });
  }

  /**
   * One of the Tally condition alerts (0.2.0 piece 12; notification's catalogue): raised or resolved for a company, in the caller's
   * transaction. One condition per company and alert (subject ''). Codes, counts and minutes only: never a party, an amount or a person.
   */
  async condition(db: OutboxClient, eventType: TallyConditionAlert, companyId: string, state: 'RAISED' | 'RESOLVED', episode: Date, at: Date, fields: Record<string, string> = {}, detail: string | null = null) {
    await this.outbox.add(db, {
      topic: JOB_EVENTS_TOPIC,
      key: `${eventType}:${companyId}:${episode.toISOString()}:${state}`,
      headers: { eventType },
      value: { eventType, service: SERVICE_METADATA.name, state, companyId, subject: '', ...(detail ? { detail: detail.slice(0, 300) } : {}), at: at.toISOString(), fields },
    });
  }

  /** A night check whose lists have not come for days: the house event, once a run. Nothing is parked; a person must look. */
  async late(db: OutboxClient, run: Pick<TallyNightlyRun, 'id' | 'companyId' | 'mode' | 'epoch'>, errorCode: string, at: Date) {
    const m = jobParkedMessage(SERVICE_METADATA.name, {
      job: 'tally-night-check',
      runId: run.id,
      runKey: `${run.companyId}:${run.mode}:${run.epoch}`,
      kind: 'cursor',
      key: 'NIGHT_LIST',
      attempts: 0,
      errorCode,
      parkedAt: at.toISOString(),
    });
    await this.outbox.add(db, { topic: m.topic, key: m.key, headers: m.headers, value: { ...m.value } });
  }

  /** Something cannot be seen in Tally for a while (the open period hides its date): the house event. Nothing is parked; a person must look. */
  async unseen(db: OutboxClient, conn: Pick<TallyConnection, 'id' | 'companyId' | 'mode' | 'epoch'>, errorCode: string, at: Date) {
    await this.add(db, { job: 'tally-look-up', runId: conn.id, runKey: `${conn.companyId}:${conn.mode}:${conn.epoch}`, key: 'PERIOD', errorCode, at });
  }

  /**
   * Holes in a number series Tally gives (step 3, the number-gap audit, TALLY-NUMBERS-AND-IDS section 6b): the house event, once a
   * run that found new ones; the holes themselves are in tally_number_gaps and the nightly audit line. Nothing is parked or fetched.
   */
  async numberGaps(db: OutboxClient, conn: Pick<TallyConnection, 'id' | 'companyId' | 'mode' | 'epoch'>, count: number, at: Date) {
    await this.add(db, { job: 'tally-number-audit', runId: conn.id, runKey: `${conn.companyId}:${conn.mode}:${conn.epoch}`, key: 'NUMBER_GAPS', attempts: count, errorCode: 'NUMBER_NOT_FOUND', at });
  }

  /**
   * A kind of read was marked suspect (0.2.0 step 5-4, read-templates.ts): it timed out or stopped Tally, and none is sent again until
   * a person turns it back on from the Tally console. The house event, once each time it is marked; the kind and the mode only.
   */
  async readSuspect(db: OutboxClient, mode: string, kind: string, at: Date) {
    await this.add(db, { job: 'tally-read-template', runId: `${mode}:${kind}`, runKey: mode, key: kind, errorCode: 'READ_SUSPECT', at });
  }

  /** An owner's view that could not be read whole for some rounds: its documents are not queued. */
  async unread(db: OutboxClient, companyId: string, mode: string, view: string, rounds: number, errorCode: string, at: Date) {
    await this.add(db, { job: 'tally-scan', runId: `${companyId}:${mode}`, runKey: `${companyId}:${mode}`, key: view, attempts: rounds, errorCode, at });
  }

  private async add(db: OutboxClient, x: { job: string; runId: string; runKey: string; key: string; attempts?: number; errorCode: string; at: Date }) {
    const m = jobParkedMessage(SERVICE_METADATA.name, { job: x.job, runId: x.runId, runKey: x.runKey, kind: 'cursor', key: x.key, attempts: x.attempts ?? 0, errorCode: x.errorCode, parkedAt: x.at.toISOString() });
    await this.outbox.add(db, { topic: m.topic, key: m.key, headers: m.headers, value: { ...m.value } });
  }

  /** A pull cursor that parked: the house park event, the same in every service (background-jobs.md section 3). */
  async parked(db: OutboxClient, cur: Pick<TallyPullCursor, 'id' | 'companyId' | 'mode' | 'epoch' | 'stream' | 'tile' | 'attempts' | 'lastErrorCode' | 'parkedAt'>) {
    const m = jobParkedMessage(SERVICE_METADATA.name, {
      job: `tally-pull-${cur.stream.toLowerCase()}`,
      runId: cur.id,
      runKey: `${cur.companyId}:${cur.mode}:${cur.epoch}`,
      kind: 'cursor',
      key: cur.tile || cur.stream,
      attempts: cur.attempts,
      errorCode: cur.lastErrorCode ?? 'ERROR',
      parkedAt: cur.parkedAt!.toISOString(),
    });
    await this.outbox.add(db, { topic: m.topic, key: m.key, headers: m.headers, value: { ...m.value } });
  }
}
