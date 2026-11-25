import { Injectable } from '@nestjs/common';
import { TallyConnection, TallyNightlyRun, TallyPullCursor } from '@prisma/client';
import { JOB_EVENTS_TOPIC, jobParkedMessage } from '../../../common/jobs/job-runner';
import { SERVICE_METADATA } from '../../../common/constants/service.constant';
import { OutboxClient, OutboxService } from '../../../infrastructure/messaging/outbox.service';

/**
 * The event for a company whose Tally work stopped as a whole, on the jobs topic with the jobs consumer's rules. Not the park
 * event: that one names a run, a cursor or chunk and its attempts, and nothing here has any of them. It is a connection that
 * stopped, for a reason a person must look at in Tally.
 */
export const TALLY_PAUSED_EVENT = 'choice.system.tally_paused';

export type TallyPausedReason = 'TALLY_STOPPED_TWICE' | 'TALLY_WENT_BACK';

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
