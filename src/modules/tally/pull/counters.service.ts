import { ConflictException, Injectable, Logger } from '@nestjs/common';
import { Prisma, TallyConnection, TallyReadRequest } from '@prisma/client';
import { ERROR_CODES } from '../../../common/constants/business.constants';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { AlertsService } from '../alerts/alerts.service';
import { NightlyService } from '../console/nightly.service';
import { FEW_KNOWN, SILENCE_MS } from '../domain/rules';
import { withCompanyLock } from '../queue/company-lock';
import { hasKind, PullRequestsService } from './requests.service';

type Db = Prisma.TransactionClient;

/** A report the connector made this much before the last one is a clock that was put right, not a report that came late. */
const CLOCK_PUT_RIGHT_MS = 10 * 60 * 1000;

/** What Tally's company list said of one company. */
export interface HeardCounters {
  altVchId: number | null;
  altMstId: number | null;
  open: boolean;
  /** When Tally said it (the connector's own time of the list). Null in a hello, whose clock is the hello's, not the list's. */
  saidAt: Date | null;
}

export const WENT_BACK = 'TALLY_WENT_BACK';
/** A pull that cannot read changes: Tally gives no change counter. */
export const NO_COUNTER = 'NO_COUNTER';

/**
 * Tally's change counters, heard every few seconds (P4 3.1, 5.2, 5.5): a counter that moved asks for what changed; one that
 * went back means a backup was restored, and everything stops for that company until a person releases it; the first counters
 * after Tally restarted, or fell silent, have what was just confirmed read back again before anything new is sent.
 */
@Injectable()
export class CountersService {
  private readonly logger = new Logger(CountersService.name);

  constructor(
    private readonly prisma: PrismaService,
    private readonly requests: PullRequestsService,
    private readonly nightly: NightlyService,
    private readonly alerts: AlertsService,
  ) {}

  async heard(conn: TallyConnection, c: HeardCounters, now: Date, opts: { restarted?: boolean } = {}): Promise<void> {
    // Open, and no change counter: what is changed there cannot be read. Said at once, and alerted when it stays so (schedule)
    if (c.open && c.altVchId == null && !conn.noCounterSince) await this.prisma.tallyConnection.updateMany({ where: { id: conn.id, noCounterSince: null }, data: { noCounterSince: now } });
    if (c.altVchId != null && conn.noCounterSince) {
      await this.prisma.tallyConnection.updateMany({ where: { id: conn.id }, data: { noCounterSince: null } });
      await this.prisma.tallyPullCursor.updateMany({ where: { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, stream: 'CHANGES', lastErrorCode: NO_COUNTER }, data: { parkedAt: null, alertedAt: null, attempts: 0, lastErrorCode: null } });
    }
    if (!c.open || (c.altVchId == null && c.altMstId == null)) return;
    // Late: a newer report was heard already. A counter lower than it says nothing
    if (c.saidAt && conn.counterSaidAt && c.saidAt <= conn.counterSaidAt && conn.counterSaidAt.getTime() - c.saidAt.getTime() < CLOCK_PUT_RIGHT_MS) return;
    const vch = c.altVchId != null ? BigInt(c.altVchId) : null;
    const mst = c.altMstId != null ? BigInt(c.altMstId) : null;
    const silent = this.silentSince(conn, now);
    // Counters with no time of their own, lower than the last report's, move nothing
    if (!c.saidAt && ((vch != null && conn.vchCounter != null && vch < conn.vchCounter) || (mst != null && conn.mstCounter != null && mst < conn.mstCounter))) return;
    const moved = (vch != null && vch !== conn.vchCounter) || (mst != null && mst !== conn.mstCounter);
    // A restore the last counters could not show: what was sent since they were heard is above them, and is gone
    const below = !!c.saidAt && vch != null && conn.changeFloor != null && vch < conn.changeFloor;
    if (!moved && !below && !silent && !opts.restarted && !conn.recheckSince) {
      const floor = c.saidAt ? await this.highestKnown(this.prisma, conn) : null;
      await this.prisma.tallyConnection.updateMany({ where: { id: conn.id, epoch: conn.epoch }, data: { counterAt: now, ...(c.saidAt ? { counterSaidAt: c.saidAt, changeFloor: floor } : {}) } });
      return;
    }
    const res = await withCompanyLock(this.prisma, conn.companyId, async (db) => {
      const fresh = await db.tallyConnection.findUnique({ where: { id: conn.id } });
      if (!fresh || fresh.status !== 'ACTIVE') return;
      if (c.saidAt && fresh.counterSaidAt && c.saidAt <= fresh.counterSaidAt && fresh.counterSaidAt.getTime() - c.saidAt.getTime() < CLOCK_PUT_RIGHT_MS) return;
      const said = c.saidAt ? { counterSaidAt: c.saidAt, changeFloor: await this.highestKnown(db, fresh) } : {};
      const read = vch != null ? await db.tallyPullCursor.findUnique({ where: { companyId_mode_epoch_stream_tile: { companyId: fresh.companyId, mode: fresh.mode, epoch: fresh.epoch, stream: 'CHANGES', tile: '' } }, select: { position: true } }) : null;
      // Only a report that says when Tally said it can say the counter went back
      const lower = (vch != null && ((fresh.vchCounter != null && vch < fresh.vchCounter) || (fresh.changeFloor != null && vch < fresh.changeFloor) || (read != null && vch < read.position))) || (mst != null && fresh.mstCounter != null && mst < fresh.mstCounter);
      if (lower && !c.saidAt) return;
      if (lower) return this.wentBack(db, fresh, vch, mst, now, said);
      if (silent || opts.restarted) await this.mustCheck(db, fresh, silent ?? now, !!opts.restarted);
      // The first counter heard is where reading starts, whoever made the stream's cursor before it was known
      if (vch != null && fresh.vchCounter == null) await db.tallyPullCursor.updateMany({ where: { companyId: fresh.companyId, mode: fresh.mode, epoch: fresh.epoch, stream: 'CHANGES', tile: '', state: 'IDLE', position: BigInt(0) }, data: { position: vch, movedAt: null } });
      const counted = await db.tallyConnection.update({ where: { id: fresh.id }, data: { ...(vch != null ? { vchCounter: vch } : {}), ...(mst != null ? { mstCounter: mst } : {}), counterAt: now, ...said } });
      await this.checkDue(db, counted.id, now);
      const updated = (await db.tallyConnection.findUnique({ where: { id: counted.id } }))!;
      await this.requests.askChanges(db, updated, now);
      // A ledger or item made or renamed in Tally: read by change number, type by type (0.2.0 step 5-5), from a connector that has the
      // light read; else the names again, inside the same budget. Not for now: the schedule asks for them
      if (mst != null && fresh.mstCounter != null && mst > fresh.mstCounter && hasKind(updated, 'EXPORT_MASTERS_ALTERED')) await this.requests.askMasterChanges(db, updated, now, fresh.mstCounter);
      else if (mst != null && fresh.mstCounter != null && mst > fresh.mstCounter) {
        const names = await this.requests.namesBehind(db, updated, now);
        if (this.requests.mayScan(names, now, await this.requests.p95Of(db, updated.mode, 'EXPORT_MASTERS'))) await this.requests.askMasters(db, updated, now);
      }
    }, { wait: true, timeoutMs: 30_000, lockTimeoutMs: 8_000, refuseWhenBusy: true });
    // The connector says it again; nothing was recorded
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.LEASE_LOST, message: 'The queue is busy: report again.' });
  }

  /**
   * Since when Tally has not been heard, when that is too long: by its counters, or by a hello that found the company open (Tally may
   * work on one long request meanwhile, with its counters not asked). Null: heard, or never heard yet.
   */
  silentSince(conn: Pick<TallyConnection, 'counterAt' | 'openAt'>, now: Date): Date | null {
    if (!conn.counterAt) return null;
    const last = conn.openAt && conn.openAt > conn.counterAt ? conn.openAt : conn.counterAt;
    return now.getTime() - last.getTime() > SILENCE_MS ? last : null;
  }

  /**
   * The highest change of Tally's this service knows of in this epoch: what it sent, read back or read. The counters of one list may
   * be older than it (the list is asked before each send); those of a later list never are, so a later one below it means Tally went
   * back, whatever either clock says. Without it, a backup restored soon after a push would be missed, and an entry typed after it
   * could take a change number of ours and be passed over as our own.
   */
  private async highestKnown(db: Db | PrismaService, conn: Pick<TallyConnection, 'companyId' | 'mode' | 'epoch'>): Promise<bigint | null> {
    const top = await db.tallyOwnChange.findFirst({ where: { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch }, orderBy: [{ companyId: 'desc' }, { mode: 'desc' }, { epoch: 'desc' }, { alterId: 'desc' }], select: { alterId: true } });
    return top?.alterId ?? null;
  }

  /**
   * Tally stopped, restarted or fell silent at this time: nothing is sent and nothing moves until its history is checked and what it
   * confirmed just before is read back (P4 4.4, 5.5). It may have been restored from a backup, or have lost what it answered. Needs
   * no lock: a check that ends at the same moment is either before this, and done again, or after it, and its own.
   */
  async mustCheck(db: Db, conn: Pick<TallyConnection, 'id' | 'companyId' | 'mode' | 'epoch'>, since: Date, stopped = true): Promise<void> {
    // What Tally answered before this stop says nothing of after it: asked again. One that stopped it is FAILED already
    if (stopped) await this.askAgain(db, conn);
    await db.tallyConnection.updateMany({ where: { id: conn.id, OR: [{ recheckSince: null }, { recheckSince: { gt: since } }] }, data: { recheckSince: since } });
  }

  /** A history answer that proves nothing (from before a stop, or kept while the connector was not heard) is asked for again; no try is used. */
  async askAgain(db: Db | PrismaService, conn: Pick<TallyConnection, 'companyId' | 'mode' | 'epoch'>, id?: string): Promise<void> {
    const old = await db.tallyReadRequest.findMany({ where: { ...(id ? { id } : {}), companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, reason: 'HISTORY', OR: [{ state: 'LEASED' }, { state: 'DONE', stagedAt: null }] }, select: { id: true }, take: 10 });
    if (!old.length) return;
    const ids = old.map((r) => r.id);
    await db.tallyReadRequest.updateMany({ where: { id: { in: ids }, stagedAt: null, state: { in: ['LEASED', 'DONE'] } }, data: { state: 'PENDING', leasedBy: null, leasedAt: null, exportId: null, parts: null, ms: null, doneAt: null } });
    await db.tallyUpload.deleteMany({ where: { requestId: { in: ids } } });
  }

  /** The company is open in Tally: the check that is due is asked for, once. Under the company's lock. */
  async checkDue(db: Db, connectionId: string, now: Date): Promise<void> {
    const conn = await db.tallyConnection.findUnique({ where: { id: connectionId } });
    if (!conn?.recheckSince || conn.status !== 'ACTIVE' || conn.breakerAt) return;
    const { companyId, mode, epoch } = conn;
    const asked = await db.tallyReadRequest.findFirst({ where: { companyId, mode, epoch, reason: 'HISTORY', OR: [{ state: { in: ['PENDING', 'LEASED'] } }, { state: 'DONE', stagedAt: null }] }, select: { id: true } });
    if (asked) return;
    // It could not be made: a person's, as every read that parks. Another read that parked is no reason not to make it
    if ((await this.requests.cursor(db, conn, 'CHANGES', '', conn.vchCounter ?? BigInt(0))).parkedAt) {
      const last = await db.tallyReadRequest.findFirst({ where: { companyId, mode, epoch, reason: 'HISTORY' }, orderBy: { createdAt: 'desc' }, select: { state: true } });
      if (last?.state === 'FAILED') return;
    }
    if (!(await this.requests.askHistory(db, conn))) await this.historyHolds(db, conn, now);
  }

  /** Tally's history is the one known: what it confirmed just before is read back, and the rest goes on. */
  private async historyHolds(db: Db, conn: TallyConnection, now: Date): Promise<void> {
    const fresh = await db.tallyConnection.update({ where: { id: conn.id }, data: { recheckSince: null } });
    await this.requests.recheck(db, fresh, conn.recheckSince ?? now, now);
    await this.requests.askChanges(db, fresh, now);
  }

  /**
   * What Tally holds of the vouchers asked (askHistory). A change number never falls, and neither a GUID nor our reference of a
   * voucher ever changes: one that did means Tally's data went back. The reference is what shows it when an id was given again, as a
   * GUID is the company's with the master id in it. A voucher that is gone may have been deleted; all of the latest gone is a restore,
   * when the same answer shows that the period open in Tally holds their dates, and when more than a few are known (accounts may have
   * deleted those). Not shown: nothing is concluded and nothing is sent; it is asked again, and people are told. Up to the highest one
   * that is unchanged below every one that is not, nothing moved since before it.
   */
  async historyAnswered(db: Db, connectionId: string, request: Pick<TallyReadRequest, 'id' | 'params' | 'doneAt'>, seen: Map<number, { alterId: number | null; guid: string | null; reference: string | null; date: string }>, now: Date): Promise<void> {
    const conn = await db.tallyConnection.findUnique({ where: { id: connectionId } });
    if (!conn || conn.status !== 'ACTIVE') return;
    // Tally answered this then: it was no silence, however long Tally took to make it. Else a Tally that needs minutes for it would be
    // checked for ever
    const answered = request.doneAt;
    if (answered && answered <= now && (!conn.counterAt || conn.counterAt < answered)) await db.tallyConnection.update({ where: { id: conn.id }, data: { counterAt: answered } });
    const p = request.params as unknown as { top: number; known: { id: number; alterId: number; guid: string | null; reference: string | null; date: string }[] };
    const shown = [...seen.values()].map((s) => s.date);
    await this.requests.shown(db, conn, shown);
    const gone = (k: { id: number }) => !seen.has(k.id);
    const fell = (k: (typeof p.known)[number]) => {
      const s = seen.get(k.id);
      return !!s && ((s.alterId != null && s.alterId < k.alterId) || (!!s.guid && !!k.guid && s.guid !== k.guid) || (!!k.reference && s.reference !== k.reference));
    };
    if (!p.known.some(fell)) {
      const top = p.known.slice(0, p.top);
      if (!top.every(gone) || p.known.length < FEW_KNOWN) return this.historyHolds(db, conn, now);
      const unseen = top.find((k) => !this.requests.covers(shown, k.date));
      if (unseen) {
        const until = await this.requests.hidden(db, conn, unseen.date, { before: true, after: true }, shown, now);
        return this.requests.askedAgain(db, request.id, `The period open in Tally does not show ${unseen.date}: what Tally holds cannot be checked.`, until);
      }
    }
    const lowest = Math.min(...p.known.filter((k) => fell(k) || (gone(k) && this.requests.covers(shown, k.date))).map((k) => k.alterId));
    const floor = Math.max(0, ...p.known.filter((k) => k.alterId < lowest && seen.get(k.id)?.alterId === k.alterId).map((k) => k.alterId));
    return this.wentBack(db, conn, conn.vchCounter, conn.mstCounter, now, {}, {
      floor: BigInt(floor),
      reason: 'Tally holds older versions of vouchers this service knows, or none of the latest: a backup was restored there. Nothing is sent until someone has looked and released it.',
    });
  }

  /**
   * Tally's data went back in time: a backup was restored there (fault F14). Its ids may be given again, so a new epoch begins:
   * no master id of an older one is used any more. Nothing is sent until a person releases it, everything is listed again at
   * once, vouchers are matched by our reference, and what was sent and is not there now is listed for that person.
   */
  private async wentBack(db: Db, conn: TallyConnection, vch: bigint | null, mst: bigint | null, now: Date, said: { counterSaidAt?: Date; changeFloor?: bigint | null }, by?: { floor: bigint; reason: string }): Promise<void> {
    const reason = by?.reason ?? 'Tally’s change counter is lower than the last one heard: a backup was restored there. Nothing is sent until someone has looked and released it.';
    const updated = await db.tallyConnection.update({
      where: { id: conn.id },
      data: { epoch: conn.epoch + 1, epochFloor: by?.floor ?? vch, recheckSince: null, vchCounter: vch, mstCounter: mst, counterAt: now, ...said, changeFloor: null, deletionsTo: null, deletionsFrom: null, deletionsUpTo: null, priorToCheck: true, heldCode: WENT_BACK, heldAt: now, heldReason: reason },
    });
    const { companyId, mode } = conn;
    const waiting = await db.tallyNightlyRun.findFirst({ where: { companyId, mode, state: 'WAITING_FOR_TALLY' }, orderBy: { at: 'desc' } });
    if (waiting) await this.nightly.fail(db, waiting, 'Tally’s data went back while the check waited for it.', now);
    // What was asked of the old history answers nothing now
    await db.tallyReadRequest.updateMany({ where: { companyId, mode, epoch: { lt: updated.epoch }, state: { in: ['PENDING', 'LEASED'] } }, data: { state: 'FAILED', error: 'Tally went back since this was asked.', doneAt: now, stagedAt: now } });
    await db.tallyWantedBody.deleteMany({ where: { companyId, mode, epoch: { lt: updated.epoch } } });
    await db.tallyPullCursor.updateMany({ where: { companyId, mode, epoch: { lt: updated.epoch }, stream: { not: 'NIGHT_LIST' }, state: { not: 'IDLE' } }, data: { state: 'CLEAN', page: BigInt(0), upper: null } });
    // Tally's side of every day is counted from the new epoch's vouchers
    await db.tallyDayTotal.updateMany({ where: { companyId, mode, dimension: 'DAY' }, data: { dirty: true } });
    await this.requests.cursor(db, updated, 'CHANGES', '', vch ?? BigInt(0));
    // The masters too: read by change number from the counter heard, and the whole list, as anything may have gone (0.2.0 step 5-5)
    if (mst != null) await this.requests.cursor(db, updated, 'MASTER_CHANGES', '', mst);
    await this.requests.namesBehind(db, updated, now);
    await this.alerts.paused(db, updated, 'TALLY_WENT_BACK', now);
    await this.nightly.create(db, updated, { id: 'system' }, now, { reason: 'RESTORE', inBudget: true });
    this.logger.warn(`${companyId}: Tally went back; epoch ${updated.epoch} begins and sending is held`);
  }
}
