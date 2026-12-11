import { ConflictException, Injectable, NotFoundException } from '@nestjs/common';
import { Prisma, TallyDifference, TallyJob } from '@prisma/client';
import { ERROR_CODES } from '../../../common/constants/business.constants';
import { RequestUser } from '../../../common/decorators/current-user.decorator';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { TALLY_AUDIT, TallyAuditService } from '../audit/tally-audit.service';
import { BringInService } from '../bring-in/bring-in.service';
import { round2 } from '../domain/calc';
import { inr } from '../domain/labels';
import { SUPERSEDABLE_STATES } from '../domain/rules';
import type { TallyJobKind } from '../domain/types';
import { ParsedVoucher, voucherTotal } from '../domain/xml';
import { markDirty } from '../pull/day-marks';
import { toDbDate } from '../../../common/utils/date.util';
import { withCompanyLock } from '../queue/company-lock';
import { QueueService } from '../queue/queue.service';
import { ReconcileService } from '../reads/reconcile.service';
import { OwnerReaderService } from '../sources/owner-reader.service';
import { requireNote } from './console-actions.service';
import { diffView, jobRow, parsedOf, shownVersion } from './presenters';

type Db = Prisma.TransactionClient;

/** Kinds whose values are at cost: their figures never go into an audit line. */
const AT_COST: TallyJobKind[] = ['STOCK_TRANSFER', 'STOCK_DOC'];
/** The person who just settled a difference: their name is on the token, no directory read needed. */
const settledBy = (user: RequestUser) => new Map<string, string>(user.name ? [[user.id, user.name]] : []);
/** A bring-in holds the difference's lease, or claimed it while this was being settled. */
const beingBroughtIn = () =>
  new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'This entry is being brought in right now: look again in a moment.' });

/**
 * Settling a difference between the app and Tally (demo console.ts): nothing overwrites either side by itself.
 * Differences are opened by a read-back that differs (connector.service.ts), by the regular read and by the nightly check
 * (reads/reconcile.service.ts, nightly.service.ts). Each step here is a person's, and audited.
 */
@Injectable()
export class DifferencesService {
  constructor(
    private readonly prisma: PrismaService,
    private readonly queue: QueueService,
    private readonly owners: OwnerReaderService,
    private readonly audit: TallyAuditService,
    private readonly bringIns: BringInService,
    private readonly reconcile: ReconcileService,
  ) {}

  private async locked<T>(companyId: string, fn: (db: Db) => Promise<T>): Promise<T> {
    const res = await withCompanyLock(this.prisma, companyId, fn, { wait: true, timeoutMs: 60_000, refuseWhenBusy: true });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The queue is busy: try again in a moment.' });
    return res.value;
  }

  /**
   * An OPEN difference; `halfBroughtIn` also takes one being brought in (BRINGING_IN), which only resolve settles. A difference
   * whose bring-in lease (bringInUntil) has not run out is being brought in right now: refused, unless the caller holds that
   * lease itself (`ownLease`, resolve after undoStock claimed it). `seen`: the version of Tally's entry the person was shown; one
   * changed in Tally since is refused, so nothing is ever settled on a version nobody saw.
   */
  private async openDifference(db: Db | PrismaService, companyId: string, id: string, opts: { halfBroughtIn?: boolean; ownLease?: boolean; seen?: string } = {}): Promise<TallyDifference> {
    const d = await db.tallyDifference.findFirst({ where: { id, companyId } });
    if (!d) throw new NotFoundException({ error: ERROR_CODES.TALLY_DIFFERENCE_NOT_FOUND, message: `Difference ${id} not found.` });
    if (d.state !== 'OPEN' && !(opts.halfBroughtIn && d.state === 'BRINGING_IN')) throw new ConflictException({ error: ERROR_CODES.ALREADY_SETTLED, message: 'This difference was already settled.' });
    if (!opts.ownLease && d.bringInUntil && d.bringInUntil > new Date()) throw beingBroughtIn();
    if (opts.seen && opts.seen !== shownVersion(d)) throw new ConflictException({ error: ERROR_CODES.DIFFERENCE_CHANGED, message: 'This entry was changed again in Tally since it was shown: look at it again, then choose.' });
    return d;
  }

  /** The document's latest job, waiting or done: what a re-send is made from. */
  private async latestJob(db: Db | PrismaService, d: TallyDifference): Promise<TallyJob | null> {
    if (!d.jobRef) return null;
    return db.tallyJob.findFirst({ where: { companyId: d.companyId, mode: d.mode, ref: d.jobRef, lane: 'VOUCHER' }, orderBy: { seq: 'desc' } });
  }

  /** The job the difference is judged by: the last one Tally confirmed, never a change that only waits to go. With none, the latest. */
  private async judgedJob(db: Db, d: TallyDifference): Promise<TallyJob | null> {
    if (!d.jobRef) return null;
    return (await this.reconcile.lastConfirmed(db, d, d.jobRef)) ?? this.latestJob(db, d);
  }

  /**
   * A person decided on Tally's version. Changes the app already had waiting were made on the one before, and nobody saw them
   * beside Tally's: each goes only over the version it was made on, so it is held and shown, never sent over what was just
   * accepted. A change made after the decision is made on the accepted version, and goes.
   */
  private async bindWaiting(db: Db, d: TallyDifference, judged: TallyJob) {
    const base = parsedOf(judged);
    if (!base) return;
    await db.tallyJob.updateMany({
      where: {
        companyId: d.companyId, mode: d.mode, ref: judged.ref, lane: 'VOUCHER', seq: { gt: judged.seq }, action: { not: 'CREATE' }, state: { in: [...SUPERSEDABLE_STATES, 'SENDING'] },
        overTally: { equals: Prisma.DbNull }, ...(d.waitingJobId ? { id: { not: d.waitingJobId } } : {}),
      },
      data: { overTally: base as unknown as Prisma.InputJsonValue },
    });
  }

  /**
   * Settles the difference only if neither its state nor its bring-in lease moved since `d` was read: a bring-in that claimed
   * the lease in between (its claim is not under the company's lock) makes this match nothing, 409, and nothing is settled.
   * Once settled, a bring-in's claim and its every write need OPEN or BRINGING_IN, so it stops there.
   */
  private async settle(db: Db, d: TallyDifference, state: 'RESENT' | 'ACCEPTED' | 'RESOLVED', user: RequestUser, note: string | null, appEffect?: string | null) {
    const res = await db.tallyDifference.updateMany({
      where: { id: d.id, state: d.state, bringInUntil: d.bringInUntil },
      data: { state, note, settledBy: user.id, settledAt: new Date(), ...(appEffect !== undefined ? { appEffect } : {}) },
    });
    if (res.count !== 1) throw beingBroughtIn();
    // 0.2.0 piece 12a (F-e): a person saw Tally's version as last read, so its change number is the one an ALTER or CANCEL of it is
    // compared with from now on: changed in Tally again after this, it waits for a person again
    if (d.kind === 'EDITED') await db.$executeRaw`UPDATE tally_voucher_links SET "readBackAlterId" = "alterId" WHERE id = ${d.voucherLinkId}::uuid`;
    // Settled: what it did to the app's figures is in them now, or a person decided it never will be (P4 section 7)
    await db.tallyPendingEffect.deleteMany({ where: { differenceId: d.id } });
    // D2-49: its system alert resolved with it (only EDITED and DELETED have one)
    await this.reconcile.differenceClosed(db, d, state, new Date());
    return (await db.tallyDifference.findUnique({ where: { id: d.id } }))!;
  }

  /**
   * The app's change that waited for this difference (held CHANGED_IN_TALLY): Tally's version stands, so the change is not sent,
   * and the document is judged by that version from now on. Nothing is sent by itself later.
   */
  private async letGo(db: Db, d: TallyDifference, tally: ParsedVoucher, user: RequestUser, text: string, now: Date) {
    if (!d.waitingJobId) return;
    const link = await db.tallyVoucherLink.findUnique({ where: { id: d.voucherLinkId } });
    const res = await db.tallyJob.updateMany({
      where: { id: d.waitingJobId, state: 'HELD', errorCode: 'CHANGED_IN_TALLY' },
      data: {
        state: 'SYNCED', syncedAt: now, heldReason: null, errorCode: null, errorText: null, outcomeUnknown: false, compareTo: tally as unknown as Prisma.InputJsonValue,
        ...(link ? { tallyMasterId: link.masterId, tallyEpoch: link.epoch, tallyAlterId: link.alterId } : {}),
      },
    });
    if (res.count) await db.tallyAttempt.create({ data: { jobId: d.waitingJobId, outcome: 'PERSON', text: `Not sent: ${text}`, by: user.id, at: now } });
  }

  /** Tally's version of the voucher now, as last read. */
  private async tallyVersion(db: Db, d: TallyDifference): Promise<ParsedVoucher> {
    const link = await db.tallyVoucherLink.findUnique({ where: { id: d.voucherLinkId } });
    return ((link?.parsed ?? d.tally) as unknown) as ParsedVoucher;
  }

  /** Re-send the app's version: an alteration of an edited voucher, or a fresh post of a deleted one, looked up first. */
  async resend(companyId: string, user: RequestUser, id: string, now = new Date(), seen?: string) {
    // The owners are read first, with no lock held: their document is the same whichever of its jobs is the latest under the lock
    const first = await this.openDifference(this.prisma, companyId, id, { seen });
    if (first.kind !== 'EDITED' && first.kind !== 'DELETED') throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'An entry made only in Tally has no app version to re-send.' });
    const of = await this.latestJob(this.prisma, first);
    if (!of) throw new ConflictException({ error: ERROR_CODES.NO_DOCUMENT, message: 'The app has no document for this voucher.' });
    const conn = await this.prisma.tallyConnection.findFirst({ where: { companyId, status: 'ACTIVE' } });
    if (!conn) throw new NotFoundException({ error: ERROR_CODES.CONNECTION_NOT_FOUND, message: 'No connection is paired for this company.' });
    const ctx = await this.queue.context(this.prisma, conn, now, { stamp: true });
    const doc = await this.loadDoc(ctx, of);
    return this.locked(companyId, async (db) => {
      const d = await this.openDifference(db, companyId, id, { seen });
      const prev = (await this.latestJob(db, d)) ?? of;
      await this.queue.refreshContext(db, ctx);
      // A cancellation that waited for this difference is what the app wants: it goes again as one
      const action = d.kind === 'DELETED' ? 'CREATE' : prev.action === 'CANCEL' ? 'CANCEL' : 'ALTER';
      const over = d.kind === 'EDITED' ? (d.tally as unknown as ParsedVoucher) : null;
      const link = await db.tallyVoucherLink.findUnique({ where: { id: d.voucherLinkId } });
      const fresh = await this.queue.createFor(db, ctx, { kind: prev.kind as TallyJobKind, docId: prev.docId, docNo: prev.docNo, at: prev.docAt, key: prev.key, ready: true, cancelled: false }, action, doc);
      if (!fresh) throw new ConflictException({ error: ERROR_CODES.NO_DOCUMENT, message: 'The document no longer needs a voucher in Tally.' });
      // A deleted voucher's fresh post is looked up first, so it cannot double; it takes no part in series order
      await db.tallyJob.update({
        where: { id: fresh.id },
        data: {
          outcomeUnknown: d.kind === 'DELETED', seriesKey: null, seriesFy: null, seriesNo: null,
          // Only over the version the person saw: changed again meanwhile, it is held and they are asked again (P4 4.5)
          ...(over ? { overTally: over as unknown as Prisma.InputJsonValue } : {}),
          ...(d.kind === 'DELETED' || !link ? {} : { tallyMasterId: link.masterId, tallyEpoch: link.epoch, tallyAlterId: link.alterId, tallyGuid: link.guid }),
        },
      });
      await db.tallyAttempt.create({ data: { jobId: fresh.id, outcome: 'PERSON', text: `Re-send of the app's version asked for (${d.kind === 'DELETED' ? 'missing from Tally' : 'edited in Tally'}).`, by: user.id, at: now } });
      // The job it differs from stays different until Tally has taken this one (connector.service.ts synced)
      await this.settle(db, d, 'RESENT', user, null);
      await this.queue.refreshHolds(db, (await db.tallyConnection.findUnique({ where: { id: conn.id } })) ?? conn, ctx.book.mapping, now);
      await this.audit.log(db, companyId, user, TALLY_AUDIT.RESEND, `${d.docNo ?? d.number ?? d.voucherType}: the app's version goes to Tally again.`, { differenceId: d.id, jobId: fresh.id, ref: prev.ref });
      return jobRow((await db.tallyJob.findUnique({ where: { id: fresh.id } }))!);
    });
  }

  private loadDoc(ctx: Awaited<ReturnType<QueueService['context']>>, job: TallyJob) {
    return this.owners.loadOne(ctx.book, job.kind as TallyJobKind, job.docId);
  }

  /** What accepting Tally's version would still need in the app. An issued document is never changed quietly. */
  private appEffectOf(d: TallyDifference, job: TallyJob | null, tally: ParsedVoucher, withAmounts: boolean, cancelled: boolean): string | null {
    if (d.kind === 'DELETED' || cancelled) {
      return job && `${d.number ?? job.docNo} is ${cancelled ? 'cancelled' : 'no longer'} in Tally and stays in the app with all it changed there, such as dues and stock. If it should not stand in the app either, ${job.kind === 'SALES' ? 'raise a credit note for the whole invoice: that note stays in the app only' : 'correct it through the normal document'}.`;
    }
    // The document itself, not a version of Tally's accepted earlier
    const app = job ? parsedOf({ compareTo: null, payloadXml: job.payloadXml }) ?? parsedOf(job) : null;
    if (!app) return null;
    const gap = round2(voucherTotal(app) - voucherTotal(tally));
    if (!gap) return 'No change is needed in the app: the totals agree.';
    if (job?.kind === 'SALES') {
      return gap > 0
        ? `Tally's total is ${inr(gap)} lower than the invoice the customer has. The invoice stays as issued. To bring the app in line, raise a credit note for ${inr(gap)} against ${job.docNo}.`
        : `Tally's total is ${inr(-gap)} higher than the invoice the customer has. The invoice stays as issued, and the app has no debit note yet: this stays a recorded difference.`;
    }
    return withAmounts
      ? `Tally's figure differs from ${job?.docNo} by ${inr(Math.abs(gap))}. The document stays as it is; correct it through the normal document if the app should change.`
      : `Tally's figure differs from ${job?.docNo}. The document stays as it is; correct it through the normal document if the app should change.`;
  }

  /** Accept Tally's version, with a note: the job is judged by it from now on, and nothing in the app changes by itself. */
  async accept(companyId: string, user: RequestUser, id: string, rawNote: string | undefined, now = new Date(), seen?: string) {
    const note = requireNote(rawNote);
    return this.locked(companyId, async (db) => {
      const d = await this.openDifference(db, companyId, id, { seen });
      if (d.kind !== 'EDITED' && d.kind !== 'DELETED') throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'An entry made only in Tally is brought in or resolved, not accepted.' });
      const job = await this.judgedJob(db, d);
      const tally = await this.tallyVersion(db, d);
      const cancelled = d.kind === 'EDITED' && !!(await db.tallyVoucherLink.findUnique({ where: { id: d.voucherLinkId }, select: { cancelled: true } }))?.cancelled;
      const atCost = !!job && AT_COST.includes(job.kind as TallyJobKind);
      // The difference view (tally:view) may show the gap; the audit line never names a figure at cost
      const appEffect = [d.cause === 'STATUTORY' ? 'The IRN, e-way bill or voucher number in Tally is not the app’s: only one may stand. The app’s stays as it is.' : null, this.appEffectOf(d, job, tally, true, cancelled)].filter(Boolean).join(' ') || null;
      const settled = await this.settle(db, d, 'ACCEPTED', user, note, appEffect);
      if (job) {
        await this.bindWaiting(db, d, job);
        // Kept out of Tally: it is closed with the note, and never shown as in Tally. Else it is judged by Tally's version from now on
        if (d.kind === 'DELETED') await this.leftOutOfTally(db, job, note);
        else await db.tallyJob.update({ where: { id: job.id }, data: { compareTo: tally as unknown as Prisma.InputJsonValue, ...(job.state === 'DRIFT' ? { state: 'SYNCED' } : {}) } });
        await db.tallyAttempt.create({ data: { jobId: job.id, outcome: 'PERSON', text: `Tally's version accepted: ${note}`, by: user.id, at: now } });
        // A brought-in document counts as Tally accepted it
        await markDirty(db, job.companyId, job.mode, [job.docDate]);
      }
      await this.letGo(db, d, tally, user, `Tally's version accepted: ${note}`, now);
      const effectForAudit = atCost ? this.appEffectOf(d, job, tally, false, cancelled) : appEffect;
      await this.audit.log(db, companyId, user, TALLY_AUDIT.DIFFERENCE_ACCEPTED, `${d.docNo ?? d.number ?? d.voucherType}: Tally's version accepted: ${note}. ${effectForAudit ?? ''}`.trim(), { differenceId: d.id, ref: d.jobRef });
      return diffView(settled, job ? (await db.tallyJob.findUnique({ where: { id: job.id } })) : null, settledBy(user));
    });
  }

  /**
   * Resolve with a note: the entry stays as it is; an edited job goes back to SYNCED, judged by Tally's version. A half-done
   * bring-in (BRINGING_IN) is resolved too: first, with no lock held, the stock its stock step moved is taken back through the
   * owner's undo route (tally-bring-in-contract.md, partial failure); an owner that is down is 503 and nothing changes.
   */
  async resolve(companyId: string, user: RequestUser, id: string, rawNote: string | undefined, token?: string, seen?: string) {
    const note = requireNote(rawNote);
    const first = await this.openDifference(this.prisma, companyId, id, { halfBroughtIn: true });
    if (first.state === 'BRINGING_IN' && !token) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'A half-done bring-in is resolved from the console.' });
    // undoStock holds the difference's lease when it returns (and releases it itself when it fails)
    const half = first.state === 'BRINGING_IN';
    const undone = half ? await this.bringIns.undoStock(first, token!) : [];
    try {
      return await this.locked(companyId, async (db) => {
        const d = await this.openDifference(db, companyId, id, { halfBroughtIn: half, ownLease: half, seen });
        const settled = await this.settle(db, d, 'RESOLVED', user, note);
        const job = await this.judgedJob(db, d);
        const tally = await this.tallyVersion(db, d);
        if (job?.state === 'DRIFT') await this.bindWaiting(db, d, job);
        if (job?.state === 'DRIFT' && d.kind === 'DELETED') await this.leftOutOfTally(db, job, note);
        else if (job?.state === 'DRIFT') await db.tallyJob.update({ where: { id: job.id }, data: { state: 'SYNCED', compareTo: tally as unknown as Prisma.InputJsonValue } });
        await this.letGo(db, d, tally, user, `resolved with a note: ${note}`, new Date());
        if (d.kind === 'IDENTITY_MISMATCH') await this.keepAs(db, d);
        // A repeat after a settle that failed finds the stock already taken back by the first try
        const tookBack = undone.length > 0 || !!this.bringIns.stateOf(d)?.undone?.length;
        const halfText = d.state === 'BRINGING_IN' ? ` Half brought in: ${tookBack ? 'the stock it took in was taken back' : 'no stock had moved'}; anything else already made stays in the app.` : '';
        await this.audit.log(db, companyId, user, TALLY_AUDIT.DIFFERENCE_RESOLVED, `${d.docNo ?? d.number ?? d.voucherType}: resolved with a note: ${note}${halfText}`, { differenceId: d.id, ref: d.jobRef });
        return diffView(settled, job ? await db.tallyJob.findUnique({ where: { id: job.id } }) : null, settledBy(user));
      });
    } finally {
      if (first.state === 'BRINGING_IN') await this.prisma.tallyDifference.updateMany({ where: { id }, data: { bringInUntil: null } });
    }
  }

  /** The voucher is gone from Tally and a person leaves it so: the job is closed with the note, as any document that is not in Tally by choice. */
  private async leftOutOfTally(db: Db, job: TallyJob, note: string) {
    await db.tallyJob.updateMany({ where: { id: job.id, state: job.state }, data: { state: 'RESOLVED', resolvedNote: note } });
    await markDirty(db, job.companyId, job.mode, [job.docDate]);
  }

  /**
   * A person looked at a voucher that was not recognisable, and left it: what Tally holds now is what is kept under its id. An
   * entry that is nobody's document is shown as made only in Tally, whatever was settled of the one that had the id before: it
   * may be a new one, and it is never lost.
   */
  private async keepAs(db: Db, d: TallyDifference) {
    const now = d.tally as unknown as ParsedVoucher;
    const link = await db.tallyVoucherLink.findUnique({ where: { id: d.voucherLinkId } });
    if (!link) return;
    await db.tallyVoucherLink.update({ where: { id: link.id }, data: { parsed: now as unknown as Prisma.InputJsonValue, voucherType: now.voucherType, number: now.number, date: toDbDate(now.date), party: now.party, amount: null } });
    await markDirty(db, d.companyId, d.mode, [link.date, toDbDate(now.date)]);
    if (link.ref || link.remoteId) return;
    await db.tallyDifference.create({
      data: {
        companyId: d.companyId, mode: d.mode, kind: 'DIRECT', voucherLinkId: link.id, voucherType: now.voucherType, number: now.number, date: toDbDate(now.date), party: now.party, foundBy: d.foundBy,
        tally: now as unknown as Prisma.InputJsonValue,
        // 0.2.0 step 5-6: a voucher type the app has no document for says so from the start
        refusedReason: await this.reconcile.typeReason(db, d.companyId, now.voucherType),
      },
    });
  }

  /** Someone removed an entry made only in Tally (settling a duplicate number), or the second voucher with our reference. This service never deletes in Tally. */
  async removed(companyId: string, user: RequestUser, id: string, rawNote: string | undefined, seen?: string) {
    const note = requireNote(rawNote);
    return this.locked(companyId, async (db) => {
      const d = await this.openDifference(db, companyId, id, { seen });
      if (d.kind !== 'DIRECT' && d.kind !== 'SAME_REFERENCE') throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'Only an entry made in Tally alone is removed this way.' });
      const link = await db.tallyVoucherLink.update({ where: { id: d.voucherLinkId }, data: { deleted: true } });
      await markDirty(db, d.companyId, d.mode, [link.date]);
      const settled = await this.settle(db, d, 'RESOLVED', user, `Removed in Tally: ${note}`);
      await this.audit.log(db, companyId, user, TALLY_AUDIT.DIFFERENCE_RESOLVED, `${d.number ?? d.voucherType}: removed in Tally: ${note}`, { differenceId: d.id });
      return diffView(settled, null, settledBy(user));
    });
  }
}
