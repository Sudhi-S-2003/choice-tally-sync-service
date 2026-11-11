import { ConflictException, Injectable, NotFoundException } from '@nestjs/common';
import { Prisma, TallyDifference, TallyJob } from '@prisma/client';
import { ERROR_CODES } from '../../../common/constants/business.constants';
import { RequestUser } from '../../../common/decorators/current-user.decorator';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { TALLY_AUDIT, TallyAuditService } from '../audit/tally-audit.service';
import { BringInService } from '../bring-in/bring-in.service';
import { round2 } from '../domain/calc';
import { inr } from '../domain/labels';
import type { TallyJobKind } from '../domain/types';
import { ParsedVoucher, voucherTotal } from '../domain/xml';
import { withCompanyLock } from '../queue/company-lock';
import { QueueService } from '../queue/queue.service';
import { OwnerReaderService } from '../sources/owner-reader.service';
import { requireNote } from './console-actions.service';
import { diffView, jobRow, parsedOf } from './presenters';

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
 * Differences are opened by a read-back that differs (agent.service.ts), by the regular read and by the nightly check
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
  ) {}

  private async locked<T>(companyId: string, fn: (db: Db) => Promise<T>): Promise<T> {
    const res = await withCompanyLock(this.prisma, companyId, fn, { wait: true, timeoutMs: 60_000 });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The queue is busy: try again in a moment.' });
    return res.value;
  }

  /**
   * An OPEN difference; `halfBroughtIn` also takes one being brought in (BRINGING_IN), which only resolve settles. A difference
   * whose bring-in lease (bringInUntil) has not run out is being brought in right now: refused, unless the caller holds that
   * lease itself (`ownLease`, resolve after undoStock claimed it).
   */
  private async openDifference(db: Db | PrismaService, companyId: string, id: string, opts: { halfBroughtIn?: boolean; ownLease?: boolean } = {}): Promise<TallyDifference> {
    const d = await db.tallyDifference.findFirst({ where: { id, companyId } });
    if (!d) throw new NotFoundException({ error: ERROR_CODES.TALLY_DIFFERENCE_NOT_FOUND, message: `Difference ${id} not found.` });
    if (d.state !== 'OPEN' && !(opts.halfBroughtIn && d.state === 'BRINGING_IN')) throw new ConflictException({ error: ERROR_CODES.ALREADY_SETTLED, message: 'This difference was already settled.' });
    if (!opts.ownLease && d.bringInUntil && d.bringInUntil > new Date()) throw beingBroughtIn();
    return d;
  }

  private async latestJob(db: Db, d: TallyDifference): Promise<TallyJob | null> {
    if (!d.jobRef) return null;
    return db.tallyJob.findFirst({ where: { companyId: d.companyId, mode: d.mode, ref: d.jobRef, lane: 'VOUCHER' }, orderBy: { seq: 'desc' } });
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
    return (await db.tallyDifference.findUnique({ where: { id: d.id } }))!;
  }

  /** Tally's version of the voucher now, as last read. */
  private async tallyVersion(db: Db, d: TallyDifference): Promise<ParsedVoucher> {
    const link = await db.tallyVoucherLink.findUnique({ where: { id: d.voucherLinkId } });
    return ((link?.parsed ?? d.tally) as unknown) as ParsedVoucher;
  }

  /** Re-send the app's version: an alteration of an edited voucher, or a fresh post of a deleted one, looked up first. */
  async resend(companyId: string, user: RequestUser, id: string, now = new Date()) {
    return this.locked(companyId, async (db) => {
      const d = await this.openDifference(db, companyId, id);
      if (d.kind === 'DIRECT') throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'An entry made only in Tally has no app version to re-send.' });
      const prev = await this.latestJob(db, d);
      if (!prev) throw new ConflictException({ error: ERROR_CODES.NO_DOCUMENT, message: 'The app has no document for this voucher.' });
      const conn = await db.tallyConnection.findFirst({ where: { companyId, status: 'ACTIVE' } });
      if (!conn) throw new NotFoundException({ error: ERROR_CODES.CONNECTION_NOT_FOUND, message: 'No connection is paired for this company.' });
      const action = d.kind === 'DELETED' ? 'CREATE' : 'ALTER';
      const ctx = await this.queue.context(db, conn, now);
      const fresh = await this.queue.createFor(db, ctx, { kind: prev.kind as TallyJobKind, docId: prev.docId, docNo: prev.docNo, at: prev.docAt, key: prev.key, ready: true, cancelled: false }, action, await this.loadDoc(ctx, prev));
      if (!fresh) throw new ConflictException({ error: ERROR_CODES.NO_DOCUMENT, message: 'The document no longer needs a voucher in Tally.' });
      // A deleted voucher's fresh post is looked up first, so it cannot double; it takes no part in series order
      await db.tallyJob.update({
        where: { id: fresh.id },
        data: {
          outcomeUnknown: d.kind === 'DELETED', seriesKey: null, seriesFy: null, seriesNo: null,
          ...(d.kind === 'DELETED' ? {} : { tallyMasterId: prev.tallyMasterId, tallyAlterId: prev.tallyAlterId, tallyGuid: prev.tallyGuid }),
        },
      });
      await db.tallyAttempt.create({ data: { jobId: fresh.id, outcome: 'PERSON', text: `Re-send of the app's version asked for (${d.kind === 'DELETED' ? 'missing from Tally' : 'edited in Tally'}).`, by: user.id, at: now } });
      if (prev.state === 'DRIFT') await db.tallyJob.update({ where: { id: prev.id }, data: { state: 'SYNCED' } });
      await this.settle(db, d, 'RESENT', user, null);
      await this.queue.refreshHolds(db, conn, ctx.book.mapping, now);
      await this.audit.log(db, companyId, user, TALLY_AUDIT.RESEND, `${d.docNo ?? d.number ?? d.voucherType}: the app's version goes to Tally again.`, { differenceId: d.id, jobId: fresh.id, ref: prev.ref });
      return jobRow((await db.tallyJob.findUnique({ where: { id: fresh.id } }))!);
    });
  }

  private loadDoc(ctx: Awaited<ReturnType<QueueService['context']>>, job: TallyJob) {
    return this.owners.loadOne(ctx.book, job.kind as TallyJobKind, job.docId);
  }

  /** What accepting Tally's version would still need in the app. An issued document is never changed quietly. */
  private appEffectOf(job: TallyJob | null, tally: ParsedVoucher, withAmounts: boolean): string | null {
    const app = job ? parsedOf(job) : null;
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
  async accept(companyId: string, user: RequestUser, id: string, rawNote: string | undefined, now = new Date()) {
    const note = requireNote(rawNote);
    return this.locked(companyId, async (db) => {
      const d = await this.openDifference(db, companyId, id);
      if (d.kind === 'DIRECT') throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'An entry made only in Tally is brought in or resolved, not accepted.' });
      const job = await this.latestJob(db, d);
      const tally = await this.tallyVersion(db, d);
      const atCost = !!job && AT_COST.includes(job.kind as TallyJobKind);
      // The difference view (tally:view) may show the gap; the audit line never names a figure at cost
      const appEffect = this.appEffectOf(job, tally, true);
      const settled = await this.settle(db, d, 'ACCEPTED', user, note, appEffect);
      if (job) {
        await db.tallyJob.update({ where: { id: job.id }, data: { compareTo: tally as unknown as Prisma.InputJsonValue, ...(job.state === 'DRIFT' ? { state: 'SYNCED' } : {}) } });
        await db.tallyAttempt.create({ data: { jobId: job.id, outcome: 'PERSON', text: `Tally's version accepted: ${note}`, by: user.id, at: now } });
      }
      const effectForAudit = atCost ? this.appEffectOf(job, tally, false) : appEffect;
      await this.audit.log(db, companyId, user, TALLY_AUDIT.DIFFERENCE_ACCEPTED, `${d.docNo ?? d.number ?? d.voucherType}: Tally's version accepted: ${note}. ${effectForAudit ?? ''}`.trim(), { differenceId: d.id, ref: d.jobRef });
      return diffView(settled, job ? (await db.tallyJob.findUnique({ where: { id: job.id } })) : null, settledBy(user));
    });
  }

  /**
   * Resolve with a note: the entry stays as it is; an edited job goes back to SYNCED, judged by Tally's version. A half-done
   * bring-in (BRINGING_IN) is resolved too: first, with no lock held, the stock its stock step moved is taken back through the
   * owner's undo route (tally-bring-in-contract.md, partial failure); an owner that is down is 503 and nothing changes.
   */
  async resolve(companyId: string, user: RequestUser, id: string, rawNote: string | undefined, token?: string) {
    const note = requireNote(rawNote);
    const first = await this.openDifference(this.prisma, companyId, id, { halfBroughtIn: true });
    if (first.state === 'BRINGING_IN' && !token) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'A half-done bring-in is resolved from the console.' });
    // undoStock holds the difference's lease when it returns (and releases it itself when it fails)
    const half = first.state === 'BRINGING_IN';
    const undone = half ? await this.bringIns.undoStock(first, token!) : [];
    try {
      return await this.locked(companyId, async (db) => {
        const d = await this.openDifference(db, companyId, id, { halfBroughtIn: half, ownLease: half });
        const settled = await this.settle(db, d, 'RESOLVED', user, note);
        const job = await this.latestJob(db, d);
        if (job?.state === 'DRIFT') await db.tallyJob.update({ where: { id: job.id }, data: { state: 'SYNCED', compareTo: (await this.tallyVersion(db, d)) as unknown as Prisma.InputJsonValue } });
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

  /** Someone removed an entry made only in Tally (settling a duplicate number). This service never deletes in Tally. */
  async removed(companyId: string, user: RequestUser, id: string, rawNote: string | undefined) {
    const note = requireNote(rawNote);
    return this.locked(companyId, async (db) => {
      const d = await this.openDifference(db, companyId, id);
      if (d.kind !== 'DIRECT') throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'Only an entry made in Tally alone is removed this way.' });
      await db.tallyVoucherLink.update({ where: { id: d.voucherLinkId }, data: { deleted: true } });
      const settled = await this.settle(db, d, 'RESOLVED', user, `Removed in Tally: ${note}`);
      await this.audit.log(db, companyId, user, TALLY_AUDIT.DIFFERENCE_RESOLVED, `${d.number ?? d.voucherType}: removed in Tally: ${note}`, { differenceId: d.id });
      return diffView(settled, null, settledBy(user));
    });
  }
}
