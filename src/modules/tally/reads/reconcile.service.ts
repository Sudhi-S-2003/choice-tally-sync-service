import { Injectable, Optional } from '@nestjs/common';
import { AlertsService } from '../alerts/alerts.service';
import { Prisma, TallyConnection, TallyDifference, TallyFoundBy, TallyJob, TallyVoucherLink } from '@prisma/client';
import { parsedOf, statutoryOfJob } from '../console/presenters';
import { round2 } from '../domain/calc';
import { isStatutory, numberDiffs, sameStatutory, sameVoucher, StatutoryDiff, statutoryDiffs } from '../domain/reconcile';
import { businessDateOf, businessToday, fromDbDate, toDbDate } from '../../../common/utils/date.util';
import { CONFIRMED_STATES, OPEN_DIFFERENCE_STATES, PENDING_STATES } from '../domain/rules';
import { noDocumentReason } from '../domain/bring-in';
import { defaultMapping } from '../domain/mapping';
import type { MappingData, Standing } from '../domain/types';
import type { TallyJobState } from '../domain/types';
import { MasterCheck, MasterValues, sentValues } from '../domain/masters';
import type { ExportedVoucher, VoucherMark } from '../domain/tally-reply';
import { ParsedVoucher, voucherKey, voucherTotal } from '../domain/xml';
import { markDirty } from '../pull/day-marks';
import { EffectsService } from '../pull/effects.service';
import { OutcomesService } from '../outcomes/outcomes.service';
import { PrismaService } from '../../../infrastructure/database/prisma.service';

type Db = Prisma.TransactionClient;
export type ReadConn = Pick<TallyConnection, 'companyId' | 'mode' | 'syncStart' | 'epoch' | 'epochFloor'>;
type Kind = TallyDifference['kind'];

const SENT: string[] = CONFIRMED_STATES;
/** The jobs of one document that reached Tally or wait to: its CREATE and its changes. The judged one is the latest. */
const JOBS_PER_REF = 50;
/** What the app's own references look like: a document id (the repository's ids), and -R on a refund. Anything else is not ours. */
const OUR_REFERENCE = /^[A-Za-z0-9._:-]{1,120}$/;

/** A voucher Tally holds as far as a list tells it: enough to recognise it. */
export interface Identity { masterId: number; remoteId: string | null; voucherType: string; number: string | null; date: string }

const sameType = (a: string, b: string) => a.trim().toLowerCase() === b.trim().toLowerCase();
/** Type, number and date agree: Tally matches type names without regard to case. */
export const sameThree = (link: Pick<TallyVoucherLink, 'voucherType' | 'number' | 'date'>, v: Pick<Identity, 'voucherType' | 'number' | 'date'>) =>
  sameType(link.voucherType, v.voucherType) && (link.number ?? null) === (v.number ?? null) && fromDbDate(link.date) === v.date;

/**
 * Whether a voucher with a link's master id is that voucher (P4 5.6): its reference decides when either has one, else type,
 * number and date. A master id alone never does.
 */
export function sameIdentity(link: Pick<TallyVoucherLink, 'remoteId' | 'foreignRef' | 'voucherType' | 'number' | 'date'>, v: Pick<Identity, 'remoteId' | 'voucherType' | 'number' | 'date'>): boolean {
  const known = link.remoteId ?? link.foreignRef ?? null;
  if (known && v.remoteId) return known === v.remoteId;
  if (!known && v.remoteId) return false;
  return sameThree(link, v);
}

/** Tally's own total when it gave one, else the voucher's: what a re-match after a restore compares. */
const totalOf = (amount: unknown, parsed: ParsedVoucher | null): number | null => (amount != null ? Math.abs(round2(Number(amount))) : parsed ? round2(voucherTotal(parsed)) : null);

/** What became of a voucher read whole. */
export interface Considered {
  opened: number;
  link: TallyVoucherLink | null;
  /** An older body than the one already known: nothing was changed. */
  older?: boolean;
}

/**
 * What Tally holds against what the app says it should (demo reconcile.ts): each voucher is ours and the same (nothing), ours
 * and different (DRIFT and an EDITED difference), made only in Tally (DIRECT), a copy of ours (SAME_REFERENCE), or not
 * recognisable (IDENTITY_MISMATCH). Nothing is ever overwritten here: differences go to a person (differences.service.ts).
 * Every method takes the caller's transaction under the company's lock; a difference, its pending effect and its day's mark are
 * written together. Order is Tally's change number, never the clock: an older read never replaces a newer one. No audit lines:
 * no person takes these steps.
 */
@Injectable()
export class ReconcileService {
  constructor(
    private readonly effects: EffectsService,
    // The system alert on every difference (D2-49, piece 11). Absent only in tests that build the service by hand
    @Optional() private readonly alerts?: AlertsService,
    // Tells a document's owner that a person cancelled or deleted its voucher in Tally. As above
    @Optional() private readonly outcomes?: OutcomesService,
  ) {}

  /** A difference of ours closed (accepted, re-sent, resolved, put back in Tally): its system alert resolved, in the same transaction. */
  async differenceClosed(db: Db, d: TallyDifference, closedAs: string, at: Date): Promise<void> {
    await this.alerts?.difference(db, d, 'RESOLVED', at, closedAs);
  }

  // ---------------------------------------------------------------------------
  // Whose voucher is it
  // ---------------------------------------------------------------------------

  /** Of these references, the ones this book's jobs carry (any state): the rest are foreign. One index entry per reference. */
  async ourReferences(db: Db, conn: Pick<ReadConn, 'companyId' | 'mode'>, references: (string | null)[]): Promise<Map<string, string>> {
    const wanted = [...new Set(references.filter((r): r is string => !!r && OUR_REFERENCE.test(r)))];
    const out = new Map<string, string>();
    for (let i = 0; i < wanted.length; i += 500) {
      const part = wanted.slice(i, i + 500);
      const rows = await db.$queryRaw<{ remoteId: string; ref: string }[]>`/* our-references */
        SELECT r.remote_id AS "remoteId", j.ref FROM unnest(${part}::text[]) AS r(remote_id)
         CROSS JOIN LATERAL (
           SELECT t.ref FROM tally_jobs t
            WHERE t."companyId" = ${conn.companyId} AND t.mode = ${conn.mode}::"TallyMode" AND t."remoteId" = r.remote_id LIMIT 1) j`;
      for (const r of rows) out.set(r.remoteId, r.ref);
    }
    return out;
  }

  /** Where Tally has the voucher of each of these documents, as last read. A document with no voucher there yet is not listed. */
  async standings(db: Db | PrismaService, conn: Pick<ReadConn, 'companyId' | 'mode'>, refs: string[]): Promise<Map<string, Standing>> {
    if (!refs.length) return new Map();
    // One sent again after a deletion has its old voucher and the new one: the one that is there counts
    const links = await db.tallyVoucherLink.findMany({
      where: { companyId: conn.companyId, mode: conn.mode, ref: { in: refs } },
      orderBy: [{ epoch: 'asc' }, { deleted: 'desc' }],
      take: refs.length * JOBS_PER_REF,
      select: { ref: true, cancelled: true, deleted: true },
    });
    return new Map(links.map((l) => [l.ref!, l.deleted ? 'REMOVED' : l.cancelled ? 'CANCELLED' : 'IN_TALLY']));
  }

  /**
   * A voucher of ours read from Tally that a person cancelled there, or put back: told to its document's owner. Not for the app's own
   * cancel, nor for one whose number is not told yet (voucher.numbered says it is there).
   */
  private async stood(db: Db, conn: ReadConn, job: TallyJob, was: Standing | undefined, link: TallyVoucherLink, now: Date): Promise<void> {
    const is: Standing = link.cancelled ? 'CANCELLED' : 'IN_TALLY';
    if (is === (was ?? 'IN_TALLY') || job.action === 'CANCEL' || (job.action === 'CREATE' && job.voucherNo === null && !job.numberedAt)) return;
    await this.outcomes?.standing(db, job, is, now);
  }

  /** The job a document's voucher is judged by: the latest that reached Tally (it carries Tally's id), else the latest. */
  async jobOf(db: Db, conn: Pick<ReadConn, 'companyId' | 'mode'>, ref: string | null | undefined): Promise<TallyJob | null> {
    if (!ref) return null;
    const jobs = await db.tallyJob.findMany({ where: { companyId: conn.companyId, mode: conn.mode, ref, lane: 'VOUCHER', state: { not: 'SUPERSEDED' } }, orderBy: { seq: 'desc' }, take: JOBS_PER_REF });
    const confirmed = jobs.find((j) => SENT.includes(j.state) && j.tallyMasterId != null);
    // A later change Tally may have of it already: checkOurs looks at both
    const unsure = jobs.find((j) => j.state === 'SENDING' || (j.outcomeUnknown && PENDING_STATES.includes(j.state as TallyJobState)));
    if (confirmed) return unsure && unsure.seq > confirmed.seq ? unsure : confirmed;
    return jobs.find((j) => j.tallyMasterId != null) ?? jobs[0] ?? null;
  }

  /**
   * The job a document is judged by: the latest by our sequence that Tally confirmed. Its version is Tally's own once a person
   * accepted one after it (compareTo), so what the app and Tally last agreed on is always whichever of the two came last, and no
   * clock is asked. `except`: the change about to be sent.
   */
  async lastConfirmed(db: Db, conn: Pick<ReadConn, 'companyId' | 'mode'>, ref: string, except?: string): Promise<TallyJob | null> {
    return db.tallyJob.findFirst({ where: { companyId: conn.companyId, mode: conn.mode, ref, lane: 'VOUCHER', state: { in: CONFIRMED_STATES }, ...(except ? { id: { not: except } } : {}) }, orderBy: { seq: 'desc' } });
  }

  /**
   * What was last agreed on of a ledger or item: what the last confirmed job sent, or what a person left in Tally since. Null: the
   * app never sent it one.
   */
  async lastAgreedMaster(db: Db, job: TallyJob): Promise<MasterValues | null> {
    const jobs = await db.tallyJob.findMany({ where: { companyId: job.companyId, mode: job.mode, ref: job.ref, lane: 'MASTER', id: { not: job.id } }, orderBy: { seq: 'desc' }, take: JOBS_PER_REF, select: { state: true, masterCheck: true, payloadXml: true } });
    for (const j of jobs) {
      const accepted = ((j.masterCheck ?? null) as MasterCheck | null)?.accepted ?? null;
      if (j.state === 'RESOLVED' && accepted) return accepted;
      if (SENT.includes(j.state)) return { ...(sentValues(j.payloadXml)?.values ?? {}), ...(accepted ?? {}) };
    }
    return null;
  }

  /** The voucher types that never post (Memorandum and the types made under it), lower case. A company has some tens of types. */
  async memoTypes(db: Db, companyId: string): Promise<Set<string>> {
    const rows = await db.tallyVoucherType.findMany({ where: { companyId }, orderBy: { nameKey: 'asc' }, take: 500, select: { nameKey: true, parent: true } });
    const parent = new Map(rows.map((r) => [r.nameKey, r.parent?.trim().toLowerCase() ?? null]));
    const out = new Set<string>(['memorandum']);
    for (const r of rows) {
      let at: string | null = r.nameKey;
      for (let i = 0; at && i < 10; i++) {
        if (at === 'memorandum') {
          out.add(r.nameKey);
          break;
        }
        const up: string | null = parent.get(at) ?? null;
        at = up === at ? null : up;
      }
    }
    return out;
  }

  /** Not in Tally's books, or not yet (P4 5.7). A post-dated voucher counts from its date on. */
  markOf(v: Pick<ExportedVoucher, 'optional' | 'postDated'> & { voucherType: string; date: string }, memo: Set<string>, now: Date): VoucherMark | null {
    if (v.optional) return 'OPTIONAL';
    if (memo.has(v.voucherType.trim().toLowerCase())) return 'MEMORANDUM';
    if (v.postDated && v.date > businessToday(undefined, now)) return 'POST_DATED';
    return null;
  }

  /**
   * The wrong-shape guard (fault F19): a voucher whose link is ours, recognisable by type, number and date, that shows no
   * reference. Then no reference in that answer can be trusted, and nothing of it is used. True: refuse the whole answer.
   */
  async lacksOurReference(db: Db, conn: Pick<ReadConn, 'companyId' | 'mode' | 'epoch'>, vouchers: ExportedVoucher[]): Promise<boolean> {
    const bare = vouchers.filter((v) => !v.remoteId && v.masterId != null);
    for (let i = 0; i < bare.length; i += 500) {
      const part = bare.slice(i, i + 500);
      const links = await db.tallyVoucherLink.findMany({
        where: { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, masterId: { in: part.map((v) => BigInt(v.masterId!)) } },
        take: part.length,
        select: { masterId: true, remoteId: true, voucherType: true, number: true, date: true, deleted: true },
      });
      const byId = new Map(links.map((l) => [String(l.masterId), l]));
      for (const v of part) {
        const l = byId.get(String(v.masterId));
        if (l && l.remoteId && !l.deleted && sameThree(l, { voucherType: v.parsed.voucherType, number: v.parsed.number, date: v.parsed.date })) return true;
      }
    }
    return false;
  }

  // ---------------------------------------------------------------------------
  // Keeping what Tally holds
  // ---------------------------------------------------------------------------

  /** Change numbers this service accounts for: a span of only these needs no read (P4 5.3). */
  async ownChanges(db: Db, conn: Pick<ReadConn, 'companyId' | 'mode' | 'epoch'>, alterIds: (number | bigint | null | undefined)[]): Promise<void> {
    const ids = [...new Set(alterIds.filter((a): a is number | bigint => a != null && Number(a) > 0).map((a) => BigInt(a)))];
    if (ids.length) await db.tallyOwnChange.createMany({ data: ids.map((alterId) => ({ companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, alterId })), skipDuplicates: true });
  }

  /**
   * The master counter's change numbers of our own ledger and item pushes (0.2.0 step 5-5), as their read-back shows them: a span of the
   * master counter made only of these moves the masters-by-change-number cursor with no read.
   */
  async ownMasterChanges(db: Db, conn: Pick<ReadConn, 'companyId' | 'mode' | 'epoch'>, alterIds: (number | bigint | null | undefined)[]): Promise<void> {
    const ids = [...new Set(alterIds.filter((a): a is number | bigint => a != null && Number(a) > 0).map((a) => BigInt(a)))];
    if (ids.length) await db.tallyOwnMasterChange.createMany({ data: ids.map((alterId) => ({ companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, alterId })), skipDuplicates: true });
  }

  /** Keeps what Tally holds now, by its id in this epoch, unless a newer change is already kept. Marks both days. */
  private async save(
    db: Db, conn: ReadConn, v: ExportedVoucher, x: { ref: string | null; remoteId: string | null; foreignRef: string | null; mark: VoucherMark | null }, now: Date, before: TallyVoucherLink | null,
  ): Promise<TallyVoucherLink> {
    const date = toDbDate(v.parsed.date);
    const alterId = v.alterId != null ? BigInt(v.alterId) : before?.alterId ?? BigInt(0);
    const data = {
      alterId, guid: v.guid, remoteId: x.remoteId, foreignRef: x.foreignRef, ref: x.ref, voucherType: v.parsed.voucherType, number: v.parsed.number, date, party: v.parsed.party,
      amount: v.amount, parsed: v.parsed as unknown as Prisma.InputJsonValue, mark: x.mark, cancelled: v.cancelled, deleted: false, lastReadAt: now,
      // Whoever made them, Tally itself included (fault F17); kept until a read that carries them says otherwise
      ...(v.parsed.statutory && 'irn' in v.parsed.statutory ? { irn: v.parsed.statutory.irn ?? null } : {}),
      ...(v.parsed.statutory && 'ewayNo' in v.parsed.statutory ? { ewayNo: v.parsed.statutory.ewayNo ?? null } : {}),
    };
    await markDirty(db, conn.companyId, conn.mode, [before?.date, date]);
    if (!before) return db.tallyVoucherLink.create({ data: { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch, masterId: BigInt(v.masterId!), ...data } });
    await db.tallyVoucherLink.updateMany({ where: { id: before.id, alterId: { lte: alterId } }, data });
    return (await db.tallyVoucherLink.findUnique({ where: { id: before.id } }))!;
  }

  /**
   * After a backup was restored in Tally: what an older epoch knew of this voucher. Ours by our reference. Without one, only when
   * its master id, type, number, date, party and total are all the same (P4 3.6.5); 'PARTLY' when only some are, which a person
   * looks at; null when it is another voucher that was given the id.
   */
  async priorLink(db: Db, conn: ReadConn, v: ExportedVoucher): Promise<TallyVoucherLink | 'PARTLY' | null> {
    if (conn.epoch <= 0 || v.masterId == null) return null;
    const { companyId, mode, epoch } = conn;
    const own = v.remoteId ? await db.tallyVoucherLink.findFirst({ where: { companyId, mode, remoteId: v.remoteId, epoch: { lt: epoch } }, orderBy: { epoch: 'desc' } }) : null;
    if (own) return own;
    const prior = await db.tallyVoucherLink.findFirst({ where: { companyId, mode, epoch: { lt: epoch }, masterId: BigInt(v.masterId) }, orderBy: { epoch: 'desc' } });
    // A reference that is not ours must be the same one; our own never matches by id alone
    if (!prior || prior.remoteId || (prior.foreignRef ?? null) !== (v.remoteId ?? null)) return null;
    const three = sameThree(prior, { voucherType: v.parsed.voucherType, number: v.parsed.number, date: v.parsed.date });
    const party = (prior.party ?? null) === (v.parsed.party ?? null);
    const total = totalOf(prior.amount, prior.parsed as unknown as ParsedVoucher) === totalOf(v.amount, v.parsed);
    if (three && party && total) return prior;
    const some = sameType(prior.voucherType, v.parsed.voucherType) && ((!!prior.number && prior.number === v.parsed.number) || (fromDbDate(prior.date) === v.parsed.date && (party || total)));
    return some ? 'PARTLY' : null;
  }

  /**
   * The differences and pending effects of an older epoch's link now belong to this epoch's: a settled one is never opened
   * again. The older link is done with (deleted), so what is left of an older epoch is what Tally does not hold any more.
   */
  async carry(db: Db, prior: TallyVoucherLink, link: TallyVoucherLink): Promise<void> {
    await db.tallyVoucherLink.updateMany({ where: { id: prior.id }, data: { deleted: true } });
    await db.tallyDifference.updateMany({ where: { voucherLinkId: prior.id }, data: { voucherLinkId: link.id } });
    await db.tallyPendingEffect.updateMany({ where: { voucherLinkId: prior.id }, data: { voucherLinkId: link.id } });
  }

  // ---------------------------------------------------------------------------
  // Differences
  // ---------------------------------------------------------------------------

  /**
   * A difference, unless one is open for this voucher (then it shows what Tally holds now), or one was settled and the voucher
   * has not changed again since (demo raiseDifference). A re-sent one does not count as settled: if Tally differs again, that
   * is new. Its pending effect is written with it.
   */
  async raise(
    db: Db, conn: Pick<ReadConn, 'companyId' | 'mode'>, link: TallyVoucherLink, kind: Kind, job: TallyJob | null, foundBy: TallyFoundBy, parsed: ParsedVoucher, now: Date,
    extra: { agreed?: ParsedVoucher | null; waitingJobId?: string | null; statutory?: StatutoryDiff[] } = {},
  ): Promise<boolean> {
    const app = job ? parsedOf(job) : null;
    const law = extra.statutory ?? [];
    const cause = isStatutory(law) ? 'STATUTORY' : null;
    const statutory = law.length ? (law as unknown as Prisma.InputJsonValue) : Prisma.DbNull;
    const open = await db.tallyDifference.findFirst({ where: { voucherLinkId: link.id, kind, state: { in: OPEN_DIFFERENCE_STATES } } });
    if (open) {
      // Half brought in, or being brought in now: the owners hold what was found, so it stays as it is
      if (open.state === 'OPEN' && (!open.bringInUntil || open.bringInUntil <= now)) {
        // 0.2.0 step 5-6: an entry moved to another voucher type in Tally takes that type's reason (or none)
        const retyped = kind === 'DIRECT' && open.voucherType.trim().toLowerCase() !== parsed.voucherType.trim().toLowerCase();
        await db.tallyDifference.updateMany({
          where: { id: open.id, state: 'OPEN', bringInUntil: open.bringInUntil },
          data: {
            ...(retyped ? { refusedReason: await this.typeReason(db, conn.companyId, parsed.voucherType) } : {}),
            voucherType: parsed.voucherType, number: parsed.number, date: toDbDate(parsed.date), party: parsed.party, tally: parsed as unknown as Prisma.InputJsonValue, ...(kind === 'EDITED' ? { cause, statutory } : {}),
            ...(extra.waitingJobId ? { waitingJobId: extra.waitingJobId, agreed: (extra.agreed ?? undefined) as unknown as Prisma.InputJsonValue } : {}),
          },
        });
        await this.effects.sync(db, open, link, app);
      }
      return false;
    }
    const settled = await db.tallyDifference.findFirst({ where: { voucherLinkId: link.id, kind, state: { in: ['ACCEPTED', 'RESOLVED', 'BROUGHT_IN'] } }, orderBy: { foundAt: 'desc' } });
    const before = settled?.tally as unknown as ParsedVoucher | undefined;
    // An entry left out with a note was left out as it was then: one changed since is shown again. One brought in is judged by its document
    const changedSince = !!before && (kind === 'DIRECT' || kind === 'SAME_REFERENCE') && settled!.state === 'RESOLVED' && voucherKey(before) !== voucherKey(parsed);
    const byContent = kind === 'EDITED' || kind === 'IDENTITY_MISMATCH' || changedSince;
    const seenLaw = (settled?.statutory ?? []) as unknown as StatutoryDiff[];
    // Settled for this very version, and for each of these numbers
    const same = !!before && voucherKey(before) === voucherKey(parsed) && sameStatutory(before.statutory, parsed.statutory) && law.every((x) => seenLaw.some((s) => s.field === x.field && s.tally === x.tally));
    if (settled && !extra.waitingJobId && (!byContent || same)) return false;
    const d = await db.tallyDifference.create({
      data: {
        companyId: conn.companyId, mode: conn.mode, kind, voucherLinkId: link.id, jobRef: job?.ref ?? null, docNo: job?.docNo ?? null, voucherType: parsed.voucherType,
        number: parsed.number, date: toDbDate(parsed.date), party: parsed.party, foundAt: now, foundBy, tally: parsed as unknown as Prisma.InputJsonValue, cause, statutory,
        ...(extra.agreed ? { agreed: extra.agreed as unknown as Prisma.InputJsonValue } : {}), waitingJobId: extra.waitingJobId ?? null,
        // 0.2.0 step 5-6: an entry of a voucher type the app has no document for says so from the start, never only after a click
        ...(kind === 'DIRECT' ? { refusedReason: await this.typeReason(db, conn.companyId, parsed.voucherType) } : {}),
      },
    });
    await this.effects.sync(db, d, link, app);
    // D2-49: a system alert to supervisors on every difference raised, written with it
    await this.alerts?.difference(db, d, 'RAISED', now);
    return true;
  }

  /**
   * Why an entry typed in Tally in this voucher type cannot be brought in (noDocumentReason), or null: against the company's mapped
   * types (its tally_mappings row by its key, the defaults where it has none). Only when a DIRECT difference is raised or retyped.
   */
  async typeReason(db: Db, companyId: string, voucherType: string): Promise<string | null> {
    const row = await db.tallyMapping.findUnique({ where: { companyId }, select: { voucherTypes: true } });
    const d = defaultMapping(companyId).voucherTypes;
    const v = row?.voucherTypes;
    const types: MappingData['voucherTypes'] = v && typeof v === 'object' && !Array.isArray(v) ? { ...d, ...(v as object) } : d;
    return noDocumentReason(voucherType, types);
  }

  /**
   * Ours: does Tally's copy still match what this job says it should (demo checkOurs)? A job not yet told it reached Tally
   * is the sender's business, not a difference. One that matches again (the edit was undone in Tally, the voucher is there again)
   * closes what was open about it. One marked optional or post-dated in Tally is out of its books, so it is different whatever
   * its lines.
   */
  private async checkOurs(db: Db, conn: ReadConn, v: ExportedVoucher, job: TallyJob, link: TallyVoucherLink, foundBy: TallyFoundBy, now: Date): Promise<boolean> {
    const given = await this.tallyGaveNumber(db, conn, job);
    const law = (j: TallyJob) => {
      const s = statutoryOfJob(j);
      // 0.2.0 step 4-1: the number Tally gave, or the one a person accepted since, against the number it holds now
      const held = given == null ? null : ((j.compareTo as unknown as ParsedVoucher | null)?.number ?? given);
      return [...statutoryDiffs(s.sent, v.parsed.statutory, { whole: s.whole }), ...(j.action === 'CANCEL' ? [] : numberDiffs(held, v.parsed.number))];
    };
    const asSaid = (j: TallyJob) => {
      const expected = parsedOf(j);
      // A cancellation a person let go (Tally's version accepted) is judged by that version, like any other
      return !link.mark && (j.action === 'CANCEL' && !j.compareTo ? v.cancelled : !expected || (!v.cancelled && sameVoucher(expected, v.parsed) && !law(j).length));
    };
    if (asSaid(job)) {
      if (SENT.includes(job.state)) await this.asSaidAgain(db, v, job, link, now);
      return false;
    }
    // A change of ours Tally may have, or may not: it holds neither that nor what was agreed before it, so someone edited it
    const judged = SENT.includes(job.state) ? job : await this.lastConfirmed(db, conn, job.ref, job.id);
    if (!judged || (judged.id !== job.id && asSaid(judged))) return false;
    if (judged.state !== 'DRIFT') await db.tallyJob.updateMany({ where: { id: judged.id, state: judged.state }, data: { state: 'DRIFT' } });
    return this.raise(db, conn, link, 'EDITED', judged, foundBy, v.parsed, now, { statutory: judged.action === 'CANCEL' && !judged.compareTo ? [] : law(judged) });
  }

  /**
   * 0.2.0 step 4-1: the number Tally gave a sale or credit note whose CREATE went without one (its tallyNumber, read back), or null:
   * one the ERP numbered (compared by sameVoucher), brought in (its number is Tally's own), or not numbered yet. Changed in Tally
   * afterwards, it is a statutory difference (numberDiffs): compliance made the IRN and the e-way bill with it, and the number here is
   * never overwritten. One look-up by the latest-job-per-document index, for an alteration or a cancel of the document.
   */
  private async tallyGaveNumber(db: Db, conn: Pick<ReadConn, 'companyId' | 'mode'>, job: TallyJob): Promise<string | null> {
    if ((job.kind !== 'SALES' && job.kind !== 'CREDIT_NOTE') || job.broughtIn) return null;
    const create = job.action === 'CREATE' ? job : await db.tallyJob.findFirst({
      where: { companyId: conn.companyId, mode: conn.mode, ref: job.ref, action: 'CREATE', state: { not: 'SUPERSEDED' } },
      orderBy: { seq: 'desc' },
      select: { voucherNo: true, tallyNumber: true, broughtIn: true },
    });
    return create && create.voucherNo == null && !create.broughtIn ? create.tallyNumber : null;
  }

  /**
   * Tally holds this one as the app has it: what was open about it (an edit undone there, a voucher that is there again) is closed
   * with a note that says so, its effect on the app's figures with it, and the app's change that waited for it goes on. The closed
   * difference keeps Tally's version of now, so the same edit made again is a new one. An IRN or e-way bill that differed stays open
   * until an answer carries it.
   */
  private async asSaidAgain(db: Db, v: ExportedVoucher, job: TallyJob, link: TallyVoucherLink, now: Date): Promise<void> {
    const open = await db.tallyDifference.findMany({ where: { voucherLinkId: link.id, kind: { in: ['EDITED', 'DELETED'] }, state: 'OPEN' }, orderBy: { foundAt: 'asc' }, take: 20 });
    let left = 0;
    for (const d of open) {
      const law = (d.statutory ?? []) as unknown as StatutoryDiff[];
      // A voucher number (0.2.0 step 4-1) is always carried by a whole voucher
      if (d.cause === 'STATUTORY' && !law.every((x) => x.field === 'voucherNumber' || (!!v.parsed.statutory && x.field in v.parsed.statutory))) {
        left++;
        continue;
      }
      const res = await db.tallyDifference.updateMany({
        where: { id: d.id, state: 'OPEN', bringInUntil: d.bringInUntil },
        data: { state: 'RESOLVED', note: d.kind === 'DELETED' ? 'It is in Tally again, as the app has it.' : 'Changed back in Tally: it holds what the app has.', settledAt: now, tally: v.parsed as unknown as Prisma.InputJsonValue },
      });
      if (!res.count) continue;
      await this.effects.remove(db, d.id);
      await this.differenceClosed(db, d, 'PUT_BACK', now);
      if (!d.waitingJobId) continue;
      const freed = await db.tallyJob.updateMany({ where: { id: d.waitingJobId, state: 'HELD', errorCode: 'CHANGED_IN_TALLY' }, data: { state: 'QUEUED', heldReason: null, errorCode: null, errorText: null } });
      if (freed.count) await db.tallyAttempt.create({ data: { jobId: d.waitingJobId, outcome: 'RETRY', text: 'Changed back in Tally to what was agreed: in line again, compared before it is sent.', at: now } });
    }
    if (!left && job.state === 'DRIFT') await db.tallyJob.updateMany({ where: { id: job.id, state: 'DRIFT' }, data: { state: 'SYNCED' } });
  }

  /**
   * One whole voucher Tally holds, recognised by our reference first, then by its master id together with its reference or its
   * type, number and date (P4 5.6). Ours: kept and checked. No reference, or one that is not ours, and dated from the sync start:
   * entered only in Tally. One dated before the sync start was in Tally before this service, by design.
   */
  async consider(db: Db, conn: ReadConn, v: ExportedVoucher, foundBy: TallyFoundBy, now: Date, ctx: { ours: Map<string, string>; memo: Set<string> }): Promise<Considered> {
    if (v.masterId == null) return { opened: 0, link: null };
    const { companyId, mode, epoch } = conn;
    const masterId = BigInt(v.masterId);
    const ourRef = v.remoteId ? ctx.ours.get(v.remoteId) ?? null : null;
    const id: Identity = { masterId: v.masterId, remoteId: v.remoteId, voucherType: v.parsed.voucherType, number: v.parsed.number, date: v.parsed.date };
    const mark = this.markOf({ optional: v.optional, postDated: v.postDated, voucherType: id.voucherType, date: id.date }, ctx.memo, now);
    const link = await db.tallyVoucherLink.findUnique({ where: { companyId_mode_epoch_masterId: { companyId, mode, epoch, masterId } } });
    if (link && v.alterId != null && BigInt(v.alterId) < link.alterId) return { opened: 0, link, older: true };
    await this.ownChanges(db, conn, [v.alterId]);
    const job = link ? await this.jobOf(db, conn, link.ref) : null;

    if (link && !sameIdentity(link, id)) {
      // An entry nobody has acted on: it is only in Tally still, so what Tally holds now is what it is. Anything else is a person's
      const openDirect = !link.ref && !v.remoteId && !link.remoteId ? await db.tallyDifference.findFirst({ where: { voucherLinkId: link.id, kind: 'DIRECT', state: 'OPEN', OR: [{ bringInUntil: null }, { bringInUntil: { lte: now } }] } }) : null;
      if (!openDirect) return { opened: (await this.raise(db, conn, link, 'IDENTITY_MISMATCH', job, foundBy, v.parsed, now)) ? 1 : 0, link };
    }

    if (ourRef) {
      const other = await db.tallyVoucherLink.findFirst({ where: { companyId, mode, epoch, remoteId: v.remoteId, deleted: false, masterId: { not: masterId } } });
      if (other) {
        // Two vouchers with our reference (E24): the first stays ours, this one is a person's. Never matched, never ignored
        const copy = await this.save(db, conn, v, { ref: null, remoteId: null, foreignRef: v.remoteId, mark }, now, link);
        return { opened: (await this.raise(db, conn, copy, 'SAME_REFERENCE', null, foundBy, v.parsed, now)) ? 1 : 0, link: copy };
      }
      const ours = await this.jobOf(db, conn, ourRef);
      const prior = link ? null : await this.priorLink(db, conn, v);
      const was = (await this.standings(db, conn, [ourRef])).get(ourRef);
      const kept = await this.save(db, conn, v, { ref: ourRef, remoteId: v.remoteId, foreignRef: null, mark }, now, link);
      if (prior && prior !== 'PARTLY') await this.carry(db, prior, kept);
      if (!ours) return { opened: 0, link: kept };
      await this.know(db, conn, ours, kept);
      await this.stood(db, conn, ours, was, kept, now);
      return { opened: (await this.checkOurs(db, conn, v, ours, kept, foundBy, now)) ? 1 : 0, link: kept };
    }

    const prior = link ? null : await this.priorLink(db, conn, v);
    const ref = link?.ref ?? (prior && prior !== 'PARTLY' ? prior.ref : null);
    // Before the sync start, and nothing of it is known here: it was in Tally before this service
    if (!link && !prior && v.parsed.date < businessDateOf(conn.syncStart)) return { opened: 0, link: null };
    const was = ref ? (await this.standings(db, conn, [ref])).get(ref) : undefined;
    const kept = await this.save(db, conn, v, { ref, remoteId: null, foreignRef: v.remoteId, mark }, now, link);
    if (prior && prior !== 'PARTLY') await this.carry(db, prior, kept);
    if (prior === 'PARTLY') return { opened: (await this.raise(db, conn, kept, 'IDENTITY_MISMATCH', null, foundBy, v.parsed, now)) ? 1 : 0, link: kept };
    if (ref) {
      // A document brought in from this entry: judged by it
      const brought = await this.jobOf(db, conn, ref);
      if (!brought) return { opened: 0, link: kept };
      await this.know(db, conn, brought, kept);
      await this.stood(db, conn, brought, was, kept, now);
      return { opened: (await this.checkOurs(db, conn, v, brought, kept, foundBy, now)) ? 1 : 0, link: kept };
    }
    // Out of the books, or cancelled and never anyone's: nothing to bring in. One already open keeps its difference, without effect
    if (mark || v.cancelled || v.parsed.date < businessDateOf(conn.syncStart)) {
      const open = await db.tallyDifference.findFirst({ where: { voucherLinkId: kept.id, kind: 'DIRECT', state: { in: OPEN_DIFFERENCE_STATES } } });
      if (open) await this.raise(db, conn, kept, 'DIRECT', null, foundBy, v.parsed, now);
      return { opened: 0, link: kept };
    }
    return { opened: (await this.raise(db, conn, kept, 'DIRECT', null, foundBy, v.parsed, now)) ? 1 : 0, link: kept };
  }

  /** The job learns the voucher's id in this epoch, and its change number. */
  private async know(db: Db, conn: ReadConn, job: TallyJob, link: TallyVoucherLink): Promise<void> {
    if (!SENT.includes(job.state)) return;
    if (job.tallyMasterId === link.masterId && job.tallyEpoch === conn.epoch && job.tallyAlterId === link.alterId) return;
    await db.tallyJob.updateMany({ where: { id: job.id, state: { in: SENT as any } }, data: { tallyMasterId: link.masterId, tallyEpoch: conn.epoch, tallyAlterId: link.alterId, ...(link.guid ? { tallyGuid: link.guid } : {}) } });
  }

  /**
   * A push that Tally confirmed: its link, its change number as one of ours, and its difference when the read-back differs or
   * another voucher already carries our reference. The link is null when the voucher has no id to keep it by.
   */
  async confirmed(db: Db, conn: ReadConn, job: TallyJob, v: ExportedVoucher, now: Date, memo: Set<string>): Promise<{ link: TallyVoucherLink | null; twice: boolean; mark: VoucherMark | null }> {
    await this.ownChanges(db, conn, [v.alterId]);
    const masterId = v.masterId != null ? BigInt(v.masterId) : job.tallyEpoch === conn.epoch ? job.tallyMasterId : null;
    const mark = this.markOf({ optional: v.optional, postDated: v.postDated, voucherType: v.parsed.voucherType, date: v.parsed.date }, memo, now);
    if (masterId == null) return { link: null, twice: false, mark };
    const { companyId, mode, epoch } = conn;
    const before = await db.tallyVoucherLink.findUnique({ where: { companyId_mode_epoch_masterId: { companyId, mode, epoch, masterId } } });
    const other = job.remoteId ? await db.tallyVoucherLink.findFirst({ where: { companyId, mode, epoch, remoteId: job.remoteId, deleted: false, masterId: { not: masterId } } }) : null;
    const prior = before ? null : await this.priorLink(db, conn, { ...v, masterId: Number(masterId) });
    const link = await this.save(db, conn, { ...v, masterId: Number(masterId) }, other ? { ref: null, remoteId: null, foreignRef: job.remoteId, mark } : { ref: job.ref, remoteId: job.remoteId, foreignRef: null, mark }, now, before);
    if (prior && prior !== 'PARTLY' && !other) await this.carry(db, prior, link);
    return { link, twice: !!other, mark };
  }

  /**
   * A voucher this service knew that Tally no longer holds (a whole list without it, or a read by its id that found nothing).
   * Ours: DRIFT and a DELETED difference. An entry made only in Tally: marked gone, its pending effect with it; its difference
   * stays for a person. Its reference is free again for a re-send.
   */
  async missing(db: Db, conn: ReadConn, link: TallyVoucherLink, foundBy: TallyFoundBy, now: Date): Promise<number> {
    const res = await db.tallyVoucherLink.updateMany({ where: { id: link.id, deleted: false }, data: { deleted: true, lastReadAt: now } });
    if (!res.count) return 0;
    await markDirty(db, conn.companyId, conn.mode, [link.date]);
    await this.effects.voucherGone(db, link.id);
    const gone = { ...link, deleted: true };
    const job = await this.jobOf(db, conn, link.ref);
    if (!job || job.action === 'CANCEL') return 0;
    await this.outcomes?.standing(db, job, 'REMOVED', now);
    if (!['SYNCED', 'VERIFIED', 'DRIFT'].includes(job.state)) return 0;
    if (job.state !== 'DRIFT') await db.tallyJob.updateMany({ where: { id: job.id, state: job.state }, data: { state: 'DRIFT', notCheckedSince: null } });
    return (await this.raise(db, conn, gone, 'DELETED', job, foundBy, link.parsed as unknown as ParsedVoucher, now)) ? 1 : 0;
  }
}
