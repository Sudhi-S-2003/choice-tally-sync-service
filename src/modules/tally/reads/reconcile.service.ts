import { Injectable } from '@nestjs/common';
import { Prisma, TallyConnection, TallyJob, TallyVoucherLink } from '@prisma/client';
import { parsedOf } from '../console/presenters';
import { MasterEntry, sameVoucher } from '../domain/reconcile';
import { istDate, OPEN_DIFFERENCE_STATES } from '../domain/rules';
import type { ExportedVoucher } from '../domain/tally-reply';
import { ParsedVoucher, voucherKey } from '../domain/xml';

type Db = Prisma.TransactionClient;
type Conn = Pick<TallyConnection, 'companyId' | 'mode' | 'syncStart' | 'readWatermark'>;
type Kind = 'EDITED' | 'DIRECT' | 'DELETED';
type FoundBy = 'READ' | 'NIGHTLY';

const CHUNK = 500;
const SENT: string[] = ['SYNCED', 'VERIFIED', 'DRIFT'];

const chunks = <T>(xs: T[], n = CHUNK): T[][] => {
  const out: T[][] = [];
  for (let i = 0; i < xs.length; i += n) out.push(xs.slice(i, i + n));
  return out;
};

/** Which of this book's jobs each voucher of an export belongs to (demo jobIndex): by Tally's id, else its ERP reference. */
export interface VoucherIndex {
  links: Map<string, TallyVoucherLink>;
  jobFor(v: ExportedVoucher): TallyJob | null;
}

/**
 * The regular read and the voucher half of the nightly check (demo reconcile.ts readFromTally, checkOurs, raiseDifference):
 * each voucher Tally holds is ours and the same (nothing), ours and different (DRIFT and an EDITED difference), or has no
 * ERP reference (a DIRECT difference). Nothing is ever overwritten here: differences go to a person (differences.service.ts).
 * Every method takes the caller's transaction under the company's lock. No audit lines: no person takes these steps.
 */
@Injectable()
export class ReconcileService {
  /** Loads the links and the jobs an export's vouchers can belong to, in a few statements. */
  async index(db: Db, conn: Conn, vouchers: ExportedVoucher[]): Promise<VoucherIndex> {
    const { companyId, mode } = conn;
    const masterIds = [...new Set(vouchers.map((v) => v.masterId).filter((x): x is number => x != null))].map((n) => BigInt(n));
    const remoteIds = [...new Set(vouchers.map((v) => v.remoteId).filter((x): x is string => !!x))];
    const links = new Map<string, TallyVoucherLink>();
    const refs = new Set<string>();
    for (const part of chunks(masterIds)) {
      for (const l of await db.tallyVoucherLink.findMany({ where: { companyId, mode, masterId: { in: part } } })) {
        links.set(String(l.masterId), l);
        if (l.ref) refs.add(l.ref);
      }
      for (const j of await db.tallyJob.findMany({ where: { companyId, mode, lane: 'VOUCHER', state: { not: 'SUPERSEDED' }, tallyMasterId: { in: part } }, select: { ref: true } })) refs.add(j.ref);
    }
    for (const part of chunks(remoteIds)) {
      for (const j of await db.tallyJob.findMany({ where: { companyId, mode, lane: 'VOUCHER', state: { not: 'SUPERSEDED' }, remoteId: { in: part } }, select: { ref: true } })) refs.add(j.ref);
    }
    const byRef = new Map<string, TallyJob[]>();
    for (const part of chunks([...refs])) {
      for (const j of await db.tallyJob.findMany({ where: { companyId, mode, lane: 'VOUCHER', state: { not: 'SUPERSEDED' }, ref: { in: part } }, orderBy: { seq: 'asc' } })) {
        byRef.set(j.ref, [...(byRef.get(j.ref) ?? []), j]);
      }
    }
    // The job a voucher is judged by: the latest of its document that reached Tally (it carries Tally's id), else the latest
    const pick = (ref: string | null | undefined) => {
      const js = ref ? byRef.get(ref) : undefined;
      if (!js?.length) return null;
      return [...js].reverse().find((j) => j.tallyMasterId != null) ?? js[js.length - 1];
    };
    const refByMaster = new Map<string, string>();
    const refByRemote = new Map<string, string>();
    for (const js of byRef.values()) {
      for (const j of js) {
        if (j.tallyMasterId != null) refByMaster.set(String(j.tallyMasterId), j.ref);
        if (j.remoteId) refByRemote.set(j.remoteId, j.ref);
      }
    }
    return {
      links,
      jobFor: (v) => {
        const mid = v.masterId != null ? String(v.masterId) : null;
        const ref = (mid ? links.get(mid)?.ref ?? refByMaster.get(mid) : null) ?? (v.remoteId ? refByRemote.get(v.remoteId) : null);
        return pick(ref);
      },
    };
  }

  /** Keeps what Tally holds now, by its id. A voucher with no id cannot be kept, and is only compared. */
  async saveLink(db: Db, conn: Conn, v: ExportedVoucher, ref: string | null, remoteId: string | null, now: Date): Promise<TallyVoucherLink | null> {
    if (v.masterId == null) return null;
    const masterId = BigInt(v.masterId);
    const data = {
      alterId: BigInt(v.alterId ?? 0), guid: v.guid, remoteId, ref, voucherType: v.parsed.voucherType, number: v.parsed.number,
      date: new Date(`${v.parsed.date}T00:00:00.000Z`), parsed: v.parsed as unknown as Prisma.InputJsonValue, cancelled: v.cancelled, deleted: false, lastReadAt: now,
    };
    return db.tallyVoucherLink.upsert({
      where: { companyId_mode_masterId: { companyId: conn.companyId, mode: conn.mode, masterId } },
      create: { companyId: conn.companyId, mode: conn.mode, masterId, ...data },
      update: data,
    });
  }

  /**
   * A difference, unless one is open for this voucher, or one was settled and the voucher has not changed again since (demo
   * raiseDifference). A re-sent one does not count as settled: if Tally differs again, that is new.
   */
  async raise(db: Db, conn: Conn, link: TallyVoucherLink, kind: Kind, job: Pick<TallyJob, 'ref' | 'docNo'> | null, foundBy: FoundBy, parsed: ParsedVoucher, now: Date): Promise<boolean> {
    // A difference half brought in (BRINGING_IN) is still open: the same entry never opens a second one
    const open = await db.tallyDifference.findFirst({ where: { voucherLinkId: link.id, kind, state: { in: OPEN_DIFFERENCE_STATES } } });
    if (open) return false;
    const settled = await db.tallyDifference.findFirst({ where: { voucherLinkId: link.id, kind, state: { in: ['ACCEPTED', 'RESOLVED', 'BROUGHT_IN'] } }, orderBy: { foundAt: 'desc' } });
    if (settled && (kind !== 'EDITED' || voucherKey(settled.tally as unknown as ParsedVoucher) === voucherKey(parsed))) return false;
    await db.tallyDifference.create({
      data: {
        companyId: conn.companyId, mode: conn.mode, kind, voucherLinkId: link.id, jobRef: job?.ref ?? null, docNo: job?.docNo ?? null, voucherType: parsed.voucherType,
        number: parsed.number, date: new Date(`${parsed.date}T00:00:00.000Z`), party: parsed.party, foundAt: now, foundBy, tally: parsed as unknown as Prisma.InputJsonValue,
      },
    });
    return true;
  }

  /**
   * Ours: does Tally's copy still match what this job says it should (demo checkOurs)? A job not yet told it reached Tally
   * is the sender's business, not a difference. A job back from DRIFT with no open difference returns to SYNCED.
   */
  async checkOurs(db: Db, conn: Conn, v: ExportedVoucher, job: TallyJob, link: TallyVoucherLink, foundBy: FoundBy, now: Date): Promise<boolean> {
    const expected = parsedOf(job);
    const same = job.action === 'CANCEL' ? v.cancelled : !expected || sameVoucher(expected, v.parsed);
    if (same) {
      if (job.state === 'DRIFT' && !(await db.tallyDifference.count({ where: { voucherLinkId: link.id, kind: 'EDITED', state: 'OPEN' } }))) {
        await db.tallyJob.update({ where: { id: job.id }, data: { state: 'SYNCED' } });
        job.state = 'SYNCED';
      }
      return false;
    }
    if (!SENT.includes(job.state)) return false;
    if (job.state !== 'DRIFT') {
      await db.tallyJob.update({ where: { id: job.id }, data: { state: 'DRIFT' } });
      job.state = 'DRIFT';
    }
    return this.raise(db, conn, link, 'EDITED', job, foundBy, v.parsed, now);
  }

  /**
   * One voucher Tally holds. Ours: kept and checked. No ERP reference and dated from the sync start: entered only in Tally.
   * One with an ERP reference this book has no job for (another mode's, or a replaced job's) is not a direct entry; one
   * dated before the sync start was in Tally before this service, by design. Returns 1 when a difference opened.
   */
  async consider(db: Db, conn: Conn, ix: VoucherIndex, v: ExportedVoucher, foundBy: FoundBy, now: Date): Promise<number> {
    const job = ix.jobFor(v);
    if (job) {
      const link = await this.saveLink(db, conn, v, job.ref, v.remoteId ?? job.remoteId, now);
      if (!link) return 0;
      if (v.masterId != null) ix.links.set(String(v.masterId), link);
      return (await this.checkOurs(db, conn, v, job, link, foundBy, now)) ? 1 : 0;
    }
    if (v.remoteId || v.parsed.date < istDate(conn.syncStart)) return 0;
    const link = await this.saveLink(db, conn, v, null, null, now);
    if (!link) return 0;
    if (v.masterId != null) ix.links.set(String(v.masterId), link);
    return (await this.raise(db, conn, link, 'DIRECT', null, foundBy, v.parsed, now)) ? 1 : 0;
  }

  /**
   * The regular read (business logic section 10): what changed in Tally since the watermark. Returns how many differences
   * opened and the new watermark (the highest alteration id seen).
   */
  async regularRead(db: Db, conn: Conn, vouchers: ExportedVoucher[], now: Date): Promise<{ found: number; watermark: bigint }> {
    let watermark = conn.readWatermark;
    const fresh = vouchers.filter((v) => v.alterId == null || BigInt(v.alterId) > conn.readWatermark);
    for (const v of vouchers) if (v.alterId != null && BigInt(v.alterId) > watermark) watermark = BigInt(v.alterId);
    const ix = await this.index(db, conn, fresh);
    let found = 0;
    for (const v of fresh) found += await this.consider(db, conn, ix, v, 'READ', now);
    return { found, watermark };
  }

  /**
   * Tally's master list, from a full master export: it replaces the company's list, which pre-flight, Fix mapping and the
   * mapping edit check names against (business logic 2.2, 7.2). An export with no names never empties the list.
   */
  async saveMasters(db: Db, companyId: string, uploadId: string, masters: MasterEntry[], now: Date): Promise<number> {
    if (!masters.length) return 0;
    await db.tallyMasterName.deleteMany({ where: { companyId } });
    const seen = new Set<string>();
    const rows = masters.filter((m) => {
      const k = `${m.type}|${m.name}`;
      if (seen.has(k)) return false;
      seen.add(k);
      return true;
    });
    for (const part of chunks(rows, 1000)) {
      await db.tallyMasterName.createMany({ data: part.map((m) => ({ companyId, type: m.type, name: m.name, parent: m.parent, decimals: m.decimals, uploadId, seenAt: now })), skipDuplicates: true });
    }
    return rows.length;
  }
}
