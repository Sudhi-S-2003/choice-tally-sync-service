import { Injectable } from '@nestjs/common';
import { Prisma, TallyDifference, TallyVoucherLink } from '@prisma/client';
import { round2, round3 } from '../domain/calc';
import { effectOf } from '../domain/reconcile';
import { OPEN_DIFFERENCE_STATES } from '../domain/rules';
import { ParsedVoucher } from '../domain/xml';

type Db = Prisma.TransactionClient;
type EffectKind = 'PARTY' | 'ITEM' | 'BANK' | 'CASH';

/** Tally's own groups; a company's groups sit under them, at most this deep. */
const MAX_DEPTH = 10;
const GROUP_KIND: Record<string, EffectKind> = {
  'sundry debtors': 'PARTY',
  'sundry creditors': 'PARTY',
  'bank accounts': 'BANK',
  'bank od a/c': 'BANK',
  'bank occ a/c': 'BANK',
  'cash-in-hand': 'CASH',
};

/** Differences whose entry changes what the app would show: one made only in Tally, a copy of ours, or an edit of ours. */
const WITH_EFFECT = ['DIRECT', 'SAME_REFERENCE', 'EDITED'];

/**
 * What Tally holds that the app does not yet (P4 section 7): per open difference, the effect on each party, bank and cash
 * ledger and each stock item, under Tally's names. Written in the transaction that opens or changes the difference, removed in
 * the one that settles it, so the owners never count an entry twice and never miss one. No figure is logged.
 */
@Injectable()
export class EffectsService {
  /**
   * Makes a difference's rows what they should be now: none when it is settled, or when its voucher is deleted, cancelled, or
   * marked out of the books; for an edit, what Tally's version does less what the app's version does.
   */
  async sync(db: Db, d: Pick<TallyDifference, 'id' | 'companyId' | 'mode' | 'kind' | 'state'>, link: Pick<TallyVoucherLink, 'id' | 'parsed' | 'deleted' | 'cancelled' | 'mark' | 'voucherType' | 'date'>, app: ParsedVoucher | null): Promise<void> {
    await this.remove(db, d.id);
    if (!WITH_EFFECT.includes(d.kind) || !(OPEN_DIFFERENCE_STATES as string[]).includes(d.state)) return;
    const gone = link.deleted || link.cancelled || !!link.mark;
    const tally = gone ? null : effectOf(link.parsed as unknown as ParsedVoucher);
    // An entry made only in Tally takes nothing off; an edit of ours takes off what the app already counts
    const ours = d.kind === 'EDITED' && app ? effectOf(app) : null;
    if (!tally && !ours) return;
    const ledgers = new Map(tally?.ledgers ?? []);
    const items = new Map(tally?.items ?? []);
    for (const [k, v] of ours?.ledgers ?? []) ledgers.set(k, round2((ledgers.get(k) ?? 0) - v));
    for (const [k, v] of ours?.items ?? []) items.set(k, round3((items.get(k) ?? 0) - v));
    const parsed = link.parsed as unknown as ParsedVoucher;
    // The voucher's own party, for a ledger the master list does not know: never the party mark of a line, which a bank's has too
    const parties = new Set([parsed?.party, app?.party].filter((p): p is string => !!p));
    const kinds = await this.ledgerKinds(db, d.companyId, [...ledgers.keys()], parties);
    const base = { companyId: d.companyId, mode: d.mode, differenceId: d.id, voucherLinkId: link.id, voucherType: link.voucherType, date: link.date };
    const rows: Prisma.TallyPendingEffectCreateManyInput[] = [];
    for (const [key, amount] of ledgers) {
      const kind = kinds.get(key);
      if (kind && amount) rows.push({ ...base, kind, key, amount });
    }
    for (const [key, quantity] of items) if (quantity) rows.push({ ...base, kind: 'ITEM', key, quantity });
    if (rows.length) await db.tallyPendingEffect.createMany({ data: rows, skipDuplicates: true });
  }

  /** The difference is settled: its effect is in the app's own figures now, or a person decided it never will be. */
  async remove(db: Db, differenceId: string): Promise<void> {
    await db.tallyPendingEffect.deleteMany({ where: { differenceId } });
  }

  /** The voucher is gone from Tally: whatever waits for it has no effect any more. Its difference stays, for a person. */
  async voucherGone(db: Db, voucherLinkId: string): Promise<void> {
    await db.tallyPendingEffect.deleteMany({ where: { voucherLinkId } });
  }

  /**
   * Which ledgers are parties, banks or cash: by the group tree Tally's master list gave (a company's own groups sit under
   * Tally's), a few lookups by primary key, never the list. A ledger the list does not know is a party when it is the voucher's.
   */
  private async ledgerKinds(db: Db, companyId: string, ledgers: string[], parties: Set<string>): Promise<Map<string, EffectKind>> {
    const out = new Map<string, EffectKind>();
    const groups = new Map<string, string | null>();
    const parentOf = async (type: 'LEDGER' | 'GROUP', name: string): Promise<string | null> => {
      if (type === 'GROUP' && groups.has(name)) return groups.get(name)!;
      const row = await db.tallyMasterName.findUnique({ where: { companyId_type_name: { companyId, type, name } }, select: { parent: true } });
      const parent = row?.parent ?? null;
      if (type === 'GROUP') groups.set(name, parent);
      return parent;
    };
    for (const ledger of ledgers) {
      let group = await parentOf('LEDGER', ledger);
      let kind: EffectKind | undefined;
      for (let i = 0; group && i < MAX_DEPTH && !kind; i++) {
        kind = GROUP_KIND[group.trim().toLowerCase()];
        if (!kind) group = await parentOf('GROUP', group);
      }
      if (!kind && parties.has(ledger)) kind = 'PARTY';
      if (kind) out.set(ledger, kind);
    }
    return out;
  }
}
