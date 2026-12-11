import { Injectable, Optional } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Prisma, TallyConnection, TallyMapping } from '@prisma/client';
import { defaultMapping, spellingByKey, unitsFromTally } from '../domain/mapping';
import { numberingOf, TypeSeries } from '../domain/reconcile';
import { businessToday } from '../../../common/utils/date.util';
import type { Book, MappingData, NameOverride, TallyMode, TallySpelling, VoucherNumbering } from '../domain/types';
import { OwnerReaderService } from '../sources/owner-reader.service';

type Db = Prisma.TransactionClient;

/** Names read in one statement. */
const NAMES_PAGE = 1000;

/** Tally's master list, once the connector has uploaded it: empty sets mean "not known yet", and nothing is checked against them. */
export interface KnownNames {
  ledgers: Set<string>;
  items: Set<string>;
  units: Set<string>;
}

/** Tally's spelling of each known name, whatever its capitals and extra spaces (Book.spelling). */
export const spellingOf = (known: Pick<KnownNames, 'ledgers' | 'items'>): TallySpelling => ({ ledgers: spellingByKey(known.ledgers), items: spellingByKey(known.items) });

/**
 * The company's mapping (voucher types, ledgers, tender banks, units…), its name overrides and Tally's master list, and the
 * book a builder works on. The mapping row is made from the demo's defaults (section 3.17 names) the first time it is needed.
 */
@Injectable()
export class MappingService {
  /** S2-7: a ledger alteration with no default credit period clears the one Tally holds (Book.clearCreditPeriod). */
  private readonly clearCreditPeriod: boolean;

  constructor(private readonly owners: OwnerReaderService, @Optional() config?: ConfigService) {
    this.clearCreditPeriod = (config?.get<string>('TALLY_CLEAR_CREDIT_PERIOD') ?? 'true') !== 'false';
  }

  async ensure(db: Db, companyId: string): Promise<TallyMapping> {
    const found = await db.tallyMapping.findUnique({ where: { companyId } });
    if (found) return found;
    const d = defaultMapping(companyId);
    await db.tallyMapping.createMany({
      data: [{
        companyId, tallyCompany: d.tallyCompany, voucherTypes: d.voucherTypes, ledgers: d.ledgers, tenderBanks: d.tenderBanks, batch: d.batch, godown: d.godown,
        wmPrefix: d.wmPrefix, wmStockGroup: d.wmStockGroup, priceUdf: d.priceUdf, debtorsGroup: d.debtorsGroup, creditorsGroup: d.creditorsGroup,
        units: d.units as unknown as Prisma.InputJsonValue, backupWindows: d.backupWindows, sendSalesCancel: d.sendSalesCancel,
      }],
      skipDuplicates: true,
    });
    return (await db.tallyMapping.findUnique({ where: { companyId } }))!;
  }

  toData(row: TallyMapping): MappingData {
    const d = defaultMapping(row.companyId);
    const obj = <T>(v: unknown, fallback: T): T => (v && typeof v === 'object' ? { ...fallback, ...(v as object) } : fallback);
    const arr = <T>(v: unknown, fallback: T[]): T[] => (Array.isArray(v) ? (v as T[]) : fallback);
    return {
      tallyCompany: row.tallyCompany,
      voucherTypes: obj(row.voucherTypes, d.voucherTypes),
      ledgers: obj(row.ledgers, d.ledgers),
      tenderBanks: obj(row.tenderBanks, d.tenderBanks),
      batch: row.batch,
      godown: row.godown,
      wmPrefix: row.wmPrefix,
      wmStockGroup: row.wmStockGroup,
      priceUdf: obj(row.priceUdf, d.priceUdf),
      debtorsGroup: row.debtorsGroup,
      creditorsGroup: row.creditorsGroup,
      units: arr(row.units, d.units),
      backupWindows: arr(row.backupWindows, d.backupWindows),
      sendSalesCancel: row.sendSalesCancel,
      typeCheck: row.typeCheck,
    };
  }

  /** Every name override of a company, NAMES_PAGE a statement on its unique key. One per master a person or this service named. */
  async overrides(db: Db, companyId: string): Promise<NameOverride[]> {
    const out: NameOverride[] = [];
    let after: NameOverride | null = null;
    for (;;) {
      const page: NameOverride[] = await db.tallyNameOverride.findMany({
        where: { companyId, ...(after ? { subjectKind: { gte: after.subjectKind }, OR: [{ subjectKind: { gt: after.subjectKind } }, { subjectKind: after.subjectKind, subjectId: { gt: after.subjectId } }] } : {}) },
        orderBy: [{ companyId: 'asc' }, { subjectKind: 'asc' }, { subjectId: 'asc' }],
        take: NAMES_PAGE,
        select: { subjectKind: true, subjectId: true, tallyName: true },
      });
      out.push(...page);
      if (page.length < NAMES_PAGE) return out;
      after = page[page.length - 1];
    }
  }

  /**
   * Tally's ledger, item and unit names, NAMES_PAGE a statement on the primary key: names only, as many as there are masters. Only
   * once a whole list has been stored in this mode (its MASTERS cursor holds the rows it read: tally_pull_cursors' unique key, the
   * company and mode its prefix): until then the names held are only those a read-back, a read by change number or the setup's check
   * added (0.2.0 step 5-5), and a name missing from them says nothing, so nothing is checked (0.2.0 step 7-1: before this, a
   * pairing in office hours, its whole list not yet read, sent every voucher naming an older ledger to a person).
   */
  async known(db: Db, companyId: string, mode: TallyConnection['mode']): Promise<KnownNames> {
    const whole = await db.tallyPullCursor.findFirst({ where: { companyId, mode, stream: 'MASTERS', tile: '', rows: { gt: 0 } }, select: { id: true } });
    if (!whole) return { ledgers: new Set(), items: new Set(), units: new Set() };
    const read = async (type: 'LEDGER' | 'STOCKITEM' | 'UNIT') => {
      const names = new Set<string>();
      let after = '';
      for (;;) {
        const page = await db.tallyMasterName.findMany({ where: { companyId, type, name: { gt: after } }, orderBy: [{ companyId: 'asc' }, { type: 'asc' }, { name: 'asc' }], take: NAMES_PAGE, select: { name: true } });
        for (const r of page) names.add(r.name);
        if (page.length < NAMES_PAGE) return names;
        after = page[page.length - 1].name;
      }
    };
    return { ledgers: await read('LEDGER'), items: await read('STOCKITEM'), units: await read('UNIT') };
  }

  /**
   * After Tally's master list is stored: every unit it holds becomes an auto entry of the mapping's units (with its decimals),
   * a person's entries kept. Each ERP unit then goes in the Tally unit of the same name, ignoring case (resolveUnit). Returns
   * how many units Tally holds; 0 leaves the list as it was.
   */
  async applyTallyUnits(db: Db, companyId: string): Promise<number> {
    const rows = await db.tallyMasterName.findMany({ where: { companyId, type: 'UNIT' }, select: { name: true, decimals: true }, orderBy: { name: 'asc' }, take: 500 });
    if (!rows.length) return 0;
    const row = await this.ensure(db, companyId);
    await db.tallyMapping.update({ where: { companyId }, data: { units: unitsFromTally(this.toData(row).units, rows) as unknown as Prisma.InputJsonValue } });
    return rows.length;
  }

  /** A book for one company and mode: the owners' base data (one read each), the mapping and the overrides. */
  async book(db: Db, conn: Pick<TallyConnection, 'companyId' | 'mode'>, now = new Date()): Promise<Book> {
    const [row, overrides, base, numbering] = await Promise.all([this.ensure(db, conn.companyId), this.overrides(db, conn.companyId), this.owners.loadBase(conn.companyId), this.numbering(db, conn.companyId)]);
    return {
      companyId: conn.companyId,
      mode: conn.mode as TallyMode,
      mapping: this.toData(row),
      settings: base.settings,
      overrides,
      customers: new Map(),
      suppliers: new Map(),
      items: new Map(),
      godowns: base.godowns,
      banks: base.banks,
      heads: base.heads,
      priceLevels: base.priceLevels,
      today: businessToday(undefined, now),
      clearCreditPeriod: this.clearCreditPeriod,
      numbering,
    };
  }

  /**
   * Who numbers each of the company's voucher types, from Tally's voucher types as last read (tally_voucher_types, a few tens of rows
   * by its primary key): TALLY or ERP by lower-case name (0.2.0 step 3, open item 1). Empty before the first read: every type then
   * counts as Tally's.
   */
  async numbering(db: Db, companyId: string): Promise<Map<string, VoucherNumbering>> {
    const rows = await db.tallyVoucherType.findMany({ where: { companyId }, orderBy: { nameKey: 'asc' }, take: 500, select: { nameKey: true, series: true } });
    return new Map(rows.map((r) => [r.nameKey, numberingOf({ series: (Array.isArray(r.series) ? r.series : []) as unknown as TypeSeries[] })]));
  }
}
