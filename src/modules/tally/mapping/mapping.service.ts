import { Injectable } from '@nestjs/common';
import { Prisma, TallyConnection, TallyMapping } from '@prisma/client';
import { defaultMapping, unitsFromTally } from '../domain/mapping';
import { istDate } from '../domain/rules';
import type { Book, MappingData, NameOverride, TallyMode } from '../domain/types';
import { OwnerReaderService } from '../sources/owner-reader.service';

type Db = Prisma.TransactionClient;

/** Tally's master list, once the agent has uploaded it: empty sets mean "not known yet", and nothing is checked against them. */
export interface KnownNames {
  ledgers: Set<string>;
  items: Set<string>;
  units: Set<string>;
}

/**
 * The company's mapping (voucher types, ledgers, tender banks, units…), its name overrides and Tally's master list, and the
 * book a builder works on. The mapping row is made from the demo's defaults (section 3.17 names) the first time it is needed.
 */
@Injectable()
export class MappingService {
  constructor(private readonly owners: OwnerReaderService) {}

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
    };
  }

  async overrides(db: Db, companyId: string): Promise<NameOverride[]> {
    return db.tallyNameOverride.findMany({ where: { companyId }, select: { subjectKind: true, subjectId: true, tallyName: true } });
  }

  async known(db: Db, companyId: string): Promise<KnownNames> {
    const rows = await db.tallyMasterName.findMany({ where: { companyId }, select: { type: true, name: true } });
    const pick = (t: string) => new Set(rows.filter((r) => r.type === t).map((r) => r.name));
    return { ledgers: pick('LEDGER'), items: pick('STOCKITEM'), units: pick('UNIT') };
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
    const [row, overrides, base] = await Promise.all([this.ensure(db, conn.companyId), this.overrides(db, conn.companyId), this.owners.loadBase(conn.companyId)]);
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
      today: istDate(now),
    };
  }
}
