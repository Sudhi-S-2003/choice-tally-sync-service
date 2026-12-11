import { ConflictException, Injectable, NotFoundException } from '@nestjs/common';
import { Prisma, TallyNameOverride } from '@prisma/client';
import { ERROR_CODES } from '../../../common/constants/business.constants';
import { nextBatch } from '../../../common/dto/bounded-list';
import { cursorPage, decodeCursor } from '../../../common/dto/cursor';
import { conditions, searchList } from '../../../common/dto/search-list';
import { RequestUser } from '../../../common/decorators/current-user.decorator';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { TALLY_AUDIT, TallyAuditService } from '../audit/tally-audit.service';
import { ConnectionsService } from '../connections/connections.service';
import { maskBank } from '../domain/mapping';
import { refOf } from '../domain/rules';
import type { TallyJobKind } from '../domain/types';
import { namesNowInTally } from '../mapping/renamed-in-tally';
import { tallySpelling } from '../mapping/tally-spelling';
import { withCompanyLock } from '../queue/company-lock';
import { QueueService } from '../queue/queue.service';
import { NameFixesListQueryDto } from './dto/console.dto';

type Db = Prisma.TransactionClient;

/** Which Tally list a fix's name must be in, when that list is known. */
const LIST_OF: Record<string, 'LEDGER' | 'STOCKITEM'> = {
  CUSTOMER: 'LEDGER', SUPPLIER: 'LEDGER', BANK: 'LEDGER', HEAD: 'LEDGER', LEDGER_SETTING: 'LEDGER', LEDGER_NAME: 'LEDGER', ITEM: 'STOCKITEM', WM_ITEM: 'STOCKITEM', ITEM_NAME: 'STOCKITEM',
};

/** The master job that links each of these to its ledger or item in Tally by its Tally id. */
const MASTER_OF: Record<string, TallyJobKind> = { CUSTOMER: 'LEDGER_CUSTOMER', SUPPLIER: 'LEDGER_SUPPLIER', ITEM: 'STOCK_ITEM', WM_ITEM: 'WM_ITEM' };

/**
 * The names a person gave for Tally, and the ones this service noted when it made a master (P6 M12). Listed, changed and removed
 * by tally:manage; every change is audited. A removed fix lets the next round resolve the name again, or raise the job again.
 */
@Injectable()
export class NameFixesService {
  constructor(
    private readonly prisma: PrismaService,
    private readonly connections: ConnectionsService,
    private readonly queue: QueueService,
    private readonly audit: TallyAuditService,
  ) {}

  /** GET /tally/name-fixes: newest first on (companyId, createdAt, id), filtered by kind and by whether it is automatic. */
  async list(companyId: string, q: NameFixesListQueryDto) {
    const limit = q.limit ?? 25;
    const order = 'desc' as const;
    // Words of a name or of what it names: the search of search-list.ts (0.2.0 step 5-17, LISTS-AND-QUERIES Q18 to Q21), the first
    // rows of the list, else the two trigram indexes, never a walk of every fix the book has
    if (q.search) {
      const skip = 0; // a cursor list: never a numbered page (bounded-reads.ts refuses paging by offset)
      const { rows, nextCursor } = await searchList<TallyNameOverride>(
        this.prisma,
        { page: 1, skip, limit, cursor: q.cursor },
        { sortBy: 'createdAt', sortOrder: order, sortType: 'instant', table: 'tally_name_overrides', columns: ['tallyName', 'subjectId'], filters: ['companyId', 'subjectKind', 'source', 'createdAt'] },
        q.search,
        conditions([
          Prisma.sql`t."companyId" = ${companyId}`,
          !!q.kind?.length && Prisma.sql`t."subjectKind" = ANY(${q.kind}::text[])`,
          q.automatic !== undefined && (q.automatic ? Prisma.sql`t.source = 'CREATED'` : Prisma.sql`t.source <> 'CREATED'`),
        ]),
        [],
        (ids) => this.prisma.tallyNameOverride.findMany({ where: { id: { in: ids } }, take: ids.length }),
      );
      return { items: await this.views(companyId, rows), pagination: { limit, totalItems: null as number | null }, nextCursor };
    }
    const where: Prisma.TallyNameOverrideWhereInput = {
      companyId,
      ...(q.kind?.length ? { subjectKind: { in: q.kind } } : {}),
      ...(q.automatic !== undefined ? { source: q.automatic ? 'CREATED' : { not: 'CREATED' } } : {}),
    };
    const position = q.cursor ? decodeCursor(q.cursor, 'createdAt', order) : null;
    // The exact ranges of bounded-list.ts after the cursor, each on (companyId, createdAt desc, id desc)
    const rows = await nextBatch({ sortBy: 'createdAt', sortOrder: order, date: true }, where, position ? ({ id: position.id, createdAt: position.value } as unknown as TallyNameOverride) : null, limit + 1, (args) =>
      this.prisma.tallyNameOverride.findMany({ ...(args as Prisma.TallyNameOverrideFindManyArgs) }),
    );
    const page = cursorPage(rows, limit, 'createdAt', order, (r) => r.createdAt.toISOString());
    return { ...page, items: await this.views(companyId, page.items) };
  }

  /**
   * A page of fixes, each with the name Tally holds now when its ledger or item was renamed there (16 Dec 2026, round trip point 9): the
   * fix's name is gone from Tally's list, and the Tally id it is linked by has another. Three reads by key for the page, the last only when
   * one was renamed.
   */
  private async views(companyId: string, rows: TallyNameOverride[]) {
    const linked = rows.filter((o) => MASTER_OF[o.subjectKind]);
    const conn = linked.length ? await this.connections.active(companyId) : null;
    if (!conn) return rows.map((o) => nameFixView(o));
    const ref = (o: TallyNameOverride) => refOf(companyId, MASTER_OF[o.subjectKind], o.subjectId);
    const now = await namesNowInTally(this.prisma, conn, linked.map(ref));
    const other = linked.filter((o) => now.has(ref(o)) && now.get(ref(o)) !== o.tallyName);
    const gone = new Set(other.map((o) => o.id));
    for (const type of ['LEDGER', 'STOCKITEM'] as const) {
      const of = other.filter((o) => LIST_OF[o.subjectKind] === type);
      // A name Tally still holds is a person's choice of another ledger, not a rename
      const held = await tallySpelling(this.prisma, companyId, type, of.map((o) => o.tallyName));
      for (const o of of) if (held.has(o.tallyName)) gone.delete(o.id);
    }
    return rows.map((o) => nameFixView(o, gone.has(o.id) ? now.get(ref(o))! : null));
  }

  private async find(db: Db | PrismaService, companyId: string, id: string): Promise<TallyNameOverride> {
    const o = await db.tallyNameOverride.findFirst({ where: { id, companyId } });
    if (!o) throw new NotFoundException({ error: ERROR_CODES.NAME_FIX_NOT_FOUND, message: `Name fix ${id} not found.` });
    return o;
  }

  private async locked<T>(companyId: string, fn: (db: Db) => Promise<T>): Promise<T> {
    const res = await withCompanyLock(this.prisma, companyId, fn, { wait: true, timeoutMs: 60_000, refuseWhenBusy: true });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The queue is busy: try again in a moment.' });
    return res.value;
  }

  /** PUT /tally/name-fixes/:id: another name. One Tally does not hold is refused once its list is known. */
  async change(companyId: string, user: RequestUser, id: string, rawName: string, now = new Date()) {
    let name = rawName.trim();
    const res = await this.locked(companyId, async (db) => {
      const o = await this.find(db, companyId, id);
      const type = LIST_OF[o.subjectKind];
      if (type && (await db.tallyMasterName.findFirst({ where: { companyId, type }, select: { name: true } }))) {
        const held = (await tallySpelling(db, companyId, type, [name])).get(name);
        if (!held) throw new ConflictException({ error: ERROR_CODES.NOT_IN_TALLY, message: `Tally has no "${name}".` });
        name = held;
      }
      const updated = await db.tallyNameOverride.update({ where: { id: o.id }, data: { tallyName: name, source: 'FIXED', createdBy: user.id } });
      await this.frozenAgain(db, companyId, o.tallyName, `A person changed the name from "${o.tallyName}": this job is checked again.`, now);
      const shown = (n: string) => (o.subjectKind === 'BANK' ? maskBank(n) : n);
      await this.audit.log(db, companyId, user, TALLY_AUDIT.MAPPING_FIXED, `Name fix changed: ${shown(o.tallyName)} → ${shown(name)}.`, { nameFixId: o.id, kind: o.subjectKind });
      return nameFixView(updated);
    });
    await this.buildNow(companyId, now);
    return res;
  }

  /** DELETE /tally/name-fixes/:id: the next round resolves the name again, or raises the job again. */
  async remove(companyId: string, user: RequestUser, id: string, now = new Date()) {
    const res = await this.locked(companyId, async (db) => {
      const o = await this.find(db, companyId, id);
      await db.tallyNameOverride.deleteMany({ where: { id: o.id } });
      await this.frozenAgain(db, companyId, o.tallyName, `A person removed the name fix "${o.tallyName}": this job is checked again.`, now);
      await this.audit.log(db, companyId, user, TALLY_AUDIT.MAPPING_FIXED, `Name fix removed: ${o.subjectKind === 'BANK' ? maskBank(o.tallyName) : o.tallyName}.`, { nameFixId: o.id, kind: o.subjectKind });
      return { id: o.id, removed: true };
    });
    await this.buildNow(companyId, now);
    return res;
  }

  /** Waiting jobs that froze the old name are marked to be built again with the names as they are now. Never one Tally may hold. */
  private async frozenAgain(db: Db, companyId: string, oldName: string, text: string, now: Date) {
    const conn = await this.connections.active(companyId, db);
    if (conn) await this.queue.rebuildFrozenName(db, conn, oldName, text, now);
  }

  /** The marked ones, built now, with the owners read before the lock; one that cannot be read leaves them to the scan. */
  private async buildNow(companyId: string, now: Date) {
    const conn = await this.connections.active(companyId);
    if (conn) await this.queue.buildWaiting(this.prisma, conn, now);
  }
}

/** A name fix as the console shows it. A bank's name is masked: it can hold an account number. */
export function nameFixView(o: TallyNameOverride, nowInTally: string | null = null) {
  const name = o.subjectKind === 'BANK' ? maskBank(o.tallyName) : o.tallyName;
  return {
    id: o.id,
    companyId: o.companyId,
    subjectKind: o.subjectKind,
    subjectId: o.subjectId,
    label: o.subjectKind === 'BANK' ? name : `${o.subjectKind} ${o.subjectId}`,
    tallyName: name,
    // The name Tally holds now, when it was renamed there; null when it has this one
    nowInTally,
    source: o.source,
    automatic: o.source === 'CREATED',
    jobId: o.jobId,
    createdBy: o.createdBy,
    createdAt: o.createdAt.toISOString(),
    updatedAt: o.updatedAt.toISOString(),
  };
}
