import { ConflictException, Injectable, NotFoundException } from '@nestjs/common';
import { Prisma, TallyNameOverride } from '@prisma/client';
import { ERROR_CODES } from '../../../common/constants/business.constants';
import { cursorPage, decodeCursor, keysetWhere, orderByKeyset } from '../../../common/dto/cursor';
import { escapeLike } from '../../../common/dto/list-query';
import { RequestUser } from '../../../common/decorators/current-user.decorator';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { TALLY_AUDIT, TallyAuditService } from '../audit/tally-audit.service';
import { ConnectionsService } from '../connections/connections.service';
import { maskBank } from '../domain/mapping';
import { withCompanyLock } from '../queue/company-lock';
import { QueueService } from '../queue/queue.service';
import { NameFixesListQueryDto } from './dto/console.dto';

type Db = Prisma.TransactionClient;

/** Which Tally list a fix's name must be in, when that list is known. */
const LIST_OF: Record<string, 'LEDGER' | 'STOCKITEM'> = {
  CUSTOMER: 'LEDGER', SUPPLIER: 'LEDGER', BANK: 'LEDGER', HEAD: 'LEDGER', LEDGER_SETTING: 'LEDGER', LEDGER_NAME: 'LEDGER', ITEM: 'STOCKITEM', WM_ITEM: 'STOCKITEM', ITEM_NAME: 'STOCKITEM',
};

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
    const term = q.search ? escapeLike(q.search) : null;
    const where: Prisma.TallyNameOverrideWhereInput = {
      companyId,
      ...(q.kind?.length ? { subjectKind: { in: q.kind } } : {}),
      ...(q.automatic !== undefined ? { source: q.automatic ? 'CREATED' : { not: 'CREATED' } } : {}),
      ...(term ? { OR: [{ tallyName: { contains: term, mode: 'insensitive' } }, { subjectId: { contains: term, mode: 'insensitive' } }] } : {}),
    };
    const position = q.cursor ? decodeCursor(q.cursor, 'createdAt', order) : null;
    const rows = await this.prisma.tallyNameOverride.findMany({
      where: position ? { AND: [where, keysetWhere('createdAt', position, order, (v) => new Date(String(v))) as Prisma.TallyNameOverrideWhereInput] } : where,
      orderBy: orderByKeyset('createdAt', order) as unknown as Prisma.TallyNameOverrideOrderByWithRelationInput[],
      take: limit + 1,
    });
    const page = cursorPage(rows, limit, 'createdAt', order, (r) => r.createdAt.toISOString());
    return { ...page, items: page.items.map(nameFixView) };
  }

  private async find(db: Db | PrismaService, companyId: string, id: string): Promise<TallyNameOverride> {
    const o = await db.tallyNameOverride.findFirst({ where: { id, companyId } });
    if (!o) throw new NotFoundException({ error: ERROR_CODES.NAME_FIX_NOT_FOUND, message: `Name fix ${id} not found.` });
    return o;
  }

  private async locked<T>(companyId: string, fn: (db: Db) => Promise<T>): Promise<T> {
    const res = await withCompanyLock(this.prisma, companyId, fn, { wait: true, timeoutMs: 60_000 });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The queue is busy: try again in a moment.' });
    return res.value;
  }

  /** PUT /tally/name-fixes/:id: another name. One Tally does not hold is refused once its list is known. */
  async change(companyId: string, user: RequestUser, id: string, rawName: string, now = new Date()) {
    const name = rawName.trim();
    const res = await this.locked(companyId, async (db) => {
      const o = await this.find(db, companyId, id);
      const type = LIST_OF[o.subjectKind];
      if (type && (await db.tallyMasterName.findFirst({ where: { companyId, type }, select: { name: true } }))) {
        const hit = await db.tallyMasterName.findUnique({ where: { companyId_type_name: { companyId, type, name } } });
        if (!hit) throw new ConflictException({ error: ERROR_CODES.NOT_IN_TALLY, message: `Tally has no "${name}".` });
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
export function nameFixView(o: TallyNameOverride) {
  const name = o.subjectKind === 'BANK' ? maskBank(o.tallyName) : o.tallyName;
  return {
    id: o.id,
    companyId: o.companyId,
    subjectKind: o.subjectKind,
    subjectId: o.subjectId,
    label: o.subjectKind === 'BANK' ? name : `${o.subjectKind} ${o.subjectId}`,
    tallyName: name,
    source: o.source,
    automatic: o.source === 'CREATED',
    jobId: o.jobId,
    createdBy: o.createdBy,
    createdAt: o.createdAt.toISOString(),
    updatedAt: o.updatedAt.toISOString(),
  };
}
