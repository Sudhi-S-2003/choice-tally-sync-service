import { ConflictException, Injectable, NotFoundException } from '@nestjs/common';
import { Prisma, TallyConnection } from '@prisma/client';
import { ERROR_CODES } from '../../../common/constants/business.constants';
import { RequestUser } from '../../../common/decorators/current-user.decorator';
import { isUuid, NIL_UUID } from '../../../common/utils/uuidv7.util';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { TALLY_AUDIT, TallyAuditService } from '../audit/tally-audit.service';
import { ConnectionsService } from '../connections/connections.service';
import { Names } from '../domain/mapping';
import { isDone, PERSON_STATES, refOf } from '../domain/rules';
import type { CustomerRow, SupplierRow, TallyJobState } from '../domain/types';
import { namesNowInTally } from '../mapping/renamed-in-tally';
import { tallySpelling } from '../mapping/tally-spelling';
import { withCompanyLock } from '../queue/company-lock';
import { QueueContext, QueueService } from '../queue/queue.service';
import { OwnerReaderService, PAGE } from '../sources/owner-reader.service';
import type { MissingLedgersQueryDto } from './dto/console.dto';

type Db = Prisma.TransactionClient;
export type PartyKind = 'CUSTOMER' | 'SUPPLIER';

const JOB_KIND = { CUSTOMER: 'LEDGER_CUSTOMER', SUPPLIER: 'LEDGER_SUPPLIER' } as const;
/** The parties one request looks through (PAGE each): a book has a few thousand, and a longer one goes on with the cursor. */
const PAGES = 40;

interface Party {
  id: string;
  name: string;
  code: string | null;
  /** The ledger its bills would name. */
  ledger: string;
}

/**
 * The customers and suppliers whose bills would stop in Tally because it has no such ledger (0.3.0 part E, T5). A party that was in the
 * ERP before the pairing is taken to be in Tally already, so no ledger is ever sent for it: when its name is spelt another way there, its
 * first bill waits for a person (NO_TALLY_NAME). Here they are seen before that bill, each with the two ways to settle it: the name Tally
 * holds, or the ledger made in Tally. Read by keyset from the owner's view and compared with Tally's ledger list as last read, so nothing
 * is asked of Tally.
 */
@Injectable()
export class MissingLedgersService {
  constructor(
    private readonly prisma: PrismaService,
    private readonly connections: ConnectionsService,
    private readonly queue: QueueService,
    private readonly owners: OwnerReaderService,
    private readonly audit: TallyAuditService,
  ) {}

  /** GET /tally/missing-ledgers: a page in the order of the parties' ids. `read` is false until Tally's whole ledger list has been read. */
  async list(companyId: string, q: MissingLedgersQueryDto, now = new Date()) {
    const limit = q.limit ?? 25;
    const kind = q.kind ?? 'CUSTOMER';
    const conn = await this.connections.active(companyId);
    const ctx = conn && (await this.queue.context(this.prisma, conn, now, { stamp: true }));
    if (!ctx?.known.ledgers.size) return { read: false, items: [], pagination: { limit, totalItems: null }, nextCursor: null };
    const names = new Names(ctx.book);
    const found: (Party & { madeBefore: boolean; nowInTally: string | null })[] = [];
    let after = q.cursor && isUuid(q.cursor) ? q.cursor : NIL_UUID;
    let more = true;
    for (let i = 0; i < PAGES && more && found.length <= limit; i++) {
      const rows = await this.owners.mastersPage(JOB_KIND[kind], companyId, after);
      more = rows.length === PAGE;
      const missing = rows.map((r) => partyOf(kind, r, names)).filter((p): p is Party => !!p && !ctx.known.ledgers.has(p.ledger));
      found.push(...(await this.notComing(ctx, kind, missing)));
      if (rows.length) after = partyId(kind, rows[rows.length - 1]);
    }
    const items = found.slice(0, limit);
    const nextCursor = found.length > limit ? items[items.length - 1].id : more ? after : null;
    return { read: true, items: items.map((p) => ({ kind, ...p })), pagination: { limit, totalItems: null }, nextCursor };
  }

  /** POST /tally/missing-ledgers/:kind/:id/name: Tally calls it something else. The name must be one of Tally's ledgers. */
  async useName(companyId: string, user: RequestUser, kind: PartyKind, id: string, rawName: string, now = new Date()) {
    const { conn, party } = await this.party(companyId, kind, id, now);
    await this.settle(conn, kind, party, now, async (db) => {
      const name = (await tallySpelling(db, companyId, 'LEDGER', [rawName.trim()])).get(rawName.trim());
      if (!name) throw new ConflictException({ error: ERROR_CODES.NOT_IN_TALLY, message: `Tally has no ledger named "${rawName.trim()}".` });
      const key = { companyId, subjectKind: kind, subjectId: id };
      await db.tallyNameOverride.upsert({ where: { companyId_subjectKind_subjectId: key }, create: { ...key, tallyName: name, source: 'FIXED', createdBy: user.id }, update: { tallyName: name, source: 'FIXED', createdBy: user.id } });
      await this.audit.log(db, companyId, user, TALLY_AUDIT.MAPPING_FIXED, `${party.name} → ${name}: the ledger Tally holds.`, { kind, subjectId: id });
    });
    return { settled: true };
  }

  /**
   * POST /tally/missing-ledgers/:kind/:id/make: the ledger is sent to Tally, as a new party's is. Never for one the ERP already sent: a
   * ledger gone since was renamed or deleted in Tally by a person, whose answer it needs.
   */
  async make(companyId: string, user: RequestUser, kind: PartyKind, id: string, now = new Date()) {
    const { conn, ctx, party, row } = await this.party(companyId, kind, id, now);
    const src = this.owners.toSource(JOB_KIND[kind], row);
    const docs = await this.owners.loadDocs(ctx.book, JOB_KIND[kind], [row]);
    const ref = refOf(companyId, JOB_KIND[kind], id);
    await this.settle(conn, kind, party, now, async (db) => {
      await this.queue.refreshContext(db, ctx);
      await this.queue.loadLatest(db, ctx, [ref]);
      if (ctx.latest.has(ref)) throw new ConflictException({ error: ERROR_CODES.LEDGER_SENT_BEFORE, message: `The ledger of ${party.name} was sent to Tally before. Use the name Tally holds now, or make the ledger in Tally.` });
      const job = await this.queue.createFor(db, ctx, src, 'CREATE', docs.get(id) ?? null);
      if (job) await this.queue.refreshAfter(db, conn, ctx.book.mapping, job, now);
      await this.audit.log(db, companyId, user, TALLY_AUDIT.MAPPING_FIXED, `${party.name}: the ledger is sent to Tally, which had none.`, { kind, subjectId: id });
    });
    return { settled: true };
  }


  /** The party asked for, still missing in Tally as last read. */
  private async party(companyId: string, kind: PartyKind, id: string, now: Date) {
    const conn = await this.connections.active(companyId);
    if (!conn) throw new NotFoundException({ error: ERROR_CODES.CONNECTION_NOT_FOUND, message: 'No connection is paired for this company.' });
    const ctx = await this.queue.context(this.prisma, conn, now, { stamp: true });
    if (!ctx.known.ledgers.size) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'Tally’s ledger list is not read yet: try again when it is.' });
    const [row] = await this.owners.headersByIds(JOB_KIND[kind], companyId, [id]);
    const party = row ? partyOf(kind, row, new Names(ctx.book)) : null;
    if (!party) throw new NotFoundException({ error: ERROR_CODES.PARTY_NOT_FOUND, message: `${kind === 'CUSTOMER' ? 'Customer' : 'Supplier'} not found.` });
    if (ctx.known.ledgers.has(party.ledger)) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: `Tally has the ledger "${party.ledger}" now: nothing to do.` });
    return { conn, ctx, party, row };
  }

  /** The step under the company's lock, then the bills that stopped on this party are built again. */
  private async settle(conn: TallyConnection, kind: PartyKind, party: Party, now: Date, step: (db: Db) => Promise<void>) {
    const res = await withCompanyLock(this.prisma, conn.companyId, async (db) => {
      await step(db);
      await this.queue.buildAgain(db, conn, { state: { in: PERSON_STATES }, errorCode: 'NO_TALLY_NAME', AND: [{ problem: { path: ['kind'], equals: kind } }, { problem: { path: ['id'], equals: party.id } }] }, { outcome: 'PERSON', text: `The Tally ledger of ${party.name} was settled by a person.` }, now);
    }, { wait: true, timeoutMs: 60_000, refuseWhenBusy: true });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The queue is busy: try again in a moment.' });
    await this.queue.buildWaiting(this.prisma, conn, now);
  }

  /** Without those whose ledger is on its way (or waits with a person already): one the ERP sent before comes with the name it has now. */
  private async notComing(ctx: QueueContext, kind: PartyKind, parties: Party[]) {
    const ref = (p: Party) => refOf(ctx.conn.companyId, JOB_KIND[kind], p.id);
    const latest = await this.queue.readLatest(this.prisma, ctx.conn, parties.map(ref));
    const left = parties.filter((p) => !latest.has(ref(p)) || isDone(latest.get(ref(p))!.state as TallyJobState));
    const now = await namesNowInTally(this.prisma, ctx.conn, left.map(ref));
    return left.map((p) => ({ ...p, madeBefore: latest.has(ref(p)), nowInTally: now.get(ref(p)) ?? null }));
  }
}

const partyId = (kind: PartyKind, row: CustomerRow & SupplierRow): string => (kind === 'CUSTOMER' ? row.customer_id : row.supplier_id);

function partyOf(kind: PartyKind, row: CustomerRow & SupplierRow, names: Names): Party | null {
  const ledger = kind === 'CUSTOMER' ? names.customer(row) : names.supplier(row);
  return ledger ? { id: partyId(kind, row), name: row.name, code: row.code, ledger } : null;
}
