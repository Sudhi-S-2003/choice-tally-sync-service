import { BadRequestException, ConflictException, Injectable, Logger, NotFoundException, UnprocessableEntityException } from '@nestjs/common';
import { Prisma, TallyConnection, TallyLedgerBalance, TallyReadRequest } from '@prisma/client';
import { ERROR_CODES } from '../../../common/constants/business.constants';
import { RequestUser } from '../../../common/decorators/current-user.decorator';
import { decodeCursor, encodeCursor } from '../../../common/dto/cursor';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { TALLY_AUDIT, TallyAuditService } from '../audit/tally-audit.service';
import { ConnectionsService } from '../connections/connections.service';
import { fmtAt } from '../console/presenters';
import { round2 } from '../domain/calc';
import { Names } from '../domain/mapping';
import type { LedgerBalanceEntry } from '../domain/reconcile';
import type { CustomerRow, SupplierRow } from '../domain/types';
import { MappingService, spellingOf } from '../mapping/mapping.service';
import { hasKind, PullRequestsService } from '../pull/requests.service';
import { withCompanyLock } from '../queue/company-lock';
import { OwnerReaderService, PAGE } from '../sources/owner-reader.service';

type Db = Prisma.TransactionClient;

/** The read kind, and the reasons of its reads: a person's, and the weekly outstanding check's. */
export const LEDGER_BALANCE_KIND = 'EXPORT_LEDGER_BALANCE';
export const BALANCE_ASKED = 'BALANCE';
export const BALANCE_WEEK = 'BALANCE_WEEK';
/** The weekly outstanding check goes this often, off hours. */
export const WEEK_MS = 7 * 24 * 60 * 60 * 1000;
/** Ledgers asked in one chunk of the weekly check: about 25 ms each on the client's books (TALLY-DATA-CHECK 6k), so well under a second. */
export const BALANCE_CHUNK = 20;
/** Rows written in one statement when the week is set going. */
const MARK_PAGE = 500;
/** More than a paisa apart: they differ. */
const PAISA = 0.01;
const NIL_UUID = '00000000-0000-0000-0000-000000000000';

/**
 * One ledger's balance as Tally holds it (0.2.0 step 5-5, TALLY-LINK-FIXES section 1): read one ledger at a time with the connector's light
 * template EXPORT_LEDGER_BALANCE (24 to 26 ms on the client's books), never an all-ledger or stock-summary report. A person asks for one
 * (tally:manage, audited); the weekly outstanding check asks for every customer's and supplier's ledger, off hours only, BALANCE_CHUNK at a
 * time and the next chunk only once the last is answered. Each answer is kept in tally_ledger_balances beside the app's own balance of
 * that customer or supplier, in Tally's sign (debit negative), and whether they differ.
 */
@Injectable()
export class LedgerBalancesService {
  private readonly logger = new Logger(LedgerBalancesService.name);

  constructor(
    private readonly prisma: PrismaService,
    private readonly connections: ConnectionsService,
    private readonly requests: PullRequestsService,
    private readonly owners: OwnerReaderService,
    private readonly mapping: MappingService,
    private readonly audit: TallyAuditService,
  ) {}

  // ---------------------------------------------------------------------------
  // A person's ask (POST /tally/ledger-balances) and the list (GET /tally/ledger-balances)
  // ---------------------------------------------------------------------------

  /** One ledger's balance read from Tally. One read waits per ledger at most: asking again while it waits changes nothing. */
  async ask(companyId: string, user: RequestUser, ledger: string, now = new Date()) {
    const name = ledger.trim();
    if (!name || name.length > 200 || name.includes('$$')) throw new BadRequestException({ error: ERROR_CODES.VALIDATION_FAILED, message: 'Name a ledger as Tally holds it (at most 200 characters).' });
    const conn = await this.connections.active(companyId);
    if (!conn) throw new NotFoundException({ error: ERROR_CODES.CONNECTION_NOT_FOUND, message: 'Pair this company with a Tally PC first.' });
    if (!hasKind(conn, LEDGER_BALANCE_KIND)) {
      throw new UnprocessableEntityException({
        error: ERROR_CODES.CONNECTOR_TOO_OLD,
        message: conn.lastHelloAt ? 'The Tally connector on the PC cannot read one ledger’s balance: update it to the version this release needs, then ask again.' : 'The Tally connector has not said hello yet: start it on the Tally PC, then ask again.',
      });
    }
    const res = await withCompanyLock(this.prisma, companyId, async (db) => {
      const fresh = await db.tallyConnection.findUnique({ where: { id: conn.id } });
      if (!fresh || fresh.status !== 'ACTIVE') return null;
      const key = { companyId, mode: fresh.mode, ledger: name };
      await db.tallyLedgerBalance.createMany({ data: [key], skipDuplicates: true });
      const row = (await db.tallyLedgerBalance.findUnique({ where: { companyId_mode_ledger: key } }))!;
      if (await this.waits(db, row)) return { row, asked: false };
      const r = await this.requests.ask(db, fresh, { kind: LEDGER_BALANCE_KIND, params: { name }, reason: BALANCE_ASKED, priority: 'PULL_ONE', inBudget: true });
      const asked = await db.tallyLedgerBalance.update({ where: { companyId_mode_ledger: key }, data: { requestId: r.id, askedAt: now, dueAt: null } });
      await this.audit.log(db, companyId, user, TALLY_AUDIT.CONNECTION_CHANGED, `Asked Tally for the balance of ledger "${name}".`, { connectionId: fresh.id, requestId: r.id });
      return { row: asked, asked: true };
    }, { wait: true, timeoutMs: 30_000, refuseWhenBusy: true });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The queue is busy: try again in a moment.' });
    if (!res.value) throw new NotFoundException({ error: ERROR_CODES.CONNECTION_NOT_FOUND, message: 'Pair this company with a Tally PC first.' });
    return { asked: res.value.asked, balance: await this.view(res.value.row) };
  }

  /**
   * The balances read, by ledger name, keyset pages: the primary key (companyId, mode, ledger), or with `differs` the index (companyId,
   * mode, differs, ledger). A search filters by part of the name.
   */
  async list(companyId: string, q: { cursor?: string; limit?: number; differs?: boolean; search?: string }) {
    const conn = await this.connections.active(companyId);
    const mode = this.connections.modeOf(conn);
    const limit = q.limit ?? 25;
    const after = q.cursor ? String(decodeCursor(q.cursor, 'ledger', 'asc').value ?? '') : null;
    const rows = await this.prisma.tallyLedgerBalance.findMany({
      where: { companyId, mode, ...(q.differs != null ? { differs: q.differs } : {}), ...(after != null ? { ledger: { gt: after } } : {}), ...(q.search ? { AND: [{ ledger: { contains: q.search, mode: 'insensitive' } }] } : {}) },
      orderBy: q.differs != null ? [{ companyId: 'asc' }, { mode: 'asc' }, { differs: 'asc' }, { ledger: 'asc' }] : [{ companyId: 'asc' }, { mode: 'asc' }, { ledger: 'asc' }],
      take: limit + 1,
    });
    const items = rows.slice(0, limit);
    const last = items[items.length - 1];
    const week = conn ? await this.prisma.tallyPullCursor.findUnique({ where: { companyId_mode_epoch_stream_tile: { companyId, mode, epoch: conn.epoch, stream: 'BALANCES', tile: '' } }, select: { lastAt: true } }) : null;
    return {
      items: await Promise.all(items.map((r) => this.view(r))),
      pagination: { limit, totalItems: null as number | null },
      nextCursor: rows.length > limit && last ? encodeCursor({ value: last.ledger, id: last.ledger }, 'ledger', 'asc') : null,
      connectorHasIt: !!conn && hasKind(conn, LEDGER_BALANCE_KIND),
      weekStartedAt: fmtAt(week?.lastAt),
      inOfficeHours: this.requests.inOfficeHours(new Date()),
    };
  }

  private async view(r: TallyLedgerBalance) {
    const read = r.requestId ? await this.prisma.tallyReadRequest.findUnique({ where: { id: r.requestId }, select: { state: true, error: true } }) : null;
    const num = (d: Prisma.Decimal | null) => (d == null ? null : Number(d));
    return {
      ledger: r.ledger, kind: r.kind, subjectId: r.subjectId, found: r.found, parent: r.parent, opening: num(r.opening), closing: num(r.closing), app: num(r.app), differs: r.differs,
      dueAt: fmtAt(r.dueAt), askedAt: fmtAt(r.askedAt), readAt: fmtAt(r.readAt),
      read: read ? { state: read.state, error: read.error } : null,
    };
  }

  /** Its latest read still waits for the connector, or for its answer to be read. */
  private async waits(db: Db, row: Pick<TallyLedgerBalance, 'requestId'>): Promise<boolean> {
    if (!row.requestId) return false;
    const r = await db.tallyReadRequest.findUnique({ where: { id: row.requestId }, select: { state: true, stagedAt: true } });
    return !!r && !r.stagedAt && r.state !== 'FAILED';
  }

  // ---------------------------------------------------------------------------
  // The weekly outstanding check, off hours, in small chunks
  // ---------------------------------------------------------------------------

  /**
   * Off hours, once a week (the BALANCES cursor's lastAt, claimed by a compare-and-set so one pod sets it going): every customer's and
   * supplier's ledger is marked due, page by page from the owners' masters (their (company, id) index), with no lock held while they are
   * read. A sister company's ledger is both sides in Tally, so not compared, as in the nightly check. True when it was set going.
   */
  async markWeek(conn: TallyConnection, now: Date): Promise<boolean> {
    if (!hasKind(conn, LEDGER_BALANCE_KIND) || this.requests.inOfficeHours(now)) return false;
    const cur = await this.prisma.$transaction((db) => this.requests.cursor(db, conn, 'BALANCES'));
    if (cur.lastAt && now.getTime() - cur.lastAt.getTime() < WEEK_MS) return false;
    const claimed = await this.prisma.tallyPullCursor.updateMany({ where: { id: cur.id, lastAt: cur.lastAt }, data: { lastAt: now } });
    if (!claimed.count) return false;
    try {
      const marked = await this.markAll(conn, now);
      this.logger.log(`${conn.companyId}: the weekly outstanding check marked ${marked} ledger(s) to read from Tally, ${BALANCE_CHUNK} at a time off hours`);
      return true;
    } catch (err) {
      // Not set going after all: the next round off hours tries again (what was marked stays due)
      await this.prisma.tallyPullCursor.updateMany({ where: { id: cur.id, lastAt: now }, data: { lastAt: cur.lastAt } });
      throw err;
    }
  }

  /** Every customer's and supplier's ledger marked due under Tally's own spelling of its name, page by page; the number marked. */
  private async markAll(conn: TallyConnection, now: Date): Promise<number> {
    const [row, overrides, known] = await Promise.all([this.mapping.ensure(this.prisma, conn.companyId), this.mapping.overrides(this.prisma, conn.companyId), this.mapping.known(this.prisma, conn.companyId, conn.mode)]);
    const names = new Names({ spelling: spellingOf(known), companyId: conn.companyId, mapping: this.mapping.toData(row), settings: { officeCashLedger: null, mdCashLedger: null, discountLedger: null, freightLedger: null, companyStateCode: null }, overrides });
    let marked = 0;
    for (const kind of ['CUSTOMER', 'SUPPLIER'] as const) {
      const idCol = kind === 'CUSTOMER' ? 'customer_id' : 'supplier_id';
      for (let after = NIL_UUID; ; ) {
        const page = await this.owners.mastersPage(kind === 'CUSTOMER' ? 'LEDGER_CUSTOMER' : 'LEDGER_SUPPLIER', conn.companyId, after);
        const due: { ledger: string; subjectId: string }[] = [];
        for (const m of page as (CustomerRow & SupplierRow)[]) {
          const ledger = m.sister_company ? null : kind === 'CUSTOMER' ? names.customer(m) : names.supplier(m);
          if (ledger && ledger.length <= 200 && !ledger.includes('$$')) due.push({ ledger, subjectId: m[idCol] });
        }
        for (let i = 0; i < due.length; i += MARK_PAGE) marked += await this.markDue(conn, kind, due.slice(i, i + MARK_PAGE), now);
        if (page.length === 0 || !page[page.length - 1]?.[idCol] || page.length < PAGE) break;
        after = page[page.length - 1][idCol];
      }
    }
    return marked;
  }

  /**
   * One page of ledgers due: a row already there keeps what it read, and is due again. A customer's or supplier's row under an older
   * name goes, so the list never says Tally lacks a ledger that is now read by its right name.
   */
  private async markDue(conn: Pick<TallyConnection, 'companyId' | 'mode'>, kind: 'CUSTOMER' | 'SUPPLIER', rows: { ledger: string; subjectId: string }[], now: Date): Promise<number> {
    if (!rows.length) return 0;
    const byLedger = new Map(rows.map((r) => [r.ledger, r]));
    const list = [...byLedger.values()];
    const ledgers = list.map((r) => r.ledger);
    const subjects = list.map((r) => r.subjectId);
    const [, marked] = await this.prisma.$transaction([
      this.prisma.$executeRaw`/* balances-renamed */
      DELETE FROM tally_ledger_balances b USING unnest(${ledgers}::text[], ${subjects}::text[]) AS x(ledger, subject)
       WHERE b."companyId" = ${conn.companyId} AND b.mode = ${conn.mode}::"TallyMode" AND b.kind = ${kind} AND b."subjectId" = x.subject::uuid AND b.ledger <> x.ledger`,
      this.prisma.$executeRaw`/* balances-due */
      INSERT INTO tally_ledger_balances ("companyId", mode, ledger, kind, "subjectId", "dueAt", "updatedAt")
      SELECT ${conn.companyId}, ${conn.mode}::"TallyMode", x.ledger, ${kind}, x.subject::uuid, ${now}::timestamptz, ${now}::timestamptz
        FROM unnest(${ledgers}::text[], ${subjects}::text[]) AS x(ledger, subject)
      ON CONFLICT ("companyId", mode, ledger) DO UPDATE SET kind = EXCLUDED.kind, "subjectId" = EXCLUDED."subjectId", "dueAt" = EXCLUDED."dueAt", "updatedAt" = EXCLUDED."updatedAt"`,
    ]);
    return marked;
  }

  /**
   * The next chunk of the weekly check, under the company's lock (the scan's round): off hours only, from a connector that has the read,
   * and only once no read of the last chunk waits. The oldest due first (index (companyId, mode, dueAt, ledger)). The number asked.
   */
  async askDue(db: Db, conn: TallyConnection, now: Date): Promise<number> {
    if (!hasKind(conn, LEDGER_BALANCE_KIND) || this.requests.inOfficeHours(now) || conn.breakerAt || conn.recheckSince) return 0;
    const where = { companyId: conn.companyId, mode: conn.mode, epoch: conn.epoch };
    if (await db.tallyReadRequest.findFirst({ where: { companyId: conn.companyId, state: { in: ['PENDING', 'LEASED', 'DONE'] }, mode: conn.mode, epoch: conn.epoch, reason: BALANCE_WEEK, stagedAt: null }, select: { id: true } })) return 0;
    const due = await db.tallyLedgerBalance.findMany({ where: { companyId: conn.companyId, mode: conn.mode, dueAt: { not: null } }, orderBy: [{ companyId: 'asc' }, { mode: 'asc' }, { dueAt: 'asc' }, { ledger: 'asc' }], take: BALANCE_CHUNK, select: { ledger: true } });
    for (const d of due) {
      const r = await this.requests.ask(db, where, { kind: LEDGER_BALANCE_KIND, params: { name: d.ledger }, reason: BALANCE_WEEK, priority: 'PULL_ONE', inBudget: true });
      await db.tallyLedgerBalance.updateMany({ where: { companyId: conn.companyId, mode: conn.mode, ledger: d.ledger }, data: { dueAt: null, askedAt: now, requestId: r.id } });
    }
    return due.length;
  }

  // ---------------------------------------------------------------------------
  // An answer
  // ---------------------------------------------------------------------------

  /** The app's balance of a customer or supplier in Tally's sign (a customer's outstanding is a debit: negative), read before the lock. */
  async appBalanceOf(r: Pick<TallyReadRequest, 'companyId' | 'mode' | 'params'>): Promise<{ row: TallyLedgerBalance | null; app: number | null }> {
    const row = await this.prisma.tallyLedgerBalance.findUnique({ where: { companyId_mode_ledger: { companyId: r.companyId, mode: r.mode, ledger: String((r.params as { name?: string }).name ?? '') } } });
    if (!row?.subjectId || !row.kind) return { row, app: null };
    try {
      if (row.kind === 'CUSTOMER') {
        const owed = (await this.owners.customerBalancesByIds(r.companyId, [row.subjectId])).get(row.subjectId);
        return { row, app: owed == null ? null : round2(-owed) };
      }
      const pending = (await this.owners.supplierBalancesOf(r.companyId, new Map([[row.subjectId, true]]))).get(row.subjectId);
      return { row, app: pending == null ? null : round2(pending) };
    } catch (err) {
      this.logger.warn(`${r.companyId}: the app's balance of ledger ${row.ledger} could not be read: ${(err as Error).message}`);
      return { row, app: null };
    }
  }

  /** Keeps Tally's answer on the ledger's row, in the transaction that stages the read; only the row's latest read writes it. */
  async answered(db: Db, r: Pick<TallyReadRequest, 'id' | 'companyId' | 'mode' | 'params'>, ledgers: LedgerBalanceEntry[], app: number | null, now: Date): Promise<void> {
    const name = String((r.params as { name?: string }).name ?? '');
    const hit = ledgers.find((l) => l.name.toLowerCase() === name.toLowerCase()) ?? null;
    const closing = hit ? round2(hit.closing) : null;
    await db.tallyLedgerBalance.updateMany({
      where: { companyId: r.companyId, mode: r.mode, ledger: name, requestId: r.id },
      data: {
        found: !!hit, guid: hit?.guid ?? null, parent: hit?.parent ?? null, opening: hit ? round2(hit.opening) : null, closing, app,
        differs: closing != null && app != null ? Math.abs(closing - app) > PAISA : app != null && !hit, readAt: now,
      },
    });
  }
}
