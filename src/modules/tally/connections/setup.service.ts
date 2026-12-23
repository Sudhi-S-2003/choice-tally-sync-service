import { BadRequestException, ConflictException, Injectable, NotFoundException, Optional } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Prisma, TallyConnection, TallyPullCursor } from '@prisma/client';
import { ERROR_CODES } from '../../../common/constants/business.constants';
import { RequestUser } from '../../../common/decorators/current-user.decorator';
import { isUuid } from '../../../common/utils/uuidv7.util';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { TALLY_AUDIT, TallyAuditService } from '../audit/tally-audit.service';
import { connectorUpdateOf, ConnectorVersionsQuery, connectorVersionsView, DEFAULT_MIN_CONNECTOR_VERSION, minConnectorVersionOf } from '../connector/connector-version';
import { connectionView, fmtAt } from '../console/presenters';
import { defaultSeries, retainsNumbers, TypeSeries } from '../domain/reconcile';
import { SetupApp, setupChecks, setupSummary, TypeFound, WantedNames, wantedNames } from '../domain/setup-checks';
import type { Book } from '../domain/types';
import { MappingService } from '../mapping/mapping.service';
import { tallySpelling } from '../mapping/tally-spelling';
import { hasKind, PullRequestsService } from '../pull/requests.service';
import { withCompanyLock } from '../queue/company-lock';
import { OwnerReaderService } from '../sources/owner-reader.service';
import { ConnectionsService } from './connections.service';

type Db = Prisma.TransactionClient | PrismaService;

/** The setup's steps, in order (TALLY-CONNECTOR section 4): the app, its enrolment, the pairing, the first hello, the checks. */
export type SetupStepKey = 'APP' | 'ENROL' | 'PAIR' | 'HELLO' | 'CHECKS';

/**
 * The guided setup of a Tally PC (0.2.0 step 3-4, TALLY-CONNECTOR section 4): one view of where the setup stands, from the external
 * app to the connector's first hello and the consistency checks, and one action that asks Tally's lists again. Read only towards
 * Tally: the lists come through the connector's fixed read templates (EXPORT_MASTERS, EXPORT_VOUCHER_TYPES), queued as any read is.
 *
 * A pairing whose connector never said hello is shown here (step HELLO, waiting), never by the lost alert (tally-alerts.worker.ts).
 */
@Injectable()
export class SetupService {
  private readonly minimum: string;

  constructor(
    private readonly prisma: PrismaService,
    private readonly connections: ConnectionsService,
    private readonly mapping: MappingService,
    private readonly owners: OwnerReaderService,
    private readonly requests: PullRequestsService,
    private readonly audit: TallyAuditService,
    @Optional() config?: ConfigService,
  ) {
    this.minimum = config ? minConnectorVersionOf(config) : DEFAULT_MIN_CONNECTOR_VERSION;
  }

  /**
   * Where this company's setup stands. Before a pairing, `clientId` names the app chosen (or just created) on the setup's first step,
   * so its enrolment can be watched; once paired, the pairing's own app is read and `clientId` is ignored.
   */
  async view(companyId: string, clientId?: string | null, now = new Date()) {
    const wantedApp = clientId?.trim() || null;
    if (wantedApp && !isUuid(wantedApp)) throw new BadRequestException({ error: ERROR_CODES.INVALID_CLIENT_ID, message: 'clientId must be the external app id (a UUID) from the External apps screen.' });
    const conn = await this.connections.active(companyId);
    const appId = conn ? conn.clientId : wantedApp;
    let app: SetupApp | null | 'UNREAD' = null;
    if (appId) {
      const row = await this.owners.externalApp(appId).catch(() => 'UNREAD' as const);
      app = row === 'UNREAD' ? 'UNREAD' : row ? { type: row.type, status: row.status, companies: row.companies ?? [], activeKeys: Number(row.active_keys) || 0 } : null;
    }
    const { book, ownersRead } = await this.bookOf(companyId, conn, now);
    const wanted = wantedNames(book);
    const lists = await this.lists(this.prisma, companyId, conn, wanted);
    const checks = setupChecks({
      companyId,
      mappingCompany: book.mapping.tallyCompany,
      conn: conn ? { clientId: conn.clientId, tallyCompanyName: conn.tallyCompanyName, tallyCompanyGuid: conn.tallyCompanyGuid, lastHelloAt: conn.lastHelloAt, companyOpen: conn.companyOpen, wrongCompany: conn.wrongCompany, silent: !!conn.clientId && !this.connections.connectorAlive(conn, now), tallyReachable: conn.tallyReachable, tallyTrouble: conn.tallyTrouble } : null,
      app,
      appNamed: !!appId,
      wanted,
      types: lists.types.found,
      ledgers: lists.masters.ledgers,
      groups: lists.masters.groups,
    });
    const summary = setupSummary(checks);
    const appOk = !!app && app !== 'UNREAD' && app.type === 'TALLY_CONNECTOR' && app.status !== 'DISABLED' && app.companies.includes(companyId);
    const enrolled = appOk && app !== 'UNREAD' && !!app && app.status === 'ACTIVE' && app.activeKeys > 0;
    // A simulated pairing with no app needs none: its first two steps are skipped
    const noApp = !!conn && !conn.clientId;
    const steps: { key: SetupStepKey; done: boolean; skipped: boolean }[] = [
      { key: 'APP', done: appOk, skipped: noApp },
      { key: 'ENROL', done: enrolled, skipped: noApp },
      { key: 'PAIR', done: !!conn, skipped: false },
      { key: 'HELLO', done: !!conn?.lastHelloAt, skipped: false },
      { key: 'CHECKS', done: !!conn && summary.missing === 0 && summary.notRead === 0, skipped: false },
    ];
    return {
      companyId,
      connection: conn ? connectionView(conn, this.minimum) : null,
      app: appId ? { clientId: appId, read: app !== 'UNREAD', found: !!app && app !== 'UNREAD', ...(app && app !== 'UNREAD' ? { type: app.type, status: app.status, companies: app.companies, activeKeys: app.activeKeys, enrolled, mayUseCompany: app.companies.includes(companyId) } : {}) } : null,
      connector: {
        heard: !!conn?.lastHelloAt,
        lastHelloAt: fmtAt(conn?.lastHelloAt),
        // Since when the setup waits for the first hello (the pairing's time); null once heard or before pairing
        waitingSince: conn && !conn.lastHelloAt ? fmtAt(conn.createdAt) : null,
        version: conn?.connectorVersion ?? null,
        update: conn ? connectorUpdateOf(conn.connectorVersion, this.minimum) : null,
      },
      lists: { masters: lists.masters.view, types: lists.types.view },
      ownersRead,
      checks,
      summary,
      steps,
      at: now.toISOString(),
    };
  }

  /**
   * The connector's version and the version history (0.2.0 part 5-8c, D2-58; GET /tally/connector/versions): the version this company's
   * active pairing heard last (the connector's version is kept per pairing, so per company), the latest this release knows of, the
   * required minimum (MIN_CONNECTOR_VERSION) and the connector's releases, newest first, searched and a page at a time (0.3.0). One
   * read of the active pairing by its company (tally_connections' active index, as `view`); the list is CONNECTOR_VERSIONS in code.
   */
  async versions(companyId: string, query: ConnectorVersionsQuery = {}) {
    const conn = await this.connections.active(companyId);
    return {
      companyId,
      paired: !!conn,
      heardAt: fmtAt(conn?.lastHelloAt),
      ...connectorVersionsView(conn?.connectorVersion ?? null, this.minimum, query),
    };
  }

  /**
   * Reads Tally's voucher types and master names again (the setup's "Read Tally's lists again"): EXPORT_VOUCHER_TYPES, and since 0.2.0 step
   * 5-5 one EXPORT_MASTER_BY_NAME per ledger and group the setup needs (the whole list, EXPORT_MASTERS, with `full`, or from a connector
   * without the light reads): the connector's fixed read templates, queued under the company's lock. One of each waits at most (one batch
   * of names): a list already asked is not asked twice, and a parked one is resumed on the Pull tab, not here.
   */
  async check(companyId: string, user: RequestUser, now = new Date(), opts: { full?: boolean } = {}) {
    const conn = await this.connections.active(companyId);
    if (!conn) throw new NotFoundException({ error: ERROR_CODES.CONNECTION_NOT_FOUND, message: 'Pair this company with a Tally PC first.' });
    // 0.2.0 step 5-5: the ledgers and groups the setup needs, each by its name (tens of milliseconds each), from a connector that has the
    // light reads; the whole master list (85 to 153 s on the client's books) only when a person asks for it (full), or from an older one
    const byName = !opts.full && hasKind(conn, 'EXPORT_MASTERS_ALTERED');
    const wanted = byName ? wantedNames((await this.bookOf(companyId, conn, now)).book) : null;
    const res = await withCompanyLock(this.prisma, companyId, async (db) => {
      const types = await this.requests.askTypes(db, conn, now);
      const names = wanted ? await this.requests.askNames(db, conn, [...wanted.ledgers.filter((w) => w.name.trim()).map((w) => ({ type: 'LEDGER' as const, name: w.name })), ...wanted.groups.map((w) => ({ type: 'GROUP' as const, name: w.name }))]) : 0;
      const full = !wanted && (await this.requests.askMasters(db, conn, now));
      const masters = full || names > 0;
      const what = [types && 'voucher types', names && `${names} ledger and group name${names === 1 ? '' : 's'}`, full && 'master names'].filter(Boolean).join(' and ');
      if (types || masters) await this.audit.log(db, companyId, user, TALLY_AUDIT.CONNECTION_CHANGED, `Asked Tally's ${what} again for the setup checks.`, { connectionId: conn.id });
      return { types, masters, names, full };
    }, { wait: true, timeoutMs: 30_000, refuseWhenBusy: true });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The queue is busy: try again in a moment.' });
    return { asked: res.value, setup: await this.view(companyId, null, now) };
  }

  /** The book the vouchers would use. An owner that cannot be read now leaves its settings and banks out (the checks say so). */
  private async bookOf(companyId: string, conn: TallyConnection | null, now: Date): Promise<{ book: Pick<Book, 'mapping' | 'settings' | 'companyId' | 'overrides' | 'banks'>; ownersRead: boolean }> {
    try {
      return { book: await this.mapping.book(this.prisma, { companyId, mode: conn?.mode ?? 'SIMULATED' }, now), ownersRead: true };
    } catch {
      const [row, overrides] = await Promise.all([this.mapping.ensure(this.prisma, companyId), this.mapping.overrides(this.prisma, companyId)]);
      return { book: { companyId, mapping: this.mapping.toData(row), settings: { officeCashLedger: null, mdCashLedger: null, discountLedger: null, freightLedger: null, companyStateCode: null }, overrides, banks: new Map() }, ownersRead: false };
    }
  }

  /**
   * Tally's lists as last read, for the names wanted only: voucher types by (companyId, nameKey) and master names by (companyId, type,
   * name), both their primary keys, a ledger or group not found so whatever its capitals (tallySpelling); when each was last read (the newest seenAt: tally_master_names_companyId_seenAt_idx, and the
   * primary key's company prefix of a few tens of voucher types); and whether a read waits or is parked (the pull cursors' unique key).
   */
  private async lists(db: Db, companyId: string, conn: TallyConnection | null, wanted: WantedNames) {
    // The newest seenAt, one row each: tally_master_names_companyId_seenAt_idx read backwards; the voucher types' company (a few tens)
    const [mastersLast, typesLast] = await Promise.all([
      db.tallyMasterName.findFirst({ where: { companyId }, orderBy: { seenAt: 'desc' }, select: { seenAt: true } }),
      db.tallyVoucherType.findFirst({ where: { companyId }, orderBy: { seenAt: 'desc' }, select: { seenAt: true } }),
    ]);
    const mastersRead = !!mastersLast;
    const typesRead = !!typesLast;
    const ledgerNames = wanted.ledgers.map((w) => w.name).filter((n) => n.trim());
    const groupNames = wanted.groups.map((w) => w.name);
    const typeKeys = wanted.types.map((w) => w.name.toLowerCase()).filter(Boolean);
    // Each name is one row at most (its primary key): the take is the number of names asked, about thirty in all
    const [ledgers, groups, types] = await Promise.all([
      mastersRead && ledgerNames.length ? tallySpelling(db, companyId, 'LEDGER', ledgerNames) : new Map<string, string>(),
      mastersRead && groupNames.length ? tallySpelling(db, companyId, 'GROUP', groupNames) : new Map<string, string>(),
      typesRead && typeKeys.length ? db.tallyVoucherType.findMany({ where: { companyId, nameKey: { in: typeKeys } }, select: { nameKey: true, active: true, series: true }, take: typeKeys.length }) : [],
    ]);
    const cursorOf = (stream: 'MASTERS' | 'TYPES') =>
      conn ? db.tallyPullCursor.findUnique({ where: { companyId_mode_epoch_stream_tile: { companyId, mode: conn.mode, epoch: conn.epoch, stream, tile: '' } } }) : Promise.resolve(null);
    // The setup's names asked one by one (0.2.0 step 5-5) are a read of the master list too while they wait
    const [mc, tc, namesWait] = await Promise.all([cursorOf('MASTERS'), cursorOf('TYPES'), conn ? this.requests.namesWaiting(db, conn) : Promise.resolve(false)]);
    const listView = (at: Date | null | undefined, cur: TallyPullCursor | null, also = false) => ({
      readAt: fmtAt(at),
      reading: (!!cur && cur.state !== 'IDLE' && !cur.parkedAt) || also,
      parked: !!cur?.parkedAt,
      askedAt: fmtAt(cur?.lastAt),
      error: cur?.parkedAt ? cur.lastErrorCode : null,
    });
    return {
      masters: { ledgers: mastersRead ? new Set(ledgers.keys()) : null, groups: mastersRead ? new Set(groups.keys()) : null, view: listView(mastersLast?.seenAt, mc, namesWait) },
      // Whether each is active, and how its default series numbers (0.2.0 step 5-6)
      types: { found: typesRead ? new Map(types.map((r) => [r.nameKey, typeFound(r)])) : null, view: listView(typesLast?.seenAt, tc) },
    };
  }
}

/** A voucher type row as the setup checks read it: active, its default series' method, and whether it keeps numbers (D2-2b). */
function typeFound(r: { active: boolean; series: Prisma.JsonValue }): TypeFound {
  const t = { series: (Array.isArray(r.series) ? r.series : []) as unknown as TypeSeries[] };
  return { active: r.active, method: defaultSeries(t)?.method ?? '', retains: retainsNumbers(t) };
}
