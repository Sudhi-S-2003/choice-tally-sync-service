import { ConflictException, HttpException, Injectable, Logger, NotFoundException, ServiceUnavailableException } from '@nestjs/common';
import { Prisma, TallyConnection, TallyDifference, TallyVoucherLink } from '@prisma/client';
import { ERROR_CODES } from '../../../common/constants/business.constants';
import { RequestUser } from '../../../common/decorators/current-user.decorator';
import { OwnerCommandsClient, unavailable } from '../../../infrastructure/clients/owner-commands.client';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { TALLY_AUDIT, TallyAuditService } from '../audit/tally-audit.service';
import { ConnectionsService } from '../connections/connections.service';
import { BringInLookup, BringInPlan, BringInRefused, BringInState, BringInStep, planBringIn, sourceRequestIdOf } from '../domain/bring-in';
import { isWmGodown, Names } from '../domain/mapping';
import { refOf } from '../domain/rules';
import type { Book, CustomerRow, ItemRow, SupplierRow, TallyJobKind } from '../domain/types';
import type { ParsedVoucher } from '../domain/xml';
import { MappingService } from '../mapping/mapping.service';
import { withCompanyLock } from '../queue/company-lock';
import { QueueService } from '../queue/queue.service';
import { OwnerReaderService } from '../sources/owner-reader.service';
import { shownVersion } from '../console/presenters';

type Db = Prisma.TransactionClient;
type Auth = { token: string; companyId: string };

/** One bring-in at a time per difference: long enough for every step's dry run and apply at the owners' timeouts. */
const LEASE_MS = 5 * 60_000;
/** A rename chain followed backwards at most this far (Names follows it forwards as far). */
const MAX_RENAMES = 10;
/** The states a bring-in may write in. Any other was settled by a person. */
const OPEN_STATES = ['OPEN', 'BRINGING_IN'] as const;
const settledMeanwhile = () =>
  new ConflictException({ error: ERROR_CODES.ALREADY_SETTLED, message: 'This difference was settled while it was being brought in: nothing more was done.' });

/** What the route answers (demo bringIntoApp), with the state when it is half done. */
export type BringInResult =
  | { brought: true; docNo: string | null; state: 'BROUGHT_IN' }
  | { brought: false; reason: string; state: 'OPEN' | 'BRINGING_IN'; stepsDone: string[] };

/**
 * Stage 3: an entry made only in Tally becomes a normal ERP document (tally-bring-in-contract.md; demo console.ts
 * bringIntoApp). This service resolves Tally's names to ERP ids through the owners' views, refuses an unknown one before
 * calling anyone, then calls every owner step with dryRun first and, only when all pass, applies them in order (stock first,
 * money last), each with sourceRequestId tally-bring-in:<differenceId>:<step>, forwarding the supervisor's own token. The
 * owner creates its document through its normal rules and records the Tally voucher on it; the job the scan makes for that
 * document is already SYNCED (queue.service.ts linkBroughtIn), linked right away here when the owner's view can be read.
 * No owner call is made under the company's lock; the difference's own short lease (bringInUntil) keeps two clicks apart.
 */
@Injectable()
export class BringInService {
  private readonly logger = new Logger(BringInService.name);

  constructor(
    private readonly prisma: PrismaService,
    private readonly connections: ConnectionsService,
    private readonly mapping: MappingService,
    private readonly owners: OwnerReaderService,
    private readonly queue: QueueService,
    private readonly audit: TallyAuditService,
    private readonly client: OwnerCommandsClient,
  ) {}

  /** `seen`: the version of the entry the person was shown; one changed in Tally since is refused. A half-done one goes on with the steps it has. */
  async bringIn(companyId: string, user: RequestUser, token: string, id: string, now = new Date(), seen?: string): Promise<BringInResult> {
    const d = await this.prisma.tallyDifference.findFirst({ where: { id, companyId } });
    if (!d) throw new NotFoundException({ error: ERROR_CODES.TALLY_DIFFERENCE_NOT_FOUND, message: `Difference ${id} not found.` });
    if (d.state !== 'OPEN' && d.state !== 'BRINGING_IN') throw new ConflictException({ error: ERROR_CODES.ALREADY_SETTLED, message: 'This difference was already settled.' });
    if (d.kind !== 'DIRECT') throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'Only an entry made in Tally alone is brought into the app.' });
    if (seen && d.state === 'OPEN' && seen !== shownVersion(d)) throw new ConflictException({ error: ERROR_CODES.DIFFERENCE_CHANGED, message: 'This entry was changed again in Tally since it was shown: look at it again, then choose.' });
    const conn = await this.connections.active(companyId);
    if (!conn || conn.mode !== d.mode) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'This entry was read while the connection was in another mode: it cannot be brought in now. Resolve it with a note.' });
    const link = await this.prisma.tallyVoucherLink.findUnique({ where: { id: d.voucherLinkId } });
    if (!link || link.deleted) throw new ConflictException({ error: ERROR_CODES.NO_VOUCHER, message: 'That entry is no longer in Tally.' });
    // What Tally holds under its id now may be another voucher: a person looks at that first (P4 5.6)
    const mismatch = await this.prisma.tallyDifference.findFirst({ where: { voucherLinkId: link.id, kind: 'IDENTITY_MISMATCH', state: 'OPEN' }, select: { id: true } });
    if (mismatch) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'Tally now holds something else under this entry’s id: settle that difference first.' });
    if (link.mark) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'This entry is not in Tally’s books (optional, a memorandum, or post-dated): there is nothing to bring in yet.' });

    await this.claim(d, now);
    try {
      return await this.run(conn, user, { token, companyId }, d.id, link, now);
    } finally {
      await this.prisma.tallyDifference.updateMany({ where: { id: d.id }, data: { bringInUntil: null } });
    }
  }

  private async claim(d: TallyDifference, now: Date) {
    const res = await this.prisma.tallyDifference.updateMany({
      where: { id: d.id, state: { in: ['OPEN', 'BRINGING_IN'] }, OR: [{ bringInUntil: null }, { bringInUntil: { lt: now } }] },
      data: { bringInUntil: new Date(now.getTime() + LEASE_MS) },
    });
    if (!res.count) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'This entry is being brought in right now: look again in a moment.' });
  }

  private async run(conn: TallyConnection, user: RequestUser, auth: Auth, id: string, link: TallyVoucherLink, now: Date): Promise<BringInResult> {
    const d = (await this.prisma.tallyDifference.findUnique({ where: { id } }))!;
    // Tally's version as last read (the voucher link), else as it was when the difference was found
    const parsed = ((link.parsed ?? d.tally) as unknown) as ParsedVoucher;
    const masterId = Number(link.masterId);
    let state = this.stateOf(d);
    // A resolve with a note already took the stock back (its settle then failed, so it is still BRINGING_IN): resuming would
    // skip the stock step, still recorded as done, and make a bill for goods no longer there. Only resolving it finishes it
    if (state?.undone?.length) {
      throw new ConflictException({
        error: ERROR_CODES.INVALID_STATE,
        message: 'The stock this entry brought in was already taken back while it was being resolved with a note: resolve it with a note again to finish. Nothing more was done.',
      });
    }
    if (d.state === 'OPEN' || !state) {
      let plan: BringInPlan;
      try {
        const book = await this.mapping.book(this.prisma, conn, now);
        plan = await planBringIn(parsed, masterId, book.mapping, this.lookup(book));
      } catch (e) {
        if (e instanceof BringInRefused) return this.refused(d, user, e.message, null);
        throw e;
      }
      state = { kind: plan.kind, steps: plan.steps, done: [], attempted: [], failedStep: null, planned: parsed };
    }
    const origin = { masterId, voucherNo: parsed.number ?? null, voucherDate: parsed.date };
    const remaining = state.steps.filter((s) => !state!.done.some((x) => x.step === s.step));

    // 1. Check: every step not yet done, with dryRun. A refusal stops it, nothing applied by this click
    for (const s of remaining) {
      const answer = await this.send(s, d.id, true, origin, state, auth);
      if (answer.refused) return this.refused(d, user, answer.reason, d.state === 'BRINGING_IN' ? { ...state, failedStep: s.step } : null);
    }

    // 2. Apply, in order. The steps are kept on the difference first, so a second click resumes exactly these
    state = { ...state, failedStep: null };
    await this.save(d.id, { state: 'BRINGING_IN', refusedReason: null, bringIn: state });
    for (const s of remaining) {
      state.attempted = [...new Set([...state.attempted, s.step])];
      await this.save(d.id, { bringIn: state });
      let answer: Awaited<ReturnType<BringInService['send']>>;
      try {
        answer = await this.send(s, d.id, false, origin, state, auth);
      } catch (e) {
        // A lost reply may have applied: the step stays attempted and a second click repeats it (the owner answers the first result)
        await this.save(d.id, { bringIn: { ...state, failedStep: s.step } });
        throw e;
      }
      if (answer.refused) {
        // Refused at apply although its check passed (something changed meanwhile). Nothing applied yet: back to OPEN
        const nothingDone = !state.done.length;
        return this.refused(d, user, answer.reason, nothingDone ? null : { ...state, failedStep: s.step, attempted: state.attempted.filter((x) => x !== s.step) });
      }
      state.done.push({ step: s.step, docId: answer.docId, docNo: answer.docNo, at: new Date().toISOString() });
      await this.save(d.id, { bringIn: state });
    }

    // 3. Brought in: the main step's document number on the difference, audited with the person
    const main = state.steps.find((s) => s.main) ?? state.steps[state.steps.length - 1];
    const made = state.done.find((x) => x.step === main.step) ?? null;
    const docNo = made?.docNo ?? null;
    await withCompanyLock(this.prisma, conn.companyId, async (db) => {
      // Only from BRINGING_IN: a difference settled meanwhile (a lease that ran out) is not overwritten
      const res = await db.tallyDifference.updateMany({ where: { id: d.id, state: 'BRINGING_IN' }, data: { state: 'BROUGHT_IN', docNo, refusedReason: null, settledBy: user.id, settledAt: now, bringIn: state as unknown as Prisma.InputJsonValue } });
      // Brought in: its effect is in the app's own figures now (P4 section 7)
      if (res.count) await db.tallyPendingEffect.deleteMany({ where: { differenceId: d.id } });
      if (res.count !== 1) throw settledMeanwhile();
      await this.audit.log(db, conn.companyId, user, TALLY_AUDIT.BROUGHT_IN, `${docNo ?? made?.docId ?? d.number ?? d.voucherType} brought in from Tally voucher ${parsed.number ?? masterId} (${parsed.voucherType}): already in Tally, never queued back.`, {
        differenceId: d.id, docNo, docId: made?.docId ?? null, ref: made?.docId ? refOf(state!.kind, made.docId) : null,
      });
    }, { wait: true, timeoutMs: 30_000 });
    if (made?.docId) await this.linkNow(conn, state.kind, made.docId, link.masterId, now, user.id);
    return { brought: true, docNo, state: 'BROUGHT_IN' };
  }

  /**
   * One owner call. Answers the owner's refusal in plain words; a 404 means the owner cannot take bring-in yet (503), and any
   * other error is passed on as the owner gave it. 503 from the client when the owner is down: nothing more is done.
   */
  private async send(s: BringInStep, differenceId: string, dryRun: boolean, origin: object, state: BringInState, auth: Auth) {
    const ref = s.refFrom ? state.done.find((x) => x.step === s.refFrom)?.docNo ?? null : undefined;
    const body = { ...s.body, ...(s.refFrom ? { ref: ref ?? `Tally ${(origin as { masterId: number }).masterId}` } : {}), dryRun, sourceRequestId: sourceRequestIdOf(differenceId, s.step), tallyOrigin: origin };
    const answer = await this.client.post(s.owner, s.path, body, auth);
    if (answer.kind === 'refused') return { refused: true as const, reason: answer.reason };
    if (answer.kind === 'error') {
      if (answer.status === 404) throw unavailable(`${this.client.serviceName(s.owner)} cannot bring entries in from Tally yet: nothing more was done.`);
      throw new HttpException({ error: answer.code, message: answer.message, details: answer.details }, answer.status);
    }
    const data = answer.data ?? {};
    return { refused: false as const, docId: typeof data.docId === 'string' ? data.docId : null, docNo: typeof data.docNo === 'string' ? data.docNo : null };
  }

  /** Refused: the reason kept on the difference and audited with the person. `keep`: steps already applied, so it stays BRINGING_IN. */
  private async refused(d: TallyDifference, user: RequestUser, reason: string, keep: BringInState | null): Promise<BringInResult> {
    const state = keep ? 'BRINGING_IN' : 'OPEN';
    await withCompanyLock(this.prisma, d.companyId, async (db) => {
      const res = await db.tallyDifference.updateMany({
        where: { id: d.id, state: { in: [...OPEN_STATES] } },
        data: { state, refusedReason: reason, bringIn: keep ? (keep as unknown as Prisma.InputJsonValue) : Prisma.DbNull },
      });
      if (res.count !== 1) throw settledMeanwhile();
      const tail = keep ? ` The steps already done stay: bring it in again once this is sorted, or resolve it with a note.` : '';
      await this.audit.log(db, d.companyId, user, TALLY_AUDIT.BRING_IN_REFUSED, `${d.number ?? d.voucherType}: not brought in: ${reason}${tail}`, { differenceId: d.id });
    }, { wait: true, timeoutMs: 30_000 });
    return { brought: false, reason, state, stepsDone: keep?.done.map((x) => x.step) ?? [] };
  }

  /**
   * Keeps the steps on the difference, only while it is still OPEN or BRINGING_IN: a person who settled it meanwhile (resolve,
   * removed and accept refuse while the lease is held, so only once it has run out) is never overwritten, and no further step
   * is sent (409 ALREADY_SETTLED).
   */
  private async save(id: string, data: { state?: 'BRINGING_IN'; refusedReason?: null; bringIn?: BringInState }) {
    const res = await this.prisma.tallyDifference.updateMany({
      where: { id, state: { in: [...OPEN_STATES] } },
      data: { ...(data.state ? { state: data.state } : {}), ...(data.refusedReason === null ? { refusedReason: null } : {}), ...(data.bringIn ? { bringIn: data.bringIn as unknown as Prisma.InputJsonValue } : {}) },
    });
    if (res.count !== 1) throw settledMeanwhile();
  }

  stateOf(d: Pick<TallyDifference, 'bringIn'>): BringInState | null {
    const s = d.bringIn as unknown as BringInState | null;
    return s && Array.isArray(s.steps) ? { ...s, done: s.done ?? [], attempted: s.attempted ?? [], failedStep: s.failedStep ?? null } : null;
  }

  /**
   * A half-done bring-in resolved with a note: every stock step that was sent (applied, or its reply lost) is taken back by its
   * owner's undo route, with the same sourceRequestId. Called before the difference is settled; an owner that is down is 503
   * and nothing changes. It takes the difference's lease, so no bring-in can start meanwhile; the caller clears it once settled.
   * Returns the steps taken back.
   */
  async undoStock(d: TallyDifference, token: string, now = new Date()): Promise<string[]> {
    await this.claim(d, now);
    try {
      return await this.takeBack(d, token);
    } catch (e) {
      await this.prisma.tallyDifference.updateMany({ where: { id: d.id }, data: { bringInUntil: null } });
      throw e;
    }
  }

  private async takeBack(d: TallyDifference, token: string): Promise<string[]> {
    const state = this.stateOf(d);
    if (!state) return [];
    const sent = new Set([...state.done.map((x) => x.step), ...state.attempted]);
    const undone: string[] = [];
    // The voucher goes with the undo: when the owner holds nothing yet, it keeps a tombstone under the request naming it
    const link = await this.prisma.tallyVoucherLink.findUnique({ where: { id: d.voucherLinkId } });
    const parsed = ((link?.parsed ?? d.tally) as unknown) as ParsedVoucher;
    const origin = link ? { masterId: Number(link.masterId), voucherNo: parsed.number ?? null, voucherDate: parsed.date } : undefined;
    for (const s of state.steps) {
      if (!s.undoPath || !sent.has(s.step) || state.undone?.includes(s.step)) continue;
      const answer = await this.client.post(s.owner, s.undoPath, { dryRun: false, sourceRequestId: sourceRequestIdOf(d.id, s.step), ...(origin ? { tallyOrigin: origin } : {}) }, { token, companyId: d.companyId });
      // 404: the owner holds nothing under that request (its reply was lost before it applied, or the stock-in is still running
      // past the client's timeout). The owner has written a tombstone under it, so a late stock-in refuses: nothing to take back
      if (answer.kind === 'refused') throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: `The stock could not be taken back: ${answer.reason}` });
      if (answer.kind === 'error' && answer.status !== 404) throw new HttpException({ error: answer.code, message: answer.message, details: answer.details }, answer.status);
      undone.push(s.step);
    }
    if (undone.length) await this.save(d.id, { bringIn: { ...state, undone: [...(state.undone ?? []), ...undone] } });
    return undone;
  }

  // ---------------------------------------------------------------------------
  // Names to ids: the owners' views (v_tally_customers, v_tally_suppliers, v_tally_items, v_tally_banks,
  // v_tally_expense_heads, v_system_settings) and this company's overrides, as the voucher builders name them
  // ---------------------------------------------------------------------------

  /** The lookup the planner asks, on the company's book: each name resolved exactly as a voucher built in the app spells it (Names). */
  lookup(book: Book): BringInLookup {
    const names = new Names(book);
    const companyId = book.companyId;
    // Every name a rename chain could have started from (Names follows TallyNameOverride LEDGER_NAME / ITEM_NAME forwards)
    const back = (kind: 'LEDGER_NAME' | 'ITEM_NAME', name: string) => {
      const out = new Set([name]);
      for (let i = 0; i < MAX_RENAMES; i++) {
        const before = out.size;
        for (const o of book.overrides) if (o.subjectKind === kind && out.has(o.tallyName)) out.add(o.subjectId);
        if (out.size === before) break;
      }
      return [...out];
    };
    const overridden = (kind: string, candidates: string[]) => book.overrides.filter((o) => o.subjectKind === kind && candidates.includes(o.tallyName)).map((o) => o.subjectId);
    const masters = async <T>(kind: 'LEDGER_CUSTOMER' | 'LEDGER_SUPPLIER' | 'STOCK_ITEM', candidates: string[], overrideKinds: string[]) =>
      (await this.owners.mastersByNames(kind, companyId, candidates, overrideKinds.flatMap((k) => overridden(k, candidates)))) as T[];
    // A product at a godown, the demo's itemAt: the active godowns in order (main ones by code, then World Market)
    const godowns = [...book.godowns.values()].filter((g) => g.is_active !== false).sort((a, b) => Number(isWmGodown(a)) - Number(isWmGodown(b)) || String(a.code ?? '').localeCompare(String(b.code ?? '')) || a.godown_id.localeCompare(b.godown_id));
    return {
      officeCash: names.setting('OFFICE_CASH'),
      mdCash: names.setting('MD_CASH'),
      customer: async (ledger) => {
        const rows = await masters<CustomerRow>('LEDGER_CUSTOMER', back('LEDGER_NAME', ledger), ['CUSTOMER']);
        const c = rows.sort((a, b) => a.customer_id.localeCompare(b.customer_id)).find((r) => names.customer(r) === ledger);
        return c ? { id: c.customer_id, name: c.name } : null;
      },
      supplier: async (ledger) => {
        const rows = await masters<SupplierRow>('LEDGER_SUPPLIER', back('LEDGER_NAME', ledger), ['SUPPLIER']);
        const s = rows.sort((a, b) => a.supplier_id.localeCompare(b.supplier_id)).find((r) => names.supplier(r) === ledger);
        return s ? { id: s.supplier_id, name: s.name } : null;
      },
      item: async (stockItem) => {
        const candidates = back('ITEM_NAME', stockItem);
        const prefix = book.mapping.wmPrefix;
        for (const c of [...candidates]) if (prefix && c.startsWith(prefix)) candidates.push(c.slice(prefix.length));
        const rows = (await masters<ItemRow>('STOCK_ITEM', candidates, ['ITEM', 'WM_ITEM'])).sort((a, b) => a.item_id.localeCompare(b.item_id));
        for (const g of godowns) {
          const it = rows.find((r) => names.itemAt(r, g) === stockItem);
          if (it) return { itemId: it.item_id, godownId: g.godown_id, name: it.name };
        }
        return null;
      },
      // Inactive banks and heads count too: the demo finds them on the whole list (bankAccounts, expenseHeads), and the entry
      // already happened in Tally. Active ones first, so a name shared with a retired one goes to the live one
      bank: (ledger) => {
        const b = [...book.banks.values()].sort((x, y) => Number(x.active === false) - Number(y.active === false)).find((x) => names.bank(x) === ledger);
        return b ? { id: b.bank_id, name: b.name } : null;
      },
      head: (ledger) => {
        const h = [...book.heads.values()].sort((x, y) => Number(x.active === false) - Number(y.active === false)).find((x) => names.head(x, x.head_id) === ledger);
        return h ? { id: h.head_id, name: h.name } : null;
      },
      // D-N7: a type of Tally's own is told by its parent, from the voucher types last read (tally_voucher_types, one row by its key)
      voucherTypeParent: async (name) =>
        (await this.prisma.tallyVoucherType.findUnique({ where: { companyId_nameKey: { companyId, nameKey: name.toLowerCase() } }, select: { parent: true } }))?.parent ?? null,
    };
  }

  // ---------------------------------------------------------------------------
  // Never queued back: the new document's job, made SYNCED right away when the owner's view shows it
  // ---------------------------------------------------------------------------

  /**
   * Reads the new document from its owner's view (no lock held), then, under the company's lock, makes its job through the
   * queue's usual path: a row with tally_master_id gets a SYNCED job linked to the voucher. The Tally id this bring-in knows is
   * used when the view does not show it yet, and so is the person (`by`) when the view has no tally_brought_in_by yet: the
   * job's BROUGHT_IN history line names who brought it in. When the view cannot be read, the scan links it on its next round.
   * Never throws.
   */
  async linkNow(conn: TallyConnection, kind: TallyJobKind, docId: string, masterId: bigint, now = new Date(), by: string | null = null) {
    try {
      const rows = await this.owners.headersByIds(kind, conn.companyId, [docId]);
      const row = rows[0];
      if (!row) return;
      const ctx = await this.queue.context(this.prisma, conn, now, { stamp: true });
      const keys = kind === 'SALES' ? await this.owners.salesKeys(conn.companyId, [docId], new Map([[docId, row.doc_no ?? null]])) : undefined;
      const base = this.owners.toSource(kind, row, keys?.get(docId));
      const src = { ...base, tallyMasterId: base.tallyMasterId ?? masterId, tallyBroughtInBy: base.tallyBroughtInBy ?? by };
      const docs = await this.owners.loadDocs(ctx.book, kind, [row]);
      const res = await withCompanyLock(this.prisma, conn.companyId, async (db: Db) => {
        await this.queue.refreshContext(db, ctx);
        await this.queue.loadLatest(db, ctx, [refOf(kind, docId)]);
        if (ctx.latest.has(refOf(kind, docId))) return;
        await this.queue.createFor(db, ctx, src, 'CREATE', docs.get(docId) ?? null);
      }, { wait: true, timeoutMs: 30_000, lockTimeoutMs: 10_000 });
      if (!res.ran) this.logger.warn(`Brought-in ${kind} ${docId} not linked now: the queue was busy. The scan links it.`);
    } catch (err) {
      if (!(err instanceof ServiceUnavailableException)) this.logger.warn(`Brought-in ${kind} ${docId} not linked now: ${(err as Error).message}. The scan links it.`);
    }
  }
}
