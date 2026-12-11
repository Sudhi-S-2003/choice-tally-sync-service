import { ConflictException, Injectable, NotFoundException } from '@nestjs/common';
import { Prisma, TallyNumberGap } from '@prisma/client';
import { ERROR_CODES } from '../../../common/constants/business.constants';
import { ListSpec, nextBatch } from '../../../common/dto/bounded-list';
import { cursorPage, decodeCursor } from '../../../common/dto/cursor';
import { RequestUser } from '../../../common/decorators/current-user.decorator';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { TALLY_AUDIT, TallyAuditService } from '../audit/tally-audit.service';
import { ConnectionsService } from '../connections/connections.service';
import { gapText, NumberGap } from '../pull/number-gaps';
import { withCompanyLock } from '../queue/company-lock';
import { fmtAt } from './presenters';

/** GET /tally/number-gaps: newest found first, (foundAt, id) past the cursor, on tally_number_gaps_list. */
const GAPS_ORDER: ListSpec = { sortBy: 'foundAt', sortOrder: 'desc', date: true };

const asGap = (g: TallyNumberGap): NumberGap => ({ voucherType: g.voucherType, fy: g.fy, pattern: g.pattern, fromNo: g.fromNo, toNo: g.toNo, padTo: g.padTo });

/** A recorded number gap as the console shows it: the hole in words, and where its "Look again" stands. */
export function gapView(g: TallyNumberGap) {
  const waiting = !!g.lookAgainAt && !g.lookedAgainAt;
  return {
    id: g.id, voucherType: g.voucherType, fy: g.fy, pattern: g.pattern, fromNo: String(g.fromNo), toNo: String(g.toNo), text: gapText(asGap(g)), foundAt: fmtAt(g.foundAt),
    state: g.filledAt ? 'FILLED' : waiting ? 'LOOKING_AGAIN' : 'OPEN',
    lookAgain: g.lookAgainAt
      ? { askedAt: fmtAt(g.lookAgainAt), askedBy: g.lookAgainBy, afterChange: g.lookAgainAfter != null ? String(g.lookAgainAfter) : null, waiting, lookedAt: fmtAt(g.lookedAgainAt), result: g.lookAgainResult, found: g.lookAgainFound }
      : null,
    filledAt: fmtAt(g.filledAt),
  };
}

/**
 * The number gaps the nightly audit recorded (0.2.0 step 3, section 6b) and "Look again" on one (step 4-4): a person (tally:manage, audited)
 * asks for a known gap to be looked at again; it is re-audited with no Tally read once the change pull has moved past where it stood when
 * asked (pull/number-gaps.ts reauditLookAgain, from requests.service.ts moveTo). Asking again while a look waits, or on a gap found
 * filled, changes nothing; after a look finished with numbers still missing, a person may ask again.
 */
@Injectable()
export class NumberGapsService {
  constructor(private readonly prisma: PrismaService, private readonly connections: ConnectionsService, private readonly audit: TallyAuditService) {}

  /** GET /tally/number-gaps: the active connection's mode and history, newest found first; keyset pages, exact ranges (bounded-list). */
  async list(companyId: string, q: { cursor?: string; limit?: number }) {
    const conn = await this.connections.active(companyId);
    const limit = q.limit ?? 25;
    const position = q.cursor ? decodeCursor(q.cursor, 'foundAt', 'desc') : null;
    const where: Prisma.TallyNumberGapWhereInput = { companyId, mode: this.connections.modeOf(conn), epoch: conn?.epoch ?? 0 };
    const rows = await nextBatch(GAPS_ORDER, where, position ? ({ id: position.id, foundAt: position.value } as unknown as TallyNumberGap) : null, limit + 1, (args) =>
      this.prisma.tallyNumberGap.findMany({ ...(args as Prisma.TallyNumberGapFindManyArgs) }),
    );
    const page = cursorPage(rows, limit, 'foundAt', 'desc', (r) => r.foundAt.toISOString());
    return { ...page, items: page.items.map(gapView) };
  }

  /** POST /tally/number-gaps/:id/look-again. */
  async lookAgain(companyId: string, user: RequestUser, id: string, now = new Date()) {
    const conn = await this.connections.active(companyId);
    if (!conn) throw new NotFoundException({ error: ERROR_CODES.CONNECTION_NOT_FOUND, message: 'Pair this company with a Tally PC first.' });
    const res = await withCompanyLock(this.prisma, companyId, async (db) => {
      const gap = await db.tallyNumberGap.findFirst({ where: { id, companyId } });
      if (!gap) return { gap: null, asked: false, old: false };
      if (gap.mode !== conn.mode || gap.epoch !== conn.epoch) return { gap, asked: false, old: true };
      // A look that waits, or a gap closed: nothing to do
      if (gap.filledAt || (gap.lookAgainAt && !gap.lookedAgainAt)) return { gap, asked: false, old: false };
      const cur = await db.tallyPullCursor.findUnique({ where: { companyId_mode_epoch_stream_tile: { companyId, mode: conn.mode, epoch: conn.epoch, stream: 'CHANGES', tile: '' } }, select: { position: true } });
      const after = cur?.position ?? BigInt(0);
      const done = await db.tallyNumberGap.updateMany({
        where: { id: gap.id, filledAt: null, OR: [{ lookAgainAt: null }, { lookedAgainAt: { not: null } }] },
        data: { lookAgainAt: now, lookAgainBy: user.id, lookAgainAfter: after, lookedAgainAt: null, lookAgainResult: null, lookAgainFound: null },
      });
      if (!done.count) return { gap, asked: false, old: false };
      await this.audit.log(db, companyId, user, TALLY_AUDIT.NIGHTLY, `Asked for the number gap ${gapText(asGap(gap))} to be looked at again once the next change read from Tally covers it.`, { numberGapId: gap.id, afterChange: String(after) });
      return { gap: await db.tallyNumberGap.findUnique({ where: { id: gap.id } }), asked: true, old: false };
    }, { wait: true, timeoutMs: 30_000, refuseWhenBusy: true });
    if (!res.ran) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'The queue is busy: try again in a moment.' });
    if (!res.value.gap) throw new NotFoundException({ error: ERROR_CODES.NUMBER_GAP_NOT_FOUND, message: 'No such number gap for this company.' });
    if (res.value.old) throw new ConflictException({ error: ERROR_CODES.INVALID_STATE, message: 'This gap was found in an earlier Tally history (before a restore or another pairing): it is not looked at again.' });
    return { asked: res.value.asked, gap: gapView(res.value.gap) };
  }
}
