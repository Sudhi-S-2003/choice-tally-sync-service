import { Injectable } from '@nestjs/common';
import { Prisma } from '@prisma/client';
import { RequestUser } from '../../../common/decorators/current-user.decorator';

type Db = Prisma.TransactionClient;

/** The 12 actions of the activity area TALLY (data models section 4). The queue's own moves add none. */
export const TALLY_AUDIT = {
  PAUSED: 'TALLY_PAUSED',
  RETRY: 'TALLY_RETRY',
  MAPPING_FIXED: 'TALLY_MAPPING_FIXED',
  JOB_RESOLVED: 'TALLY_JOB_RESOLVED',
  RESEND: 'TALLY_RESEND',
  DIFFERENCE_ACCEPTED: 'TALLY_DIFFERENCE_ACCEPTED',
  DIFFERENCE_RESOLVED: 'TALLY_DIFFERENCE_RESOLVED',
  BRING_IN_REFUSED: 'TALLY_BRING_IN_REFUSED',
  BROUGHT_IN: 'TALLY_BROUGHT_IN',
  NIGHTLY: 'TALLY_NIGHTLY',
  SYNC_START: 'TALLY_SYNC_START',
  CONNECTION_CHANGED: 'TALLY_CONNECTION_CHANGED',
} as const;

export type TallyAuditAction = (typeof TALLY_AUDIT)[keyof typeof TALLY_AUDIT];

/**
 * Every person's step, in the same transaction as the step, read by analytics through v_activity_tally. The detail is plain
 * words: never a cost, never a voucher body, never an unmasked bank name.
 */
@Injectable()
export class TallyAuditService {
  async log(db: Db, companyId: string, actor: Pick<RequestUser, 'id' | 'roleCode'> | { id: string; roleCode?: string | null }, action: TallyAuditAction, detail: string, refs?: Record<string, unknown>) {
    await db.tallyAuditLog.create({
      data: {
        companyId,
        action,
        actorId: actor.id,
        actorRole: actor.roleCode || null,
        detail: detail.slice(0, 2000),
        refs: refs ? (JSON.parse(JSON.stringify(refs)) as Prisma.InputJsonValue) : Prisma.DbNull,
      },
    });
  }
}
