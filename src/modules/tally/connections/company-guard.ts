import { ConflictException } from '@nestjs/common';
import { Prisma } from '@prisma/client';
import { ERROR_CODES } from '../../../common/constants/business.constants';
import { PrismaService } from '../../../infrastructure/database/prisma.service';

/** Another book's active connection holds this Tally company (0.2.0 piece 12, the company pairing guard). */
export const takenRefusal = (name: string) =>
  new ConflictException({ error: ERROR_CODES.TALLY_COMPANY_TAKEN, message: `Another book's active connection already posts to the Tally company "${name.slice(0, 200)}" (by its name or its GUID): one Tally company never takes the vouchers of two books.` });

/**
 * Refused when another company's active connection holds this Tally company, by its name (Tally compares names without regard to
 * case) or by its GUID. One statement on the two partial unique indexes, which also hold the rule across pods (the init migration).
 */
export async function assertCompanyFree(db: Prisma.TransactionClient | PrismaService, companyId: string, name: string, guid: string | null): Promise<void> {
  const rows = await db.$queryRaw<{ companyId: string }[]>`
    SELECT "companyId" FROM tally_connections
     WHERE status = 'ACTIVE' AND "companyId" <> ${companyId} AND (lower("tallyCompanyName") = lower(${name}) OR ("tallyCompanyGuid" IS NOT NULL AND "tallyCompanyGuid" = ${guid}))
     LIMIT 1`;
  if (rows.length) throw takenRefusal(name);
}

