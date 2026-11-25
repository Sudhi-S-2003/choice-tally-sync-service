import { Prisma } from '@prisma/client';
import { fromDbDate, toDbDate } from '../../../common/utils/date.util';

type Db = Prisma.TransactionClient;

/**
 * Days whose totals must be counted again (P4 6.2), marked in the transaction that changed a job or a link of them: one marker
 * row per day, so however much changes on a day the mark is one row. Sorted, so two transactions never wait for each other.
 */
export async function markDirty(db: Db, companyId: string, mode: string, days: (Date | null | undefined)[]): Promise<void> {
  const wanted = [...new Set(days.filter((d): d is Date => !!d).map((d) => fromDbDate(d)))].sort();
  for (const d of wanted) {
    const day = toDbDate(d);
    await db.tallyDayTotal.upsert({
      where: { companyId_mode_day_dimension_key: { companyId, mode: mode as any, day, dimension: 'DAY', key: '' } },
      create: { companyId, mode: mode as any, day, dimension: 'DAY', key: '', dirty: true },
      update: { dirty: true },
    });
  }
}
