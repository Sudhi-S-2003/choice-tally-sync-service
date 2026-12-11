import { Prisma } from '@prisma/client';

/**
 * The app's own voucher CREATEs sent without a number that Tally has not numbered yet (0.2.0 step 3-3, "keep the ERP working while
 * Tally is down"): the console's numbersWaiting and its list (GET /tally/jobs?view=numbers-waiting), and the numbers-waiting alert.
 * Word for word the predicate of the partial index tally_jobs_numbers_waiting, on alias t, literal so the planner can prove the index
 * (a bound parameter could not). A voucher leaves it when its read-back stores Tally's number (tallyNumber) or it stops waiting.
 */
export const NUMBERS_WAITING = Prisma.raw(`t.lane = 'VOUCHER' AND t.action = 'CREATE' AND t.origin = 'APP' AND t."voucherNo" IS NULL AND t."tallyNumber" IS NULL AND t.state IN ('QUEUED', 'HELD', 'SENDING', 'FAILED', 'DLQ')`);
