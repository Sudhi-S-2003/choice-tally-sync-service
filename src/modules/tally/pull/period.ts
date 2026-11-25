// The period open on Tally's screen. A voucher collection holds only its vouchers, whatever dates are asked for (measured: SVFROMDATE
// and SVTODATE are ignored), so "not there" is said of a date only when the same answer shows vouchers on both sides of it. Pure.
import { TallyConnection } from '@prisma/client';
import { formatBusinessDate, fromDbDate } from '../../../common/utils/date.util';
import { HIDDEN_MAX_PAUSE_MS } from '../domain/rules';

type Hidden = Pick<TallyConnection, 'hiddenFrom' | 'hiddenTo' | 'hiddenUntil'>;

/** No beginning, no end. */
export const FIRST_DAY = '1900-01-01';
export const LAST_DAY = '9999-12-31';

/**
 * Whether an answer that showed these dates shows this one too: one on or before it and one on or after it, the period being one
 * span. A side on which nothing is known could not be asked for, and is not asked of the answer.
 */
export function covers(shown: string[], date: string, sides: { before: boolean; after: boolean } = { before: true, after: true }): boolean {
  return (!sides.before || shown.some((d) => d <= date)) && (!sides.after || shown.some((d) => d >= date));
}

/** The dates an answer proves nothing of: beyond the side on which nothing was shown; the date alone when neither side was. */
export function hiddenDates(shown: string[], date: string): { from: string; to: string } {
  const before = shown.some((d) => d <= date);
  const after = shown.some((d) => d >= date);
  return { from: after && !before ? FIRST_DAY : date, to: before && !after ? LAST_DAY : date };
}

/** Nothing of this date is sent now: the open period did not show it when it was last looked at. */
export const isHidden = (c: Hidden, date: Date | null, now: Date): boolean =>
  !!date && !!c.hiddenFrom && !!c.hiddenTo && !!c.hiddenUntil && c.hiddenUntil > now && date >= c.hiddenFrom && date <= c.hiddenTo;

/** Not shown when it was last looked at, or due to be looked at again now: what people are told of. */
export const stillHidden = (c: Hidden, now: Date): boolean => !!c.hiddenFrom && !!c.hiddenUntil && now.getTime() - c.hiddenUntil.getTime() < HIDDEN_MAX_PAUSE_MS;

/** In words for people: what is not shown, and what to do. */
export function hiddenText(c: Hidden): string {
  const from = fromDbDate(c.hiddenFrom)!;
  const to = fromDbDate(c.hiddenTo)!;
  const dates = from === FIRST_DAY ? `up to ${formatBusinessDate(to)}` : to === LAST_DAY ? `${formatBusinessDate(from)} and later` : from === to ? formatBusinessDate(from) : `${formatBusinessDate(from)} to ${formatBusinessDate(to)}`;
  return `The period open in Tally does not show ${dates}: nothing dated then is sent. Set the period in Tally to the whole financial year (Alt+F2)`;
}
