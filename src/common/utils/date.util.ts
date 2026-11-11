import { BUSINESS_TZ_OFFSET_MINUTES } from '../constants/business.constants';

const DAY_MS = 24 * 60 * 60 * 1000;
const OFFSET_MS = BUSINESS_TZ_OFFSET_MINUTES * 60 * 1000;

/**
 * Business date (YYYY-MM-DD) of an instant in the configured business timezone (IST by default).
 */
export function businessDate(at: Date = new Date()): string {
  return new Date(at.getTime() + OFFSET_MS).toISOString().slice(0, 10);
}

/**
 * Value for a Postgres DATE column representing a business date.
 */
export function toDbDate(date: string): Date {
  return new Date(`${date}T00:00:00.000Z`);
}

export function formatDbDate(date: Date | null | undefined): string | null {
  return date ? date.toISOString().slice(0, 10) : null;
}

/**
 * UTC instant range [start, end) covering a whole business day.
 */
export function businessDayRange(date: string): { start: Date; end: Date } {
  const start = new Date(toDbDate(date).getTime() - OFFSET_MS);
  return { start, end: new Date(start.getTime() + DAY_MS) };
}

/** A business date `days` later (or earlier, when negative). */
export function addDays(date: string, days: number): string {
  return new Date(toDbDate(date).getTime() + days * DAY_MS).toISOString().slice(0, 10);
}

/** Whole days from `from` to `to`, both business dates. */
export function daysBetween(from: string, to: string): number {
  return Math.round((toDbDate(to).getTime() - toDbDate(from).getTime()) / DAY_MS);
}

/** The Monday of a business date's week. */
export function weekStart(date: string): string {
  const day = toDbDate(date).getUTCDay();
  return addDays(date, -((day + 6) % 7));
}

export const monthStart = (date: string): string => `${date.slice(0, 7)}-01`;

/** The first and last business dates of the month before this one. */
export function lastMonth(date: string): { from: string; to: string } {
  const to = addDays(monthStart(date), -1);
  return { from: monthStart(to), to };
}
