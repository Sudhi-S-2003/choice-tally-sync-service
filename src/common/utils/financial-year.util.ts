// Shared helper for brief-5 parts 5-1 and 5-2. Copy this byte for byte (LF endings) to
// src/common/utils/financial-year.util.ts in every service that keys a number by financial year.
// The copies must stay md5-identical across services.

/**
 * The financial year (1 April to 31 March) a business date falls in, as its start year:
 * 2027-03-31 -> 2026, 2027-04-01 -> 2027.
 * A `date` column (no time) is read as its calendar day. A full timestamp is first turned into
 * the India calendar day (UTC + 5:30), so a document made at 00:10 IST on 1 April belongs to the new year.
 */
export function financialYearOf(value: Date | string): number {
  const day = indiaCalendarDay(value);
  const year = Number(day.slice(0, 4));
  const month = Number(day.slice(5, 7));
  return month >= 4 ? year : year - 1;
}

/** YYYY-MM-DD of a business date: a plain date string is kept, anything with a time is moved to India time. */
function indiaCalendarDay(value: Date | string): string {
  if (typeof value === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(value)) return value;
  const d = value instanceof Date ? value : new Date(value);
  if (Number.isNaN(d.getTime())) throw new Error(`financialYearOf: not a date: ${String(value)}`);
  if (isMidnightUtc(d)) return d.toISOString().slice(0, 10);
  return new Date(d.getTime() + 330 * 60 * 1000).toISOString().slice(0, 10);
}

/** A Prisma `@db.Date` value arrives as midnight UTC of its calendar day: keep that day as it is. */
function isMidnightUtc(d: Date): boolean {
  return d.getUTCHours() === 0 && d.getUTCMinutes() === 0 && d.getUTCSeconds() === 0 && d.getUTCMilliseconds() === 0;
}
