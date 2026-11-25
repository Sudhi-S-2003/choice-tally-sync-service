import { BadRequestException } from '@nestjs/common';

/**
 * The date module (P9, choice-doc plans/DATES-AND-TIME.md section 12): the same file in every service, checked by the shared case
 * file test/fixtures/dates.golden.json. Built on Temporal (Node 26), with IANA zone names only: no fixed offset, and never the
 * machine's zone. Every function that depends on a zone takes it last, defaulting to the business zone.
 *
 * Three kinds of value: an instant (a moment: `Date` at the Prisma edge, an RFC 3339 string with its offset, or a
 * `Temporal.Instant`); a business date (`YYYY-MM-DD` on the company's calendar, never a JS `Date`); and the business zone's wall
 * clock (`wallClock`), for rules such as "from 09:00".
 */

// Temporal ships with Node 26, but TypeScript 5.9 has no types for it yet: the parts this module uses, until it does
declare global {
  namespace Temporal {
    interface Instant {
      readonly epochMilliseconds: number;
      toZonedDateTimeISO(timeZone: string): ZonedDateTime;
      toString(): string;
    }
    interface ZonedDateTime {
      readonly timeZoneId: string;
      readonly hour: number;
      readonly minute: number;
      readonly second: number;
      /** The zone's offset at that moment, "+05:30" */
      readonly offset: string;
      readonly epochMilliseconds: number;
      toPlainDate(): PlainDate;
      toInstant(): Instant;
    }
    interface PlainDate {
      readonly year: number;
      readonly month: number;
      readonly day: number;
      /** 1 is Monday, 7 is Sunday */
      readonly dayOfWeek: number;
      add(duration: { days?: number; months?: number; years?: number }): PlainDate;
      until(other: PlainDate | string, options?: { largestUnit?: 'days' }): { readonly days: number };
      toZonedDateTime(item: string | { timeZone: string; plainTime?: string }): ZonedDateTime;
      toString(): string;
    }
    const Instant: { from(item: string): Instant; fromEpochMilliseconds(epochMilliseconds: number): Instant };
    const PlainDate: { from(item: string): PlainDate };
    const Now: { instant(): Instant; zonedDateTimeISO(timeZone: string): ZonedDateTime };
  }
}

if (typeof Temporal === 'undefined') {
  throw new Error('Temporal is not available: the date module needs Node 26 or later.');
}

/** A business date: YYYY-MM-DD on the company's calendar. */
export type BusinessDate = string;

/** A moment as the module takes it: a Date (the Prisma edge), an RFC 3339 string with its offset, or a Temporal.Instant. */
export type InstantLike = Date | string | Temporal.Instant;

const DATE_PATTERN = /^\d{4}-\d{2}-\d{2}$/;
const INSTANT_PATTERN = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?(Z|[+-]\d{2}:\d{2})$/;
const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

/**
 * An IANA time zone name Temporal knows: `Asia/Kolkata`, `America/New_York`, `UTC` (aliases such as `Asia/Calcutta`, and any
 * case, are accepted). Refused: offsets (`+05:30`), abbreviations and legacy names without a region (`IST`, `EST`, `GMT`), and
 * unknown names. Temporal, not `Intl.supportedValuesOf('timeZone')`, decides: that list holds CLDR's names, which leave out
 * `Asia/Kolkata` (it lists `Asia/Calcutta`) and `UTC`.
 */
export function isTimeZone(name: unknown): name is string {
  if (typeof name !== 'string') return false;
  const zone = name.trim();
  if (!zone.includes('/') && zone.toUpperCase() !== 'UTC') return false;
  if (/^[+\-−]?\d/.test(zone)) return false;
  try {
    Temporal.Now.zonedDateTimeISO(zone);
    return true;
  } catch {
    return false;
  }
}

/** The zone's name as Temporal spells it ("asia/kolkata" is "Asia/Kolkata"), or an error that stops the service starting. */
function checkedZone(name: string): string {
  if (!isTimeZone(name)) {
    throw new Error(`BUSINESS_TIME_ZONE "${name}" is not an IANA time zone name such as Asia/Kolkata: the service does not start.`);
  }
  return Temporal.Now.zonedDateTimeISO(name.trim()).timeZoneId;
}

/** The business zone: BUSINESS_TIME_ZONE, Asia/Kolkata when unset. Checked once, when the service starts. */
export const BUSINESS_ZONE: string = checkedZone(process.env.BUSINESS_TIME_ZONE || 'Asia/Kolkata');

const invalidDate = (value: unknown, expected: string) =>
  new BadRequestException({ error: 'INVALID_DATE', message: `${JSON.stringify(value)} is not ${expected}` });

/** True for a real calendar date written exactly YYYY-MM-DD. */
export function isRealDate(s: unknown): s is BusinessDate {
  if (typeof s !== 'string' || !DATE_PATTERN.test(s)) return false;
  try {
    Temporal.PlainDate.from(s);
    return true;
  } catch {
    return false;
  }
}

/** A business date checked strictly: YYYY-MM-DD and a real day, else 400 INVALID_DATE. */
export function parseBusinessDate(s: unknown): BusinessDate {
  if (!isRealDate(s)) throw invalidDate(s, 'a date: use YYYY-MM-DD, for example 2026-11-22');
  return s;
}

/** An RFC 3339 instant with its offset (Z or ±hh:mm) as a Date for the Prisma edge, else 400 INVALID_DATE. */
export function parseInstant(s: unknown): Date {
  const invalid = () => invalidDate(s, 'a time with its offset: use RFC 3339, for example 2026-11-22T10:05:00.000Z');
  if (typeof s !== 'string' || !INSTANT_PATTERN.test(s)) throw invalid();
  try {
    return new Date(Temporal.Instant.from(s).epochMilliseconds);
  } catch {
    throw invalid();
  }
}

function toInstant(instant: InstantLike): Temporal.Instant {
  if (instant instanceof Date) {
    if (Number.isNaN(instant.getTime())) throw new RangeError('Invalid Date');
    return Temporal.Instant.fromEpochMilliseconds(instant.getTime());
  }
  if (typeof instant === 'string') return Temporal.Instant.fromEpochMilliseconds(parseInstant(instant).getTime());
  return instant;
}

const plainDate = (d: BusinessDate) => Temporal.PlainDate.from(parseBusinessDate(d));

/** The business date of an instant in the zone. */
export function businessDateOf(instant: InstantLike, zone: string = BUSINESS_ZONE): BusinessDate {
  return toInstant(instant).toZonedDateTimeISO(zone).toPlainDate().toString();
}

/** Today's business date in the zone (`now` is for tests and for one moment shared by a whole request). */
export function businessToday(zone: string = BUSINESS_ZONE, now: InstantLike = Temporal.Now.instant()): BusinessDate {
  return businessDateOf(now, zone);
}

/** The moment the business day starts in the zone, as a Date (UTC). A day of 23 or 25 hours starts where it really starts. */
export function startOfBusinessDay(date: BusinessDate, zone: string = BUSINESS_ZONE): Date {
  return new Date(plainDate(date).toZonedDateTime(zone).epochMilliseconds);
}

/**
 * Inclusive business dates as a half-open range of instants: `gte` the start of `from`, `lt` the start of the day after `to`, in
 * the zone. Either end may be left out. 400 INVALID_DATE_RANGE when `from` is after `to`; 400 INVALID_DATE for a malformed date.
 */
export function dayRange(from?: BusinessDate, to?: BusinessDate, zone: string = BUSINESS_ZONE): { gte?: Date; lt?: Date } {
  if (from) parseBusinessDate(from);
  if (to) parseBusinessDate(to);
  if (from && to && from > to) {
    throw new BadRequestException({ error: 'INVALID_DATE_RANGE', message: 'from must be on or before to' });
  }
  return {
    ...(from ? { gte: startOfBusinessDay(from, zone) } : {}),
    ...(to ? { lt: startOfBusinessDay(addDays(to, 1), zone) } : {}),
  };
}

/** The zone's wall clock: its business date and the minutes since its midnight, for sweeps such as "from 09:00" (540). */
export function wallClock(zone: string = BUSINESS_ZONE, now: InstantLike = Temporal.Now.instant()): { date: BusinessDate; minutes: number } {
  const zoned = toInstant(now).toZonedDateTimeISO(zone);
  return { date: zoned.toPlainDate().toString(), minutes: zoned.hour * 60 + zoned.minute };
}

/** `n` calendar days after `d` (before it when negative): calendar days, never 24-hour blocks. */
export function addDays(d: BusinessDate, n: number): BusinessDate {
  return plainDate(d).add({ days: n }).toString();
}

/** `n` months after `d`; past a shorter month's end, its last day (31 Jan + 1 month is 28 or 29 Feb). */
export function addMonths(d: BusinessDate, n: number): BusinessDate {
  return plainDate(d).add({ months: n }).toString();
}

/** Whole calendar days from `a` to `b`: positive when `b` is later. */
export function daysBetween(a: BusinessDate, b: BusinessDate): number {
  return plainDate(a).until(plainDate(b), { largestUnit: 'days' }).days;
}

/** The Monday of `d`'s week. */
export function weekStart(d: BusinessDate): BusinessDate {
  const date = plainDate(d);
  return date.add({ days: 1 - date.dayOfWeek }).toString();
}

/** The first day of `d`'s month. */
export function monthStart(d: BusinessDate): BusinessDate {
  return `${parseBusinessDate(d).slice(0, 7)}-01`;
}

/** The Indian financial year of `d`: 1 April to 31 March, labelled "2026-27". */
export function financialYearOf(d: BusinessDate): { label: string; start: BusinessDate; end: BusinessDate } {
  const date = plainDate(d);
  const first = date.month >= 4 ? date.year : date.year - 1;
  const pad = (n: number, width: number) => String(n).padStart(width, '0');
  return { label: `${pad(first, 4)}-${pad((first + 1) % 100, 2)}`, start: `${pad(first, 4)}-04-01`, end: `${pad(first + 1, 4)}-03-31` };
}

/** A business date for a `@db.Date` column: UTC midnight of that day is the Prisma convention. */
export function toDbDate(d: BusinessDate): Date {
  return new Date(Temporal.PlainDate.from(parseBusinessDate(d)).toZonedDateTime('UTC').epochMilliseconds);
}

/** A `@db.Date` value back to its business date (a raw reader's YYYY-MM-DD text is taken as it is); null stays null. */
export function fromDbDate(date: Date | BusinessDate): BusinessDate;
export function fromDbDate(date: Date | BusinessDate | null | undefined): BusinessDate | null;
export function fromDbDate(date: Date | BusinessDate | null | undefined): BusinessDate | null {
  if (date === null || date === undefined) return null;
  if (typeof date === 'string') return parseBusinessDate(date);
  return businessDateOf(date, 'UTC');
}

/** "22 Nov 2026": the same day for everyone, never converted. Month names from a fixed table, never the platform's locale data. */
export function formatBusinessDate(d: BusinessDate): string {
  const date = plainDate(d);
  return `${String(date.day).padStart(2, '0')} ${MONTHS[date.month - 1]} ${String(date.year).padStart(4, '0')}`;
}

/** "22 Nov 2026, 3:35 pm": an instant on the zone's clock (the business zone unless one is named). */
export function formatInstant(instant: InstantLike, zone: string = BUSINESS_ZONE): string {
  const zoned = toInstant(instant).toZonedDateTimeISO(zone);
  const hour = zoned.hour % 12 === 0 ? 12 : zoned.hour % 12;
  return `${formatBusinessDate(zoned.toPlainDate().toString())}, ${hour}:${String(zoned.minute).padStart(2, '0')} ${zoned.hour < 12 ? 'am' : 'pm'}`;
}
