// How jobs and differences are shown on the console (demo console.ts jobRow, diffView). No BigInt leaves here: JSON has none.
import { createHash } from 'crypto';
import { TallyConnection, TallyDifference, TallyJob, TallyPullCursor, TallyReadTemplate, TallyVoucherLink } from '@prisma/client';
import { fromDbDate } from '../../../common/utils/date.util';
import { isUuid } from '../../../common/utils/uuidv7.util';
import { CHOICE_TEXT, DIFFERENCE_KIND_LABEL, HOW_TO_FIX, KIND_LABEL, NOT_CHECKED_LABEL, STATE_LABEL } from '../domain/labels';
import type { TallyErrorCode, TallyJobKind, TallyJobState } from '../domain/types';
import { expectedStatutory } from '../domain/reconcile';
import { hiddenText } from '../pull/period';
import { READ_KIND_LABEL } from '../pull/read-templates';
import { ParsedVoucher, parseVoucher, plainLines, voucherTotal } from '../domain/xml';
import { reportFailingOf, reportFailingText } from '../domain/report-failing';
import { CircuitState, connectorStateView } from '../domain/connector-state';
import { connectorUpdateOf, DEFAULT_MIN_CONNECTOR_VERSION } from '../connector/connector-version';

/** A @db.Date value as its business date, YYYY-MM-DD (date.util fromDbDate); null stays null. */
export const fmtDate = (d: Date | null | undefined) => fromDbDate(d);
export const fmtAt = (d: Date | null | undefined) => (d ? d.toISOString() : null);

/** The columns a job row shows: never the payload, which lists read without (GET /tally/jobs, the console). */
export const JOB_ROW_SELECT = {
  id: true, ref: true, kind: true, action: true, lane: true, docNo: true, docDate: true, party: true, voucherType: true, state: true, heldReason: true, attempts: true,
  errorCode: true, errorText: true, problem: true, origin: true, mode: true, createdAt: true, syncedAt: true, seq: true, masterCheck: true, leasedAt: true, step: true, notCheckedSince: true, voucherNo: true, tallyNumber: true,
} as const;
export type JobRowSource = Pick<TallyJob, keyof typeof JOB_ROW_SELECT>;

/** A step Tally has been at for a while: the connector holds it, and says so in its hellos. */
function workingOn(j: Pick<JobRowSource, 'state' | 'step' | 'leasedAt'>, now = new Date()) {
  if (j.state !== 'SENDING' || !j.leasedAt) return null;
  const minutes = Math.floor((now.getTime() - j.leasedAt.getTime()) / 60_000);
  return minutes < 1 ? null : { step: j.step, since: j.leasedAt.toISOString(), minutes, text: `Tally has been working on this for ${minutes} minute${minutes === 1 ? '' : 's'}.` };
}

/** Confirmed, then Tally stopped, and the read-back after the stop could not be made: said until Tally shows it. */
function notCheckedOf(j: Pick<JobRowSource, 'state' | 'notCheckedSince'>) {
  if (!j.notCheckedSince || (j.state !== 'SYNCED' && j.state !== 'VERIFIED')) return null;
  return { since: j.notCheckedSince.toISOString(), text: 'Tally confirmed this and stopped soon after. It could not be read again since, so whether Tally kept it is not known. Resume the reads, or look in Tally; the night check finds it too.' };
}

/**
 * The number a person knows the document by. One with no number of its own (a receipt: Tally gives it) is kept under its id, which
 * nobody can read: Tally's number once it came, till then words (16 Dec 2026). A sale sent without a number, for Tally to give one, shows
 * that number with its order's beside it: its later alteration is listed by the number alone, and the two looked like two sales.
 */
export const NUMBER_PENDING = 'Number pending from Tally';
export const shownNo = (j: Pick<JobRowSource, 'docNo' | 'voucherNo' | 'tallyNumber'>) => {
  if (isUuid(j.docNo)) return j.tallyNumber ?? j.voucherNo ?? NUMBER_PENDING;
  return j.voucherNo === null && j.tallyNumber && j.tallyNumber !== j.docNo ? `${j.tallyNumber} (${j.docNo})` : j.docNo;
};

export function jobRow(j: JobRowSource) {
  const notChecked = notCheckedOf(j);
  return {
    id: j.id,
    ref: j.ref,
    kind: j.kind,
    kindLabel: KIND_LABEL[j.kind as TallyJobKind],
    action: j.action,
    lane: j.lane,
    docNo: shownNo(j),
    docDate: fmtDate(j.docDate),
    party: j.party,
    voucherType: j.voucherType,
    state: j.state,
    stateLabel: notChecked ? NOT_CHECKED_LABEL : STATE_LABEL[j.state as TallyJobState],
    notChecked,
    heldReason: j.heldReason,
    attempts: j.attempts,
    errorCode: j.errorCode,
    errorText: j.errorText,
    howToFix: j.errorCode ? HOW_TO_FIX[j.errorCode as TallyErrorCode] ?? null : null,
    problem: j.problem ?? null,
    working: workingOn(j),
    // A ledger or item that is not as it should be in Tally: { tag, label, app, agreed, tally }[]
    masterFields: (j.masterCheck as { diffs?: unknown[] } | null)?.diffs ?? null,
    origin: j.origin,
    mode: j.mode,
    createdAt: fmtAt(j.createdAt),
    syncedAt: fmtAt(j.syncedAt),
    seq: Number(j.seq),
  };
}

/** The voucher a job is judged by: Tally's version once accepted, else what it sends. Masters have none. */
export function parsedOf(j: Pick<TallyJob, 'compareTo' | 'payloadXml'>): ParsedVoucher | null {
  if (j.compareTo) return j.compareTo as unknown as ParsedVoucher;
  if (!j.payloadXml.startsWith('<VOUCHER')) return null;
  try {
    return parseVoucher(j.payloadXml);
  } catch {
    return null;
  }
}

/** What a job says of its document's IRN and e-way bill, and whether that is all the app has (a brought-in one is Tally's own). */
export const statutoryOfJob = (j: Pick<TallyJob, 'compareTo' | 'payloadXml' | 'broughtIn'>) => ({
  sent: expectedStatutory(parsedOf({ compareTo: null, payloadXml: j.payloadXml }), (j.compareTo as unknown as ParsedVoucher | null) ?? null),
  whole: !j.broughtIn,
});

/** Which version of Tally's entry a difference shows: named back (`seen`) when it is settled, so a newer one is never settled unseen. */
export const shownVersion = (d: Pick<TallyDifference, 'tally'>) => createHash('sha256').update(JSON.stringify(d.tally)).digest('hex').slice(0, 16);

/** What a difference's view needs beside the judged job: the voucher as last read, and the app's change that waits for it. */
export interface DiffContext {
  link?: Pick<TallyVoucherLink, 'foreignRef' | 'lastReadAt' | 'deleted' | 'mark'> | null;
  waiting?: TallyJob | null;
}

/** What each choice will do, for the ones this difference has (P4 section 7). */
function choicesOf(d: Pick<TallyDifference, 'kind' | 'state'>) {
  if (d.state !== 'OPEN' && d.state !== 'BRINGING_IN') return [];
  return (Object.keys(CHOICE_TEXT) as (keyof typeof CHOICE_TEXT)[]).flatMap((choice) => {
    const does = CHOICE_TEXT[choice][d.kind];
    return does ? [{ choice, does }] : [];
  });
}

/**
 * A difference with both sides as plain lines. `shown` is Tally's version: what it held when found, or since. `names`: staff
 * names by id from auth's v_staff_directory (OwnerReaderService.staffNames), for who settled it. With it, when each side was
 * read, the app's change that waits, and what each choice will do.
 */
export function diffView(d: TallyDifference, job: TallyJob | null, names: Map<string, string> = new Map(), ctx: DiffContext = {}) {
  const app = job ? parsedOf(job) : null;
  const waiting = ctx.waiting ? parsedOf({ compareTo: null, payloadXml: ctx.waiting.payloadXml }) : null;
  const agreed = d.agreed as unknown as ParsedVoucher | null;
  const shown = d.tally as unknown as ParsedVoucher;
  return {
    id: d.id,
    companyId: d.companyId,
    mode: d.mode,
    kind: d.kind,
    state: d.state,
    voucherLinkId: d.voucherLinkId,
    jobRef: d.jobRef,
    docNo: d.docNo,
    voucherType: d.voucherType,
    number: d.number,
    date: fmtDate(d.date),
    party: d.party,
    foundAt: fmtAt(d.foundAt),
    foundBy: d.foundBy,
    tally: shown,
    version: shownVersion(d),
    // An IRN or e-way bill number that differs: serious, and shown field by field. tallyStatutory is what Tally holds of them
    cause: d.cause,
    statutory: d.statutory ?? null,
    tallyStatutory: shown?.statutory ?? null,
    refusedReason: d.refusedReason,
    bringIn: bringInView(d.bringIn),
    note: d.note,
    appEffect: d.appEffect,
    settledBy: d.settledBy,
    settledAt: fmtAt(d.settledAt),
    settledByName: d.settledBy ? names.get(d.settledBy) ?? null : null,
    kindLabel: DIFFERENCE_KIND_LABEL[d.kind] ?? d.kind,
    tallyTotal: shown ? voucherTotal(shown) : null,
    appTotal: app ? voucherTotal(app) : null,
    appLines: app ? plainLines(app) : null,
    tallyLines: shown ? plainLines(shown) : [],
    jobId: job?.id ?? null,
    tallyReadAt: fmtAt(ctx.link?.lastReadAt ?? d.foundAt),
    appAt: fmtAt(job?.syncedAt ?? job?.createdAt),
    foreignReference: ctx.link?.foreignRef ?? null,
    agreedLines: agreed ? plainLines(agreed) : null,
    waiting: ctx.waiting ? { jobId: ctx.waiting.id, action: ctx.waiting.action, state: ctx.waiting.state, total: waiting ? voucherTotal(waiting) : null, lines: waiting ? plainLines(waiting) : null } : null,
    choices: choicesOf(d),
  };
}

/** Stage 3: the owner steps of a bring-in and which are done, by name and document number. Never a body: no amounts. */
function bringInView(raw: unknown) {
  const s = raw as { steps?: { step: string }[]; done?: { step: string; docNo: string | null }[]; failedStep?: string | null; undone?: string[] } | null;
  if (!s || !Array.isArray(s.steps)) return null;
  return {
    steps: s.steps.map((x) => x.step),
    done: (s.done ?? []).map((x) => ({ step: x.step, docNo: x.docNo ?? null })),
    failedStep: s.failedStep ?? null,
    undone: s.undone ?? [],
  };
}

/** A result the connector could not report, as the console shows it: the job, the step, the tries and the words. */
export function resultNotReportedView(raw: unknown) {
  const r = reportFailingOf(raw);
  return r ? { jobId: r.jobId, step: r.step, tries: r.tries, since: r.since, status: r.status, code: r.code, text: reportFailingText(r) } : null;
}

/** A connection as the console shows it. `minimum`: MIN_CONNECTOR_VERSION, for "update required / available" (0.2.0 step 3-4). */
export function connectionView(c: TallyConnection, minimum = DEFAULT_MIN_CONNECTOR_VERSION) {
  return {
    id: c.id,
    companyId: c.companyId,
    clientId: c.clientId,
    tallyCompanyName: c.tallyCompanyName,
    tallyCompanyGuid: c.tallyCompanyGuid,
    mode: c.mode,
    status: c.status,
    syncStart: fmtAt(c.syncStart),
    baselineAt: fmtAt(c.baselineAt),
    paused: c.paused,
    createdAt: fmtAt(c.createdAt),
    lastHelloAt: fmtAt(c.lastHelloAt),
    connectorVersion: c.connectorVersion,
    // REQUIRED (no jobs until updated), AVAILABLE or CURRENT against the minimum and the latest this release knows of; null before a hello
    connectorUpdate: connectorUpdateOf(c.connectorVersion, minimum),
    connectorProduct: c.connectorProduct,
    tallyVersion: c.tallyVersion,
    // Why Tally does not answer as it should (0.2.0 3-2): NOT_RUNNING, NOT_ANSWERING or SLOW with the connector's words; null when it does
    tallyTrouble: c.tallyTrouble,
    tallyTroubleText: c.tallyTroubleText,
    // A result the connector could not report (0.2.0 3-2), with the words the RESULT_NOT_REPORTED alert uses; null when none
    resultNotReported: resultNotReportedView(c.reportFailing),
    // The connector's journal (steps not reported yet, since when) and its circuit toward Tally (0.2.0 3-3); null until it has said them
    connectorState: connectorStateView({ journalPending: c.journalPending, oldestPendingAt: c.oldestPendingAt, circuit: c.circuit as CircuitState | null, circuitSince: c.circuitSince }, fmtAt),
    tallyReachable: c.tallyReachable,
    companyOpen: c.companyOpen,
    backup: c.backup,
    disabledAt: fmtAt(c.disabledAt),
    epoch: c.epoch,
    countersAt: fmtAt(c.counterAt),
    watch: c.watch ?? null,
    stops: (c.stopTimes ?? []).map((t) => t.toISOString()),
    breakerAt: fmtAt(c.breakerAt),
    breakerReason: c.breakerReason,
    heldCode: c.heldCode,
    heldAt: fmtAt(c.heldAt),
    heldReason: c.heldReason,
    // Nothing is sent until Tally's history is checked (a stop, a restart, a silence); after a restore, until what was sent before it is compared
    historyCheckSince: fmtAt(c.recheckSince),
    restoreToCompare: c.priorToCheck,
    // The dates the period open in Tally did not show, since when, and when it is looked at again
    notShown: c.hiddenFrom && c.hiddenTo ? { from: fmtDate(c.hiddenFrom), to: fmtDate(c.hiddenTo), since: fmtAt(c.hiddenSince), again: fmtAt(c.hiddenUntil), text: hiddenText(c) } : null,
    // 0.2.0 piece 12: the paired company loaded with another GUID (nothing sent or read meanwhile), with why; the last second copy of the
    // connector refused; the earliest the sync start may move back to
    guidRefused: c.guidRefused ? { since: fmtAt(c.guidRefusedAt), text: c.guidRefused } : null,
    connectorMachine: c.connectorMachine,
    secondCopy: c.duplicateAt ? { at: fmtAt(c.duplicateAt), machine: c.duplicateMachine } : null,
    syncStartFloor: fmtAt(c.syncStartFloor),
  };
}

/** One stream of the pull, as GET /tally/pull shows it. */
export function pullView(c: TallyPullCursor) {
  return {
    id: c.id, stream: c.stream, tile: c.tile || null, epoch: c.epoch, state: c.state, position: Number(c.position), upper: c.upper != null ? Number(c.upper) : null, rows: c.rows, unread: c.skipped, lastMs: c.lastMs,
    lastAt: fmtAt(c.lastAt), attempts: c.attempts, errorCode: c.lastErrorCode, parkedAt: fmtAt(c.parkedAt), updatedAt: fmtAt(c.updatedAt),
  };
}

/**
 * One read template, as GET /tally/read-templates shows it (0.2.0 step 5-4). `measured` false: the time is still the T0 figure
 * it was given at install (no read of it has run here yet); a template with no time at all has `p95Ms` null.
 */
export function readTemplateView(t: TallyReadTemplate) {
  return {
    kind: t.kind, label: READ_KIND_LABEL[t.kind] ?? t.kind, costClass: t.costClass, growsWithBooks: t.growsWithBooks, measured: t.runs > 0,
    lastMs: t.lastMs, lastAt: fmtAt(t.lastAt), p95Ms: t.p95Ms, runs: t.runs,
    suspect: t.suspect, suspectAt: fmtAt(t.suspectAt), suspectReason: t.suspectReason, releasedAt: fmtAt(t.releasedAt), releasedBy: t.releasedBy,
  };
}
