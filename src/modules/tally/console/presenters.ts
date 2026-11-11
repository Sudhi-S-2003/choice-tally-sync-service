// How jobs and differences are shown on the console (demo console.ts jobRow, diffView). No BigInt leaves here: JSON has none.
import { TallyConnection, TallyDifference, TallyJob } from '@prisma/client';
import { DIFFERENCE_KIND_LABEL, HOW_TO_FIX, KIND_LABEL, STATE_LABEL } from '../domain/labels';
import type { TallyErrorCode, TallyJobKind, TallyJobState } from '../domain/types';
import { ParsedVoucher, parseVoucher, plainLines, voucherTotal } from '../domain/xml';

export const fmtDate = (d: Date | null | undefined) => (d ? d.toISOString().slice(0, 10) : null);
export const fmtAt = (d: Date | null | undefined) => (d ? d.toISOString() : null);

/** The columns a job row shows: never the payload, which lists read without (GET /tally/jobs, the console). */
export const JOB_ROW_SELECT = {
  id: true, ref: true, kind: true, action: true, lane: true, docNo: true, docDate: true, party: true, voucherType: true, state: true, heldReason: true, attempts: true,
  errorCode: true, errorText: true, problem: true, origin: true, mode: true, createdAt: true, syncedAt: true, seq: true,
} as const;
export type JobRowSource = Pick<TallyJob, keyof typeof JOB_ROW_SELECT>;

export function jobRow(j: JobRowSource) {
  return {
    id: j.id,
    ref: j.ref,
    kind: j.kind,
    kindLabel: KIND_LABEL[j.kind as TallyJobKind],
    action: j.action,
    lane: j.lane,
    docNo: j.docNo,
    docDate: fmtDate(j.docDate),
    party: j.party,
    voucherType: j.voucherType,
    state: j.state,
    stateLabel: STATE_LABEL[j.state as TallyJobState],
    heldReason: j.heldReason,
    attempts: j.attempts,
    errorCode: j.errorCode,
    errorText: j.errorText,
    howToFix: j.errorCode ? HOW_TO_FIX[j.errorCode as TallyErrorCode] ?? null : null,
    problem: j.problem ?? null,
    origin: j.origin,
    mode: j.mode,
    createdAt: fmtAt(j.createdAt),
    syncedAt: fmtAt(j.syncedAt),
    seq: Number(j.seq),
  };
}
export type JobRow = ReturnType<typeof jobRow>;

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

/**
 * A difference with both sides as plain lines. `shown` is Tally's version: what it held when found. `names`: staff names by id
 * from auth's v_staff_directory (OwnerReaderService.staffNames), for who settled it.
 */
export function diffView(d: TallyDifference, job: TallyJob | null, names: Map<string, string> = new Map()) {
  const app = job ? parsedOf(job) : null;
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

export function connectionView(c: TallyConnection) {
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
    agentVersion: c.agentVersion,
    agentProduct: c.agentProduct,
    tallyReachable: c.tallyReachable,
    companyOpen: c.companyOpen,
    backup: c.backup,
    disabledAt: fmtAt(c.disabledAt),
  };
}
