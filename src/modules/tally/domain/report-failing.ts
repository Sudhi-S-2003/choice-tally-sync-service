// A step's result the connector could not report (0.2.0 3-2): Tally answered, the connector keeps the answer in its journal and keeps
// trying to report it. After 10 failed tries each hello names it (journal.reportFailing) until the report is taken; the connection keeps
// the last one named (tally_connections.reportFailing), the console shows it and the RESULT_NOT_REPORTED alert says it once.

export interface ReportFailing {
  jobId: string;
  step: 'IMPORT' | 'LOOKUP' | 'READ_BACK';
  tries: number;
  /** The first failed try, as the connector wrote it. */
  since: string;
  /** The last refusal's HTTP status and error code; null when no answer came at all. */
  status: number | null;
  code: string | null;
}

const STEPS = ['IMPORT', 'LOOKUP', 'READ_BACK'];

/** What is kept of a hello's journal.reportFailing, or of the column: only these plain values, null when it is not one. */
export function reportFailingOf(raw: unknown): ReportFailing | null {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return null;
  const r = raw as Record<string, unknown>;
  if (typeof r.jobId !== 'string' || r.jobId.length > 64 || typeof r.step !== 'string' || !STEPS.includes(r.step)) return null;
  if (!Number.isSafeInteger(r.tries) || (r.tries as number) < 1 || typeof r.since !== 'string' || r.since.length > 40) return null;
  return {
    jobId: r.jobId,
    step: r.step as ReportFailing['step'],
    tries: r.tries as number,
    since: r.since,
    status: Number.isInteger(r.status) ? (r.status as number) : null,
    code: typeof r.code === 'string' ? r.code.slice(0, 60) : null,
  };
}

const STEP_WORDS: Record<ReportFailing['step'], string> = { IMPORT: 'send', LOOKUP: 'look-up', READ_BACK: 'read-back' };

/** The plain words for it: the console's line and the alert's detail. */
export function reportFailingText(r: ReportFailing): string {
  const last = r.status != null ? ` (last answer ${r.status}${r.code ? ` ${r.code}` : ''})` : r.code ? ` (last answer ${r.code})` : ' (no answer)';
  return `The connector could not report the ${STEP_WORDS[r.step]} result of job ${r.jobId} after ${r.tries} tries${last}. Tally may already hold what was sent; the connector keeps trying.`;
}
