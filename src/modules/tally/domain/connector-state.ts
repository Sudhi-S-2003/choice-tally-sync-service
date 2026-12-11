// The connector's state seen from the cloud (0.2.0 step 3-3, TALLY-LINK-FIXES section 2): every hello and every counters report says
// how many steps its journal holds that the service has not taken yet (one at most: one step at a time), since when the oldest waits,
// and its circuit toward Tally. The connection keeps them (tally_connections journalPending, oldestPendingAt, circuit, circuitSince);
// the console shows them, so a stuck connector is seen without guessing. No new route: the calls the connector makes anyway.

/** The connector's circuit toward Tally: CLOSED (it sends), OPEN (Tally is not running or not answering: nothing is sent but the
 * company list that probes it), HALF_OPEN (Tally came back: the first requests go slowly, with a longer rest between them). */
export const CIRCUIT_STATES = ['CLOSED', 'OPEN', 'HALF_OPEN'] as const;
export type CircuitState = (typeof CIRCUIT_STATES)[number];

export interface ConnectorState {
  journalPending: number | null;
  oldestPendingAt: Date | null;
  circuit: CircuitState | null;
  circuitSince: Date | null;
}

/** The journal's pending count the service keeps: a whole number from 0 to 1000, anything else unknown. */
const MAX_PENDING = 1000;

const instant = (s: unknown): Date | null => {
  if (typeof s !== 'string' || s.length > 40) return null;
  const d = new Date(s);
  return Number.isNaN(d.getTime()) ? null : d;
};

/** What a connection keeps of a hello's or a counters report's journal and circuit; null for what was not said or not plain. */
export function connectorStateOf(journal: { pending?: unknown; oldestPendingAt?: unknown } | null | undefined, circuit: { state?: unknown; since?: unknown } | null | undefined): ConnectorState {
  const pending = journal?.pending;
  const count = Number.isInteger(pending) && (pending as number) >= 0 && (pending as number) <= MAX_PENDING ? (pending as number) : null;
  const state = typeof circuit?.state === 'string' && (CIRCUIT_STATES as readonly string[]).includes(circuit.state) ? (circuit.state as CircuitState) : null;
  return {
    journalPending: count,
    // Only while something is pending: an oldest time beside nothing pending says nothing
    oldestPendingAt: count ? instant(journal?.oldestPendingAt) : null,
    circuit: state,
    circuitSince: state && state !== 'CLOSED' ? instant(circuit?.since) : null,
  };
}

const CIRCUIT_WORDS: Record<CircuitState, string> = {
  CLOSED: 'Sending',
  OPEN: 'Stopped: Tally is not running or not answering; only its company list is asked until it answers',
  HALF_OPEN: 'Tally came back: the first requests go slowly',
};

/** The console's view of it: the state with its words, and the journal. Null while no connector of 0.2.0 3-3 has said it. */
export function connectorStateView(c: ConnectorState, fmt: (d: Date | null) => string | null) {
  if (c.circuit === null && c.journalPending === null) return null;
  return {
    circuit: c.circuit,
    circuitSince: fmt(c.circuitSince),
    circuitText: c.circuit ? CIRCUIT_WORDS[c.circuit] : null,
    journalPending: c.journalPending,
    oldestPendingAt: fmt(c.oldestPendingAt),
  };
}
