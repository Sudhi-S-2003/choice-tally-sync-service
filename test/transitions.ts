// Every move of a job from one state to another that this service may make, and who makes it. The suites' databases record each one
// that happens (test/db.ts, a trigger outside the service's own schema): one that is not here fails the suite, and at the end each
// suite prints which of these it has seen, so a move no test makes is seen too. HELD is told by what holds it.
import { Client } from 'pg';

const CONNECTOR = 'the connector’s report';
const PERSON = 'a person';
const QUEUE = 'the queue by itself';

/** [from, to, who, when] */
export const TRANSITIONS: [string, string, string, string][] = [
  ['NEW', 'QUEUED', QUEUE, 'a document is ready (the scan, or a re-send a person asked for)'],
  ['NEW', 'HELD', QUEUE, 'it waits for something: a parent, its series, its master, the date'],
  ['NEW', 'DLQ', QUEUE, 'pre-flight: it cannot be built (a name, a unit, an amount)'],
  ['NEW', 'SYNCED', QUEUE, 'brought in from Tally: never sent'],
  ['NEW', 'HELD:TALLY_STOPPED_ON_IT', QUEUE, 'a newer change of a document Tally stopped on takes its place, with its stops'],
  ['QUEUED', 'HELD', QUEUE, 'its series, its parent or its voucher type holds it'],
  ['HELD', 'QUEUED', QUEUE, 'what it waited for came'],
  ['QUEUED', 'SENDING', CONNECTOR, 'leased: a look-up first for a change, a cancellation, a ledger or item, and whatever Tally may hold'],
  ['HELD:TALLY_STOPPED_ON_IT', 'SENDING', CONNECTOR, 'leased once, to be looked up only'],
  ['QUEUED', 'FAILED', CONNECTOR, 'the hello says Tally is not running, five times'],
  ['QUEUED', 'SUPERSEDED', QUEUE, 'a newer change of the same document, or the change was taken back'],
  ['HELD', 'SUPERSEDED', QUEUE, 'a newer change of the same document, or the change was taken back'],
  ['HELD:CHANGED_IN_TALLY', 'SUPERSEDED', PERSON, 're-send of the app’s version, or a newer change of the same document'],
  ['HELD:TALLY_STOPPED_ON_IT', 'SUPERSEDED', QUEUE, 'a newer change of the same document, which keeps its stops'],
  ['FAILED', 'SUPERSEDED', QUEUE, 'a newer change of the same document'],
  ['DLQ', 'SUPERSEDED', QUEUE, 'a newer change of the same document (compared again before it is sent)'],
  ['QUEUED', 'DLQ', QUEUE, 'built again after a name was fixed: another thing is missing; or leased for a voucher whose cancellation is final (0.2.0 piece 12a, F-c)'],
  ['HELD:TALLY_STOPPED_ON_IT', 'DLQ', CONNECTOR, 'leased to be looked up, for a voucher whose cancellation is final (0.2.0 piece 12a, F-c): neither looked up nor sent'],
  ['HELD', 'DLQ', QUEUE, 'built at last: pre-flight finds a problem'],
  ['QUEUED', 'RESOLVED', QUEUE, 'built again: the document no longer needs a voucher'],
  ['HELD', 'RESOLVED', QUEUE, 'built at last: the document no longer needs a voucher'],
  ['SENDING', 'SYNCED', CONNECTOR, 'read back identical, the statutory fields and the change number with it'],
  ['SENDING', 'DRIFT', CONNECTOR, 'read back, and it differs: a difference is open'],
  ['SENDING', 'DLQ', CONNECTOR, 'refused, not applied, not found, changed (a ledger or item), another company, an answer that cannot be used, or the third lost reply'],
  ['SENDING', 'HELD:TALLY_STOPPED_ON_IT', CONNECTOR, 'Tally stopped while it worked on it, the first time (or its look-up could not be made)'],
  ['SENDING', 'HELD:CHANGED_IN_TALLY', CONNECTOR, 'someone changed it in Tally since it was last agreed on: nothing is sent'],
  ['SENDING', 'QUEUED', CONNECTOR, 'Tally away, its backup, a lease that ran out, or sending stopped: in line again, looked up first when it may have gone'],
  ['SENDING', 'FAILED', CONNECTOR, 'Tally away at the fifth try'],
  ['SYNCED', 'VERIFIED', QUEUE, 'a whole night list shows it unchanged'],
  ['SYNCED', 'DRIFT', QUEUE, 'a read differs, or it is gone'],
  ['VERIFIED', 'DRIFT', QUEUE, 'a read differs, or it is gone'],
  ['DRIFT', 'SYNCED', PERSON, 'accepted, resolved or sent again; or Tally holds it as it should again and nothing is open'],
  ['HELD:CHANGED_IN_TALLY', 'SYNCED', PERSON, 'Tally’s version accepted, or resolved with a note: the change is let go, never sent'],
  ['QUEUED', 'HELD:TALLY_STOPPED_ON_IT', CONNECTOR, 'a stop reported after its lease was lost: it counts all the same'],
  ['HELD', 'HELD:TALLY_STOPPED_ON_IT', CONNECTOR, 'the same, while it waited for something'],
  ['FAILED', 'HELD', PERSON, 'a name it uses was fixed: to be built again'],
  ['HELD:CHANGED_IN_TALLY', 'HELD', PERSON, 'a name it uses was fixed: to be built again'],
  ['HELD:TALLY_STOPPED_ON_IT', 'HELD', PERSON, 'a name it uses was fixed: to be built again'],
  ['DRIFT', 'RESOLVED', PERSON, 'missing from Tally, and left so with a note'],
  ['FAILED', 'QUEUED', QUEUE, 'Tally is back, or a person’s Retry'],
  ['DLQ', 'QUEUED', PERSON, 'Retry or Fix mapping; a unit’s list read frees those that waited for it'],
  ['DLQ', 'HELD', QUEUE, 'a unit’s list read frees it, and it still waits for something'],
  ['HELD:CHANGED_IN_TALLY', 'QUEUED', QUEUE, 'the edit it waited for was undone in Tally: compared again before it is sent'],
  ['DLQ', 'RESOLVED', PERSON, 'closed with a note, never sent'],
  ['FAILED', 'RESOLVED', PERSON, 'closed with a note, never sent'],
  ['QUEUED', 'WITHDRAWN', QUEUE, 'D-N10: its document was cancelled before it left (its CREATE, or the cancel that waited behind it): nothing is sent'],
  ['HELD', 'WITHDRAWN', QUEUE, 'the same, while it waited for something'],
  ['FAILED', 'WITHDRAWN', QUEUE, 'the same, never sent: Tally was away'],
  ['DLQ', 'WITHDRAWN', QUEUE, 'the same, refused or never built: Tally does not hold it'],
  ['SENDING', 'WITHDRAWN', CONNECTOR, 'looked up after a lost reply, not in Tally, and cancelled meanwhile: it and its cancel are withdrawn'],
];

/** Records every move in a schema of its own, which no suite empties. Append only, so no worker waits for another over it. */
export const PROBE_SQL = `
  CREATE SCHEMA probe;
  CREATE UNLOGGED TABLE probe.transitions (from_state text NOT NULL, to_state text NOT NULL);
  CREATE FUNCTION probe.told(s text, code text) RETURNS text LANGUAGE sql IMMUTABLE AS $$ SELECT CASE WHEN s = 'HELD' AND code IN ('CHANGED_IN_TALLY', 'TALLY_STOPPED_ON_IT') THEN s || ':' || code ELSE s END $$;
  CREATE FUNCTION probe.moved() RETURNS trigger LANGUAGE plpgsql AS $$
  BEGIN
    IF TG_OP = 'INSERT' THEN
      INSERT INTO probe.transitions VALUES ('NEW', probe.told(NEW.state::text, NEW."errorCode"));
    ELSIF probe.told(OLD.state::text, OLD."errorCode") IS DISTINCT FROM probe.told(NEW.state::text, NEW."errorCode") THEN
      INSERT INTO probe.transitions VALUES (probe.told(OLD.state::text, OLD."errorCode"), probe.told(NEW.state::text, NEW."errorCode"));
    END IF;
    RETURN NULL;
  END $$;
  CREATE TRIGGER tally_jobs_probe AFTER INSERT OR UPDATE ON tally_jobs FOR EACH ROW EXECUTE FUNCTION probe.moved();`;

/**
 * What a suite saw: a move that is not in the list is a failure, unless the suite set a state by hand to arrange a case (\`arranged\`).
 * Prints the moves of the list it made, with how often, and the ones it did not.
 */
export async function checkTransitions(urls: string[], expect: (cond: unknown, what: string) => void, arranged: string[] = []): Promise<void> {
  const seen = new Map<string, number>();
  for (const url of urls) {
    const c = new Client({ connectionString: url });
    await c.connect();
    const { rows } = await c.query('SELECT from_state AS f, to_state AS t, COUNT(*)::int AS n FROM probe.transitions GROUP BY 1, 2').finally(() => c.end());
    for (const r of rows) seen.set(`${r.f} > ${r.t}`, (seen.get(`${r.f} > ${r.t}`) ?? 0) + r.n);
  }
  const known = new Set(TRANSITIONS.map(([f, t]) => `${f} > ${t}`));
  {
    for (const [move, n] of seen) expect(known.has(move) || arranged.includes(move), `a move of a job that is not in test/transitions.ts: ${move} (${n} times)`);
    console.log('\nmoves of a job made in this suite:');
    for (const [f, t] of TRANSITIONS) if (seen.has(`${f} > ${t}`)) console.log(`  ${f} > ${t}: ${seen.get(`${f} > ${t}`)}`);
    console.log(`not made here: ${TRANSITIONS.filter(([f, t]) => !seen.has(`${f} > ${t}`)).map(([f, t]) => `${f} > ${t}`).join('; ') || 'none'}`);
  }
}
