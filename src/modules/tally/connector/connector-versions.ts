// Every release of the Tally connector, newest first (0.2.0 part 5-8c, D2-58 owner addition, 9 Dec 2026): the one place a connector
// release is written down in the ERP. KNOWN_LATEST_CONNECTOR_VERSION (the newest entry that is out) and DEFAULT_MIN_CONNECTOR_VERSION (the
// newest required entry) are derived from it in connector-version.ts, and GET /tally/connector/versions shows it on the Connections
// tab as the list "Versions" (only versions: never a file, a download or a checksum).
//
// It is code, not data a person edits on a screen (the owner's "every data has CRUD" rule does not apply): it changes only with a
// release, like the law lists (GST rates, states), and each ERP release carries the list of connectors it knows. The connector's own
// CHANGELOG.md has the same entries in the same words; test:real-connector checks the two agree and that this list holds the
// connector's package.json version. The release checklist is choice-doc operations/DEPLOYMENT-AND-RELEASES.md section 2,
// "For each connector release".
//
// Adding a release: a new entry at the top. `released` is the day it was tagged (YYYY-MM-DD), null only for the newest while it is
// not tagged yet. `required: true` means ERP `erpVersion` and later refuse an older connector (MIN_CONNECTOR_VERSION is raised to it
// in choice-deploy and choice-k8s); an optional one leaves older connectors working, with "Update available". The connector's
// numbering never reuses the retired 1.0.x or 1.1.x (D2-53): its next major after 0.x is 2.0.0.

export interface ConnectorRelease {
  /** major.minor.patch, no pre-release part. */
  readonly version: string;
  /** The day it was tagged and published (YYYY-MM-DD), or null while the newest entry is not released yet. */
  readonly released: string | null;
  /** What changed, in 2 to 5 plain lines a supervisor can read. */
  readonly changes: readonly string[];
  /** True: from erpVersion on, an older connector gets no job until it is updated. False: older connectors keep working. */
  readonly required: boolean;
  /** The lowest Choice ERP release it works with; for a required update, also the ERP release that requires it. */
  readonly erpVersion: string;
}

export const CONNECTOR_VERSIONS: readonly ConnectorRelease[] = [
  {
    version: '0.3.0',
    released: '2026-12-23',
    changes: [
      'The status command shows the id of each Tally company this PC learned, beside the id of the company open in Tally now.',
      'A new command, forget-company, makes the connector learn a company’s id again, for a company made again or restored in Tally.',
    ],
    required: false,
    erpVersion: '0.2.0',
  },
  {
    version: '0.2.0',
    released: '2026-12-19', // The day of the final 0.2.0 tag: moved on 19 Dec 2026 with this release-day fix (16 Dec was the first tag, 18 Dec the last fixes)
    changes: [
      'The first version of the connector, released with Choice ERP 0.2.0.',
      'Sends the ERP’s vouchers and masters to TallyPrime one at a time, checks each against a fixed list of what is allowed, and keeps a journal on the PC.',
      'Makes the reads the ERP asks for (changes, voucher types, ledger and group names, opening bills) and tells it when Tally’s data changed.',
      'Reads only what changed or what is asked, where Tally allows it: changed masters, one ledger or group by name, one ledger’s balance. Sends large lists zipped, so a slow internet line carries them.',
      'Runs in Docker Desktop on the Tally PC, and survives a restart or a crash in the middle of a send without sending twice.',
    ],
    required: true,
    erpVersion: '0.2.0',
  },
];
