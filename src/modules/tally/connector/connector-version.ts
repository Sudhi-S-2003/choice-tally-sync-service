// Which connector gets jobs (0.2.0 D2-53, owner 4 Dec 2026). The connector keeps its own version line: its first version is 0.2.0,
// and each ERP release sets the lowest connector version it accepts in MIN_CONNECTOR_VERSION (default 0.2.0; the old name
// MIN_CONNECTOR_PROTOCOL is not read: 0.2.0 is a clean install). Because 0.2.0 sorts below the retired 1.0.x and 1.1.x, those two lines
// are refused by name before the comparison; the connector's own numbering never reuses them (its next major after 0.x is 2.0.0).
import { BadRequestException } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { decodeCursor, encodeCursor } from '../../../common/dto/cursor';
import { CONNECTOR_VERSIONS, ConnectorRelease } from './connector-versions';

/** The retired connector versions (before D2-53), refused by major and minor whatever the minimum. */
export const RETIRED_CONNECTOR_LINES: readonly string[] = ['1.0', '1.1'];
/**
 * The minimum when MIN_CONNECTOR_VERSION is not set: the newest required release in CONNECTOR_VERSIONS (0.2.0 now; part 5-8c). The
 * deploy sets MIN_CONNECTOR_VERSION itself (choice-deploy and choice-k8s values): a required connector release raises both.
 */
export const DEFAULT_MIN_CONNECTOR_VERSION: string = (CONNECTOR_VERSIONS.find((r) => r.required) ?? CONNECTOR_VERSIONS[CONNECTOR_VERSIONS.length - 1]).version;

interface Version {
  core: [number, number, number];
  /** A pre-release (0.3.0-rc.1) comes before its release (semantic versioning). */
  pre: boolean;
}

/** major.minor.patch, with an optional pre-release or build part; null for anything else. */
export function parseVersion(v: string | null | undefined): Version | null {
  const m = /^(0|[1-9]\d{0,5})\.(0|[1-9]\d{0,5})\.(0|[1-9]\d{0,5})(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?$/.exec((v ?? '').trim());
  return m ? { core: [Number(m[1]), Number(m[2]), Number(m[3])], pre: !!m[4] } : null;
}

/** Negative, zero or positive as a is below, equal to or above b (semantic versioning; two pre-releases of one core count as equal). */
export function compareVersions(a: Version, b: Version): number {
  for (let i = 0; i < 3; i++) if (a.core[i] !== b.core[i]) return a.core[i] - b.core[i];
  return a.pre === b.pre ? 0 : a.pre ? -1 : 1;
}

const retired = (v: Version) => RETIRED_CONNECTOR_LINES.includes(`${v.core[0]}.${v.core[1]}`);

/** The configured minimum, checked once at start: a value that is not a version, or names the retired line, stops the service. */
export function minConnectorVersionOf(config: Pick<ConfigService, 'get'>): string {
  const raw = String(config.get<string>('MIN_CONNECTOR_VERSION') ?? '').trim() || DEFAULT_MIN_CONNECTOR_VERSION;
  const v = parseVersion(raw);
  if (!v) throw new Error(`MIN_CONNECTOR_VERSION must be a connector version like ${DEFAULT_MIN_CONNECTOR_VERSION}, not "${raw}"`);
  if (retired(v)) throw new Error(`MIN_CONNECTOR_VERSION ${raw} is in the retired 1.0.x and 1.1.x line: the connector's first version is ${DEFAULT_MIN_CONNECTOR_VERSION} (D2-53)`);
  return raw;
}

/** Why this connector gets no job, or null when it may have one. A missing or malformed version is refused like an old one. */
export function connectorTooOld(version: string | null | undefined, minimum: string): string | null {
  const v = parseVersion(version);
  const min = parseVersion(minimum);
  if (!v || !min) return `This connector is older than ${minimum}: no jobs until it is updated.`;
  if (retired(v)) return `This connector's version ${version} is of the retired 1.0 and 1.1 line, older than ${minimum}: no jobs until it is updated.`;
  return compareVersions(v, min) < 0 ? `This connector is older than ${minimum}: no jobs until it is updated.` : null;
}

/**
 * The newest connector release this ERP release knows of (0.2.0 step 3-4, D2-51): the newest entry of CONNECTOR_VERSIONS that has its
 * release day (part 5-8c), so a connector release is written in one place and one not out yet is never offered as an update (0.3.0).
 * The cloud never asks GitHub (no network call out, nothing to trust but its own build); the latest shown is the greater of this and
 * MIN_CONNECTOR_VERSION, so a raised minimum is never shown as newer than the latest.
 */
export const KNOWN_LATEST_CONNECTOR_VERSION: string = CONNECTOR_VERSIONS.find((r) => r.released)!.version;

export type ConnectorUpdateState = 'REQUIRED' | 'AVAILABLE' | 'CURRENT';

export interface ConnectorUpdate {
  state: ConnectorUpdateState;
  version: string | null;
  minimum: string;
  latest: string;
  text: string;
}

/** The latest connector version this release knows of: KNOWN_LATEST_CONNECTOR_VERSION, or the minimum when that is higher. */
export function latestConnectorVersion(minimum: string, known = KNOWN_LATEST_CONNECTOR_VERSION): string {
  const min = parseVersion(minimum);
  const k = parseVersion(known);
  if (!min) return known;
  if (!k) return minimum;
  return compareVersions(k, min) >= 0 ? known : minimum;
}

/**
 * "Update required / available" for the connector version heard last (0.2.0 step 3-4): REQUIRED below the minimum (or malformed,
 * or of the retired line: it gets no job, connectorTooOld), AVAILABLE below the latest this release knows of, else CURRENT. Null
 * when no connector has said hello yet (the guided setup says that, not this).
 */
export function connectorUpdateOf(version: string | null | undefined, minimum: string, latest = latestConnectorVersion(minimum)): ConnectorUpdate | null {
  const heard = (version ?? '').trim();
  if (!heard) return null;
  const tooOld = connectorTooOld(heard, minimum);
  if (tooOld) return { state: 'REQUIRED', version: heard, minimum, latest, text: `Update required: ${tooOld} Install connector ${latest}.` };
  const v = parseVersion(heard)!;
  const l = parseVersion(latest);
  if (l && compareVersions(v, l) < 0) return { state: 'AVAILABLE', version: heard, minimum, latest, text: `Update available: connector ${latest} is out (this PC runs ${heard}). It keeps working meanwhile.` };
  return { state: 'CURRENT', version: heard, minimum, latest, text: `Connector ${heard} is up to date.` };
}

/** One release as GET /tally/connector/versions shows it: newerThanYours marks "what changed since your version". */
export interface ConnectorReleaseView extends ConnectorRelease {
  newerThanYours: boolean;
}

/** Which releases the list shows: all when not said, only what came out since yours, or only the required ones. */
export const VERSION_FILTERS = ['NEWER', 'REQUIRED'] as const;

export interface ConnectorVersionsQuery {
  /** Part of a version or of a line of what changed, in any capitals. */
  search?: string;
  show?: (typeof VERSION_FILTERS)[number];
  cursor?: string;
  limit?: number;
}

/**
 * The connector's version against this release's list (0.2.0 part 5-8c, D2-58): the version heard last from this company's paired
 * connector, the latest, the required minimum, the update notice (the same connectorUpdateOf as the setup and the connection card),
 * and the releases newest first. A release that is out is newer than yours when yours is below it; a version that is malformed or of
 * the retired 1.0 and 1.1 line counts as below every one; nothing heard marks none.
 *
 * The releases are searched, filtered and given a page at a time (0.3.0, owner 23 Dec 2026), as every other list; the cursor is the
 * last version of the page, so a release added meanwhile moves nothing. `newer` counts them all, whatever is searched.
 */
export function connectorVersionsView(yours: string | null | undefined, minimum: string, query: ConnectorVersionsQuery = {}, releases: readonly ConnectorRelease[] = CONNECTOR_VERSIONS) {
  const heard = (yours ?? '').trim() || null;
  const sorted = releases.filter((r) => parseVersion(r.version)).sort((a, b) => compareVersions(parseVersion(b.version)!, parseVersion(a.version)!));
  const latest = latestConnectorVersion(minimum, sorted.find((r) => r.released)?.version ?? KNOWN_LATEST_CONNECTOR_VERSION);
  const v = heard ? parseVersion(heard) : null;
  const newer = (r: ConnectorRelease) => !!heard && !!r.released && (!v || retired(v) || compareVersions(v, parseVersion(r.version)!) < 0);
  const all: ConnectorReleaseView[] = sorted.map((r) => ({ ...r, changes: [...r.changes], newerThanYours: newer(r) }));

  const words = query.search?.trim().toLowerCase();
  const found = all.filter(
    (r) =>
      (!words || [r.version, ...r.changes].some((text) => text.toLowerCase().includes(words))) &&
      (query.show !== 'NEWER' || r.newerThanYours) &&
      (query.show !== 'REQUIRED' || r.required),
  );
  const limit = query.limit ?? DEFAULT_VERSIONS_PAGE;
  const after = query.cursor ? versionOfCursor(query.cursor) : null;
  const rest = after ? found.filter((r) => compareVersions(parseVersion(r.version)!, after) < 0) : found;
  const versions = rest.slice(0, limit);
  return {
    yours: heard,
    latest,
    minimum,
    update: connectorUpdateOf(heard, minimum, latest),
    newer: all.filter((r) => r.newerThanYours).length,
    versions,
    pagination: { limit, totalItems: found.length },
    nextCursor: rest.length > limit ? encodeCursor({ value: versions[limit - 1].version, id: versions[limit - 1].version }, 'version', 'desc') : null,
  };
}

const DEFAULT_VERSIONS_PAGE = 10;

function versionOfCursor(cursor: string): Version {
  const v = parseVersion(decodeCursor(cursor, 'version', 'desc').id);
  if (!v) throw new BadRequestException({ error: 'INVALID_CURSOR', message: 'The cursor is not valid' });
  return v;
}
