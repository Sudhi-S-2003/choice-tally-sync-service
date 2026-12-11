/**
 * Permission codes this service checks: a subset of the master registry in auth-staff-service
 * (AGENT.md §4). Route guards use these constants, never a raw string.
 */
export const PERMISSIONS = {
  // Parked Kafka events (0.2.0 F8, N1): read with the settings' view, replayed or dismissed with their manage
  PARKED_EVENTS_VIEW: 'admin:settings:view',
  PARKED_EVENTS_MANAGE: 'admin:settings:manage',
  // People (user tokens): MANAGEMENT and ADMIN view, the ADMIN wildcard runs it
  TALLY_VIEW: 'tally:view',
  TALLY_MANAGE: 'tally:manage',
  // The Tally connector external app type only (external app tokens on /tally-connector/*)
  TALLY_CONNECTOR_JOBS: 'tally_connector:jobs',
  TALLY_CONNECTOR_UPLOAD: 'tally_connector:upload',
  TALLY_CONNECTOR_STATUS: 'tally_connector:status',
} as const;

export type PermissionCode = (typeof PERMISSIONS)[keyof typeof PERMISSIONS];
