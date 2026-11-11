/**
 * Permission codes this service checks: a subset of the master registry in auth-staff-service
 * (AGENT.md §4). Route guards use these constants, never a raw string.
 */
export const PERMISSIONS = {
  // People (user tokens): MANAGEMENT and ADMIN view, the ADMIN wildcard runs it
  TALLY_VIEW: 'tally:view',
  TALLY_MANAGE: 'tally:manage',
  // The Tally connector external app type only (external app tokens on /tally-agent/*)
  TALLY_AGENT_JOBS: 'tally_agent:jobs',
  TALLY_AGENT_UPLOAD: 'tally_agent:upload',
  TALLY_AGENT_STATUS: 'tally_agent:status',
} as const;

export type PermissionCode = (typeof PERMISSIONS)[keyof typeof PERMISSIONS];
