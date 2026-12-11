/**
 * Every Redis key tally-sync-service uses is defined here; nothing else may build a key string (AGENT.md §3.10).
 * Format: choice:<env>:<owner>:<scope>:<id>
 *
 * Nothing is cached. The first two keys are written by auth-staff-service and only read here; both decide who may call,
 * so a Redis outage refuses the call (fails closed). The third is this service's own counter for the connector's API limit.
 */

const ENV = process.env.REDIS_KEY_ENV ?? 'prod';

export const REDIS_TTL = {
  CONNECTOR_RATE_WINDOW_SECONDS: 3600,
} as const;

export const REDIS_KEYS = {
  /**
   * Session registry (written by auth-staff-service, read by every service's JwtAuthGuard).
   * The key's presence is what makes a session valid, so it must stay identical in all services.
   */
  session: (userId: string, sessionId: string) => `choice:${ENV}:auth:session:${userId}:${sessionId}`,

  /**
   * An external app's live marker (written by auth-staff-service, the same helper as there): present only while the app is
   * active, and its value is tokensValidAfter in epoch seconds. A token whose iat is earlier is refused.
   */
  externalClient: (clientId: string) => `choice:${ENV}:auth:external_client:${clientId}`,

  /** Calls per connector across /tally-connector/*, counted per hour (connector protocol section 2). */
  connectorRateLimit: (clientId: string) => `choice:${ENV}:tally:rate_limit:connector:${clientId}`,

  /** A channel, not a key: the company whose queue changed, for the pods whose connector waits on it (queue/wake.service.ts). */
  queueWake: () => `choice:${ENV}:tally:wake:queue`,
} as const;
