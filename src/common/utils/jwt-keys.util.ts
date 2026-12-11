import { createHash, createPrivateKey, createPublicKey, KeyObject } from 'crypto';
import * as jwt from 'jsonwebtoken';

/**
 * RS256 tokens: auth-staff-service alone signs user tokens, notification-email-service, tally-sync-service and
 * auth-staff-service sign service tokens (each its own pair), and everyone else holds public keys only. Copied unchanged between services. Keys
 * are PEM in the environment, with \n escapes accepted. A key's id is its own thumbprint, so verifiers need no list to keep in step.
 * tally-sync-service's copy adds only the external app token parts (EXTERNAL_TOKEN, TOKEN_USE.EXTERNAL, verifyExternalToken).
 */
export const JWT_ALGORITHM = 'RS256';

/** Who signed a person's token and who it is for. Service tokens have their own audience and their own keys. */
export const USER_TOKEN = { issuer: 'auth-staff-service', audience: 'choice-erp' } as const;
export const SERVICE_TOKEN = { audience: 'choice-internal', maxAge: '5m' } as const;
/**
 * Who may sign service tokens: one key pair each, never shared. A verifier reads each signer's public key from that
 * signer's own variables (the current key, and the previous one during a rotation), and sets only the signers it accepts.
 * The token's kid picks the key, and the key decides the one `sub` the token may carry: a token signed with
 * tally-sync-service's key must say svc:tally-sync-service, and can never speak as notification-email-service.
 * SERVICE_JWT_PUBLIC_KEY keeps its first meaning, notification-email-service's key. A new signer is a new line here.
 */
export const SERVICE_TOKEN_SIGNERS = {
  'notification-email-service': { current: 'SERVICE_JWT_PUBLIC_KEY', previous: 'SERVICE_JWT_PUBLIC_KEY_PREVIOUS' },
  'tally-sync-service': { current: 'SERVICE_JWT_PUBLIC_KEY_TALLY', previous: 'SERVICE_JWT_PUBLIC_KEY_TALLY_PREVIOUS' },
  // Its own pair, apart from the user-token pair: staff security mail (reset codes) to notification-email-service
  'auth-staff-service': { current: 'SERVICE_JWT_PUBLIC_KEY_AUTH', previous: 'SERVICE_JWT_PUBLIC_KEY_AUTH_PREVIOUS' },
  // The owners of printed documents (0.2.0 D2-48), each its own pair: they call document-render-service, which draws the PDF
  'compliance-einvoice-service': { current: 'SERVICE_JWT_PUBLIC_KEY_COMPLIANCE', previous: 'SERVICE_JWT_PUBLIC_KEY_COMPLIANCE_PREVIOUS' },
  'customer-receivables-service': { current: 'SERVICE_JWT_PUBLIC_KEY_RECEIVABLES', previous: 'SERVICE_JWT_PUBLIC_KEY_RECEIVABLES_PREVIOUS' },
  'inventory-godown-service': { current: 'SERVICE_JWT_PUBLIC_KEY_INVENTORY', previous: 'SERVICE_JWT_PUBLIC_KEY_INVENTORY_PREVIOUS' },
  'procurement-payables-service': { current: 'SERVICE_JWT_PUBLIC_KEY_PROCUREMENT', previous: 'SERVICE_JWT_PUBLIC_KEY_PROCUREMENT_PREVIOUS' },
  'logistics-dispatch-service': { current: 'SERVICE_JWT_PUBLIC_KEY_LOGISTICS', previous: 'SERVICE_JWT_PUBLIC_KEY_LOGISTICS_PREVIOUS' },
} as const;
export type ServiceTokenSigner = keyof typeof SERVICE_TOKEN_SIGNERS;
export const SERVICE_SUBJECT_PREFIX = 'svc:';
/**
 * External app tokens (the Tally connector): their own key pair and audience, so no user-token or service-token check
 * accepts one. maxAge is the longest lifetime any EXTERNAL_CLIENT_TYPES entry may give.
 */
export const EXTERNAL_TOKEN = { issuer: 'auth-staff-service', audience: 'choice-external', maxAge: '1h' } as const;
export const EXTERNAL_SUBJECT_PREFIX = 'ext:';

/** What a signed token is for, required on every one: a person's request or a service's. */
export const TOKEN_USE = { ACCESS: 'access', SERVICE: 'service', EXTERNAL: 'external' } as const;

const MIN_RSA_BITS = 2048;

export const pemFromEnv = (value: string): string => value.replace(/\\n/g, '\n').trim();

/** Base64url SHA-256 of the public key's DER form. */
export function keyId(publicKey: KeyObject): string {
  return createHash('sha256').update(publicKey.export({ type: 'spki', format: 'der' })).digest('base64url');
}

function assertRsa(name: string, key: KeyObject): void {
  if (key.asymmetricKeyType !== 'rsa' || (key.asymmetricKeyDetails?.modulusLength ?? 0) < MIN_RSA_BITS) {
    throw new Error(`${name} must be an RSA key of at least ${MIN_RSA_BITS} bits`);
  }
}

/** Null when unset. Never echoes the value: a private key pasted in the wrong variable must not reach a log. */
export function readPublicKey(name: string): KeyObject | null {
  const value = process.env[name]?.trim();
  if (!value) return null;
  const pem = pemFromEnv(value);
  // createPublicKey would quietly accept a private key and derive from it
  if (!pem.includes('PUBLIC KEY-----')) throw new Error(`${name} is not a PEM public key`);
  let key: KeyObject;
  try {
    key = createPublicKey(pem);
  } catch {
    throw new Error(`${name} is not a valid PEM public key`);
  }
  assertRsa(name, key);
  return key;
}

export function readPrivateKey(name: string): KeyObject | null {
  const value = process.env[name]?.trim();
  if (!value) return null;
  let key: KeyObject;
  try {
    key = createPrivateKey(pemFromEnv(value));
  } catch {
    throw new Error(`${name} is not a valid PEM private key`);
  }
  assertRsa(name, key);
  return key;
}

// The set of keys a token may name: the current key, and the previous one while a rotation is under way
function keySet(current: string, previous: string): Map<string, KeyObject> {
  const keys = [readPublicKey(current), readPublicKey(previous)].filter((key): key is KeyObject => key !== null);
  return new Map(keys.map((key) => [keyId(key), key]));
}

/** Every service-token public key set here, by kid, with the one signer it belongs to. Throws when a key is set for two signers. */
export function serviceKeySet(): Map<string, { key: KeyObject; signer: ServiceTokenSigner }> {
  const keys = new Map<string, { key: KeyObject; signer: ServiceTokenSigner }>();
  for (const signer of Object.keys(SERVICE_TOKEN_SIGNERS) as ServiceTokenSigner[]) {
    const names = SERVICE_TOKEN_SIGNERS[signer];
    for (const name of [names.current, names.previous]) {
      const key = readPublicKey(name);
      if (!key) continue;
      const kid = keyId(key);
      const known = keys.get(kid);
      if (known && known.signer !== signer) throw new Error(`${name} holds the key of ${known.signer}: each signer needs its own key pair`);
      keys.set(kid, { key, signer });
    }
  }
  return keys;
}

let userKeys: Map<string, KeyObject> | undefined;
let serviceKeys: Map<string, { key: KeyObject; signer: ServiceTokenSigner }> | undefined;
let externalKeys: Map<string, KeyObject> | undefined;

// Refresh and remember-me tokens are random values for two auth routes only, and are refused here before any other work
function assertNotOpaqueToken(token: string): void {
  if (token.startsWith('rft_') || token.startsWith('rmt_')) throw new Error('Not an access token');
}

function assertTokenUse(decoded: any, use: string): any {
  if (decoded?.token_use !== use) throw new Error('Wrong token use');
  return decoded;
}

function keyNamedBy(token: string, keys: Map<string, KeyObject>): KeyObject {
  const kid = jwt.decode(token, { complete: true })?.header?.kid;
  const key = kid ? keys.get(kid) : undefined;
  if (!key) throw new Error('Unknown key id');
  return key;
}

/** Throws on a bad signature, an unknown kid, the wrong issuer or audience, or an expired token. */
export function verifyUserToken(token: string): any {
  assertNotOpaqueToken(token);
  userKeys ??= keySet('JWT_PUBLIC_KEY', 'JWT_PUBLIC_KEY_PREVIOUS');
  return assertTokenUse(jwt.verify(token, keyNamedBy(token, userKeys), { algorithms: [JWT_ALGORITHM], ...USER_TOKEN }), TOKEN_USE.ACCESS);
}

/**
 * Throws as above, and when `sub` is not svc:<the signer whose key verified it>. maxAge holds it to five minutes whatever
 * `exp` it claims.
 */
export function verifyServiceToken(token: string): any {
  assertNotOpaqueToken(token);
  serviceKeys ??= serviceKeySet();
  const kid = jwt.decode(token, { complete: true })?.header?.kid;
  const entry = kid ? serviceKeys.get(kid) : undefined;
  if (!entry) throw new Error('Unknown key id');
  return assertTokenUse(
    jwt.verify(token, entry.key, { algorithms: [JWT_ALGORITHM], ...SERVICE_TOKEN, subject: `${SERVICE_SUBJECT_PREFIX}${entry.signer}` }),
    TOKEN_USE.SERVICE,
  );
}

/**
 * External app tokens, for the one service that accepts them (tally-sync-service copies this function and the
 * EXTERNAL_TOKEN constant unchanged, and sets only EXTERNAL_JWT_PUBLIC_KEY and EXTERNAL_JWT_PUBLIC_KEY_PREVIOUS).
 * Throws on a bad signature, an unknown kid, the wrong issuer or audience, an expired token, a subject that is not an
 * external app, or a wildcard. The caller still checks the external_client Redis key (present, and iat not before its
 * value, failing closed when Redis is down), the permission it needs and the X-Company-Id against companies.
 * auth-staff-service signs these tokens and never accepts one.
 */
export function verifyExternalToken(token: string, audience: string = EXTERNAL_TOKEN.audience): any {
  assertNotOpaqueToken(token);
  externalKeys ??= keySet('EXTERNAL_JWT_PUBLIC_KEY', 'EXTERNAL_JWT_PUBLIC_KEY_PREVIOUS');
  const decoded = assertTokenUse(
    jwt.verify(token, keyNamedBy(token, externalKeys), { algorithms: [JWT_ALGORITHM], issuer: EXTERNAL_TOKEN.issuer, audience, maxAge: EXTERNAL_TOKEN.maxAge }),
    TOKEN_USE.EXTERNAL,
  );
  if (typeof decoded.sub !== 'string' || !decoded.sub.startsWith(EXTERNAL_SUBJECT_PREFIX)) throw new Error('Not an external app token');
  if (!Array.isArray(decoded.permissions) || decoded.permissions.some((p: unknown) => typeof p !== 'string' || p.includes('*'))) {
    throw new Error('Bad permissions claim');
  }
  if (typeof decoded.iat !== 'number' || typeof decoded.jti !== 'string') throw new Error('Missing iat or jti');
  return decoded;
}
