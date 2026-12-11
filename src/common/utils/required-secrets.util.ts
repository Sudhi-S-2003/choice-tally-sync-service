import { createPublicKey } from 'crypto';
import { SERVICE_METADATA } from '../constants/service.constant';
import { keyId, readPrivateKey, readPublicKey, SERVICE_TOKEN_SIGNERS, serviceKeySet, ServiceTokenSigner } from './jwt-keys.util';

const REQUIRED_SECRETS = ['COOKIE_SECRET'];

const MIN_SECRET_LENGTH = 32;

// The sample values in .env.example and earlier versions of it. Long enough to pass the length check, and public
const SAMPLE_VALUE = /change-me|choice-super-secret/i;

/**
 * Which service may hold which key. Copied unchanged between services (tally-sync-service keeps its own copy with the same
 * rules). Every signer has its own key pair, and no pair is ever shared:
 *   JWT_PRIVATE_KEY            auth-staff-service only (user tokens)
 *   EXTERNAL_JWT_PRIVATE_KEY   auth-staff-service only (external app tokens); EXTERNAL_JWT_PUBLIC_KEY in tally-sync-service only
 *   SERVICE_JWT_PRIVATE_KEY    each service in SERVICE_TOKEN_SIGNERS, holding its own pair (notification-email-service,
 *                              tally-sync-service, auth-staff-service: apart from its JWT_ pair; and the five owners of
 *                              printed documents, 0.2.0 D2-48); each verifier below holds the public keys of the signers it accepts, and no others
 */
const USER_TOKEN_SIGNER = 'auth-staff-service';
const EXTERNAL_TOKEN_SIGNER = 'auth-staff-service';
const EXTERNAL_TOKEN_VERIFIER = 'tally-sync-service';
const SERVICE_TOKEN_SIGNER_NAMES = Object.keys(SERVICE_TOKEN_SIGNERS);
// The services that accept service tokens, and from whom
const SERVICE_TOKEN_VERIFIERS: Record<string, readonly ServiceTokenSigner[]> = {
  'compliance-einvoice-service': ['notification-email-service'],
  // tally-sync's group write-back; notification fetches the receipt and statement PDFs it attaches (0.2.0 D2-48)
  'customer-receivables-service': ['tally-sync-service', 'notification-email-service'],
  // Draws the printed documents for their owners (0.2.0 D2-48): takes service tokens only, never a person's
  'document-render-service': ['compliance-einvoice-service', 'customer-receivables-service', 'inventory-godown-service', 'procurement-payables-service', 'logistics-dispatch-service'],
  // POST /internal/staff-security-mail: reset codes and account notices, never through Kafka
  'notification-email-service': ['auth-staff-service'],
};

/** Services that take no person's token and set no cookie: service tokens only (the document render service, D2-48). */
const SERVICE_TOKEN_ONLY: readonly string[] = ['document-render-service'];

function productionProblems(): string[] {
  const samples = REQUIRED_SECRETS.filter((name) => SAMPLE_VALUE.test(process.env[name] ?? '')).map((name) => `${name} still holds the sample value`);
  const readers = Object.keys(process.env)
    .filter((name) => name.endsWith('_READ_DATABASE_URL') && SAMPLE_VALUE.test(process.env[name] ?? ''))
    .map((name) => `${name} still holds the sample reader password`);
  return [...samples, ...readers];
}

/** One bad key is one line in the refusal, and no line ever carries key material. */
function attempt(problems: string[], check: () => void): void {
  try {
    check();
  } catch (err) {
    problems.push((err as Error).message);
  }
}

function serviceTokenProblems(service: string, problems: string[]): void {
  const accepted = SERVICE_TOKEN_VERIFIERS[service];
  if (accepted) {
    // A key of a signer this service does not accept would widen who may call it
    for (const [signer, names] of Object.entries(SERVICE_TOKEN_SIGNERS)) {
      if (accepted.includes(signer as ServiceTokenSigner)) continue;
      for (const name of [names.current, names.previous]) {
        if (process.env[name]?.trim()) problems.push(`${name} must not be set here: ${service} accepts service tokens only from ${accepted.join(', ')}`);
      }
    }
    attempt(problems, () => {
      const user = readPublicKey('JWT_PUBLIC_KEY');
      const external = readPublicKey('EXTERNAL_JWT_PUBLIC_KEY');
      // Throws when one key is set for two signers
      for (const [kid, { signer }] of serviceKeySet()) {
        // One pair for two jobs would let a token signed for one pass as the other
        if (user && kid === keyId(user)) throw new Error(`The service key of ${signer} must differ from JWT_PUBLIC_KEY`);
        if (external && kid === keyId(external)) throw new Error(`The service key of ${signer} must differ from EXTERNAL_JWT_PUBLIC_KEY`);
      }
    });
  }

  if (SERVICE_TOKEN_SIGNER_NAMES.includes(service)) {
    // Optional: unset, the one call that needs it waits (notification's PDF attachments, tally-sync's group write-back, auth's staff security mail)
    attempt(problems, () => {
      const signing = readPrivateKey('SERVICE_JWT_PRIVATE_KEY');
      if (!signing) return;
      const signingId = keyId(createPublicKey(signing));
      const user = readPublicKey('JWT_PUBLIC_KEY');
      if (user && signingId === keyId(user)) throw new Error('SERVICE_JWT_PRIVATE_KEY must differ from the JWT_PUBLIC_KEY pair');
      const external = readPublicKey('EXTERNAL_JWT_PUBLIC_KEY');
      if (external && signingId === keyId(external)) throw new Error('SERVICE_JWT_PRIVATE_KEY must differ from the EXTERNAL_JWT_PUBLIC_KEY pair');
    });
  } else if (process.env.SERVICE_JWT_PRIVATE_KEY?.trim()) {
    // A signing key anywhere else means someone can mint tokens from a service that never needs to
    problems.push(`SERVICE_JWT_PRIVATE_KEY must not be set here: only ${SERVICE_TOKEN_SIGNER_NAMES.join(' and ')} sign service tokens, each with its own pair`);
  }
}

function jwtKeyProblems(service: string): string[] {
  const problems: string[] = [];

  attempt(problems, () => {
    const current = readPublicKey('JWT_PUBLIC_KEY');
    if (SERVICE_TOKEN_ONLY.includes(service)) {
      // It never reads a person's token: a user key here would only widen what it could be made to accept
      if (current) throw new Error(`JWT_PUBLIC_KEY must not be set here: ${service} takes service tokens only`);
      if (serviceKeySet().size === 0) throw new Error(`No service token key is set: ${service} would refuse every call`);
      return;
    }
    if (!current) throw new Error('JWT_PUBLIC_KEY is not set');
    readPublicKey('JWT_PUBLIC_KEY_PREVIOUS');

    if (service === USER_TOKEN_SIGNER) {
      const signing = readPrivateKey('JWT_PRIVATE_KEY');
      if (!signing) throw new Error('JWT_PRIVATE_KEY is not set');
      if (keyId(createPublicKey(signing)) !== keyId(current)) throw new Error('JWT_PRIVATE_KEY does not match JWT_PUBLIC_KEY');
    }
  });

  // External app tokens. Optional for the signer: unset, /auth/token answers 503 and everything else works
  if (service === EXTERNAL_TOKEN_SIGNER || service === EXTERNAL_TOKEN_VERIFIER) {
    attempt(problems, () => {
      const user = readPublicKey('JWT_PUBLIC_KEY');
      const external = readPublicKey('EXTERNAL_JWT_PUBLIC_KEY');
      readPublicKey('EXTERNAL_JWT_PUBLIC_KEY_PREVIOUS');
      // One pair for both would let an external token pass as a person's, or the reverse
      if (user && external && keyId(external) === keyId(user)) throw new Error('EXTERNAL_JWT_PUBLIC_KEY must differ from JWT_PUBLIC_KEY');
      if (service === EXTERNAL_TOKEN_SIGNER) {
        const signing = readPrivateKey('EXTERNAL_JWT_PRIVATE_KEY');
        if (!signing) return;
        const signingId = keyId(createPublicKey(signing));
        if (user && signingId === keyId(user)) throw new Error('EXTERNAL_JWT_PRIVATE_KEY must differ from the JWT_PUBLIC_KEY pair');
        if (!external) throw new Error('EXTERNAL_JWT_PUBLIC_KEY is not set, and EXTERNAL_JWT_PRIVATE_KEY is');
        if (signingId !== keyId(external)) throw new Error('EXTERNAL_JWT_PRIVATE_KEY does not match EXTERNAL_JWT_PUBLIC_KEY');
      }
      if (service === EXTERNAL_TOKEN_VERIFIER && !external) throw new Error('EXTERNAL_JWT_PUBLIC_KEY is not set');
    });
  }

  serviceTokenProblems(service, problems);

  // A signing key anywhere else means someone can mint tokens from a service that never needs to
  if (service !== USER_TOKEN_SIGNER && process.env.JWT_PRIVATE_KEY?.trim()) {
    problems.push(`JWT_PRIVATE_KEY must not be set here: only ${USER_TOKEN_SIGNER} signs user tokens`);
  }
  if (service !== EXTERNAL_TOKEN_SIGNER && process.env.EXTERNAL_JWT_PRIVATE_KEY?.trim()) {
    problems.push(`EXTERNAL_JWT_PRIVATE_KEY must not be set here: only ${EXTERNAL_TOKEN_SIGNER} signs external app tokens`);
  }
  return problems;
}

/**
 * No default exists for these: with one in the source, a missing variable would let anyone forge tokens.
 * Call after AppModule is imported, because ConfigModule.forRoot loads .env at that point.
 */
export function assertRequiredSecrets(): void {
  const required = SERVICE_TOKEN_ONLY.includes(SERVICE_METADATA.name) ? [] : REQUIRED_SECRETS;
  const problems = required.flatMap((name) => {
    const value = process.env[name];
    if (!value) return [`${name} is not set`];
    return value.length < MIN_SECRET_LENGTH ? [`${name} is shorter than ${MIN_SECRET_LENGTH} characters`] : [];
  });
  problems.push(...jwtKeyProblems(SERVICE_METADATA.name));
  if (process.env.NODE_ENV === 'production') problems.push(...productionProblems());
  if (problems.length > 0) {
    throw new Error(`${problems.join('; ')}. Set them through the secrets manager, or .env locally (services/scripts/generate-jwt-keys.js makes the key pairs).`);
  }
}
