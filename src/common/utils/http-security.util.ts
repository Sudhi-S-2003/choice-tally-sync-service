import { FastifyInstance } from 'fastify';

/** What a browser may do with this API. Copied unchanged between services, like the logging module. */

const LOCAL_ORIGIN = /^https?:\/\/(localhost|127\.0\.0\.1|\[::1\])(:\d+)?$/;

const isProduction = () => process.env.NODE_ENV === 'production';

function listedOrigins(): string[] {
  return (process.env.CORS_ALLOWED_ORIGINS ?? '')
    .split(',')
    .map((origin) => origin.trim())
    .filter(Boolean);
}

function isExactOrigin(value: string): boolean {
  try {
    const url = new URL(value);
    return (url.protocol === 'https:' || url.protocol === 'http:') && url.origin === value;
  } catch {
    return false;
  }
}

/**
 * Runs at boot, before anything listens. Cookies are sent with credentials, so `*` would let any website call this API
 * as whoever is signed in. Empty in production means no browser on another origin at all, which is right behind one gateway.
 */
export function assertCorsConfig(): void {
  const origins = listedOrigins();
  if (isProduction() && origins.includes('*')) {
    throw new Error('CORS_ALLOWED_ORIGINS=* is refused with NODE_ENV=production. List the browser origins, comma separated.');
  }
  const invalid = origins.filter((origin) => origin !== '*' && !isExactOrigin(origin));
  if (invalid.length > 0) {
    throw new Error(`CORS_ALLOWED_ORIGINS must hold exact origins like https://erp.example.com; refused: ${invalid.join(', ')}`);
  }
}

/** The value for @fastify/cors. Outside production an unset list means this computer's own origins. */
export function corsOrigin(): boolean | (string | RegExp)[] {
  const origins = listedOrigins();
  if (!isProduction() && origins.includes('*')) return true;
  if (origins.length > 0) return origins;
  return isProduction() ? false : [LOCAL_ORIGIN];
}

/**
 * How many proxies in front of this service to believe in X-Forwarded-For. `true` would believe a value the client typed,
 * which would let anyone choose the address the login limit counts. Default 1: the gateway.
 */
export function trustProxyHops(): number {
  const hops = Number(process.env.TRUST_PROXY_HOPS ?? 1);
  return Number.isInteger(hops) && hops >= 0 ? hops : 1;
}

/** @fastify/helmet. This API only answers JSON and files, so production denies everything a page could load. Swagger needs inline script outside it. */
export function helmetOptions() {
  return {
    contentSecurityPolicy: isProduction()
      ? {
          useDefaults: false,
          directives: { defaultSrc: ["'none'"], baseUri: ["'none'"], frameAncestors: ["'none'"], formAction: ["'none'"] },
        }
      : false,
    frameguard: { action: 'deny' },
    hsts: { maxAge: 31536000, includeSubDomains: true },
    referrerPolicy: { policy: 'no-referrer' },
  };
}

/** Invoices, ledgers and tokens must not stay in a browser or proxy cache. A route that sets its own header keeps it. */
export function registerNoStore(fastify: FastifyInstance): void {
  fastify.addHook('onSend', async (_request, reply, payload) => {
    if (!reply.hasHeader('cache-control')) reply.header('Cache-Control', 'no-store');
    return payload;
  });
}
