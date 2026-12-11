import {
  BadRequestException,
  CanActivate,
  ExecutionContext,
  ForbiddenException,
  HttpException,
  HttpStatus,
  Injectable,
  ServiceUnavailableException,
  UnauthorizedException,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { COMPANIES, DEFAULT_COMPANY, ERROR_CODES } from '../constants/business.constants';
import { REDIS_KEYS, REDIS_TTL } from '../constants/redis-keys.constant';
import { RedisService } from '../../infrastructure/cache/redis.service';
import { PrismaService } from '../../infrastructure/database/prisma.service';
import { setLogUserId } from '../../infrastructure/logging/log-context';
import { companiesFromToken } from '../utils/company-access.util';
import { EXTERNAL_SUBJECT_PREFIX, verifyExternalToken } from '../utils/jwt-keys.util';

/**
 * Calls an hour per connector (README decision 22, connector protocol section 2). A job takes about 3 calls (the lease, the import's
 * result, the read-back's result), and an idle connector about 300 an hour (a long poll every 25 seconds, hello and the read
 * check each minute, uploads). 6000 lets a connector drain about 1,900 jobs an hour, so a day's backlog of both companies after
 * an outage goes in about an hour, near the pace Tally itself takes imports. It still stops a connector caught in a loop.
 */
export const DEFAULT_CONNECTOR_CALLS_PER_HOUR = 6000;

/** What the guard puts on the request for /tally-connector/* routes. */
export interface RequestConnector {
  clientId: string;
  clientType: string;
  companies: string[];
  permissions: string[];
  jti: string;
}

/**
 * External app tokens only (plan section 5A), for /tally-connector/*. A user token, a service token or a cookie never passes:
 * - RS256 on this service's own external public key (EXTERNAL_JWT_PUBLIC_KEY, and _PREVIOUS during a rotation), issuer
 *   auth-staff-service, audience choice-external, not expired, token_use external, sub ext:<clientId>, no wildcard;
 * - the Redis marker choice:<env>:auth:external_client:<clientId> exists (the app is active) and its value, tokensValidAfter
 *   in epoch seconds, is not later than the token's iat (a revoke of all its tokens). Redis down: refused (fails closed);
 * - X-Company-Id (CTL when absent) is one of the token's companies, and that company's active TallyConnection is paired with
 *   this client id;
 * - at most CONNECTOR_CALLS_PER_HOUR calls an hour per client (README decision 22). A 429 says how long is left of the hour.
 * PermissionsGuard then checks the route's tally_connector:* permission against the token's list.
 */
@Injectable()
export class ExternalAuthGuard implements CanActivate {
  private readonly perHour: number;

  constructor(
    private readonly redis: RedisService,
    private readonly prisma: PrismaService,
    config: ConfigService,
  ) {
    const configured = Number(config.get<string>('CONNECTOR_CALLS_PER_HOUR', String(DEFAULT_CONNECTOR_CALLS_PER_HOUR)));
    this.perHour = Number.isFinite(configured) && configured > 0 ? configured : DEFAULT_CONNECTOR_CALLS_PER_HOUR;
  }

  async canActivate(context: ExecutionContext): Promise<boolean> {
    const request = context.switchToHttp().getRequest();
    const header = request.headers.authorization;
    const token = typeof header === 'string' && header.startsWith('Bearer ') ? header.slice(7).trim() : '';
    if (!token) throw new UnauthorizedException('Missing or invalid Authorization token (Bearer required)');

    let decoded: any;
    try {
      decoded = verifyExternalToken(token);
    } catch {
      throw new UnauthorizedException('Token is expired or invalid');
    }
    const clientId = String(decoded.sub).slice(EXTERNAL_SUBJECT_PREFIX.length);
    if (!clientId) throw new UnauthorizedException('Token is expired or invalid');

    let validAfter: string | null;
    let calls: number;
    try {
      validAfter = await this.redis.get(REDIS_KEYS.externalClient(clientId));
      calls = await this.redis.incrWithTtl(REDIS_KEYS.connectorRateLimit(clientId), REDIS_TTL.CONNECTOR_RATE_WINDOW_SECONDS);
    } catch {
      // Fail closed: a revoked app must never pass because Redis is down
      throw new ServiceUnavailableException({ error: 'SESSION_STORE_UNAVAILABLE', message: 'This app cannot be verified right now. Please try again shortly.' });
    }
    // No marker: disabled, never enrolled, or not yet asked for a token since Redis was emptied
    if (validAfter === null) throw new UnauthorizedException('This app is not active');
    const after = Number(validAfter);
    if (!Number.isFinite(after) || decoded.iat < after) throw new UnauthorizedException('Token has been revoked');
    if (calls > this.perHour) {
      // The window started with the first call of the hour: what is left of it, not a whole hour again
      let left: number = REDIS_TTL.CONNECTOR_RATE_WINDOW_SECONDS;
      try {
        const ttl = await this.redis.ttl(REDIS_KEYS.connectorRateLimit(clientId));
        if (ttl > 0) left = Math.min(ttl, REDIS_TTL.CONNECTOR_RATE_WINDOW_SECONDS);
      } catch {
        // Redis gone between the two calls: the whole window is the safe answer
      }
      context.switchToHttp().getResponse?.()?.header?.('Retry-After', String(left));
      throw new HttpException({ error: ERROR_CODES.TOO_MANY_REQUESTS, message: `At most ${this.perHour} calls an hour.`, details: { retryAfterSeconds: left } }, HttpStatus.TOO_MANY_REQUESTS);
    }

    const companies = companiesFromToken(decoded.companies);
    const raw = request.headers['x-company-id'];
    const companyId = (Array.isArray(raw) ? raw[0] : raw) ?? DEFAULT_COMPANY;
    if (!COMPANIES.includes(companyId)) throw new BadRequestException({ error: ERROR_CODES.INVALID_COMPANY, message: `X-Company-Id must be one of ${COMPANIES.join(', ')}` });
    if (!companies.includes(companyId)) throw new ForbiddenException({ error: 'COMPANY_NOT_ALLOWED', message: `This app may not act for ${companyId}.`, details: { companies: [companyId] } });
    const paired = await this.prisma.tallyConnection.findFirst({ where: { companyId, status: 'ACTIVE', clientId }, select: { id: true } });
    if (!paired) throw new ForbiddenException({ error: ERROR_CODES.NOT_PAIRED, message: `This app is not paired with ${companyId}.`, details: { companies: [companyId] } });

    const connector: RequestConnector = { clientId, clientType: String(decoded.client_type ?? ''), companies, permissions: decoded.permissions, jti: decoded.jti };
    request.connector = connector;
    // PermissionsGuard and @CompanyId read these. No name, email or role: an app is not a person
    request.user = { id: decoded.sub, code: '', name: '', email: '', roleId: '', roleCode: '', roleName: '', permissions: decoded.permissions, sessionId: '', companies };
    setLogUserId(decoded.sub);
    return true;
  }
}
