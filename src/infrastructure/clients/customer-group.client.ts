import { Injectable, Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { createPublicKey, KeyObject } from 'crypto';
import * as jwt from 'jsonwebtoken';
import { SERVICE_METADATA } from '../../common/constants/service.constant';
import { JWT_ALGORITHM, keyId, readPrivateKey, SERVICE_TOKEN, TOKEN_USE } from '../../common/utils/jwt-keys.util';

/** Five minutes: SERVICE_TOKEN.maxAge, the longest a receiver accepts. */
const SERVICE_TOKEN_SECONDS = 300;
/** The one permission this call needs (customer-receivables permissions.constant.ts). */
const PERMISSION = 'customer:tally_group_sync';

export type GroupReport =
  | { ok: true; updated: boolean; reason: string | null }
  | { ok: false; retry: boolean; code: string };

/**
 * Tells customer-receivables that a customer's ledger now sits in its new group in Tally (contracts 3.1). No person is
 * behind it, so this is the service token of AGENT.md 3.8, as notification-email-service's attachment client makes it:
 * short-lived, signed with SERVICE_JWT_PRIVATE_KEY, an explicit permission and the one company. With no key, nothing is
 * sent and the write-back waits.
 */
@Injectable()
export class CustomerGroupClient {
  private readonly logger = new Logger(CustomerGroupClient.name);
  private readonly customerUrl: string;
  private readonly signingKey: KeyObject | null;
  private readonly timeoutMs: number;

  constructor(config: ConfigService) {
    this.customerUrl = config.get<string>('CUSTOMER_SERVICE_URL', 'http://localhost:4002').replace(/\/$/, '');
    this.timeoutMs = Number(config.get<string>('CUSTOMER_SERVICE_TIMEOUT_MS', '10000'));
    let key: KeyObject | null = null;
    try {
      key = readPrivateKey('SERVICE_JWT_PRIVATE_KEY');
    } catch (err) {
      // Never echoes the value; required-secrets.util.ts refuses to start with a bad key, so this is only a safety net
      this.logger.warn(`SERVICE_JWT_PRIVATE_KEY is unusable: ${(err as Error).message}`);
    }
    this.signingKey = key;
  }

  get ready(): boolean {
    return this.signingKey !== null;
  }

  async report(companyId: string, customerId: string, tallyGroup: string): Promise<GroupReport> {
    if (!this.signingKey) return { ok: false, retry: true, code: 'SERVICE_JWT_PRIVATE_KEY_NOT_SET' };
    const token = jwt.sign({ token_use: TOKEN_USE.SERVICE, permissions: [PERMISSION], companies: [companyId] }, this.signingKey, {
      subject: `svc:${SERVICE_METADATA.name}`,
      audience: SERVICE_TOKEN.audience,
      expiresIn: SERVICE_TOKEN_SECONDS,
      algorithm: JWT_ALGORITHM,
      keyid: keyId(createPublicKey(this.signingKey)),
    });

    let response: Response;
    try {
      response = await fetch(`${this.customerUrl}/internal/customers/${encodeURIComponent(customerId)}/tally-group-synced`, {
        method: 'POST',
        headers: { Authorization: `Bearer ${token}`, 'X-Company-Id': companyId, 'Content-Type': 'application/json' },
        body: JSON.stringify({ tallyGroup }),
        signal: AbortSignal.timeout(this.timeoutMs),
      });
    } catch (err: any) {
      return { ok: false, retry: true, code: `UNREACHABLE_${err?.cause?.code ?? err?.name ?? 'ERROR'}` };
    }
    if (!response.ok) {
      // A missing customer or a bad body will not fix itself; a refused token (keys not in step yet) and outages will
      const final = response.status === 404 || response.status === 400 || response.status === 422;
      return { ok: false, retry: !final, code: `HTTP_${response.status}` };
    }
    try {
      const body: any = await response.json();
      const data = body?.data ?? body;
      return { ok: true, updated: !!data?.updated, reason: typeof data?.reason === 'string' ? data.reason : null };
    } catch {
      return { ok: true, updated: false, reason: 'UNREADABLE_ANSWER' };
    }
  }
}
