import { Injectable, Logger, ServiceUnavailableException } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { ERROR_CODES } from '../../common/constants/business.constants';
import { currentTraceId, TRACE_HEADER } from '../logging/log-context';
import type { BringInOwner } from '../../modules/tally/domain/bring-in';

/** What an owner answered: done (its data), refused in plain words (409 or 422), or another error to pass on as it is. */
export type OwnerAnswer =
  | { kind: 'ok'; data: any }
  | { kind: 'refused'; status: number; code: string; reason: string }
  | { kind: 'error'; status: number; code: string; message: string; details: unknown };

const SERVICE_NAME: Record<BringInOwner, string> = {
  order: 'order-sales-service',
  customer: 'customer-receivables-service',
  inventory: 'inventory-godown-service',
  procurement: 'procurement-payables-service',
};

/**
 * Bring-in's calls to the owners' check-then-write routes (tally-bring-in-contract.md). Writes go through the owner (AGENT.md
 * 3.5), synchronously and with the supervisor's own token and X-Company-Id (AGENT.md 3.8), as customer-receivables'
 * inventory.client.ts forwards them: the owner checks tally:manage and the company itself. Each call has a bounded timeout;
 * an owner that cannot be reached, times out or fails (5xx) is 503 DOWNSTREAM_UNAVAILABLE.
 */
@Injectable()
export class OwnerCommandsClient {
  private readonly logger = new Logger(OwnerCommandsClient.name);
  private readonly urls: Record<BringInOwner, string>;
  private readonly timeoutMs: number;

  constructor(config: ConfigService) {
    const url = (key: string, fallback: string) => config.get<string>(key, fallback).replace(/\/$/, '');
    this.urls = {
      order: url('ORDER_SERVICE_URL', 'http://localhost:4003'),
      customer: url('CUSTOMER_SERVICE_URL', 'http://localhost:4002'),
      inventory: url('INVENTORY_SERVICE_URL', 'http://localhost:4004'),
      procurement: url('PROCUREMENT_SERVICE_URL', 'http://localhost:4006'),
    };
    this.timeoutMs = Number(config.get<string>('BRING_IN_TIMEOUT_MS', '15000'));
  }

  serviceName(owner: BringInOwner) {
    return SERVICE_NAME[owner];
  }

  async post(owner: BringInOwner, path: string, body: unknown, auth: { token: string; companyId: string }): Promise<OwnerAnswer> {
    const service = SERVICE_NAME[owner];
    const traceId = currentTraceId();
    let res: Response;
    try {
      res = await fetch(`${this.urls[owner]}${path}`, {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${auth.token}`,
          'Content-Type': 'application/json',
          'X-Company-Id': auth.companyId,
          ...(traceId ? { [TRACE_HEADER]: traceId } : {}),
        },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(this.timeoutMs),
      });
    } catch (err: any) {
      this.logger.warn(`${service} ${path}: ${err?.name ?? 'Error'} ${err?.message ?? ''}`.trim());
      throw unavailable(`${service} could not be reached: nothing more was done. Try again in a moment.`);
    }
    const payload: any = await res.json().catch(() => null);
    if (res.ok) return { kind: 'ok', data: payload && typeof payload === 'object' && 'data' in payload ? payload.data : payload };
    if (res.status >= 500 || !payload) throw unavailable(`${service} failed (HTTP ${res.status}): nothing more was done. Try again in a moment.`);
    const error = payload.error ?? {};
    const code = typeof error.code === 'string' ? error.code : `HTTP_${res.status}`;
    const message = typeof error.message === 'string' ? error.message : `${service} refused the request.`;
    if (res.status === 409 || res.status === 422) {
      const detail = error.details?.reason;
      return { kind: 'refused', status: res.status, code, reason: message || (typeof detail === 'string' ? detail : `${service} refused it.`) };
    }
    return { kind: 'error', status: res.status, code, message, details: error.details ?? null };
  }
}

export function unavailable(message: string) {
  return new ServiceUnavailableException({ error: ERROR_CODES.DOWNSTREAM_UNAVAILABLE, message });
}
