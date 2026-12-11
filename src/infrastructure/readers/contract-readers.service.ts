import { Injectable, Logger, OnModuleDestroy } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Pool } from 'pg';
import { createReadPool, downstreamUnavailable, readQuery } from './pg-reader';

export type Owner = 'order' | 'compliance' | 'customer' | 'procurement' | 'inventory' | 'auth';

const OWNERS: Record<Owner, { env: string; label: string }> = {
  order: { env: 'ORDER_READ_DATABASE_URL', label: 'Orders' },
  compliance: { env: 'COMPLIANCE_READ_DATABASE_URL', label: 'Compliance' },
  customer: { env: 'CUSTOMER_READ_DATABASE_URL', label: 'Customers and receivables' },
  procurement: { env: 'PROCUREMENT_READ_DATABASE_URL', label: 'Procurement and payables' },
  inventory: { env: 'INVENTORY_READ_DATABASE_URL', label: 'Inventory' },
  // auth-staff-service's v_staff_directory and v_tally_external_apps as choice_auth_reader: names for who did what, and the external app a pairing uses (0.2.0 step 3-4)
  auth: { env: 'AUTH_READ_DATABASE_URL', label: 'Staff and external apps' },
};

/**
 * Reads across services (AGENT.md 3.5): pg on the owners' v_tally_* contract views, and auth's v_staff_directory (names) and v_tally_external_apps (the guided setup),
 * one read-only role per owner (choice_<owner>_reader), never HTTP and never cached. One small lazy pool per owner, so a scan does not open connections to
 * an owner it does not need. Every statement is bounded: a company, a time or an id list, and a LIMIT (owner-reader.service.ts).
 */
@Injectable()
export class ContractReadersService implements OnModuleDestroy {
  private readonly logger = new Logger(ContractReadersService.name);
  private readonly pools = new Map<Owner, Pool>();
  private readonly poolMax: number;
  private readonly statementTimeoutMs: number;
  private readonly connectionTimeoutMs: number;

  constructor(private readonly config: ConfigService) {
    this.poolMax = Number(config.get<string>('READ_POOL_MAX', '3'));
    this.statementTimeoutMs = Number(config.get<string>('READ_STATEMENT_TIMEOUT_MS', '15000'));
    this.connectionTimeoutMs = Number(config.get<string>('READ_CONNECTION_TIMEOUT_MS', '3000'));
  }

  async onModuleDestroy() {
    await Promise.all([...this.pools.values()].map((pool) => pool.end()));
  }

  label(owner: Owner): string {
    return OWNERS[owner].label;
  }

  private pool(owner: Owner): Pool {
    let pool = this.pools.get(owner);
    if (!pool) {
      pool = createReadPool(this.logger, {
        connectionString: this.config.get<string>(OWNERS[owner].env),
        appName: `tally-${owner}-reader`,
        max: this.poolMax,
        statementTimeoutMs: this.statementTimeoutMs,
        connectionTimeoutMs: this.connectionTimeoutMs,
      });
      this.pools.set(owner, pool);
    }
    return pool;
  }

  /** A read failure is 503 DOWNSTREAM_UNAVAILABLE, with the detail in the log only. */
  query<T = any>(owner: Owner, sql: string, params: unknown[] = []): Promise<T[]> {
    if (!this.config.get<string>(OWNERS[owner].env)) {
      this.logger.error(`${OWNERS[owner].env} is not set`);
      return Promise.reject(downstreamUnavailable(OWNERS[owner].label));
    }
    return readQuery<T>(this.pool(owner), OWNERS[owner].label, sql, params);
  }
}
