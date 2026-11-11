import { Injectable } from '@nestjs/common';
import { Prisma, TallyConnection } from '@prisma/client';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { AGENT_ALIVE_MS } from '../domain/rules';
import type { TallyMode } from '../domain/types';

type Db = Prisma.TransactionClient | PrismaService;

/** The company's active pairing, its mode, and its health in plain words (console health strip). */
@Injectable()
export class ConnectionsService {
  constructor(private readonly prisma: PrismaService) {}

  active(companyId: string, db: Db = this.prisma): Promise<TallyConnection | null> {
    return db.tallyConnection.findFirst({ where: { companyId, status: 'ACTIVE' }, orderBy: { createdAt: 'desc' } });
  }

  /** Every read filters on the current mode, so a simulated job never counts as posted in REAL. No pairing: SIMULATED. */
  modeOf(conn: TallyConnection | null): TallyMode {
    return (conn?.mode as TallyMode) ?? 'SIMULATED';
  }

  agentAlive(conn: TallyConnection | null, now = new Date()): boolean {
    return !!conn?.clientId && !!conn.lastHelloAt && now.getTime() - conn.lastHelloAt.getTime() <= AGENT_ALIVE_MS;
  }

  healthText(conn: TallyConnection | null, now = new Date()): string | null {
    if (!conn) return 'No connection is paired for this company.';
    if (!this.agentAlive(conn, now)) return 'No agent connected.';
    if (!conn.tallyReachable) return 'Tally is not running on the server PC.';
    if (conn.wrongCompany) return `Tally has another company loaded, not ${conn.tallyCompanyName}.`;
    if (!conn.companyOpen) return `${conn.tallyCompanyName} is not open in Tally.`;
    if (conn.backup) return 'Tally is taking a backup: nothing is sent until it ends.';
    return null;
  }
}
