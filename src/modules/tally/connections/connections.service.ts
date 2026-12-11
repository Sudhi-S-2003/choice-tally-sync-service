import { Injectable } from '@nestjs/common';
import { Prisma, TallyConnection } from '@prisma/client';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import { CONNECTOR_ALIVE_MS } from '../domain/rules';
import { hiddenText, stillHidden } from '../pull/period';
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

  connectorAlive(conn: TallyConnection | null, now = new Date()): boolean {
    return !!conn?.clientId && !!conn.lastHelloAt && now.getTime() - conn.lastHelloAt.getTime() <= CONNECTOR_ALIVE_MS;
  }

  healthText(conn: TallyConnection | null, now = new Date()): string | null {
    if (!conn) return 'No connection is paired for this company.';
    if (conn.breakerAt) return conn.breakerReason ?? 'Tally stopped twice in half an hour: nothing is sent or read until someone resumes it.';
    if (conn.heldCode) return conn.heldReason ?? 'Nothing is sent for this company until someone releases it.';
    if (!this.connectorAlive(conn, now)) return 'No connector connected.';
    // Whether it is closed or stuck is the connector's to say, in its own words (hello tally.trouble, 0.2.0 3-2)
    if (!conn.tallyReachable) return conn.tallyTroubleText ? `Tally does not answer. ${conn.tallyTroubleText}.` : 'Tally does not answer on the server PC.';
    if (conn.recheckSince) return 'Tally stopped, restarted or fell silent: what it holds is checked before anything is sent.';
    if (conn.wrongCompany) return `Tally has another company loaded, not ${conn.tallyCompanyName}.`;
    if (!conn.companyOpen) return `${conn.tallyCompanyName} is not open in Tally.`;
    if (conn.backup) return 'Tally is taking a backup: nothing is sent until it ends.';
    if (conn.noCounterSince) return 'Tally has not given its change counter: what is changed there is not read.';
    if (stillHidden(conn, now)) return `${hiddenText(conn)}.`;
    return null;
  }
}
