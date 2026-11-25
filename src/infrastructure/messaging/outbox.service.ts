import { Injectable } from '@nestjs/common';
import { Prisma } from '@prisma/client';
import { currentTraceId } from '../logging/log-context';

export interface OutboxMessage {
  topic: string;
  key: string;
  value: Record<string, unknown>;
  headers?: Record<string, string>;
}

/** A transaction, or PrismaService for an event that announces no database change. */
export type OutboxClient = Pick<Prisma.TransactionClient, 'outboxEvent'>;

@Injectable()
export class OutboxService {
  /**
   * Call inside the transaction that makes the change: the event exists exactly when the change does,
   * and OutboxRelayService publishes it however long the broker is away.
   */
  async add(tx: OutboxClient, message: OutboxMessage): Promise<void> {
    await tx.outboxEvent.create({
      data: {
        topic: message.topic,
        key: message.key,
        // Through JSON now, so the message is the same as one sent directly: Decimals and Dates as text, undefined dropped
        value: JSON.parse(JSON.stringify(message.value)) as Prisma.InputJsonObject,
        ...(message.headers ? { headers: message.headers } : {}),
        traceId: currentTraceId() ?? null,
      },
    });
  }
}
