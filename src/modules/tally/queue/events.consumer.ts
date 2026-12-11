import { Injectable, Logger, OnApplicationBootstrap, OnModuleDestroy } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { EachMessagePayload } from 'kafkajs';
import { KafkaConsumerService, RetryingConsumer } from '../../../infrastructure/messaging/kafka-consumer.service';
import { PrismaService } from '../../../infrastructure/database/prisma.service';
import type { TallyJobKind } from '../domain/types';
import { EVENT_IDS, ScanService } from './scan.service';

/** The owners' topics that carry an event saying a document is ready for Tally, changed or cancelled. */
export const DOCUMENT_TOPICS = [
  'order-lifecycle-events', 'logistics-trip-events', 'compliance-statutory-events', 'financial-receivable-events', 'procurement-grn-events', 'inventory-stock-events',
];

type Payload = Record<string, unknown>;
const str = (v: unknown): string | null => (typeof v === 'string' && v.length > 0 && v.length <= 100 ? v : null);
/** The standard envelope (compliance) carries the event's own fields in `payload`; the others carry them at the top. */
const fieldsOf = (v: Payload): Payload => (v.payload && typeof v.payload === 'object' ? { ...v, ...(v.payload as Payload) } : v);
const one = (kind: TallyJobKind, id: unknown) => (str(id) ? [{ kind, id: str(id)! }] : []);

/**
 * Which documents each owner event names (D-N5: the events that already say a document is ready; none is invented). An id may name
 * a document of one of several kinds (an office cash line names its voucher): each is looked for, and a kind that has no such row
 * finds nothing. Supplier payments have no event of their own today: the scan finds them.
 */
const EVENT_DOCS: Record<string, (f: Payload) => { kind: TallyJobKind; id: string }[]> = {
  // order-sales: the counter's invoice, a bill on account, and an invoice cancelled or revoked
  'choice.order.counter_completed': (f) => one('SALES', f.orderId),
  'choice.order.charged_to_account': (f) => one('SALES', f.orderId),
  'choice.order.cancelled': (f) => one('SALES', f.orderId),
  'choice.order.revoked': (f) => one('SALES', f.orderId),
  // logistics: the invoices released with a trip
  'choice.logistics.trip_released': (f) => (Array.isArray(f.orders) ? f.orders.slice(0, EVENT_IDS).flatMap((o) => one('SALES', (o as Payload)?.orderId)) : []),
  // compliance: an IRN or e-way bill given or cancelled changes the voucher (an alteration)
  'choice.compliance.document_minted': (f) => [...one('SALES', f.orderId), ...one('CREDIT_NOTE', f.creditNoteId)],
  'choice.compliance.einvoice_cancelled': (f) => [...one('SALES', f.orderId), ...one('CREDIT_NOTE', f.creditNoteId)],
  // 0.2.0 piece 13a: an e-way bill cancelled alters its sale (the e-way bill dropped in Tally too)
  'choice.compliance.eway_bill_cancelled': (f) => one('SALES', f.orderId),
  // customer-receivables: receipts, credit notes (and the cash paid back on one), office cash vouchers
  'choice.customer.receipt_minted': (f) => one('RECEIPT', f.receiptId),
  'choice.customer.credit_note_issued': (f) => [...one('CREDIT_NOTE', f.creditNoteId), ...one('CN_REFUND', f.creditNoteId)],
  'choice.customer.credit_note_reversed': (f) => [...one('CREDIT_NOTE', f.creditNoteId), ...one('CN_REFUND', f.creditNoteId)],
  'choice.customer.office_cash_posted': (f) => [...one('PETTY_CASH', f.voucherId), ...one('CASH_TO_MD', f.voucherId), ...one('CONTRA', f.voucherId), ...one('CN_REFUND', f.creditNoteId)],
  // inventory: the godown's sign-off of returned goods alters its credit note; transfers received; stock documents posted
  'choice.inventory.return_inspected': (f) => one('CREDIT_NOTE', f.creditNoteId),
  'choice.inventory.transfer_received': (f) => one('STOCK_TRANSFER', f.transferId),
  'choice.inventory.stock_doc_posted': (f) => one('STOCK_DOC', f.docId),
  // procurement: a supplier bill entered or cancelled
  'choice.procurement.bill_entered': (f) => one('PURCHASE', f.billId),
  'choice.procurement.bill_cancelled': (f) => one('PURCHASE', f.billId),
};

/** The company and documents an event names; null company: the event does not say (order-sales and logistics events), every paired company is asked. */
export function documentsOf(eventType: string | undefined, value: unknown): { companyId: string | null; docs: { kind: TallyJobKind; id: string }[] } | null {
  const pick = eventType ? EVENT_DOCS[eventType] : undefined;
  if (!pick || !value || typeof value !== 'object') return null;
  const f = fieldsOf(value as Payload);
  const docs = pick(f);
  return docs.length ? { companyId: str(f.companyId), docs } : null;
}

/** What waits for the next flush: at most this many documents; more are left to the scan, which finds them within a minute. */
const MAX_WAITING = 2000;
/** Events that come together are worked together: a flush this long after the first of them. */
const DEBOUNCE_MS = 250;
/** A company the event did not name. */
const ANY = '*';

/**
 * D-N5, the push at once: tally-sync listens to the owners' events that already say a document is ready (or changed, or cancelled),
 * and queues that document now instead of at the next 60 s round. It never builds a job itself: each document goes through the
 * round's own steps (ScanService.queueNow), under the company's lock, decided again there, so a repeat, a second pod or a round
 * at the same moment never makes a job twice.
 *
 * Debounced and bounded: ids are gathered for DEBOUNCE_MS, at most MAX_WAITING of them, and worked one flush at a time in calls of
 * EVENT_IDS. Offsets: a message is committed once its ids are gathered, never held for the owners' reads, so one owner that cannot be
 * read stops no partition; a flush that fails, a full buffer or a pod that stops loses nothing, because the scan, which compares every
 * view with the jobs every minute, finds the same documents (it stays the safety net, P4 3.1). So nothing is parked: there is nothing
 * a person must do about a lost event. Its own consumer group (KAFKA_GROUP_ID), from the newest message on a first start: what came
 * before is the scan's.
 */
@Injectable()
export class TallyEventsConsumer implements OnApplicationBootstrap, OnModuleDestroy {
  private readonly logger = new Logger(TallyEventsConsumer.name);
  private consumer?: RetryingConsumer;
  private readonly waiting = new Map<string, Map<TallyJobKind, Set<string>>>();
  private count = 0;
  private dropped = 0;
  private timer?: NodeJS.Timeout;
  private flushing?: Promise<void>;
  private lastError: string | null = null;

  constructor(
    private readonly config: ConfigService,
    private readonly kafka: KafkaConsumerService,
    private readonly scan: ScanService,
    private readonly prisma: PrismaService,
  ) {}

  onApplicationBootstrap() {
    if (this.config.get<string>('KAFKA_CONSUMER_ENABLED', 'true') === 'false' || this.config.get<string>('TALLY_SCAN_ENABLED', 'true') === 'false') {
      this.logger.log('Owner events not consumed (KAFKA_CONSUMER_ENABLED or TALLY_SCAN_ENABLED is false): documents are queued by the scan only');
      return;
    }
    this.consumer = this.kafka.startConsumer({
      groupId: this.config.get<string>('KAFKA_GROUP_ID', 'tally-sync-group'),
      topics: DOCUMENT_TOPICS,
      eachMessage: (payload) => this.onMessage(payload),
    });
  }

  async onModuleDestroy() {
    clearTimeout(this.timer);
    await this.consumer?.stop();
    await this.flushing?.catch(() => undefined);
  }

  /** Never throws: an event that cannot be read is the scan's, like one that never came. */
  async onMessage({ message }: Pick<EachMessagePayload, 'message'>): Promise<void> {
    if (!message.value) return;
    let value: unknown;
    try {
      value = JSON.parse(message.value.toString());
    } catch {
      return;
    }
    const eventType = message.headers?.eventType?.toString() ?? (value as Payload | null)?.eventType;
    const named = documentsOf(typeof eventType === 'string' ? eventType : undefined, value);
    if (named) this.gather(named.companyId ?? ANY, named.docs);
  }

  /** Adds ids to the next flush, at most MAX_WAITING in all; a repeat of one already waiting counts once. */
  gather(company: string, docs: { kind: TallyJobKind; id: string }[]) {
    const byKind = this.waiting.get(company) ?? new Map<TallyJobKind, Set<string>>();
    for (const d of docs) {
      const ids = byKind.get(d.kind) ?? new Set<string>();
      if (ids.has(d.id)) continue;
      if (this.count >= MAX_WAITING) {
        this.dropped += 1;
        continue;
      }
      ids.add(d.id);
      byKind.set(d.kind, ids);
      this.count += 1;
    }
    if (byKind.size) this.waiting.set(company, byKind);
    this.timer ??= setTimeout(() => {
      this.timer = undefined;
      void this.flush();
    }, DEBOUNCE_MS);
    this.timer.unref?.();
  }

  /** One flush at a time: what came meanwhile waits for the next. */
  flush(now = new Date()): Promise<void> {
    if (this.flushing) {
      this.timer ??= setTimeout(() => {
        this.timer = undefined;
        void this.flush();
      }, DEBOUNCE_MS);
      return this.flushing;
    }
    this.flushing = this.work(now).finally(() => {
      this.flushing = undefined;
    });
    return this.flushing;
  }

  private async work(now: Date): Promise<void> {
    const batch = [...this.waiting.entries()];
    this.waiting.clear();
    this.count = 0;
    if (this.dropped) {
      this.logger.warn(`${this.dropped} documents named by events were left to the scan: more than ${MAX_WAITING} waited at once`);
      this.dropped = 0;
    }
    if (!batch.length) return;
    // An event that did not name its company: each paired company is asked; the other's view simply has no such row
    const needAny = batch.some(([c]) => c === ANY);
    const paired = needAny ? (await this.prisma.tallyConnection.findMany({ where: { status: 'ACTIVE' }, orderBy: { companyId: 'asc' }, take: 20, select: { companyId: true } })).map((c) => c.companyId) : [];
    for (const [company, byKind] of batch) {
      for (const companyId of company === ANY ? paired : [company]) {
        for (const [kind, set] of byKind) {
          const ids = [...set];
          for (let i = 0; i < ids.length; i += EVENT_IDS) {
            try {
              await this.scan.queueNow(companyId, kind, ids.slice(i, i + EVENT_IDS), now);
              if (this.lastError) this.logger.log('Owner events queue documents again');
              this.lastError = null;
            } catch (err) {
              const msg = (err as Error).message;
              if (msg !== this.lastError) this.logger.warn(`Documents named by events left to the scan (${kind} of ${companyId}): ${msg}`);
              this.lastError = msg;
            }
          }
        }
      }
    }
  }
}
