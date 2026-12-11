import { Injectable, Logger, OnModuleDestroy, Optional } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Kafka, Consumer, EachMessageHandler } from 'kafkajs';
import { PrismaService } from '../database/prisma.service';
import { kafkaLogCreator, withKafkaLogging } from '../logging/kafka-logging';
import { METRIC, METRICS } from '../metrics/metrics';
import { kafkaSecurity } from './kafka-security';
import { ParkAlerts, ParkedEvent, parking } from './parked-events';

const RETRY_START_MS = 30_000;
const WARN_EVERY_ATTEMPTS = 10;

export interface ConsumerOptions {
  groupId: string;
  topics: string[];
  eachMessage: EachMessageHandler;
  /**
   * A group with no place kept yet starts at the oldest message, not the newest (0.2.0 N6): for the new topics of 0.2.0, whose
   * events may be sent before their consumer first joins, and for work that may be repeated. Handlers deduplicate.
   */
  fromBeginning?: boolean;
}

/** What each consumer tells: joined its group, left it (a crash, a disconnect, a stop), and its lag after each batch (N14). */
export interface ConsumerObserver {
  joined(): void;
  left(): void;
  lag(topic: string, partition: number, lag: number): void;
}

/**
 * Keeps one consumer alive. A broker or topic missing at boot is retried until it answers, and so is a crash kafkajs
 * will not restart itself: without this the pod stays healthy but deaf until someone restarts it.
 * A failed attempt builds a new consumer, because kafkajs does not promise a failed one can be reused.
 */
export class RetryingConsumer {
  private consumer?: Consumer;
  private timer?: NodeJS.Timeout;
  private stopping = false;
  private attempts = 0;
  private halting?: Promise<void>;
  private stopAll?: () => Promise<void>;

  constructor(
    private readonly create: () => Consumer,
    private readonly options: ConsumerOptions,
    private readonly logger: Logger,
    private readonly retryMs = RETRY_START_MS,
    private readonly observe?: ConsumerObserver,
  ) {}

  async start(): Promise<void> {
    if (this.stopping) return;
    const { topics, eachMessage, fromBeginning = false } = this.options;
    let consumer: Consumer | undefined;
    try {
      const created = this.create();
      consumer = created;
      this.consumer = created;
      created.on(created.events.GROUP_JOIN, () => {
        this.attempts = 0;
        this.observe?.joined();
      });
      created.on(created.events.CRASH, ({ payload }) => {
        this.observe?.left();
        // kafkajs restarts itself when restart is true. Otherwise it has disconnected for good
        if (!payload.restart && this.consumer === created) this.retryLater(payload.error);
      });
      created.on(created.events.DISCONNECT, () => this.observe?.left());
      created.on(created.events.END_BATCH_PROCESS, ({ payload }) => this.observe?.lag(payload.topic, payload.partition, Number(payload.offsetLag)));
      await created.connect();
      await created.subscribe({ topics, fromBeginning });
      // stop() may have run while connect or subscribe was waiting on the broker
      if (this.stopping) {
        await created.disconnect().catch(() => undefined);
        return;
      }
      await created.run({ eachMessage });
      this.logger.log(`Kafka Consumer subscribed to ${topics.join(', ')}`);
    } catch (err) {
      await consumer?.disconnect().catch(() => undefined);
      this.retryLater(err);
    }
  }

  /**
   * Stops this consumer, and with it every consumer of the service when KafkaConsumerService started it (0.2.0 piece 11a). A
   * disconnect waits for the fetch in flight (kafkajs' maxWaitTime, up to 5 s) and Nest destroys one module after another:
   * stopped one by one, the five consumers of customer-receivables held the exit for 12 s. Together, the wait is one fetch.
   */
  stop(): Promise<void> {
    return this.stopAll ? this.stopAll() : this.halt();
  }

  /** Makes stop() stop all of the service's consumers at once: set by KafkaConsumerService on each consumer it starts. */
  stopTogether(stopAll: () => Promise<void>): void {
    this.stopAll = stopAll;
  }

  /** Stops this consumer alone. A second call waits for the first. */
  halt(): Promise<void> {
    this.halting ??= (async () => {
      this.stopping = true;
      this.observe?.left();
      clearTimeout(this.timer);
      this.timer = undefined;
      await this.consumer?.disconnect().catch(() => undefined);
    })();
    return this.halting;
  }

  private retryLater(err: unknown): void {
    if (this.stopping || this.timer) return;
    // An outage can last hours: the first failure is a warning, then one every few minutes
    this.attempts += 1;
    if (this.attempts % WARN_EVERY_ATTEMPTS === 1) {
      const { topics } = this.options;
      this.logger.warn(`Kafka Consumer for ${topics.join(', ')} not started (attempt ${this.attempts}): ${(err as Error)?.message ?? 'error'}, retrying`);
    }
    this.timer = setTimeout(() => {
      this.timer = undefined;
      void this.start();
    }, this.retryMs);
    this.timer.unref();
  }
}

@Injectable()
export class KafkaConsumerService implements OnModuleDestroy {
  private readonly logger = new Logger(KafkaConsumerService.name);
  /** Each consumer's own handler, by group and topic: what a parked event is replayed through. */
  private readonly handlers = new Map<string, EachMessageHandler>();
  /** Told of every parked event (the system alert, 0.2.0 part 5). */
  private parkedListener?: (event: ParkedEvent) => Promise<void> | void;
  /** Writes the "events failing" alert with each park (piece 11): the service's outbox, set once at start-up. */
  private alerts?: ParkAlerts;
  /** Every consumer started here: stopped together at shutdown (0.2.0 piece 11a). */
  private readonly consumers: RetryingConsumer[] = [];
  private stoppingAll?: Promise<void>;
  /** Each consumer group of this copy: in its group now (readiness, N14) */
  private readonly joined = new Map<string, boolean>();
  private started = 0;

  constructor(
    private readonly config: ConfigService,
    // Absent in tests that build the service by hand: messages are then handled as kafkajs alone would, unparked
    @Optional() private readonly prisma?: PrismaService,
  ) {}

  createConsumer(groupId: string): Consumer {
    const brokers = (this.config.get<string>('KAFKA_BROKERS', 'localhost:9092')).split(',');
    const clientId = this.config.get<string>('KAFKA_CLIENT_ID', 'tally-sync-service');
    const kafka = new Kafka({ clientId, brokers, logCreator: kafkaLogCreator, ...kafkaSecurity() });
    return withKafkaLogging(kafka.consumer({ groupId }));
  }

  /**
   * Starts in the background, so an unavailable broker never blocks HTTP startup. Call stop() on the result at shutdown.
   * A message its handler cannot take is parked in failed_events and the stream moves on (0.2.0 F8, N1: parked-events.ts).
   */
  startConsumer(options: ConsumerOptions): RetryingConsumer {
    for (const topic of options.topics) this.handlers.set(`${options.groupId}|${topic}`, options.eachMessage);
    const eachMessage = this.prisma
      ? parking(options.eachMessage, { groupId: options.groupId, db: this.prisma, logger: this.logger, onParked: (event) => this.parked(event), alerts: () => this.alerts })
      : options.eachMessage;
    const group = options.groupId;
    this.started += 1;
    this.joined.set(group, false);
    const observer: ConsumerObserver = {
      joined: () => this.joined.set(group, true),
      left: () => this.joined.set(group, false),
      lag: (topic, partition, lag) => METRICS.set(METRIC.LAG[0], METRIC.LAG[1], { topic, partition: String(partition) }, Number.isFinite(lag) ? lag : 0),
    };
    const consumer = new RetryingConsumer(() => this.createConsumer(options.groupId), { ...options, eachMessage }, this.logger, undefined, observer);
    consumer.stopTogether(() => this.stopAll());
    this.consumers.push(consumer);
    // Started during shutdown: stopped at once instead
    void (this.stoppingAll ? consumer.halt() : consumer.start());
    return consumer;
  }

  /**
   * Stops every consumer started here, all at once: the first stop() of any of them, or this module's destroy, whichever Nest
   * reaches first (0.2.0 piece 11a). Each disconnect waits for its fetch in flight, so together they wait for one, not the sum.
   */
  stopAll(): Promise<void> {
    this.stoppingAll ??= Promise.all(this.consumers.map((consumer) => consumer.halt())).then(() => undefined);
    return this.stoppingAll;
  }

  async onModuleDestroy(): Promise<void> {
    await this.stopAll();
  }

  /** The handler a parked event of this group and topic is replayed through, as the consumer was started with it. */
  handlerFor(groupId: string, topic: string): EachMessageHandler | undefined {
    return this.handlers.get(`${groupId}|${topic}`);
  }

  /** Who is told when an event is parked (the system alerts, 0.2.0 part 5). One listener. */
  onParked(listener: (event: ParkedEvent) => Promise<void> | void): void {
    this.parkedListener = listener;
  }

  /** A park, after its row is written: counted for GET /metrics (step 5-19a), then told to the listener. */
  private parked(event: ParkedEvent): Promise<void> | void {
    METRICS.inc(METRIC.PARKED[0], METRIC.PARKED[1]);
    return this.parkedListener?.(event);
  }

  /**
   * The consumers' state, as notification's (0.2.0 N14, here step 5-19a): off when this copy consumes nothing; ok while any of
   * its consumers is in its group (the brokers answer); down otherwise, at start-up until the first join included. One topic
   * missing stops only its consumer. Reported by GET /readyz (never its verdict here) and GET /metrics.
   */
  readiness(): 'ok' | 'down' | 'off' {
    if (this.joined.size === 0 && this.started === 0) return 'off';
    return [...this.joined.values()].some(Boolean) ? 'ok' : 'down';
  }

  /** The "events failing" alert's writer (parked-events.ts, piece 11). Set once at start-up, before any message is handled. */
  useParkAlerts(alerts: ParkAlerts): void {
    this.alerts = alerts;
  }

  get parkAlerts(): ParkAlerts | undefined {
    return this.alerts;
  }
}
