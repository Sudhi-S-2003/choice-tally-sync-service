import { Injectable, Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Kafka, Consumer, EachMessageHandler } from 'kafkajs';
import { kafkaLogCreator, withKafkaLogging } from '../logging/kafka-logging';
import { kafkaSecurity } from './kafka-security';

const RETRY_START_MS = 30_000;
const WARN_EVERY_ATTEMPTS = 10;

export interface ConsumerOptions {
  groupId: string;
  topics: string[];
  eachMessage: EachMessageHandler;
  /** A group with no place kept yet starts at the oldest message, not the newest: for work that may be repeated. */
  fromBeginning?: boolean;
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

  constructor(
    private readonly create: () => Consumer,
    private readonly options: ConsumerOptions,
    private readonly logger: Logger,
    private readonly retryMs = RETRY_START_MS,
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
      });
      created.on(created.events.CRASH, ({ payload }) => {
        // kafkajs restarts itself when restart is true. Otherwise it has disconnected for good
        if (!payload.restart && this.consumer === created) this.retryLater(payload.error);
      });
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

  async stop(): Promise<void> {
    this.stopping = true;
    clearTimeout(this.timer);
    this.timer = undefined;
    await this.consumer?.disconnect().catch(() => undefined);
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
export class KafkaConsumerService {
  private readonly logger = new Logger(KafkaConsumerService.name);

  constructor(private readonly config: ConfigService) {}

  createConsumer(groupId: string): Consumer {
    const brokers = (this.config.get<string>('KAFKA_BROKERS', 'localhost:9092')).split(',');
    const clientId = this.config.get<string>('KAFKA_CLIENT_ID', 'tally-sync-service');
    const kafka = new Kafka({ clientId, brokers, logCreator: kafkaLogCreator, ...kafkaSecurity() });
    return withKafkaLogging(kafka.consumer({ groupId }));
  }

  /** Starts in the background, so an unavailable broker never blocks HTTP startup. Call stop() on the result at shutdown. */
  startConsumer(options: ConsumerOptions): RetryingConsumer {
    const consumer = new RetryingConsumer(() => this.createConsumer(options.groupId), options, this.logger);
    void consumer.start();
    return consumer;
  }
}
