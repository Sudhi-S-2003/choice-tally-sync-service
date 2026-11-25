import { Injectable, OnModuleInit, OnModuleDestroy, Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Kafka, Producer } from 'kafkajs';
import { kafkaConnected, kafkaLogCreator } from '../logging/kafka-logging';
import { kafkaSecurity } from './kafka-security';
import { TRACE_HEADER } from '../logging/log-context';

const CONNECT_RETRY_MS = 10_000;
const WARN_EVERY_ATTEMPTS = 30;

/** Only OutboxRelayService calls this. A failed send throws, so the relay keeps the event and retries. */
@Injectable()
export class KafkaProducerService implements OnModuleInit, OnModuleDestroy {
  private producer: Producer;
  private connectTimer?: NodeJS.Timeout;
  private connectAttempts = 0;
  private stopping = false;
  private readonly logger = new Logger(KafkaProducerService.name);

  constructor(private readonly config: ConfigService) {}

  async onModuleInit() {
    const brokers = (this.config.get<string>('KAFKA_BROKERS', 'localhost:9092')).split(',');
    const clientId = this.config.get<string>('KAFKA_CLIENT_ID', 'tally-sync-service');

    const kafka = new Kafka({ clientId, brokers, logCreator: kafkaLogCreator, ...kafkaSecurity() });
    this.producer = kafka.producer();
    this.producer.on(this.producer.events.CONNECT, kafkaConnected);

    await this.connect();
  }

  async onModuleDestroy() {
    this.stopping = true;
    clearTimeout(this.connectTimer);
    await this.producer?.disconnect().catch(() => undefined);
  }

  /** After a failed connect kafkajs refuses every send until a connect succeeds, so it is retried until the broker answers. */
  private async connect(): Promise<void> {
    try {
      await this.producer.connect();
      // onModuleDestroy may have run while this was waiting on the broker
      if (this.stopping) {
        await this.producer.disconnect().catch(() => undefined);
        return;
      }
      this.logger.log('Kafka Producer connected');
    } catch (err: any) {
      if (this.stopping) return;
      this.connectAttempts += 1;
      if (this.connectAttempts % WARN_EVERY_ATTEMPTS === 1) {
        this.logger.warn(`Kafka Producer not connected (attempt ${this.connectAttempts}): ${err.message}, retrying`);
      }
      this.connectTimer = setTimeout(() => void this.connect(), CONNECT_RETRY_MS);
      this.connectTimer.unref();
    }
  }

  async send(topic: string, key: string, value: unknown, headers: Record<string, string> | null, traceId: string | null): Promise<void> {
    await this.producer.send({
      topic,
      messages: [
        {
          key,
          value: JSON.stringify(value),
          headers: traceId ? { ...headers, [TRACE_HEADER]: traceId } : headers ?? undefined,
        },
      ],
    });
    kafkaConnected();
  }
}
