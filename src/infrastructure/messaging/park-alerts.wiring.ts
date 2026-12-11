// The "events failing" alert's writer (0.2.0 part 5 section 1 and N1, piece 11): a parked event raises it, and closing the last
// parked event of its group and topic resolves it, through this service's outbox, in the transaction that parks or closes
// (parked-events.ts). The same file in every service that has an outbox.
import { Injectable, OnModuleInit } from '@nestjs/common';
import { SERVICE_METADATA } from '../../common/constants/service.constant';
import { KafkaConsumerService } from './kafka-consumer.service';
import { OutboxService } from './outbox.service';

@Injectable()
export class ParkAlertsWiring implements OnModuleInit {
  constructor(
    private readonly kafka: KafkaConsumerService,
    private readonly outbox: OutboxService,
  ) {}

  onModuleInit() {
    this.kafka.useParkAlerts({
      service: SERVICE_METADATA.name,
      publish: (tx, message) => this.outbox.add(tx, { topic: message.topic, key: message.key, headers: { ...message.headers }, value: { ...message.value } }),
    });
  }
}
