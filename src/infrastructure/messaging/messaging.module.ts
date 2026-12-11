import { Global, Module } from '@nestjs/common';
import { KafkaConsumerService } from './kafka-consumer.service';
import { ParkedEventsController } from './parked-events.controller';
import { ParkedEventsService } from './parked-events.service';
import { KafkaProducerService } from './kafka-producer.service';
import { OutboxRelayService } from './outbox-relay.service';
import { OutboxService } from './outbox.service';
import { ParkAlertsWiring } from './park-alerts.wiring';

/**
 * The house outbox (AGENT.md 3.8): this service publishes its alerts on system-job-events. It consumes the owners' document events
 * (D-N5, tally/queue/events.consumer.ts) only to queue those documents at once; the scan stays the safety net.
 */
@Global()
@Module({
  controllers: [ParkedEventsController],
  providers: [KafkaProducerService, KafkaConsumerService, ParkedEventsService, OutboxService, OutboxRelayService, ParkAlertsWiring],
  exports: [OutboxService, KafkaConsumerService],
})
export class MessagingModule {}
