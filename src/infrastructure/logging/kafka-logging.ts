import { randomUUID } from 'crypto';
import { Consumer, ConsumerRunConfig, KafkaMessage, LogEntry, logLevel } from 'kafkajs';
import { LogContext, runWithLogContext, safeId, TRACE_HEADER } from './log-context';
import { rootLogger } from './logger.config';

const PINO_LEVEL: Record<number, 'error' | 'warn' | 'info' | 'debug'> = {
  [logLevel.ERROR]: 'error',
  [logLevel.WARN]: 'warn',
  [logLevel.INFO]: 'info',
  [logLevel.DEBUG]: 'debug',
};

const CONNECTION_NOISE = /ECONNREFUSED|ENOTFOUND|ETIMEDOUT|EHOSTUNREACH|ECONNRESET|Connection (error|timeout)|Failed to connect|seed broker|Crash: KafkaJS|Restarting the consumer/i;

let brokersDown = false;

/** Clears the state set by the first connection failure; the next failure is logged again. */
export function kafkaConnected(): void {
  if (!brokersDown) return;
  brokersDown = false;
  rootLogger().info({ context: 'kafkajs' }, 'Kafka connection recovered');
}

/** logCreator for new Kafka(): JSON through pino, and a broker outage logged once instead of on every retry. */
export function kafkaLogCreator() {
  return ({ namespace, level, log }: LogEntry): void => {
    const { message, broker, groupId, topic, retryCount, error } = log as Record<string, any>;
    const fields = { context: namespace ? `kafkajs:${namespace}` : 'kafkajs', broker, groupId, topic, retryCount, error };
    let pinoLevel = PINO_LEVEL[level] ?? 'info';
    if (level <= logLevel.WARN && CONNECTION_NOISE.test(`${message} ${error ?? ''}`)) {
      if (brokersDown) pinoLevel = 'debug';
      brokersDown = true;
    }
    rootLogger()[pinoLevel](fields, message);
  };
}

function messageLogContext(message: KafkaMessage): LogContext {
  const header = message.headers?.[TRACE_HEADER];
  let traceId = safeId((Array.isArray(header) ? header[0] : header)?.toString());
  if (!traceId) {
    try {
      // Events published outside a request (compliance's retry worker) only have the envelope's correlationId
      traceId = safeId(JSON.parse(message.value?.toString() ?? 'null')?.correlationId);
    } catch {
      // The consumer itself reports non-JSON messages
    }
  }
  return { traceId: traceId ?? randomUUID(), companyId: null, userId: null };
}

/** Each eachMessage handler runs in a context seeded from the message, so its logs and events keep the trace. */
export function withKafkaLogging(consumer: Consumer): Consumer {
  consumer.on(consumer.events.CONNECT, kafkaConnected);
  consumer.on(consumer.events.GROUP_JOIN, kafkaConnected);

  const run = consumer.run.bind(consumer);
  consumer.run = (config?: ConsumerRunConfig) => {
    const eachMessage = config?.eachMessage;
    return run(
      eachMessage
        ? { ...config, eachMessage: (payload) => runWithLogContext(messageLogContext(payload.message), () => eachMessage(payload)) }
        : config,
    );
  };
  return consumer;
}
