import { readFileSync } from 'fs';
import { KafkaConfig } from 'kafkajs';
import './kafka-idle';

const SASL_MECHANISMS = ['plain', 'scram-sha-256', 'scram-sha-512'];

/**
 * TLS and SASL for the Kafka client, from optional settings; with none of them set the client connects as before.
 * Refuses a half-set login at boot rather than connecting without it.
 */
export function kafkaSecurity(): Pick<KafkaConfig, 'ssl' | 'sasl'> {
  const caFile = process.env.KAFKA_SSL_CA_FILE;
  const tls = process.env.KAFKA_SSL === 'true' || !!caFile;
  const mechanism = process.env.KAFKA_SASL_MECHANISM;
  const security: Pick<KafkaConfig, 'ssl' | 'sasl'> = {};

  if (tls) security.ssl = caFile ? { ca: [readFileSync(caFile, 'utf8')] } : true;

  if (mechanism) {
    const username = process.env.KAFKA_SASL_USERNAME;
    const password = process.env.KAFKA_SASL_PASSWORD;
    if (!SASL_MECHANISMS.includes(mechanism)) {
      throw new Error(`KAFKA_SASL_MECHANISM must be one of ${SASL_MECHANISMS.join(', ')}`);
    }
    if (!username || !password) throw new Error('KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD are required with KAFKA_SASL_MECHANISM');
    // A plain password on an unencrypted connection could be read off the wire
    if (mechanism === 'plain' && !tls && process.env.NODE_ENV === 'production') {
      throw new Error('KAFKA_SASL_MECHANISM=plain needs KAFKA_SSL=true with NODE_ENV=production');
    }
    security.sasl = { mechanism, username, password } as KafkaConfig['sasl'];
  }
  return security;
}
