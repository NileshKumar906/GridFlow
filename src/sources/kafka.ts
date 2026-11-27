import { KafkaJS } from '@confluentinc/kafka-javascript';
import { loadEnv } from '../config/env.js';

const env = loadEnv();

export const kafka = new KafkaJS.Kafka({
  kafkaJS: {
    brokers: env.KAFKA_BROKERS.split(','),
  },
});