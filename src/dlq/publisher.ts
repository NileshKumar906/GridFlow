import { KafkaJS } from '@confluentinc/kafka-javascript';
import { loadEnv } from '../config/env.js';

const env = loadEnv();

const kafka = new KafkaJS.Kafka({
  kafkaJS: {
    brokers: env.KAFKA_BROKERS.split(','),
  },
});

export const producer = kafka.producer({});

let connected = false;

export async function publishDlq(
  topic: string,
  entries: {
    raw: Buffer | string;
    reasonCode: string;
    reasonDetail: string;
    sourceId: string;
    flowId: string;
    replayCount?: number;
  }[],
): Promise<void> {
  if (!entries.length) return;

  if (!connected) {
    await producer.connect();
    connected = true;
  }

  await producer.send({
    topic,
    messages: entries.map((entry) => ({
      value: JSON.stringify({
        raw:
          typeof entry.raw === 'string'
            ? entry.raw
            : entry.raw.toString('base64'),
        rawEncoding: typeof entry.raw === 'string' ? 'utf8' : 'base64',
        sourceId: entry.sourceId,
        flowId: entry.flowId,
        reasonCode: entry.reasonCode,
        reasonDetail: entry.reasonDetail,
        failedAt: new Date().toISOString(),
        replayCount: entry.replayCount ?? 0,
      }),
      headers: {
        replayCount: String(entry.replayCount ?? 0),
      },
    })),
  });
}

export async function closeProducer(): Promise<void> {
  if (connected) {
    await producer.disconnect();
    connected = false;
  }
}