
import { pino } from 'pino';
import { createServer } from 'node:http';
import { loadEnv } from '../config/env.js';
import { loadFlows } from '../config/flows.js';
import { kafka } from '../sources/kafka.js';
import { normalize } from '../stages/normalize.js';
import type { RawReading } from '../model/reading.js';
import { insertBatch, meterExists, seedMeters } from '../sinks/postgres.js';
import { publishDlq, closeProducer } from '../dlq/publisher.js';
import { pool } from '../db/pool.js';
import {
  registry,
  consumed,
  written,
  duplicates,
  dlq as dlqMetric,
} from '../metrics/index.js';

const log = pino();
const env = loadEnv();
const flows = loadFlows(env.FLOWS_DIR);

const flow = flows.find((f) => f.id === 'meter-json' && f.enabled);

if (!flow) {
  throw new Error('Enabled meter-json flow not found');
}

await seedMeters();

// Worker-owned metrics and health server.
const metricsServer = createServer(async (req, res) => {
  if (req.url === '/metrics') {
    res.writeHead(200, {
      'Content-Type': registry.contentType,
    });
    res.end(await registry.metrics());
    return;
  }

  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ status: 'ok', service: 'gridflow-worker' }));
    return;
  }

  res.writeHead(404);
  res.end('Not found');
});

metricsServer.listen(3002, '0.0.0.0', () => {
  log.info('worker metrics server listening on port 3002');
});

const consumer = kafka.consumer({
  kafkaJS: {
    groupId: 'gridflow-meter-processor',
    autoCommit: false,
    fromBeginning: true,
  },
});

let shutting = false;

await consumer.connect();

await consumer.subscribe({
  topics: [flow.source.topic ?? 'meter.readings.json'],
});

const shutdown = async (): Promise<void> => {
  if (shutting) return;

  shutting = true;

  log.info('shutdown requested');

  await consumer.disconnect();
  await closeProducer();
  await pool.end();

  metricsServer.close();

  process.exit(0);
};

process.once('SIGINT', () => void shutdown());
process.once('SIGTERM', () => void shutdown());

await consumer.run({
  eachBatchAutoResolve: false,

  eachBatch: async ({
    batch,
    resolveOffset,
    heartbeat,
    commitOffsetsIfNecessary,
  }) => {
    const valid = [];
    const failures = [];

    // 1. Parse and validate every message.
    for (const msg of batch.messages) {
      if (!msg.value) continue;

      let raw: unknown;

      try {
        raw = JSON.parse(msg.value.toString());
      } catch {
        failures.push({
          raw: msg.value,
          reasonCode: 'PARSE_ERROR',
          reasonDetail: 'Invalid JSON',
          sourceId: 'kafka-json',
          flowId: flow.id,
        });

        continue;
      }

      try {
        const r = normalize(
          raw as RawReading,
          'kafka-json',
          flow.id,
          new Date(),
          env.LATE_WINDOW_HOURS,
        );

        if (!(await meterExists(r.meterId))) {
          throw Object.assign(
            new Error('Meter absent from registry'),
            { reasonCode: 'UNKNOWN_METER' },
          );
        }

        valid.push(r);
      } catch (e) {
        const err = e as Error & { reasonCode?: string };

        failures.push({
          raw: msg.value,
          reasonCode: err.reasonCode ?? 'SCHEMA_INVALID',
          reasonDetail: err.message,
          sourceId: 'kafka-json',
          flowId: flow.id,
        });
      }
    }

    // 2. Persist valid readings first.
    // PostgreSQL primary-key conflict handling makes retries safe.
    const inserted = await insertBatch(valid);

    // 3. Publish invalid messages only after DB persistence succeeds.
    // If DLQ publication fails, offsets remain unresolved.
    await publishDlq(flow.onError.deadLetterTopic, failures);

    // 4. Update metrics after persistence and DLQ publication.
    written.inc(inserted);
    duplicates.inc(valid.length - inserted);

    for (const failure of failures) {
      dlqMetric.inc({ reason: failure.reasonCode });
    }

    consumed.inc(
      { flow: flow.id },
      batch.messages.length,
    );

    // 5. Resolve offsets only after processing succeeds.
    for (const message of batch.messages) {
      resolveOffset(message.offset);
    }

    // 6. Commit the resolved offsets.
    await commitOffsetsIfNecessary();
    await heartbeat();

    log.info(
      {
        flowId: flow.id,
        batch: batch.messages.length,
        inserted,
        duplicates: valid.length - inserted,
        deadLetters: failures.length,
      },
      'batch complete',
    );
  },
});
