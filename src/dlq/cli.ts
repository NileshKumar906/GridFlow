
import { KafkaJS } from '@confluentinc/kafka-javascript';
import { loadEnv } from '../config/env.js';
import { pool } from '../db/pool.js';

const env = loadEnv();

const kafka = new KafkaJS.Kafka({
  kafkaJS: {
    brokers: env.KAFKA_BROKERS.split(','),
  },
});

const DLQ_TOPIC = 'gridflow.dlq';
const SOURCE_TOPIC = 'meter.readings.json';
const MAX_REPLAY_COUNT = 3;

interface DlqEntry {
  raw: string;
  rawEncoding?: 'utf8' | 'base64';
  sourceId: string;
  flowId: string;
  reasonCode: string;
  reasonDetail: string;
  failedAt: string;
  replayCount?: number;
}

const args = process.argv.slice(2);
const command = args[0];

const getArg = (name: string, fallback: string): string => {
  const equalsArg = args.find((arg) => arg.startsWith(`${name}=`));

  if (equalsArg) {
    return equalsArg.slice(name.length + 1);
  }

  const index = args.indexOf(name);
  return index >= 0 ? args[index + 1] ?? fallback : fallback;
};

const limit = Number(getArg('--limit', '10'));

if (!Number.isInteger(limit) || limit < 1) {
  console.error('--limit must be a positive integer');
  process.exit(1);
}

const WAIT_MS = 5000;

/**
 * INSPECT DLQ
 */
async function inspectDlq(): Promise<void> {
  const consumer = kafka.consumer({
    kafkaJS: {
      groupId: `gridflow-dlq-inspect-${Date.now()}`,
      autoCommit: false,
      fromBeginning: true,
    },
  });

  let count = 0;
  let finished = false;
  let finish!: () => void;

  const completion = new Promise<void>((resolve) => {
    finish = resolve;
  });

  let timeout: ReturnType<typeof setTimeout> | undefined;

  try {
    await consumer.connect();

    await consumer.subscribe({
      topics: [DLQ_TOPIC],
    });

    timeout = setTimeout(() => {
      if (!finished) {
        finished = true;
        finish();
      }
    }, WAIT_MS);

    await consumer.run({
      eachBatchAutoResolve: false,

      eachBatch: async ({ batch, resolveOffset }) => {
        if (finished) return;

        for (const message of batch.messages) {
          if (finished) break;

          if (!message.value) {
            resolveOffset(message.offset);
            continue;
          }

          try {
            const entry = JSON.parse(
              message.value.toString(),
            ) as DlqEntry;

            console.log(
              JSON.stringify(
                {
                  topic: batch.topic,
                  partition: batch.partition,
                  offset: message.offset,
                  reasonCode: entry.reasonCode,
                  reasonDetail: entry.reasonDetail,
                  sourceId: entry.sourceId,
                  flowId: entry.flowId,
                  failedAt: entry.failedAt,
                  replayCount: entry.replayCount ?? 0,
                },
                null,
                2,
              ),
            );
          } catch (error) {
            console.error('Failed to parse DLQ message:', error);
          }

          count++;
          resolveOffset(message.offset);

          if (count >= limit) {
            finished = true;
            finish();
            break;
          }
        }
      },
    });

    await completion;
  } finally {
    if (timeout) clearTimeout(timeout);
    await consumer.disconnect();
  }

  console.log(`Inspected ${count} DLQ messages.`);
}

/**
 * REPLAY DLQ WITH POSTGRESQL TRACKING
 */
async function replayDlq(): Promise<void> {
  const consumer = kafka.consumer({
    kafkaJS: {
      groupId: `gridflow-dlq-replay-${Date.now()}`,
      autoCommit: false,
      fromBeginning: true,
    },
  });

  const producer = kafka.producer({});

  let replayed = 0;
  let attempted = 0;
  let skipped = 0;
  let finished = false;
  let finish!: () => void;

  const completion = new Promise<void>((resolve) => {
    finish = resolve;
  });

  let timeout: ReturnType<typeof setTimeout> | undefined;

  /**
   * Check if a record has already been successfully replayed.
   */
  async function wasSuccessfullyReplayed(
    topic: string,
    partition: number,
    offset: string,
  ): Promise<boolean> {
    const result = await pool.query(
      `SELECT last_replay_status
       FROM dlq_replay_tracking
       WHERE dlq_topic = $1
         AND dlq_partition = $2
         AND dlq_offset = $3`,
      [topic, partition, offset],
    );

    return result.rows[0]?.last_replay_status === 'success';
  }

  /**
   * Register a replay attempt before processing.
   */
  async function markPending(
    topic: string,
    partition: number,
    offset: string,
    entry: DlqEntry,
  ): Promise<void> {
    await pool.query(
      `INSERT INTO dlq_replay_tracking (
          dlq_topic,
          dlq_partition,
          dlq_offset,
          reason_code,
          source_id,
          flow_id,
          replay_attempts,
          last_replayed_at,
          last_replay_status,
          last_replay_error,
          updated_at
       )
       VALUES ($1, $2, $3, $4, $5, $6, 1, NOW(), 'pending', NULL, NOW())
       ON CONFLICT (dlq_topic, dlq_partition, dlq_offset)
       DO UPDATE SET
          reason_code = EXCLUDED.reason_code,
          source_id = EXCLUDED.source_id,
          flow_id = EXCLUDED.flow_id,
          replay_attempts =
            dlq_replay_tracking.replay_attempts + 1,
          last_replayed_at = NOW(),
          last_replay_status = 'pending',
          last_replay_error = NULL,
          updated_at = NOW()`,
      [
        topic,
        partition,
        offset,
        entry.reasonCode,
        entry.sourceId,
        entry.flowId,
      ],
    );
  }

  /**
   * Mark successful Kafka publish.
   */
  async function markSuccess(
    topic: string,
    partition: number,
    offset: string,
  ): Promise<void> {
    await pool.query(
      `UPDATE dlq_replay_tracking
       SET last_replay_status = 'success',
           last_replay_error = NULL,
           updated_at = NOW()
       WHERE dlq_topic = $1
         AND dlq_partition = $2
         AND dlq_offset = $3`,
      [topic, partition, offset],
    );
  }

  /**
   * Mark failed replay.
   */
  async function markFailed(
    topic: string,
    partition: number,
    offset: string,
    error: unknown,
  ): Promise<void> {
    const errorMessage =
      error instanceof Error ? error.message : String(error);

    await pool.query(
      `UPDATE dlq_replay_tracking
       SET last_replay_status = 'failed',
           last_replay_error = $4,
           updated_at = NOW()
       WHERE dlq_topic = $1
         AND dlq_partition = $2
         AND dlq_offset = $3`,
      [topic, partition, offset, errorMessage],
    );
  }

  try {
    await consumer.connect();
    await producer.connect();

    await consumer.subscribe({
      topics: [DLQ_TOPIC],
    });

    timeout = setTimeout(() => {
      if (!finished) {
        finished = true;
        finish();
      }
    }, WAIT_MS);

    await consumer.run({
      eachBatchAutoResolve: false,

      eachBatch: async ({ batch, resolveOffset }) => {
        if (finished) return;

        for (const message of batch.messages) {
          if (finished) break;

          if (!message.value) {
            resolveOffset(message.offset);
            continue;
          }

          const topic = batch.topic;
          const partition = batch.partition;
          const offset = message.offset;

          // Parse DLQ envelope.
          let entry: DlqEntry;

          try {
            entry = JSON.parse(
              message.value.toString(),
            ) as DlqEntry;
          } catch {
            console.error(
              `Malformed DLQ envelope at ${topic}/${partition}/${offset}`,
            );

            resolveOffset(offset);
            continue;
          }

          // Skip previously successful records.
          try {
            if (
              await wasSuccessfullyReplayed(
                topic,
                partition,
                offset,
              )
            ) {
              skipped++;

              console.log(
                `Skipping previously successful replay: ${topic}/${partition}/${offset}`,
              );

              resolveOffset(offset);
              continue;
            }
          } catch (error) {
            console.error(
              'Tracking database check failed. Failing closed:',
              error,
            );

            // Do not replay if tracking cannot be verified.
            resolveOffset(offset);
            continue;
          }

          // The limit counts eligible replay attempts,
          // including failed attempts.
          if (attempted >= limit) {
            finished = true;
            finish();
            break;
          }

          attempted++;

          try {
            // Register the attempt before further processing.
            await markPending(topic, partition, offset, entry);

            const currentReplayCount =
              entry.replayCount ?? 0;

            // Prevent uncontrolled replay loops.
            if (currentReplayCount >= MAX_REPLAY_COUNT) {
              throw new Error(
                `Maximum replay count (${MAX_REPLAY_COUNT}) exceeded`,
              );
            }

            // Decode original payload.
            const originalPayload =
              entry.rawEncoding === 'base64'
                ? Buffer.from(entry.raw, 'base64').toString('utf8')
                : entry.raw;

            // Validate original payload as JSON.
            const original = JSON.parse(originalPayload);

            const nextReplayCount =
              currentReplayCount + 1;

            // Republish original payload.
            await producer.send({
              topic: SOURCE_TOPIC,
              messages: [
                {
                  key:
                    typeof original.meterId === 'string'
                      ? original.meterId
                      : undefined,

                  value: originalPayload,

                  headers: {
                    replayCount: String(nextReplayCount),
                    replayedFrom: DLQ_TOPIC,
                    dlqOriginalPartition: String(partition),
                    dlqOriginalOffset: offset,
                  },
                },
              ],
            });

            // Mark success after Kafka publish succeeds.
            await markSuccess(topic, partition, offset);

            replayed++;

            console.log(
              `Replayed ${topic}/${partition}/${offset}: reason=${entry.reasonCode}, replayCount=${nextReplayCount}`,
            );
          } catch (error) {
            console.error(
              `Replay failed for ${topic}/${partition}/${offset}:`,
              error,
            );

            // Record failure where a tracking row exists.
            try {
              await markFailed(
                topic,
                partition,
                offset,
                error,
              );
            } catch (trackingError) {
              console.error(
                'Failed to record replay failure in PostgreSQL:',
                trackingError,
              );
            }
          }

          resolveOffset(offset);

          // Stop after the configured number of attempts.
          if (attempted >= limit) {
            finished = true;
            finish();
            break;
          }
        }
      },
    });

    await completion;
  } finally {
    if (timeout) clearTimeout(timeout);

    await consumer.disconnect();
    await producer.disconnect();
    await pool.end();
  }

  console.log(`
Replay summary:
  Successful publishes: ${replayed}
  Attempted:            ${attempted}
  Skipped:              ${skipped}
  Maximum replay count:  ${MAX_REPLAY_COUNT}
  Configured limit:      ${limit}
  `);
}

/**
 * CLI ENTRY POINT
 */
if (command === 'inspect') {
  await inspectDlq();
} else if (command === 'replay') {
  await replayDlq();
} else {
  console.log(`
GridFlow DLQ CLI

Usage:
  npm run dlq:inspect -- --limit 5
  npm run dlq:replay -- --limit 1

Or directly:
  npx tsx src/dlq/cli.ts inspect --limit=5
  npx tsx src/dlq/cli.ts replay --limit=1
`);
}
