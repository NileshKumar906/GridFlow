import {
  Registry,
  Counter,
  Histogram,
  Gauge,
} from 'prom-client';

export const registry = new Registry();

export const consumed = new Counter({
  name: 'gridflow_messages_consumed_total',
  help: 'Messages consumed',
  labelNames: ['flow'],
});

export const written = new Counter({
  name: 'gridflow_records_written_total',
  help: 'Rows inserted',
});

export const duplicates = new Counter({
  name: 'gridflow_duplicates_total',
  help: 'Duplicates skipped',
});

export const dlq = new Counter({
  name: 'gridflow_dead_letters_total',
  help: 'Dead letters',
  labelNames: ['reason'],
});

export const duration = new Histogram({
  name: 'gridflow_batch_duration_seconds',
  help: 'Batch duration',
  buckets: [0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5],
});

export const retries = new Counter({
  name: 'gridflow_db_retries_total',
  help: 'DB retries',
});

export const inflight = new Gauge({
  name: 'gridflow_inflight_batches',
  help: 'In-flight batches',
});

registry.registerMetric(consumed);
registry.registerMetric(written);
registry.registerMetric(duplicates);
registry.registerMetric(dlq);
registry.registerMetric(duration);
registry.registerMetric(retries);
registry.registerMetric(inflight);