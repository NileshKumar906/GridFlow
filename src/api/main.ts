import Fastify from 'fastify';
import { z } from 'zod';
import { pool } from '../db/pool.js';
import { registry } from '../metrics/index.js';
import { loadEnv } from '../config/env.js';
import { loadFlows } from '../config/flows.js';

const app = Fastify({ logger: true });
const env = loadEnv();

const limitSchema = z.coerce.number().int().min(1).max(1000).default(100);

// Health check
app.get('/health', async () => ({
  status: 'ok',
}));

// Readiness check
app.get('/ready', async (_, reply) => {
  try {
    await pool.query('SELECT 1');
    reply.code(200);
    return { status: 'ready' };
  } catch {
    reply.code(503);
    return { status: 'not-ready' };
  }
});

// Prometheus metrics
app.get('/metrics', async (_, reply) =>
  reply
    .type(registry.contentType)
    .send(await registry.metrics())
);

// Latest reading
app.get('/readings/latest', async (req) => {
  const q = z
    .object({
      meterId: z.string().optional(),
      readingType: z.string().optional(),
    })
    .parse(req.query);

  const r = await pool.query(
    'SELECT * FROM meter_readings WHERE ($1::text IS NULL OR meter_id=$1) AND ($2::text IS NULL OR reading_type=$2) ORDER BY ts DESC LIMIT 1',
    [q.meterId ?? null, q.readingType ?? null]
  );

  return r.rows[0] ?? null;
});

// Readings with filters and pagination
app.get('/readings', async (req) => {
  const q = z
    .object({
      meterId: z.string().optional(),
      readingType: z.string().optional(),
      from: z.string().optional(),
      to: z.string().optional(),
      limit: limitSchema,
      offset: z.coerce.number().int().min(0).default(0),
    })
    .parse(req.query);

  const r = await pool.query(
    'SELECT * FROM meter_readings WHERE ($1::text IS NULL OR meter_id=$1) AND ($2::text IS NULL OR reading_type=$2) AND ($3::timestamptz IS NULL OR ts >= $3) AND ($4::timestamptz IS NULL OR ts <= $4) ORDER BY ts DESC LIMIT $5 OFFSET $6',
    [
      q.meterId ?? null,
      q.readingType ?? null,
      q.from ?? null,
      q.to ?? null,
      q.limit,
      q.offset,
    ]
  );

  return r.rows;
});

// Hourly aggregation
app.get('/readings/hourly', async (req) => {
  const q = z
    .object({
      meterId: z.string(),
      readingType: z.string(),
      from: z.string(),
      to: z.string(),
    })
    .parse(req.query);

  return (
    await pool.query(
      "SELECT date_trunc('hour',ts) AS hour,avg(value) AS average,min(value) AS minimum,max(value) AS maximum FROM meter_readings WHERE meter_id=$1 AND reading_type=$2 AND ts BETWEEN $3 AND $4 GROUP BY hour ORDER BY hour",
      [q.meterId, q.readingType, q.from, q.to]
    )
  ).rows;
});

// Flow configuration
app.get('/flows', async () =>
  loadFlows(env.FLOWS_DIR).map((f) => ({
    id: f.id,
    enabled: f.enabled,
    source: f.source,
  }))
);

// Database statistics
app.get('/stats', async () => {
  const r = await pool.query(
    'SELECT count(*)::int AS total,count(*) FILTER(WHERE is_late)::int AS late FROM meter_readings'
  );

  return {
    ...r.rows[0],
    deadLettersSeenByThisWorker: 0,
  };
});

// Start API server
await app.listen({
  port: Number(process.env.PORT ?? 3000),
  host: '0.0.0.0',
});