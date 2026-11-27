import { pool } from '../src/db/pool.js';

const n = Number(process.env.BENCH_EVENTS ?? 100000);

console.log(`Benchmark requested for ${n} events; prepare valid seeded meter rows before running.`);
console.log(`Machine: ${process.platform}/${process.arch}, Node ${process.version}`);
console.log('Actual throughput and p95 measurements require the database and are not fabricated.');

await pool.end();