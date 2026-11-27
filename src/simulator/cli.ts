import { KafkaJS } from '@confluentinc/kafka-javascript';
import { loadEnv } from '../config/env.js';
import { seedMeters } from '../sinks/postgres.js';
import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

const env = loadEnv();
const args = process.argv.slice(2);

function get(key: string, defaultValue: string): string {
  const equalsArg = args.find((a) => a.startsWith(`--${key}=`));
  if (equalsArg) return equalsArg.slice(key.length + 3);

  const index = args.indexOf(`--${key}`);
  return index >= 0 ? args[index + 1] ?? defaultValue : defaultValue;
}

function getNumber(key: string, defaultValue: number): number {
  const value = Number(get(key, String(defaultValue)));
  if (!Number.isFinite(value)) {
    throw new Error(`Invalid numeric argument --${key}`);
  }
  return value;
}

const count = getNumber('count', 100);
const rate = getNumber('rate', 10);
const meterCount = getNumber('meters', 100);
const dirtyRatio = getNumber('dirtyRatio', 0);
const duplicateRatio = getNumber('duplicateRatio', 0);
const lateRatio = getNumber('lateRatio', 0);
const seed = getNumber('seed', 42);

const xml = args.includes('--xml');

if (count < 1 || !Number.isInteger(count)) {
  throw new Error('--count must be a positive integer');
}
if (rate <= 0) throw new Error('--rate must be greater than 0');
if (meterCount < 1 || !Number.isInteger(meterCount)) {
  throw new Error('--meters must be a positive integer');
}
for (const [name, ratio] of [
  ['dirtyRatio', dirtyRatio],
  ['duplicateRatio', duplicateRatio],
  ['lateRatio', lateRatio],
] as const) {
  if (ratio < 0 || ratio > 1) {
    throw new Error(`--${name} must be between 0 and 1`);
  }
}

let state = seed >>> 0;

const rnd = (): number => {
  state = (state * 1664525 + 1013904223) >>> 0;
  return state / 4294967296;
};

const readingTypes = ['energy', 'power', 'voltage', 'current'] as const;
const units = ['kWh', 'kW', 'V', 'A'] as const;
const qualities = ['good', 'suspect', 'bad', 'estimated'] as const;

interface Reading {
  meterId: string;
  readingType: string;
  timestamp: string;
  value: number;
  unit: string;
  quality: string;
}

const generated: Reading[] = [];
const now = Date.now();

for (let i = 0; i < count; i++) {
  const typeIndex = i % readingTypes.length;
  const readingType = readingTypes[typeIndex]!;
  const unit = units[typeIndex]!;

  const meterNumber = Math.floor(rnd() * meterCount) + 1;
  const meterId = `MTR-${String(meterNumber).padStart(6, '0')}`;

  let timestamp = now - i * 1000;

  if (rnd() < lateRatio) {
    // Generate late readings between 10 minutes and 23 hours old.
    timestamp -= (10 * 60 + rnd() * (23 * 60 - 10)) * 60 * 1000;
  }

  let value =
    readingType === 'energy'
      ? rnd() * 1000
      : readingType === 'power'
        ? rnd() * 500
        : readingType === 'voltage'
          ? 220 + rnd() * 20
          : rnd() * 100;

  // Deliberately inject invalid readings.
  if (rnd() < dirtyRatio) {
    if (readingType === 'voltage') {
      value = 600;
    } else if (readingType === 'energy') {
      value = -10;
    } else if (readingType === 'power') {
      value = 200000;
    } else {
      value = 2000;
    }
  }

  generated.push({
    meterId,
    readingType,
    timestamp: new Date(timestamp).toISOString(),
    value: Number(value.toFixed(3)),
    unit,
    quality: qualities[Math.floor(rnd() * qualities.length)]!,
  });
}

// Duplicate a proportion of generated readings.
const messages: Reading[] = [...generated];

for (const reading of generated) {
  if (rnd() < duplicateRatio) {
    messages.push({ ...reading });
  }
}

await seedMeters(meterCount);

if (xml) {
  const inbox = join(process.cwd(), 'data', 'inbox');
  await mkdir(inbox, { recursive: true });

  const escapeXml = (value: string): string =>
    value.replace(/[<>&'"]/g, (c) => {
      const replacements: Record<string, string> = {
        '<': '&lt;',
        '>': '&gt;',
        '&': '&amp;',
        "'": '&apos;',
        '"': '&quot;',
      };
      return replacements[c]!;
    });

  const records = messages
    .map(
      (r) => `
      <Reading>
        <mRID>${escapeXml(r.meterId)}</mRID>
        <readingType>${escapeXml(r.readingType)}</readingType>
        <timestamp>${escapeXml(r.timestamp)}</timestamp>
        <value>${r.value}</value>
        <unit>${escapeXml(r.unit)}</unit>
        <quality>${escapeXml(r.quality)}</quality>
      </Reading>`,
    )
    .join('');

  const xmlContent = `<?xml version="1.0" encoding="UTF-8"?>
<MeterReadings>
${records}
</MeterReadings>`;

  const filename = `gridflow-simulation-${Date.now()}.xml`;
  const filepath = join(inbox, filename);

  await writeFile(filepath, xmlContent, 'utf8');

  console.log(
    JSON.stringify(
      {
        mode: 'xml-file-generation',
        file: filepath,
        generated: generated.length,
        duplicatesAdded: messages.length - generated.length,
        totalRecords: messages.length,
        meters: meterCount,
        dirtyRatio,
        duplicateRatio,
        lateRatio,
        seed,
        note: 'XML files generated; current worker does not yet ingest XML files.',
      },
      null,
      2,
    ),
  );

  process.exit(0);
}

const kafka = new KafkaJS.Kafka({
  kafkaJS: {
    brokers: env.KAFKA_BROKERS.split(','),
  },
});

const producer = kafka.producer({});
await producer.connect();

const start = Date.now();

for (let i = 0; i < messages.length; i++) {
  // Pace messages at the configured rate.
  const targetTime = (i / rate) * 1000;
  const elapsed = Date.now() - start;
  const wait = targetTime - elapsed;

  if (wait > 0) {
    await new Promise((resolve) => setTimeout(resolve, wait));
  }

  const reading = messages[i]!;

  await producer.send({
    topic: 'meter.readings.json',
    messages: [
      {
        key: reading.meterId,
        value: JSON.stringify(reading),
      },
    ],
  });
}

await producer.disconnect();

console.log(
  JSON.stringify(
    {
      mode: 'kafka-json',
      generated: generated.length,
      duplicatesAdded: messages.length - generated.length,
      totalPublished: messages.length,
      meters: meterCount,
      rate,
      dirtyRatio,
      duplicateRatio,
      lateRatio,
      seed,
      topic: 'meter.readings.json',
    },
    null,
    2,
  ),
);