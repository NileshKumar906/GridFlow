
import { readdir, mkdir, rename, readFile } from 'node:fs/promises';
import { join, dirname } from 'node:path';
import { pino } from 'pino';

import { loadEnv } from '../config/env.js';
import { loadFlows } from '../config/flows.js';
import { parseXmlFile } from './xml.js';
import { normalize } from '../stages/normalize.js';
import type { RawReading } from '../model/reading.js';
import { insertBatch, meterExists, seedMeters } from '../sinks/postgres.js';
import { publishDlq, closeProducer } from '../dlq/publisher.js';
import { pool } from '../db/pool.js';

const log = pino();

const env = loadEnv();
const flows = loadFlows(env.FLOWS_DIR);

type XmlObject = Record<string, unknown>;
type XmlRecord = Record<string, unknown>;

const flowCandidate = flows.find(
  (f) => f.id === 'scada-xml' && f.enabled && f.source.type === 'xml-file',
);

if (!flowCandidate) {
  throw new Error('Enabled scada-xml flow not found');
}

const flow = flowCandidate;
const sourceConfig = flow.source;

if (sourceConfig.type !== 'xml-file') {
  throw new Error('scada-xml must use xml-file source');
}

const inbox = sourceConfig.directory ?? 'data/inbox';
const processedDir = join(dirname(inbox), 'processed');
const failedDir = join(dirname(inbox), 'failed');

const recordPathValue = sourceConfig.recordPath;
const fieldMapValue = sourceConfig.fieldMap;

if (!recordPathValue || !fieldMapValue) {
  throw new Error('XML recordPath or fieldMap missing');
}

const recordPath: string = recordPathValue;
const fieldMap: Record<string, string> = fieldMapValue;

function isXmlObject(value: unknown): value is XmlObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function getPath(obj: unknown, path: string): unknown {
  return path.split('.').reduce<unknown>((current, key) => {
    if (!isXmlObject(current)) {
      return undefined;
    }

    return current[key];
  }, obj);
}

function extractRecords(xml: unknown): XmlRecord[] {
  const extracted = getPath(xml, recordPath);

  if (extracted === undefined || extracted === null) {
    throw new Error(`XML record path '${recordPath}' not found`);
  }

  const records = Array.isArray(extracted) ? extracted : [extracted];

  return records.map((record) => {
    if (!isXmlObject(record)) {
      throw new Error('XML reading record must be an object');
    }

    return record;
  });
}

function mapRecord(record: XmlRecord): Record<string, unknown> {
  const mapped: Record<string, unknown> = {};

  for (const [canonicalField, xmlField] of Object.entries(fieldMap)) {
    mapped[canonicalField] = record[xmlField];
  }

  return mapped;
}

function getReasonCode(error: unknown): string | undefined {
  if (typeof error === 'object' && error !== null && 'reasonCode' in error) {
    const reasonCode = error.reasonCode;

    if (typeof reasonCode === 'string') {
      return reasonCode;
    }
  }

  return undefined;
}

async function main(): Promise<void> {
  await seedMeters();

  await mkdir(processedDir, { recursive: true });
  await mkdir(failedDir, { recursive: true });

  const files = (await readdir(inbox))
    .filter((f) => f.toLowerCase().endsWith('.xml'))
    .sort();

  if (files.length === 0) {
    log.info({ inbox }, 'no XML files found');
    return;
  }

  let totalInserted = 0;
  let totalDuplicates = 0;
  let totalFailures = 0;
  let totalRecords = 0;

  for (const filename of files) {
    const filePath = join(inbox, filename);

    log.info({ filename }, 'processing XML file');

    const valid: Awaited<ReturnType<typeof normalize>>[] = [];

    const failures: {
      raw: Buffer | string;
      reasonCode: string;
      reasonDetail: string;
      sourceId: string;
      flowId: string;
    }[] = [];

    let records: XmlRecord[];

    try {
      const parsed = parseXmlFile(filePath);
      records = extractRecords(parsed);
    } catch (error) {
      const rawFile = await readFile(filePath);

      failures.push({
        raw: rawFile,
        reasonCode: 'PARSE_ERROR',
        reasonDetail: error instanceof Error ? error.message : String(error),
        sourceId: 'scada-xml',
        flowId: flow.id,
      });

      await publishDlq(flow.onError.deadLetterTopic, failures);

      await rename(filePath, join(failedDir, filename));

      totalFailures += failures.length;

      log.error(
        {
          filename,
          error: error instanceof Error ? error.message : String(error),
        },
        'XML file parsing failed',
      );

      continue;
    }

    totalRecords += records.length;

    for (const record of records) {
      const mapped = mapRecord(record);

      try {
        const normalized = normalize(
          mapped as unknown as RawReading,
          'scada-xml',
          flow.id,
          new Date(),
          env.LATE_WINDOW_HOURS,
        );

        if (!(await meterExists(normalized.meterId))) {
          throw Object.assign(new Error('Meter absent from registry'), {
            reasonCode: 'UNKNOWN_METER',
          });
        }

        valid.push(normalized);
      } catch (error) {
        failures.push({
          raw: JSON.stringify(record),
          reasonCode: getReasonCode(error) ?? 'SCHEMA_INVALID',
          reasonDetail: error instanceof Error ? error.message : String(error),
          sourceId: 'scada-xml',
          flowId: flow.id,
        });
      }
    }

    const inserted = await insertBatch(valid);

    await publishDlq(flow.onError.deadLetterTopic, failures);

    totalInserted += inserted;
    totalDuplicates += valid.length - inserted;
    totalFailures += failures.length;

    await rename(filePath, join(processedDir, filename));

    log.info(
      {
        filename,
        records: records.length,
        inserted,
        duplicates: valid.length - inserted,
        deadLetters: failures.length,
      },
      'XML file processed',
    );
  }

  log.info(
    {
      files: files.length,
      totalRecords,
      inserted: totalInserted,
      duplicates: totalDuplicates,
      deadLetters: totalFailures,
    },
    'XML ingestion complete',
  );
}

try {
  await main();
} catch (error) {
  log.error(
    {
      error: error instanceof Error ? error.message : String(error),
    },
    'XML ingestion failed',
  );

  process.exitCode = 1;
} finally {
  await closeProducer();
  await pool.end();
}
