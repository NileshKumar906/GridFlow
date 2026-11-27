import { describe, it, expect } from 'vitest';
import { normalize } from '../../src/stages/normalize.js';

const now = new Date('2026-11-27T04:30:00Z');
describe('canonical normalization', () => {
  it('converts Wh to kWh and timestamp to UTC', () => {
    const reading = normalize(
      {
        meterId: 'MTR-000001',
        readingType: 'energy',
        timestamp: '2026-11-27T10:00:00+05:30',
        value: 1500,
        unit: 'Wh',
      },
      'test',
      'flow',
      now,
    );

    expect(reading.value).toBe(1.5);
    expect(reading.unit).toBe('kWh');
    expect(reading.ts).toBe('2026-11-27T04:30:00.000Z');
  });

  it('marks voltage outside nominal range as suspect', () => {
    const reading = normalize(
      {
        meterId: 'MTR-000001',
        readingType: 'voltage',
        timestamp: now.toISOString(),
        value: 280,
        unit: 'V',
      },
      'test',
      'flow',
      now,
    );

    expect(reading.quality).toBe('suspect');
  });

  it('rejects unknown units', () => {
    expect(() =>
      normalize(
        {
          meterId: 'MTR-000001',
          readingType: 'energy',
          timestamp: now.toISOString(),
          value: 1,
          unit: 'J',
        },
        'test',
        'flow',
        now,
      ),
    ).toThrow();
  });

  it('rejects malformed meter IDs', () => {
    expect(() =>
      normalize(
        {
          meterId: 'x',
          readingType: 'energy',
          timestamp: now.toISOString(),
          value: 1,
          unit: 'kWh',
        },
        'test',
        'flow',
        now,
      ),
    ).toThrow();
  });
});