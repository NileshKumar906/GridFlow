export const readingTypes = ['energy','power','voltage','current'] as const;
export const units = ['kWh','kW','V','A'] as const;
export const qualities = ['good','suspect','bad','estimated'] as const;
export type ReadingType = typeof readingTypes[number];
export type Unit = typeof units[number];
export type Quality = typeof qualities[number];
export interface MeterReading {
  meterId:string; readingType:ReadingType; ts:string; value:number; unit:Unit;
  quality:Quality; isLate:boolean; sourceId:string; flowId:string; ingestedAt:string;
}
export interface RawReading {meterId:unknown;readingType:unknown;timestamp:unknown;value:unknown;unit:unknown;quality?:unknown}
export type FailureCode='PARSE_ERROR'|'SCHEMA_INVALID'|'UNKNOWN_UNIT'|'OUT_OF_RANGE'|'TIMESTAMP_FUTURE'|'LATE_BEYOND_WINDOW'|'UNKNOWN_METER';
export interface Failure {reasonCode:FailureCode;reasonDetail:string;raw:Buffer|string;sourceId:string;flowId:string;failedAt:string;replayCount:number}
