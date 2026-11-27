import type {RawReading,ReadingType,Unit,Quality} from '../model/reading.js';
const allowed=['energy','power','voltage','current'];
const ranges:Record<ReadingType,[number,number]>={energy:[0,1e7],power:[0,1e5],voltage:[0,500],current:[0,1000]};
const normalized:Record<string,Unit>={Wh:'kWh',kWh:'kWh',W:'kW',kW:'kW',V:'V',A:'A'};
export interface Normalized {meterId:string;readingType:ReadingType;ts:string;value:number;unit:Unit;quality:Quality;isLate:boolean;sourceId:string;flowId:string;ingestedAt:string}
export function normalize(raw:RawReading,sourceId:string,flowId:string,now=new Date(),lateWindowHours=24):Normalized {
 if(typeof raw.meterId!=='string'||!/^MTR-\d{6}$/.test(raw.meterId)||typeof raw.readingType!=='string'||!allowed.includes(raw.readingType)||typeof raw.timestamp!=='string'||typeof raw.value!=='number'||!Number.isFinite(raw.value)||typeof raw.unit!=='string')throw Object.assign(new Error('Required field or type invalid'),{reasonCode:'SCHEMA_INVALID'});
 const unit=normalized[raw.unit];if(!unit)throw Object.assign(new Error(`Unknown unit '${raw.unit}'`),{reasonCode:'UNKNOWN_UNIT'});
 let value=raw.value;if(raw.unit==='Wh'||raw.unit==='W')value/=1000;
 const type=raw.readingType as ReadingType;const [min,max]=ranges[type];if(value<min||value>max)throw Object.assign(new Error(`${type} value outside ${min}..${max}`),{reasonCode:'OUT_OF_RANGE'});
 const parsed=new Date(raw.timestamp);if(Number.isNaN(parsed.getTime()))throw Object.assign(new Error('Invalid timestamp'),{reasonCode:'SCHEMA_INVALID'});
 if(parsed.getTime()>now.getTime()+300000)throw Object.assign(new Error('Timestamp over 5 minutes in future'),{reasonCode:'TIMESTAMP_FUTURE'});
 const late=parsed.getTime()<now.getTime()-300000;if(late&&parsed.getTime()<now.getTime()-lateWindowHours*3600000)throw Object.assign(new Error(`Timestamp exceeds ${lateWindowHours} hour late window`),{reasonCode:'LATE_BEYOND_WINDOW'});
 const q:Quality=type==='voltage'&&(value<200||value>260)?'suspect':(['good','suspect','bad','estimated'].includes(String(raw.quality))?raw.quality:'good') as Quality;
 return {meterId:raw.meterId,readingType:type,ts:parsed.toISOString(),value,unit,quality:q,isLate:late,sourceId,flowId,ingestedAt:now.toISOString()};
}
