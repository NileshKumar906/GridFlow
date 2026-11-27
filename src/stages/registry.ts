import type {Normalized} from './normalize.js';
export type StageFn=(record:Normalized)=>Promise<Normalized>|Normalized;
export const stageRegistry=new Map<string,StageFn>([['normalize-units',r=>r],['to-utc',r=>({...r,ts:new Date(r.ts).toISOString()})]]);
export function registerStage(name:string,fn:StageFn):void {if(stageRegistry.has(name))throw new Error(`Stage already registered: ${name}`);stageRegistry.set(name,fn);}
export function getStage(name:string):StageFn {const fn=stageRegistry.get(name);if(!fn)throw new Error(`Unknown stage: ${name}`);return fn;}
