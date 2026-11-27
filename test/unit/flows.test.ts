import {it,expect} from 'vitest';import {loadFlows} from '../../src/config/flows.js';it('loads defined flows',()=>expect(loadFlows('flows').map(f=>f.id)).toEqual(['meter-json','scada-xml']));
