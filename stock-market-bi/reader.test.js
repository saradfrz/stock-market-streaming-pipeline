import test from 'node:test';
import assert from 'node:assert/strict';
import {createReader} from './reader.js';

test('reads only Gold directly, without an explicit transaction-log query', async()=>{
  const calls=[];
  const rows=[{symbol:'NVDA',volume:20,vwap:100}];
  const db={async runAndReadAll(sql,params){
    calls.push({sql,params});
    return {getRowObjectsJson:()=>rows};
  }};
  const read=createReader(db,layer=>`az://data/NVDA/${layer}`,'NVDA',()=>0);
  assert.deepEqual(await read(),{symbol:'NVDA',gold:rows,lastSuccessfulRefresh:new Date(0).toISOString()});
  await read();
  assert.equal(calls.length,2);
  for(const {sql,params} of calls){
    assert.match(sql,/delta_scan\(\?\)/);
    assert.doesNotMatch(sql,/glob\(|_delta_log|silver/i);
    assert.deepEqual(params,['az://data/NVDA/gold_streaming','NVDA']);
  }
});

test('keeps last successful Gold rows on failure and recovers', async()=>{
  let fail=false, volume=20, now=0;
  const db={async runAndReadAll(){
    if(fail)throw Error('temporary Azure failure');
    return {getRowObjectsJson:()=>[{volume}]};
  }};
  const read=createReader(db,layer=>`az://data/NVDA/${layer}`,'NVDA',()=>now);
  await read(); fail=true; now=1000;
  const stale=await read();
  assert.deepEqual(stale.gold,[{volume:20}]);
  assert.equal(stale.lastSuccessfulRefresh,new Date(0).toISOString());
  assert.match(stale.goldWarning,/temporary Azure failure/);
  fail=false; volume=30;
  assert.deepEqual(await read(),{symbol:'NVDA',gold:[{volume:30}],lastSuccessfulRefresh:new Date(1000).toISOString()});
});
