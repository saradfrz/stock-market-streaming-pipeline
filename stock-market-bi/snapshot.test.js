import test from 'node:test';
import assert from 'node:assert/strict';
import {createReader,createRefresh} from './snapshot.js';

test('unchanged Delta version skips the data scan; late updates replace values', async()=>{
  let version='00000000000000000001', volume=20, scans=0, checks=0;
  const db={async runAndReadAll(sql,params){
    let rows;
    if(sql.includes('glob(')){checks++;rows=[{version}];assert.equal(params[0],'az://data/NVDA/gold_streaming/_delta_log/*.json');}
    else {scans++;rows=[{symbol:'NVDA',window_start:'2026-12-07T12:00:00Z',window_end:'2026-12-07T12:01:00Z',volume,vwap:100}];}
    return {getRowObjectsJson:()=>rows};
  }};
  const read=createReader(db,'az://data/NVDA/gold_streaming','NVDA');
  const first=await read(); assert.equal(scans,1);
  assert.equal(await read(),first); assert.equal(scans,1);
  version='00000000000000000002'; volume=25;
  const second=await read(); assert.equal(scans,2); assert.equal(second.gold[0].volume,25);assert.notEqual(first.etag,second.etag);
  version='00000000000000000003'; const third=await read(); assert.equal(third.etag,second.etag);assert.equal(checks,4);
});

test('single-flight checks and one-second throttle',async()=>{
  let now=0,calls=0;
  const refresh=createRefresh(async()=>++calls,1000,()=>now);
  const a=refresh(),b=refresh();assert.equal(a,b);assert.equal(await a,1);
  now=999;assert.equal(await refresh(),1);
  now=1000;assert.equal(await refresh(),2);
});

test('failed data scan retries the same commit',async()=>{
  let fail=true;
  const read=createReader({async runAndReadAll(sql){
    if(sql.includes('glob('))return {getRowObjectsJson:()=>[{version:'00000000000000000001'}]};
    if(fail)throw Error('temporary error');
    return {getRowObjectsJson:()=>[]};
  }},'az://data/NVDA/gold_streaming','NVDA');
  await assert.rejects(read(),/temporary error/);fail=false;assert.deepEqual((await read()).gold,[]);
});
