import test from 'node:test';
import assert from 'node:assert/strict';
import {createRefresh} from './snapshot.js';

test('completed data is returned even when the next refresh starts',async()=>{
  let now=0,calls=0;
  const refresh=createRefresh(async()=>++calls,1000,()=>now);
  const a=refresh(); assert.equal(refresh().pending,a.pending); await a.pending;
  now=1000; const b=refresh(); assert.equal(b.cached,1); await b.pending;
  assert.equal(refresh().cached,2); assert.equal(calls,2);
});


test('default refresh interval is 60 seconds', async()=>{
  let now=0,calls=0;
  const refresh=createRefresh(async()=>++calls,undefined,()=>now);
  await refresh().pending;
  now=59999; assert.equal(refresh().pending,undefined); assert.equal(calls,1);
  now=60000; const next=refresh(); assert.equal(next.cached,1); await next.pending;
  assert.equal(refresh().cached,2); assert.equal(calls,2);
});


test('status-only requests never start a remote read', async()=>{
  let now=0,calls=0;
  const refresh=createRefresh(async()=>++calls,undefined,()=>now);
  assert.equal(refresh(false).pending,undefined);
  await refresh().pending;
  now=60000;
  assert.equal(refresh(false).cached,1);
  assert.equal(refresh(false).pending,undefined);
  assert.equal(calls,1);
  await refresh().pending;
  assert.equal(calls,2);
});

test('slow reads do not overlap across the 60-second boundary', async()=>{
  let now=0,calls=0,finish;
  const refresh=createRefresh(()=>{calls++;return new Promise(resolve=>{finish=resolve;});},undefined,()=>now);
  const first=refresh();
  await Promise.resolve();
  now=120000;
  assert.equal(refresh().pending,first.pending);
  assert.equal(calls,1);
  finish('gold'); await first.pending;
  assert.equal(refresh(false).cached,'gold');
});
