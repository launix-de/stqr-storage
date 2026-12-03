// SPDX-License-Identifier: GPL-3.0-only
import test from 'node:test';
import assert from 'node:assert/strict';
import {Client,Writer,Reader,OP,ProtocolError} from './index.mjs';
const BUCKET='1'.repeat(32), REQUEST='2'.repeat(32), RESUMABLE=1n<<24n;
function client() {
 const c=new Client({endpoint:'http://localhost',bucket:BUCKET,format:'opaque',WebSocket:class {},requestTimeout:1000});
 c.bucket=BUCKET;
 return c;
}
function grant(body) {
 const r=new Reader(body);
 r.id();r.take(32);r.u64();r.u64();r.id();r.bool();
 assert.equal(r.bool(),true);
 const token=r.id();r.done();return token;
}
test('lost resumable grant reuses the exact request and chosen token',async()=>{
 const c=client(),sent=[];
 const first={capabilities:RESUMABLE,closed:false};
 const second={capabilities:RESUMABLE,closed:false};
 let active=first,preparations=0;
 c.prepareLease=async()=>{preparations++;c.acquiringLease=true;return first};
 c.establish=async()=>active;
 first.request=async(op,body,o)=>{
  assert.equal(op,OP.LEASE);sent.push({body:body.slice(),id:o.requestId});
  first.closed=true;active=second;throw Error('grant reply lost');
 };
 second.request=async(op,body,o)=>{
  assert.equal(op,OP.LEASE);sent.push({body:body.slice(),id:o.requestId});
  assert.equal(c.acquiringLease,true);
  return {result:new Writer().u8(1).id(grant(body)).bytes(),transport:second};
 };
 try {
  await c.beginObjectLease(false,{requestId:REQUEST});
  assert.equal(sent.length,2);
  assert.equal(preparations,1);
  assert.deepEqual(sent[0],sent[1]);
  assert.equal(sent[0].id,REQUEST);
  assert.equal(c.lease,grant(sent[0].body));
  assert.equal(c.leaseTransport,second);
  assert.equal(c.acquiringLease,false);
 } finally {c.lease=null;c.leaseTransport=null;await c.close()}
});
test('legacy grant is uncertain after submission and is never replayed',async()=>{
 const c=client();let attempts=0,cleanup=0;
 const t={capabilities:0n,closed:false,request:async()=>{attempts++;throw Error('lost legacy grant')}};
 c.prepareLease=async()=>{c.acquiringLease=true;return t};
 c.establish=async()=>t;
 c.failedLease=async()=>{cleanup++};
 try {
  await assert.rejects(c.beginObjectLease(false,{requestId:REQUEST}),{name:'UnknownOutcomeError',requestId:REQUEST});
  assert.equal(attempts,1);assert.equal(cleanup,1);
 } finally {c.lease=null;c.leaseTransport=null;await c.close()}
});
test('resumable grant identity mismatch remains a protocol error',async()=>{
 const c=client();let attempts=0;
 const t={capabilities:RESUMABLE,closed:false,request:async()=>{attempts++;return {result:new Writer().u8(1).id('f'.repeat(32)).bytes(),transport:t}}};
 c.prepareLease=async()=>{c.acquiringLease=true;return t};c.establish=async()=>t;c.failedLease=async()=>{};
 try {
  await assert.rejects(c.beginObjectLease(false,{requestId:REQUEST}),ProtocolError);
  assert.equal(attempts,1);
 } finally {c.lease=null;c.leaseTransport=null;await c.close()}
});
test('generic LEASE mutation cannot opt into the grant replay exception',async()=>{
 const c=client();let attempts=0;
 const t={capabilities:RESUMABLE,closed:false,request:async()=>{attempts++;throw Error('uncertain generic mutation')}};
 c.lease='a'.repeat(32);c.resumableLease=true;c.acquiringLease=true;c.leaseTransport=t;c.establish=async()=>t;
 try {
  await assert.rejects(c.call(OP.LEASE,new Writer().id(BUCKET).bytes(),{mutation:true,requestId:REQUEST}),{name:'UnknownOutcomeError',requestId:REQUEST});
  assert.equal(attempts,1);
 } finally {c.lease=null;c.leaseTransport=null;await c.close()}
});
test('cancellation stops resumable grant replay and keeps its known identity',async()=>{
 const c=client(),abort=new AbortController();let attempts=0;
 const t={capabilities:RESUMABLE,closed:false,request:async()=>{attempts++;abort.abort();throw abort.signal.reason}};
 c.prepareLease=async()=>{c.acquiringLease=true;return t};c.establish=async()=>t;c.failedLease=async()=>{};
 try {
  await assert.rejects(c.beginObjectLease(false,{signal:abort.signal,requestId:REQUEST}),{name:'UnknownOutcomeError',requestId:REQUEST});
  assert.equal(attempts,1);
  assert.match(c.lease,/^[0-9a-f]{32}$/);
  assert.equal(c.acquiringLease,false);
 } finally {c.lease=null;c.leaseTransport=null;await c.close()}
});
