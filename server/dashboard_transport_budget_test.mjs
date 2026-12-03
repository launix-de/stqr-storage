// SPDX-License-Identifier: GPL-3.0-or-later
import test from 'node:test';
import assert from 'node:assert/strict';
import {webcrypto} from 'node:crypto';
import {NodeConnection,OP,Writer,envelope,Reader} from './dashboard/protocol.js';

globalThis.crypto??=webcrypto;
class Socket {
 static OPEN=1;
 constructor(url,protocols){this.url=url;this.protocols=protocols;this.readyState=0;this.bufferedAmount=0;this.frames=[];Socket.instances.push(this)}
 open(){this.readyState=1;this.onopen?.()}
 send(bytes){if(this.failure)throw Error('send failed');this.frames.push(bytes.slice())}
 close(){this.closed=true;this.readyState=3;if(!this.delayedClose)this.onclose?.()}
}
Socket.instances=[];
globalThis.WebSocket=Socket;
globalThis.location={host:'stqr.invalid'};
function fixture(t,options){const c=new NodeConnection('token',()=>{},()=>{},options);const ws=c.ws;ws.open();t.after(()=>c.stop());return {c,ws}}
const id=n=>n.toString(16).padStart(32,'0');
function reply(c,n,op=OP.PING,status=200){const w=new Writer().v(status).blob(new Writer().v(0).bytes());if(status<300)w.u64(BigInt(n));else w.text('denied');c.receive(envelope(op,w.bytes(),id(n),2).bytes)}

test('sixteen tiny requests preserve CSRF and out-of-order correlation',async t=>{
 const {c,ws}=fixture(t);assert.deepEqual(ws.protocols,['stqr.v2','csrf.token']);
 const pending=Array.from({length:16},(_,i)=>c.request(OP.PING,new Uint8Array,id(i+1)));
 assert.equal(ws.frames.length,16);assert.equal(c.pending.size,16);
 for(let n=16;n;n--)reply(c,n);
 assert.deepEqual(await Promise.all(pending),Array.from({length:16},(_,i)=>BigInt(i+1)));
 assert.equal(c.pendingBytes,0);
});
test('nonzero descriptors bound empty requests and release on every response error',async t=>{
 const {c}=fixture(t,{maxPendingBytes:640});
 let p=c.request(OP.PING,new Uint8Array,id(1));assert.equal(c.pendingBytes,640);
 await assert.rejects(c.request(OP.PING,new Uint8Array,id(2)),/WOULD_BLOCK/);
 reply(c,1);await p;assert.equal(c.pendingBytes,0);
 p=c.request(OP.PING,new Uint8Array,id(2));reply(c,2,OP.CONFIG_GET);await assert.rejects(p,/Opcode/);assert.equal(c.pendingBytes,0);
 p=c.request(OP.PING,new Uint8Array,id(3));reply(c,3,OP.PING,403);await assert.rejects(p);assert.equal(c.pendingBytes,0);
 p=c.request(OP.PING,new Uint8Array,id(4));c.receive(envelope(OP.PING,new Uint8Array,id(4),2).bytes);await assert.rejects(p);assert.equal(c.pendingBytes,0);
});
test('invalid limits fail before opening a socket and tiny limits reject before encoding',async t=>{
 for(const value of [-1,NaN,Infinity,'640',null]){const before=Socket.instances.length;assert.throws(()=>new NodeConnection('',()=>{},()=>{},{maxPendingBytes:value}));assert.equal(Socket.instances.length,before)}
 for(const maxPendingBytes of [0,639]){const {c}=fixture(t,{maxPendingBytes});c.encodeFrame=()=>{throw Error('must not encode')};await assert.rejects(c.request(OP.PING),/WOULD_BLOCK/);assert.equal(c.pendingBytes,0)}
});
test('wire-normalized duplicate IDs never replace an active request',async t=>{
 const {c}=fixture(t);const hex='abcdefabcdefabcdefabcdefabcdefab';const p=c.request(OP.PING,new Uint8Array,hex.toUpperCase());const charge=c.pendingBytes;
 await assert.rejects(c.request(OP.PING,new Uint8Array,hex),/bereits aktiv/);assert.equal(c.pendingBytes,charge);
 c.receive(envelope(OP.PING,new Writer().v(200).blob(new Writer().v(0).bytes()).u64(9n).bytes(),hex,2).bytes);assert.equal(await p,9n);assert.equal(c.pendingBytes,0);
});
test('queued fire-and-forget uses bytes rather than message count',t=>{
 const {c,ws}=fixture(t,{maxPendingBytes:2<<20});ws.bufferedAmount=1<<20;
 for(let i=0;i<80;i++)c.fireAndForget(OP.STATS_UNSUBSCRIBE);
 assert.equal(c.outbox.length,80);assert.equal(c.pendingBytes,80*128);
 ws.bufferedAmount=0;c.flush();assert.equal(ws.frames.length,80);assert.equal(c.pendingBytes,0);
});
test('buffered bytes participate in admission',async t=>{
 const {c,ws}=fixture(t,{maxPendingBytes:1024});ws.bufferedAmount=400;
 await assert.rejects(c.request(OP.PING),/WOULD_BLOCK/);assert.equal(c.pendingBytes,0);
});
test('send exception drains uncertain requests immediately without replay',async t=>{
 const {c,ws}=fixture(t);const first=c.request(OP.PING,new Uint8Array,id(1));const rejectedFirst=assert.rejects(first,e=>e.operationID===id(1));ws.failure=true;
 const second=c.request(OP.PING,new Uint8Array,id(2));await assert.rejects(second,e=>e.operationID===id(2));await rejectedFirst;
 assert.equal(c.pendingBytes,0);assert.equal(c.pending.size,0);assert.equal(c.outbox.length,0);assert.equal(ws.closed,true);
 c.connect();c.ws.open();assert.equal(c.ws.frames.length,0);
 ws.onclose();assert.notEqual(c.ws,null);
});
test('stop immediately releases credit with delayed close and sends unsubscribe',async t=>{
 const {c,ws}=fixture(t);const p=c.request(OP.PING,new Uint8Array,id(1));const rejected=assert.rejects(p,e=>e.operationID===id(1));ws.delayedClose=true;c.stop();await rejected;
 assert.equal(c.pendingBytes,0);assert.equal(c.pending.size,0);assert.equal(c.ws,null);
 const r=new Reader(ws.frames.at(-1));assert.equal(r.u8(),1);assert.equal(r.u8(),0);assert.equal(r.u16(),OP.STATS_UNSUBSCRIBE);
});
test('malformed transport frame drains active credit and ignores stale socket callbacks',async t=>{
 const {c,ws}=fixture(t);const p=c.request(OP.PING,new Uint8Array,id(1));const rejected=assert.rejects(p);const saved=console.error;console.error=()=>{};try{ws.onmessage({data:new Uint8Array([99]).buffer})}finally{console.error=saved}await rejected;assert.equal(c.pendingBytes,0);
 c.connect();const current=c.ws;current.open();ws.onclose();ws.onopen();ws.onmessage({data:new Uint8Array([99]).buffer});assert.equal(c.ws,current);
});

test('oversize body rejects before encoding and encoding failure returns credit',async t=>{
 const {c}=fixture(t,{maxPendingBytes:640});const encode=c.encodeFrame;let encoded=0;
 c.encodeFrame=()=>{encoded++;throw Error('encode failed')};
 await assert.rejects(c.request(OP.PING,new Uint8Array(512)),/WOULD_BLOCK/);assert.equal(encoded,0);assert.equal(c.pendingBytes,0);
 await assert.rejects(c.request(OP.PING),/encode failed/);assert.equal(encoded,1);assert.equal(c.pendingBytes,0);
 c.encodeFrame=encode;const p=c.request(OP.PING,new Uint8Array,id(1));reply(c,1);assert.equal(await p,1n);assert.equal(c.pendingBytes,0);
});
