// SPDX-License-Identifier: GPL-3.0-only
import test from 'node:test';
import assert from 'node:assert/strict';
import {EncryptedBucketCodec, PLAIN_BLOCK, CIPHER_BLOCK} from './encrypted.mjs';
import {deriveCredential, openCredential, sealForCredential} from './auth.mjs';
import {EncryptedClient} from './encrypted_client.mjs';
import {Client,CAPABILITY_ENCRYPTED_BUCKETS} from './index.mjs';

const id = '000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f';
const key = Uint8Array.from({length:32},(_,i)=>i+1);

test('encrypted bucket IDs are reversible and depend on key', async () => {
  const codec = new EncryptedBucketCodec(key);
  const encoded = await codec.objectID(id);
  assert.notEqual(encoded,id);
  assert.equal(await codec.objectID(encoded,true),id);
  const other = new EncryptedBucketCodec(Uint8Array.from({length:32},(_,i)=>i+2));
  assert.notEqual(await other.objectID(id),encoded);
});

test('JavaScript ID permutation matches the Go and C vector', async () => {
  const vectorKey=Uint8Array.from({length:32},(_,i)=>i+1);
  const clear='00070e151c232a31383f464d545b626970777e858c939aa1a8afb6bdc4cbd2d9';
  const cipher='0f18e40a1735b2ec8b57a705b6ea91ad141ec8876bc89b6f603a9e01f93b8371';
  const codec=new EncryptedBucketCodec(vectorKey);
  assert.equal(await codec.objectID(clear),cipher);
  assert.equal(await codec.objectID(cipher,true),clear);
});

test('encrypted frames cover empty, short and full blocks', async () => {
  const codec = new EncryptedBucketCodec(key);
  for(const length of [0,1,PLAIN_BLOCK-1,PLAIN_BLOCK,PLAIN_BLOCK+1,PLAIN_BLOCK*2]) {
    const plain = Uint8Array.from({length},(_,i)=>i&255);
    const cipher = await codec.encryptObject(id,plain);
    assert.equal(codec.plainLength(cipher.length),BigInt(length));
    assert.deepEqual(await codec.decryptObject(id,cipher),plain);
    if(length===PLAIN_BLOCK) assert.equal(cipher.length,CIPHER_BLOCK);
    const damaged = cipher.slice(); damaged[damaged.length-1]^=1;
    await assert.rejects(codec.decryptObject(id,damaged));
  }
  assert.throws(()=>codec.plainLength(27));
  assert.throws(()=>codec.plainLength(CIPHER_BLOCK+28));
});

test('JavaScript opens the Go AES-GCM frame vector', async () => {
  const codec=new EncryptedBucketCodec(key);
  const frame='000102030405060708090a0b105262e11aa3c587a633f29b07c52b289a81c2';
  const wire=Uint8Array.from(frame.match(/../g),part=>parseInt(part,16));
  assert.equal(new TextDecoder().decode(await codec.decryptBlock(id,0n,wire)),'abc');
  await assert.rejects(codec.decryptBlock(id,1n,wire));
  await assert.rejects(codec.decryptBlock('ff'.repeat(32),0n,wire));
});

test('encrypted credentials and object frames work without crypto.subtle', async () => {
  const original = Object.getOwnPropertyDescriptor(globalThis, 'crypto');
  const getRandomValues = globalThis.crypto.getRandomValues.bind(globalThis.crypto);
  Object.defineProperty(globalThis, 'crypto', {configurable:true, value:{getRandomValues}});
  try {
    const salt=Uint8Array.from({length:16},(_,i)=>i);
    const {credential}=await deriveCredential('http-lan-password',salt);
    const packed=await sealForCredential(credential,key);
    assert.deepEqual(await openCredential('http-lan-password',credential,packed),key);
    const codec=new EncryptedBucketCodec(key);
    const plaintext=new TextEncoder().encode('HTTP LAN encrypted payload');
    assert.deepEqual(await codec.decryptObject(id,await codec.encryptObject(id,plaintext)),plaintext);
  } finally {
    if(original)Object.defineProperty(globalThis,'crypto',original);
    else delete globalThis.crypto;
  }
});

test('packed bucket key matches public credential and rejects wrong password', async () => {
  const salt=Uint8Array.from({length:16},(_,i)=>i);
  const {credential}=await deriveCredential('secret-password',salt);
  assert.equal(credential,'stqr-pk1:000102030405060708090a0b0c0d0e0f:93ce7689471b47de075acc18ea9e6660f766770bb23701ed3cf0600a7600358d:4a284d1b239d41d1393b5b48c6e5b1302eb96bbd5055e88ae22455d745169523');
  const frame=await sealForCredential(credential,key);
  assert.deepEqual(await openCredential('secret-password',credential,frame),key);
  await assert.rejects(openCredential('wrong-password',credential,frame));
  frame[frame.length-1]^=1;
  await assert.rejects(openCredential('secret-password',credential,frame));
});

test('JavaScript unwraps the Go and C packed-key vector', async () => {
  const publicCredential='stqr-pk1:0102030405060708090a0b0c0d0e0f10:88d3be61151e3eef755907555494c32ad34d4f617202a99a83eee327ac9adaec:e1aabac7a9bc24d23781989f729278793ad572d776b095b6c014d9878b58d453';
  const packed='0190da42dde0fd182d6b9517398b9ec4da59c1e6a238e193dadcc9e7eb2d399035e179dce1a34cbab59dd79e87444c610a8c93d2afaac3f0b8798da548dec5c1df0f213930b9f94483064a9c00228de53eec03e13f94ad5ef867267fce';
  assert.deepEqual(await openCredential('test-password',publicCredential,packed),Uint8Array.from({length:32},(_,i)=>i+1));
});

test('Client.connect refuses to expose a raw client for an encrypted bucket', async () => {
  const publicCredential='stqr-pk1:0102030405060708090a0b0c0d0e0f10:88d3be61151e3eef755907555494c32ad34d4f617202a99a83eee327ac9adaec:e1aabac7a9bc24d23781989f729278793ad572d776b095b6c014d9878b58d453';
  const packed='0190da42dde0fd182d6b9517398b9ec4da59c1e6a238e193dadcc9e7eb2d399035e179dce1a34cbab59dd79e87444c610a8c93d2afaac3f0b8798da548dec5c1df0f213930b9f94483064a9c00228de53eec03e13f94ad5ef867267fce';
  const originalEstablish=Client.prototype.establish,originalBucketAccess=Client.prototype.bucketAccess;
  Client.prototype.establish=async function(){this.bucket='1'.repeat(32);this.allTransports.add({capabilities:CAPABILITY_ENCRYPTED_BUCKETS,fail(){}})};
  Client.prototype.bucketAccess=async function(){this.encryptionInfo={encrypted:true,packedKey:packed,publicCredential};return 15};
  try {
    const wrapped=await Client.connect({endpoint:'http://localhost:7419',username:'test',password:'test-password',bucket:'1'.repeat(32),format:'test',WebSocket:class{}});
    assert.ok(wrapped instanceof EncryptedClient);
    assert.equal(wrapped.raw.encrypted,true);
    wrapped.close();
    await assert.rejects(Client.connect({endpoint:'http://localhost:7419',username:'test',password:'wrong-password',bucket:'1'.repeat(32),format:'test',WebSocket:class{}}));
  } finally {Client.prototype.establish=originalEstablish;Client.prototype.bucketAccess=originalBucketAccess}
});

class RawBucket {
  constructor(){this.objects=new Map()}
  info(data){return {length:BigInt(data.length),flags:0,runtimeId:'0'.repeat(32),layoutVersion:0}}
  value(id){const data=this.objects.get(id);if(!data)throw {status:404};return data}
  async stat(id){return this.info(this.value(id))}
  async get(id){const data=this.value(id);return {data:data.slice(),info:this.info(data)}}
  async getTo(id,sink){const data=this.value(id).slice();for(let at=0;at<data.length;at+=8191)await sink(data.slice(at,at+8191));return this.info(data)}
  async getRange(id,offset,length){const data=this.value(id);return {data:data.slice(Number(offset),Number(offset+length)),info:this.info(data)}}
  async getRangeToMatching(id,offset,length,condition,sink){
    const data=this.value(id);
    if(condition.length!=null&&BigInt(data.length)!==BigInt(condition.length))throw {status:412};
    const seen=data.slice(Number(condition.offset),Number(condition.offset)+condition.bytes.length);
    if(seen.length!==condition.bytes.length||seen.some((value,i)=>value!==condition.bytes[i]))throw {status:412};
    for(let at=Number(offset);at<Number(offset+length);at+=8191)await sink(data.slice(at,Math.min(Number(offset+length),at+8191)));
    return this.info(data);
  }
  async put(id,data,o={}){
    const old=this.objects.get(id);
    if(o.absent&&old)throw {status:409};
    if(o.expectedLength!=null&&BigInt(o.expectedLength)!==BigInt(old?.length??0))throw {status:409};
    if(o.compare&&(!old||old.slice(Number(o.compareOffset??0n),Number(o.compareOffset??0n)+o.compare.length).some((value,i)=>value!==o.compare[i])))throw {status:409};
    data=data instanceof Blob?new Uint8Array(await data.arrayBuffer()):data;
    this.objects.set(id,data.slice());return this.info(data)
  }
  async putRange(id,offset,data,o={}){
    const old=this.value(id),at=Number(offset);
    if(o.expectedLength!=null&&BigInt(o.expectedLength)!==BigInt(old.length))throw {status:409};
    if(o.compare&&!old.slice(Number(o.compareOffset),Number(o.compareOffset)+o.compare.length).every((v,i)=>v===o.compare[i]))throw {status:409};
    const next=new Uint8Array(Math.max(old.length,at+data.length));next.set(old);next.set(data,at);this.objects.set(id,next);return this.info(next);
  }
  async cas(id,offset,expected,replacement,o={}){
    const old=this.value(id),at=Number(offset),scope=o.scope==='object';
    const before=scope?old:old.slice(at,at+expected.length);
    if(before.length!==expected.length||before.some((v,i)=>v!==expected[i]))throw {status:409};
    const next=scope?replacement.slice():old.slice();
    if(!scope){if(expected.length!==replacement.length)throw Error('range size mismatch');next.set(replacement,at)}
    this.objects.set(id,next);return this.info(next);
  }
  async truncate(id,length,o={}){
    const old=this.value(id);
    if(o.expectedLength!=null&&BigInt(o.expectedLength)!==BigInt(old.length))throw {status:409};
    if(o.compare){const seen=old.slice(Number(o.compareOffset??0n),Number(o.compareOffset??0n)+o.compare.length);if(seen.length!==o.compare.length||seen.some((value,i)=>value!==o.compare[i]))throw {status:409}}
    const next=old.slice(0,Number(length));this.objects.set(id,next);return this.info(next);
  }
  async delete(id){this.objects.delete(id)}
  async scanObjects(after='',limit=100){
    const keys=[...this.objects.keys()].sort().filter(key=>key>after),slice=keys.slice(0,limit);
    return {objects:slice.map(key=>({id:key,length:BigInt(this.objects.get(key).length)})),next:keys.length>limit?slice.at(-1):''};
  }
}

test('JavaScript client encrypts wire IDs and values and translates range CAS', async () => {
  const raw=new RawBucket(),codec=new EncryptedBucketCodec(key),client=new EncryptedClient(raw,codec);
  const plain=Uint8Array.from({length:PLAIN_BLOCK+12},(_,i)=>i&255);
  await client.put(id,plain);
  const wireID=await codec.objectID(id);
  assert.equal(raw.objects.has(wireID),true);
  assert.equal(raw.objects.has(id),false);
  assert.notDeepEqual(raw.objects.get(wireID).subarray(0,plain.length),plain);
  assert.deepEqual((await client.get(id)).data,plain);
  const changed=Uint8Array.from([9,8,7,6]);
  await client.putRange(id,BigInt(PLAIN_BLOCK-2),changed);
  assert.deepEqual((await client.getRange(id,BigInt(PLAIN_BLOCK-2),4n)).data,changed);
  const replacement=Uint8Array.from([1,2,3,4]);
  await client.cas(id,BigInt(PLAIN_BLOCK-2),changed,replacement);
  assert.deepEqual((await client.getRange(id,BigInt(PLAIN_BLOCK-2),4n)).data,replacement);
  const originalCAS=raw.cas.bind(raw);
  let raced=false;
  raw.cas=async(...args)=>{
    if(!raced){
      raced=true;
      const current=await client.get(id);
      current.data[0]=77;
      await client.put(id,current.data);
      throw {status:409};
    }
    return originalCAS(...args);
  };
  await client.cas(id,BigInt(PLAIN_BLOCK-2),replacement,changed);
  assert.equal((await client.getRange(id,0n,1n)).data[0],77);
  assert.deepEqual((await client.getRange(id,BigInt(PLAIN_BLOCK-2),4n)).data,changed);
  raw.cas=originalCAS;
  await client.cas(id,BigInt(PLAIN_BLOCK-2),changed,replacement);
  await assert.rejects(client.putRange(id,0n,new Uint8Array([1]),{absent:true}),/absent/);
  const matching=[];
  await client.getRangeToMatching(id,BigInt(PLAIN_BLOCK-2),4n,{length:BigInt(plain.length),offset:BigInt(PLAIN_BLOCK-2),bytes:replacement},part=>matching.push(part));
  assert.deepEqual(Uint8Array.from(matching.flatMap(part=>[...part])),replacement);
  await assert.rejects(client.getRangeToMatching(id,0n,1n,{offset:0n,bytes:new Uint8Array([255])},()=>{}),/Read condition failed/);
  await assert.rejects(client.putRange(id,0n,new Uint8Array([1]),{expectedLength:1n}),/precondition/);
  await client.putRange(id,0n,new Uint8Array([55]),{expectedLength:BigInt(plain.length),compareOffset:0n,compare:new Uint8Array([77])});
  await assert.rejects(client.putRange(id,0n,new Uint8Array([56]),{compareOffset:0n,compare:new Uint8Array([0])}),/precondition/);
  const appended=Uint8Array.from([11,12,13]);
  const result=await client.append(id,appended,{expectedLength:BigInt(plain.length),compareOffset:0n,compare:new Uint8Array([55])});
  assert.equal(result.startOffset,BigInt(plain.length));
  assert.deepEqual((await client.getRange(id,result.startOffset,3n)).data,appended);
  await client.truncate(id,BigInt(PLAIN_BLOCK+1),{compareOffset:0n,compare:new Uint8Array([55])});
  assert.equal((await client.stat(id)).length,BigInt(PLAIN_BLOCK+1));
  assert.deepEqual((await client.getRange(id,BigInt(PLAIN_BLOCK-2),3n)).data,replacement.subarray(0,3));
  const page=await client.scanObjects();
  assert.equal(page.objects[0].id,id);
  assert.equal(page.objects[0].length,BigInt(PLAIN_BLOCK+1));
  raw.objects.get(wireID)[17]^=1;
  await assert.rejects(client.get(id));
});

test('large truncate uses valid frame-boundary steps without a digest predicate',async()=>{
  const raw=new RawBucket(),codec=new EncryptedBucketCodec(key),client=new EncryptedClient(raw,codec);
  const plain=Uint8Array.from({length:3*1024*1024+15},(_,i)=>i&255);
  await client.putFrom(id,[plain],plain.length);
  const target=2n*1024n*1024n+7n;
  const wireID=await codec.objectID(id),cut=raw.truncate.bind(raw);
  let observedIntermediate=false;
  raw.truncate=async(...args)=>{
    const info=await cut(...args);
    await codec.decryptObject(id,raw.value(wireID));
    observedIntermediate=true;
    const changed=raw.value(wireID).slice();
    changed.set(await codec.encryptBlock(id,0n,new Uint8Array(PLAIN_BLOCK).fill(42)),0);
    raw.objects.set(wireID,changed);
    return info;
  };
  await client.truncate(id,target);
  assert.equal(observedIntermediate,true);
  assert.equal((await client.stat(id)).length,target);
  assert.equal((await client.getRange(id,0n,1n)).data[0],42);
  assert.deepEqual((await client.getRange(id,target-8n,8n)).data,plain.slice(Number(target-8n),Number(target)));
  const grown=target+17n*1024n*1024n;
  await client.truncate(id,grown);
  assert.equal((await client.stat(id)).length,grown);
  assert.deepEqual((await client.getRange(id,target-2n,6n)).data,Uint8Array.from([plain[Number(target-2n)],plain[Number(target-1n)],0,0,0,0]));
});

test('aligned full-frame put writes directly without reading old frames',async()=>{
  const raw=new RawBucket(),client=new EncryptedClient(raw,new EncryptedBucketCodec(key));
  await client.put(id,new Uint8Array(PLAIN_BLOCK*2));
  const getRange=raw.getRange.bind(raw);
  raw.getRange=async()=>{throw Error('aligned put read an old frame')};
  await client.putRange(id,0n,new Uint8Array(PLAIN_BLOCK).fill(42));
  raw.getRange=getRange;
  const {data}=await client.getRange(id,0n,BigInt(PLAIN_BLOCK));
  assert.ok(data.every(value=>value===42));
});

test('Blob upload supports objects above the buffered read limit',async()=>{
  const raw=new RawBucket(),client=new EncryptedClient(raw,new EncryptedBucketCodec(key));
  const plain=new Blob([new Uint8Array(17*1024*1024+3)]);
  await client.putFrom(id,plain,plain.size);
  assert.equal((await client.stat(id)).length,BigInt(plain.size));
  assert.deepEqual((await client.getRange(id,BigInt(plain.size-3),3n)).data,new Uint8Array(3));
});

test('subscriptions expose plaintext snapshots and updates',async()=>{
  const raw=new RawBucket(),codec=new EncryptedBucketCodec(key),client=new EncryptedClient(raw,codec);
  await client.put(id,new TextEncoder().encode('first'));
  const wireID=await codec.objectID(id);
  let sub;
  raw.subscribe=async requested=>{
    assert.equal(requested,wireID);
    sub={id:'a'.repeat(32),cursor:1n,closed:false,updates:[],snapshot(){return {data:raw.value(wireID).slice(),info:raw.info(raw.value(wireID)),cursor:this.cursor}},async next(){return {value:this.updates.shift(),done:false}},async close(){this.closed=true}};
    return sub;
  };
  const wrapped=await client.subscribe(id);
  assert.equal(new TextDecoder().decode(wrapped.snapshot().data),'first');
  const next=await codec.encryptObject(id,new TextEncoder().encode('second'));
  raw.objects.set(wireID,next);
  sub.cursor=2n;sub.updates.push({cursor:2n,change:0,parts:1,data:next,newLength:BigInt(next.length)});
  assert.throws(()=>wrapped.snapshot(),/pending updates/);
  const update=await wrapped.next();
  assert.equal(new TextDecoder().decode(update.value.data),'second');
  assert.equal(new TextDecoder().decode(wrapped.snapshot().data),'second');
  await wrapped.close();assert.equal(sub.closed,true);
});

test('encrypted range byte budget and authentication',async()=>{
  const codec=new EncryptedBucketCodec(key);
  const wire=await codec.encryptObject(id,Uint8Array.from({length:1<<20},(_,i)=>i*37));
  const reference=await codec.decryptObject(id,wire);
  let bytes=0,reads=0;
  const raw={
    async stat(){return {length:BigInt(wire.length)}},
    async getRangeToMatching(_,at,n,condition,sink){
      reads++;
      const data=wire.slice(Number(at),Number(at+n));
      bytes+=data.length;
      await sink(data);
    }
  };
  const client=new EncryptedClient(raw,codec);
  for(const stream of [false,true]){
    for(const [at,n,frames] of [[255*4096,4096,1],[9,4087,1],[4095,8194,4],[12,0,0],[1048575,20,1],[1048576,1,0],[1048577,1,0]]){
      const expected=reference.slice(at,at+n);
      bytes=reads=0;
      const parts=[];
      const info=stream ? await client.getRangeTo(id,at,n,p=>parts.push(p)) :
        await client.getRange(id,at,n).then(r=>{parts.push(r.data);return r.info});
      assert.equal(info.length,BigInt(reference.length));
      assert.deepEqual(Buffer.concat(parts),Buffer.from(expected));
      assert.equal(reads,1);
      assert.equal(bytes,frames*CIPHER_BLOCK);
    }
  }
  wire[CIPHER_BLOCK+18]^=1;
  await assert.rejects(client.getRange(id,4096,1));
  await assert.rejects(client.getRangeTo(id,4096,1,()=>assert.fail('unauthenticated frame')),e=>e.code!=='ERR_ASSERTION');
  await assert.rejects(client.getRangeTo(id,-1,0,()=>{}),RangeError);
});

test('range PUT prepares every frame before one CAS and preserves conditions on a retry',async()=>{
  const raw=new RawBucket(),codec=new EncryptedBucketCodec(key),client=new EncryptedClient(raw,codec);
  const old=new Uint8Array(2*PLAIN_BLOCK),at=BigInt(PLAIN_BLOCK-1),change=Uint8Array.of(7,8);
  await client.put(id,old);
  const encrypt=codec.encryptBlock.bind(codec),cas=raw.cas.bind(raw);
  let commits=0;
  raw.cas=async(...args)=>{commits++;return cas(...args)};
  codec.encryptBlock=async(oid,index,data)=>{
    if(index===1n)throw Error('second frame failed');
    return encrypt(oid,index,data);
  };
  await assert.rejects(client.putRange(id,at,change),/second frame/);
  assert.equal(commits,0);
  assert.deepEqual((await client.get(id)).data,old);
  codec.encryptBlock=encrypt;
  raw.cas=async(...args)=>{
    assert.equal(args[2].length,2*CIPHER_BLOCK);
    assert.equal(args[3].length,2*CIPHER_BLOCK);
    assert.equal(args[4].requestId,'01'.repeat(16));
    const prior=(await client.get(id)).data;
    assert.deepEqual(prior,old);
    prior[0]=1;
    await client.put(id,prior);
    commits++;
    return cas(...args);
  };
  await assert.rejects(client.putRange(id,at,change,{requestId:'01'.repeat(16),compare:Uint8Array.of(0)}),e=>e.status===412);
  assert.equal(commits,1);
  old[0]=1;
  assert.deepEqual((await client.get(id)).data,old);
});

test('one encrypted range decision spans 1 MiB plus frame overhead and sparse growth',async()=>{
  const raw=new RawBucket(),client=new EncryptedClient(raw,new EncryptedBucketCodec(key));
  const size=1<<20,old=new Uint8Array(size+2),next=new Uint8Array(size).fill(5);
  await client.put(id,old);
  await assert.rejects(client.putRangeFrom(id,1n,[next],size+1),/shorter/);
  let calls=0;
  const cas=raw.cas.bind(raw);
  raw.cas=async(...args)=>{
    calls++;
    assert.ok(args[2].length>size);
    assert.deepEqual((await client.get(id)).data,old);
    return cas(...args);
  };
  await client.putRangeFrom(id,1n,[next],size);
  assert.equal(calls,1);
  old.set(next,1);
  assert.deepEqual((await client.get(id)).data,old);
  await client.cas(id,1n,next,new Uint8Array(size));
  assert.equal(calls,2);
  const put=raw.putRange.bind(raw);
  raw.putRange=async(...args)=>{calls++;return put(...args)};
  const at=BigInt(size+2*PLAIN_BLOCK+1);
  await client.putRange(id,at,Uint8Array.of(42));
  assert.equal(calls,3);
  assert.deepEqual((await client.getRange(id,at-2n,3n)).data,Uint8Array.of(0,0,42));
});

test('whole encrypted GET keeps one snapshot across a concurrent range PUT',async()=>{
  const raw=new RawBucket(),codec=new EncryptedBucketCodec(key),client=new EncryptedClient(raw,codec);
  const old=new Uint8Array(2*PLAIN_BLOCK),next=new Uint8Array(old.length).fill(9);
  await client.put(id,old);
  const decrypt=codec.decryptBlock.bind(codec);
  let changed=false;
  codec.decryptBlock=async(...args)=>{
    if(!changed){
      changed=true;
      await client.putRange(id,0n,next);
    }
    return decrypt(...args);
  };
  assert.deepEqual((await client.get(id)).data,old);
  assert.deepEqual((await client.get(id)).data,next);
});

test('encrypted subscriptions window plaintext snapshots and replacements, then invalidate once',async()=>{
 const raw=new RawBucket(),codec=new EncryptedBucketCodec(key),client=new EncryptedClient(raw,codec);
 const encode=s=>new TextEncoder().encode(s);
 const frame=s=>codec.encryptObject(id,encode(s));
 const initial=await frame('ABCDE');
 for(const method of ['subscribe','invalidate']){
  raw[method]=async(wire,options)=>{
   assert.equal(wire,await codec.objectID(id));
   assert.deepEqual([options.ranged,options.offset,options.length],[false,0n,0n]);
   return {
    id:'a'.repeat(32),cursor:1n,
    snapshot(){return {cursor:this.cursor,data:initial,info:raw.info(initial)}},
    async next(){return {done:false,value:{cursor:++this.cursor,change:method==='invalidate'?6:0,
     parts:1,data:await frame(this.cursor===2n?'WXYZ':'A')}}},
    async close(){}
   };
  };
  for(const [offset,length,expected] of [[1n,2n,'BC'],[1n,0n,''],[8n,2n,'']]){
   const sub=await client[method](id,{ranged:true,offset,length});
   assert.deepEqual(sub.snapshot().data,encode(expected));
   assert.equal(sub.snapshot().info.length,5n);
   const {value}=await sub.next();
   if(method==='invalidate'){
    assert.equal(value.data.length,0);assert.equal(value.change,6);assert.ok((await sub.next()).done);
    continue;
   }
   assert.deepEqual(value.data,encode(expected?'XY':''));
   assert.equal(value.newLength,4n);assert.equal(value.offset,offset);
   value.data.fill(0);
   assert.deepEqual(sub.snapshot().data,encode(expected?'XY':''));
   const truncated=(await sub.next()).value;
   assert.equal(truncated.newLength,1n);assert.equal(truncated.data.length,0);
   await sub.close();
  }
  await assert.rejects(client[method](id,{ranged:true,offset:1n,length:2n**64n-1n}),RangeError);
 }
});

test('encrypted append handles empty values and keeps bounded, payload-free receipts',async()=>{
 const raw=new RawBucket(),client=new EncryptedClient(raw,new EncryptedBucketCodec(key));
 const empty=new Uint8Array(),data=Uint8Array.of(1,2),o={requestId:'ab'.repeat(16)};
 assert.equal((await client.append(id,empty)).startOffset,0n);
 assert.equal((await client.get(id)).data.length,0);
 const [first,again]=await Promise.all([client.append(id,data,o),client.append(id,data,o)]);
 assert.deepEqual(first,again);assert.equal(first.startOffset,0n);
 assert.equal((await client.append(id,empty)).startOffset,2n);
 await client.append(id,data);
 assert.deepEqual(await client.append(id,data,o),first);
 assert.equal(client.appendAttempts.size,1);
 assert.deepEqual(Object.keys(client.appendAttempts.get(o.requestId)).sort(),['fingerprint','result']);
 await assert.rejects(client.append(id,empty,o),/different arguments/);
 await assert.rejects(client.append(id,data,{...o,expectedLength:1n}),/different arguments/);
 for(let i=1;i<4096;i++)client.appendAttempts.set(String(i),{});
 await assert.rejects(client.append(id,data,{requestId:'cd'.repeat(16)}),{name:'UnknownOutcomeError'});
 await client.append(id,data);
 assert.deepEqual((await client.get(id)).data,Uint8Array.of(1,2,1,2,1,2));
 assert.deepEqual(await client.append(id,data,o),first);
});

test('lost encrypted append confirmation never replays against a fresh tail',async()=>{
 const raw=new RawBucket(),client=new EncryptedClient(raw,new EncryptedBucketCodec(key));
 const data=Uint8Array.of(7),o={requestId:'bc'.repeat(16)};
 await client.put(id,data);
 const put=raw.putRange.bind(raw);
 let calls=0;
 raw.putRange=async(...args)=>{calls++;await put(...args);throw Error('connection lost')};
 for(let i=0;i<2;i++)await assert.rejects(client.append(id,data,o),{name:'UnknownOutcomeError',requestId:o.requestId});
 assert.equal(calls,1);
 assert.deepEqual((await client.get(id)).data,Uint8Array.of(7,7));
});
