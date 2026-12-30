// SPDX-License-Identifier: GPL-3.0-only
import test from 'node:test';
import assert from 'node:assert/strict';
import {newPublicCredential, openCredential, sealForCredential} from './auth.js';
import {rotateUserPassword} from './users.js';
import {EncryptedBucketCodec} from '../../client/js/encrypted.mjs';
import {hex} from '../../client/js/codec.mjs';

test('dashboard resumes each interrupted grant or credential update using only public progress',async t=>{
 const storage=new Map();
 const previous=Object.getOwnPropertyDescriptor(globalThis,'localStorage');
 Object.defineProperty(globalThis,'localStorage',{configurable:true,value:{
  getItem:key=>storage.get(key),setItem:(key,value)=>storage.set(key,value),removeItem:key=>storage.delete(key)
 }});
 t.after(()=>{if(previous)Object.defineProperty(globalThis,'localStorage',previous);else delete globalThis.localStorage});
 const oldPassword='previous',password='replacement',oid='fe'.repeat(32);
 const user={id:'ab'.repeat(16),public_key:await newPublicCredential(oldPassword)};
 const original=[];
 for(const permissions of [1,15]){
  const key=crypto.getRandomValues(new Uint8Array(32));
  const packed_key=hex(await sealForCredential(user.public_key,key));
  const data=await new EncryptedBucketCodec(key).encryptObject(oid,Uint8Array.of(permissions));
  original.push({id:permissions.toString(16).repeat(32),encrypted:true,data,
   grants:[{user_id:user.id,permissions,packed_key}]});
 }
 for(const stop of ['none','before-0','after-0','before-1','after-1','before-login','after-login']){
  storage.clear();
  const buckets=structuredClone(original);
  let current=user.public_key,interrupt=true;
  const checkpoint=at=>{if(interrupt&&at===stop)throw Error('interrupted')};
  function session(){
   return {
    async listBucketsPage(after){return {buckets:[structuredClone(buckets[after?1:0])],next:after?'':'page2'}},
    async grantBucket(id,uid,rights,request,packed){
     const n=buckets.findIndex(b=>b.id===id);
     assert.equal(uid,user.id);assert.equal(rights,original[n].grants[0].permissions);
     assert.match(request,/^[a-f0-9]{32}$/);assert.match(packed,/^01[a-f0-9]{184}$/);
     checkpoint('before-'+n);
     buckets[n].grants[0].packed_key=packed;
     checkpoint('after-'+n);
    },
    async setUserCredential(uid,credential,request){
     assert.equal(uid,user.id);assert.equal(credential.split(':')[1],request);
     assert.equal([...storage.values()][0],credential);
     checkpoint('before-login');current=credential;checkpoint('after-login');
    }
   };
  }
  const run=()=>rotateUserPassword(session(),user,oldPassword,password);
  if(stop!=='none'){
   await assert.rejects(run(),/interrupted/,stop);
   assert.equal(storage.size,1);
   assert.match([...storage.values()][0],/^stqr-pk1:[a-f0-9]{32}:[a-f0-9]{64}:[a-f0-9]{64}$/);
   if(stop==='after-0')await assert.rejects(rotateUserPassword(session(),user,oldPassword,'different'),/demselben/);
   interrupt=false;
  }
  // With a lost login response the new public credential is already live.
  if(current===user.public_key){await run();assert.equal(storage.size,0)}
  assert.notEqual(current,user.public_key);
  for(const bucket of buckets){
   const grant=bucket.grants[0];
   const recovered=await openCredential(password,current,grant.packed_key);
   const clear=await new EncryptedBucketCodec(recovered).decryptObject(oid,bucket.data);
   assert.deepEqual(clear,Uint8Array.of(grant.permissions),stop);
   await assert.rejects(openCredential(oldPassword,user.public_key,grant.packed_key));
  }
 }
});

test('resetting login alone cannot open existing data, a separate recovery grant can rewrap it',async()=>{
 const original=await newPublicCredential('forgotten');
 const replacement=await newPublicCredential('replacement');
 const recovery=await newPublicCredential('recovery');
 const key=crypto.getRandomValues(new Uint8Array(32)),oid='ff'.repeat(32);
 const object=await new EncryptedBucketCodec(key).encryptObject(oid,Uint8Array.of(42));
 const originalGrant=await sealForCredential(original,key);
 const recoveryGrant=await sealForCredential(recovery,key);
 key.fill(0);
 await assert.rejects(openCredential('replacement',replacement,originalGrant));
 const recovered=await openCredential('recovery',recovery,recoveryGrant);
 const restored=await sealForCredential(replacement,recovered);
 recovered.fill(0);
 const fresh=await openCredential('replacement',replacement,restored);
 assert.deepEqual(await new EncryptedBucketCodec(fresh).decryptObject(oid,object),Uint8Array.of(42));
});
