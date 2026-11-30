// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import {createInterface} from 'node:readline';
import {Client, newID} from '../client/js/index.mjs';
const env=process.env, enc=new TextEncoder(), dec=new TextDecoder();
const c=await Client.connect({endpoint:env.STQR_TEST_URL,username:env.STQR_TEST_USER,password:env.STQR_TEST_PASSWORD,bucket:env.STQR_TEST_BUCKET,format:'opaque-recovery',routing:'direct',requestTimeout:30000});
const oid='01'+'00'.repeat(31);
try {
 if(env.STQR_TEST_BAD_GRANT){
  await assert.rejects(c.beginObjectLease(false,{requestId:"1".repeat(32)}),{name:'ProtocolError'});
  console.log('GRANT_REJECTED');
 } else {
 await c.beginObjectLease(false,{requestId:"1".repeat(32)});
 await c.put(oid,enc.encode('before'),{requestId:newID(),accepted:!!env.STQR_TEST_PENDING_ACK});
 if(!env.STQR_TEST_PENDING_ACK)await c.sync();
 const input=createInterface({input:process.stdin});
 console.log('LEASE_READY');for await(const line of input){assert.equal(line,'continue');break;}input.close();
 if(env.STQR_TEST_PENDING_ACK)await c.sync();
 assert.equal(dec.decode((await c.get(oid)).data),'before');
 await c.put(oid,enc.encode('after'),{requestId:newID()});await c.sync();
 await c.endMaintenance();
 console.log('CLIENT_RESUMED');
 }
} finally {await c.close();}
