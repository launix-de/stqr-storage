// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import {test} from 'node:test';
import {migrationRecord,runBucketMigration} from './bucket-migration.js';

test('migration copies only the selected bucket and reuses its public ID',async()=>{
  globalThis.location={origin:'http://migration.test'};
  const saved=new Map();
  globalThis.localStorage={getItem:key=>saved.get(key)??null,setItem:(key,value)=>saved.set(key,value),removeItem:key=>saved.delete(key)};
  const original='00000000000000000000000000000011',sibling='00000000000000000000000000000022';
  const user='00000000000000000000000000000033';
  const policy={storage_strategy:'hdd'};
  const buckets=new Map([[original,{id:original,name:'documents',state:'active',format:'',policy,encrypted:false,grants:[{user_id:user,permissions:15}]}],
    [sibling,{id:sibling,name:'sibling',state:'active',format:'',policy,encrypted:false,grants:[]}]]);
  const objects=new Map([[original,new Map([['00000000000000000000000000000044',new Uint8Array([1,2,3])]])],[sibling,new Map([['same',new Uint8Array([9])]])]]);
  const admin={
    async listBucketsPage(_after,_limit,_query,ids){return {buckets:ids.map(id=>buckets.get(id)).filter(Boolean)}},
    async lockBucket(id){buckets.get(id).state='locked'},
    async renameBucket(id,name){buckets.get(id).name=name},
    async revokeBucket(id,who){buckets.get(id).grants=buckets.get(id).grants.filter(g=>g.user_id!==who)},
    async createBucket(bucket){buckets.set(bucket.id,{...bucket,state:'active',grants:[]});objects.set(bucket.id,new Map())},
    async cloneBucket(from,to){objects.set(to,new Map([...objects.get(from)].map(([id,data])=>[id,data.slice()])))},
    async deleteBucket(id){buckets.delete(id);objects.delete(id)},
    async releaseBucketID(id){assert.equal(buckets.has(id),false)},
    async grantBucket(id,who,permissions,_op,packedKey){buckets.get(id).grants.push({user_id:who,permissions,packed_key:packedKey})},
  };
  const connect=async(id,_format,key)=>{
    assert.equal(Boolean(key),Boolean(buckets.get(id).encrypted));
    return {
      async scanObjects(after){const page=[...objects.get(id)].filter(([oid])=>oid>after);return {objects:page.map(([oid,data])=>({id:oid,length:data.length})),next:''}},
      async getRange(oid,offset,length){return {data:objects.get(id).get(oid).slice(Number(offset),Number(offset+length))}},
      async delete(oid){objects.get(id).delete(oid)},
      async put(oid,data){objects.get(id).set(oid,data.slice())},
      async append(oid,data){const prior=objects.get(id).get(oid);objects.get(id).set(oid,Uint8Array.from([...prior,...data]))},
      async sync(){},close(){},
    };
  };
  const record=migrationRecord(buckets.get(original),{[user]:'packed-key'},user);
  await runBucketMigration(record,{admin,connect,bucketKey:new Uint8Array(32)});
  assert.equal(buckets.get(original).encrypted,true);
  assert.equal(buckets.get(original).name,'documents');
  assert.deepEqual([...objects.get(original).values()][0],new Uint8Array([1,2,3]));
  assert.equal(buckets.get(sibling).name,'sibling');
  assert.deepEqual([...objects.get(sibling).values()][0],new Uint8Array([9]));
  assert.equal(saved.size,0);
});
