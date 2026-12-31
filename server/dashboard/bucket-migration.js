// SPDX-License-Identifier: GPL-3.0-only
import {gettext} from './i18n.js';
import {newID} from './protocol.js';

const PREFIX='stqr-bucket-encryption:';
const CHUNK=1<<20;

export function migrationRecord(bucket,packedKeys,keyUser){
 const name=bucket.name,temporaryName=name+'-encrypting';
 if(new TextEncoder().encode(temporaryName).length>255)throw Error(gettext("Der Bucket-Name ist für das Suffix „-encrypting“ zu lang."));
 const temporaryID=newID();
 return {schema:1,origin:location.origin,id:bucket.id,name,temporaryID,temporaryName,
  stagingName:'stqr-encrypting-'+temporaryID,format:bucket.format||'opaque',
  policy:structuredClone(bucket.policy),grants:(bucket.grants??[]).map(g=>({user:g.user_id,permissions:g.permissions})),
  packedKeys,keyUser,step:0,cursor:'',grantIndex:0,
  operations:Object.fromEntries(['lock','rename','createTemporary','clone','deleteOriginal','release','renameTemporary','createEncrypted','deleteTemporary'].map(k=>[k,newID()])),
  revokeOperations:Object.fromEntries((bucket.grants??[]).map(g=>[g.user_id,newID()])),
  grantOperations:Object.fromEntries(Object.keys(packedKeys).map(id=>[id,newID()]))};
}

export function migrationKey(id){return PREFIX+location.origin+':'+id}
export function loadMigration(id){
 const raw=localStorage.getItem(migrationKey(id));if(!raw)return null;
 const record=JSON.parse(raw);
 if(record.schema!==1||record.origin!==location.origin||record.id!==id)throw Error(gettext("Ungültiger gespeicherter Migrationszustand."));
 return record;
}
export function findMigrationForBucket(id){
 try{
  const direct=loadMigration(id);if(direct)return direct;
  const prefix=PREFIX+location.origin+':';
  for(let i=0;i<localStorage.length;i++){
   const key=localStorage.key(i);
   if(!key?.startsWith(prefix))continue;
   const record=JSON.parse(localStorage.getItem(key));
   if(record.schema===1&&record.origin===location.origin&&record.temporaryID===id)return record;
  }
 }catch{}
 return null;
}
export function saveMigration(record){localStorage.setItem(migrationKey(record.id),JSON.stringify(record))}
export function clearMigration(record){localStorage.removeItem(migrationKey(record.id))}

async function bucketByID(admin,id){
 const page=await admin.listBucketsPage('',1,'',[id]);
 return page.buckets.find(bucket=>bucket.id===id)||null;
}
async function waitGone(admin,id,signal){
 for(;;){
  if(signal?.aborted)throw signal.reason??Error(gettext("Migration unterbrochen."));
  if(!await bucketByID(admin,id))return;
  await new Promise(resolve=>setTimeout(resolve,1500));
 }
}
function checkpoint(record,step){record.step=step;saveMigration(record)}
function equal(a,b){return a.length===b.length&&a.every((byte,i)=>byte===b[i])}

async function copyObject(source,target,object){
 const id=object.id,length=BigInt(object.length);
 try{await target.delete(id)}catch(error){if(error.status!==404)throw error}
 if(length===0n){await target.put(id,new Uint8Array());await target.sync();return}
 let at=0n;
 while(at<length){
  const amount=Number(length-at>BigInt(CHUNK)?BigInt(CHUNK):length-at);
  const {data}=await source.getRange(id,at,BigInt(amount));
  if(data.length!==amount)throw Error(gettext("Unvollständiges Quellobjekt {0}", id));
  if(at===0n)await target.put(id,data);else await target.append(id,data);
  at+=BigInt(amount);
 }
 await target.sync();
 for(let offset=0n;offset<length;offset+=BigInt(CHUNK)){
  const amount=length-offset>BigInt(CHUNK)?BigInt(CHUNK):length-offset;
  const original=(await source.getRange(id,offset,amount)).data;
  const copied=(await target.getRange(id,offset,amount)).data;
  if(!equal(original,copied))throw Error(gettext("Verifikation fehlgeschlagen: {0}", id));
 }
}

// Every operation ID is retained in browser storage before its first send.
// If the browser stops, the raw source remains available under its temporary
// name and the next invocation resumes without inventing a second migration.
export async function runBucketMigration(record,{admin,connect,bucketKey,progress=()=>{},onObject=()=>{},signal}){
 const op=record.operations,step=async(n,label,fn)=>{
  if(record.step>=n)return;
  progress(label);
  await fn();
  checkpoint(record,n);
 };
 await step(1,gettext("Schreibzugriffe sperren"),async()=>{
  const old=await bucketByID(admin,record.id);
  if(old&&!old.encrypted&&old.state!=='locked')await admin.lockBucket(record.id,true,op.lock);
 });
 await step(2,gettext("Alt-Bucket umbenennen"),async()=>{
  const old=await bucketByID(admin,record.id);
  if(old&&!old.encrypted&&old.name!==record.temporaryName)await admin.renameBucket(record.id,record.temporaryName,op.rename);
 });
 await step(3,gettext("Alte Freigaben sperren"),async()=>{
  for(const grant of record.grants){
   const old=await bucketByID(admin,record.id);
   if(old?.grants?.some(g=>g.user_id===grant.user))await admin.revokeBucket(record.id,grant.user,record.revokeOperations[grant.user]);
  }
 });
 await step(4,gettext("Temporären Bucket anlegen"),async()=>{
  if(!await bucketByID(admin,record.temporaryID))
   await admin.createBucket({id:record.temporaryID,name:record.stagingName,policy:structuredClone(record.policy),encrypted:false},op.createTemporary);
 });
 await step(5,gettext("Alt-Bucket als CoW-Snapshot sichern"),()=>admin.cloneBucket(record.id,record.temporaryID,op.clone));
 await step(6,gettext("Alte ID freigeben"),async()=>{
  const old=await bucketByID(admin,record.id);
  if(old&&!old.encrypted)await admin.deleteBucket(record.id,op.deleteOriginal,false,false);
  await waitGone(admin,record.id,signal);
 });
 await step(7,gettext("Alte ID aus Katalog lösen"),async()=>{
  try{await admin.releaseBucketID(record.id,0,op.release)}
  catch(error){
   if(error.status!==404)throw error;
  }
 });
 await step(8,gettext("Temporären Bucket benennen"),async()=>{
  const temporary=await bucketByID(admin,record.temporaryID);
  if(temporary?.name!==record.temporaryName)await admin.renameBucket(record.temporaryID,record.temporaryName,op.renameTemporary);
 });
 await step(9,gettext("Verschlüsselten Bucket anlegen"),async()=>{
  if(!await bucketByID(admin,record.id))
   await admin.createBucket({id:record.id,name:record.name,policy:structuredClone(record.policy),encrypted:true},op.createEncrypted);
 });
 if(record.step<10){
  progress(gettext("Objekte clientseitig verschlüsseln"));
  const source=await connect(record.temporaryID,record.format);
  const target=await connect(record.id,record.format,bucketKey);
  try{
   let after=record.cursor;
   for(;;){
    if(signal?.aborted)throw signal.reason??Error(gettext("Migration unterbrochen."));
    const page=await source.scanObjects(after,100);
    for(const object of page.objects){
     await copyObject(source,target,object);
     record.cursor=object.id;saveMigration(record);
     onObject(object.id);
    }
    if(!page.next)break;
    after=page.next;
   }
   await target.sync();
  }finally{source.close();target.close()}
  checkpoint(record,10);
 }
 await step(11,gettext("Benutzerfreigaben verpacken"),async()=>{
  const grants=record.grants.length?record.grants:[{user:record.keyUser,permissions:15}];
  for(let index=record.grantIndex;index<grants.length;index++){
   const grant=grants[index];
   await admin.grantBucket(record.id,grant.user,grant.permissions,record.grantOperations[grant.user],record.packedKeys[grant.user]);
   record.grantIndex=index+1;saveMigration(record);
  }
 });
 await step(12,gettext("Klartext-Bucket vertraulich löschen"),async()=>{
  const temporary=await bucketByID(admin,record.temporaryID);
  if(temporary)await admin.deleteBucket(record.temporaryID,op.deleteTemporary,false,true);
  await waitGone(admin,record.temporaryID,signal);
 });
 clearMigration(record);
 progress(gettext("Migration abgeschlossen"));
}
