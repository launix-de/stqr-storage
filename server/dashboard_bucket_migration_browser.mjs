// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
const require=createRequire(import.meta.url),{chromium}=require(process.env.STQR_TEST_BROWSER_MODULE);
let input='';for await(const chunk of process.stdin)input+=chunk;
const cfg=JSON.parse(input);
const browser=await chromium.launch({executablePath:process.env.STQR_TEST_BROWSER_EXECUTABLE??'/usr/bin/google-chrome',headless:true,args:['--no-sandbox']});
try{
 const page=await browser.newPage({locale:'de-DE'}),errors=[];
 page.setDefaultTimeout(10000);
 page.on('pageerror',error=>errors.push(error.message));
 await page.goto(cfg.url);
 await page.locator('#username').fill(cfg.username);
 await page.locator('#password').fill(cfg.password);
 await page.locator('#login-form button[type=submit]').click();
 await page.locator('[data-view="buckets"]').click();
 const editor=page.locator(`[data-bucket-edit="${cfg.bucketID}"]`);
 console.log('migration browser: opening bucket settings');
 await editor.waitFor();await editor.click();
 const encryption=page.locator('#bucket-encryption');
 await encryption.waitFor({state:'visible'});
 assert.equal(await encryption.isChecked(),false);
 assert.equal(await page.locator('#bucket-lock').locator('..').innerText(),'Schreibgeschützt');
 await encryption.check();
 await page.locator('#bucket-migration-progress').waitFor({state:'visible'});
 assert.equal(await page.locator('#bucket-migration-bar').isVisible(),true);
 console.log('migration browser: waiting for credential');
 await page.locator('#bucket-key-dialog').waitFor({state:'visible'});
 await page.locator('#bucket-key-user').selectOption(cfg.userID);
 await page.locator('#bucket-key-password').fill(cfg.userPassword);
 await page.locator('#bucket-key-form button[type=submit]').click();
 console.log('migration browser: waiting for record');
 await page.waitForFunction(id=>Boolean(localStorage.getItem('stqr-bucket-encryption:'+location.origin+':'+id)),cfg.bucketID,{timeout:15000});
 try{await page.waitForFunction(id=>!localStorage.getItem('stqr-bucket-encryption:'+location.origin+':'+id),cfg.bucketID,{timeout:8000})}
 catch(error){
  const state=await page.evaluate(id=>({step:JSON.parse(localStorage.getItem('stqr-bucket-encryption:'+location.origin+':'+id)).step,body:document.body.innerText.slice(-250)}),cfg.bucketID);
  console.log('migration browser state',JSON.stringify(state),'page errors',JSON.stringify(errors));throw error;
 }
 await page.waitForFunction(()=>document.getElementById('bucket-encryption')?.checked);
 assert.equal(await encryption.isDisabled(),true);
 await page.locator('#bucket-migration-progress').waitFor({state:'hidden'});
 const result=await page.evaluate(async cfg=>{
  const {NodeConnection}=await import('/assets/protocol.js');
  const {Client}=await import('/assets/sdk/index.mjs');
  const {openCredential}=await import('/assets/auth.js');
  const session=await(await fetch('/api/session')).json();
  const admin=new NodeConnection(session.csrf_token,()=>{},()=>{});
  try{
   await new Promise(resolve=>admin.onOpen=resolve);
   const page=await admin.listBucketsPage('',100,'',[cfg.bucketID]);
   const bucket=page.buckets.find(item=>item.id===cfg.bucketID);
   const grant=bucket.grants.find(item=>item.user_id===cfg.userID);
   const users=await admin.listUsersPage('',100,'',[cfg.userID]);
   const user=users.users.find(item=>item.id===cfg.userID);
   const key=await openCredential(cfg.userPassword,user.public_key,grant.packed_key);
   const client=await Client.connect({endpoint:location.origin,bucket:cfg.bucketID,format:'opaque',csrf:session.csrf_token,routing:'gateway',bucketKey:key});
   try{return {encrypted:bucket.encrypted,name:bucket.name,data:Array.from((await client.get(cfg.objectID)).data)}}finally{client.close();key.fill(0)}
  }finally{admin.stop()}
 },cfg);
 assert.equal(result.encrypted,true);
 assert.equal(result.name,'migration-source');
 assert.deepEqual(new TextDecoder().decode(new Uint8Array(result.data)),cfg.secret);
 assert.deepEqual(errors,[]);
 console.log('BUCKET_MIGRATION_BROWSER_OK');
}finally{await browser.close()}
