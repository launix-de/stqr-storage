// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
const require=createRequire(import.meta.url),{chromium}=require(process.env.STQR_TEST_BROWSER_MODULE);
let input='';for await(const chunk of process.stdin)input+=chunk;const cfg=JSON.parse(input);
const browser=await chromium.launch({executablePath:process.env.STQR_TEST_BROWSER_EXECUTABLE??'/usr/bin/google-chrome',headless:true,args:['--no-sandbox']});
try{
 const page=await browser.newPage(),errors=[];page.setDefaultTimeout(20000);page.on('pageerror',e=>errors.push(e.message));
 await page.goto(cfg.url);await page.locator('#username').fill(cfg.username);await page.locator('#password').fill(cfg.password);await page.locator('#login-form button[type=submit]').click();await page.locator('[data-view="buckets"]').click();
 await page.locator(`[data-bucket="${cfg.source}"] [data-bucket-action="transfer"]`).click();
 const dialog=page.locator('#bucket-transfer-dialog');await dialog.locator('[name=endpoint]').fill(cfg.target);await dialog.locator('[name=username]').fill(cfg.targetUsername);await dialog.locator('[name=password]').fill(cfg.targetPassword);await dialog.locator('[name=bucket]').fill(cfg.targetBucket);await dialog.locator('[type=submit]').click();
 try{await dialog.locator('[data-progress]').filter({hasText:'Abgeschlossen'}).waitFor()}catch(e){console.error(JSON.stringify({progress:await dialog.locator('[data-progress]').textContent(),error:await dialog.locator('[data-error]').textContent(),pageErrors:errors}));throw e}assert.equal(await dialog.locator('[name=password]').inputValue(),'');assert.equal(await dialog.locator('[data-error]').textContent(),'');assert.deepEqual(errors,[]);console.log('bucket transfer dashboard verified');
 // Independently drive the actual dialog state machine in Chrome. The live
 // transfer above covers the backend; these controlled replies cover races
 // that a small completed transfer cannot keep open deterministically.
 await page.evaluate(async source=>{
  const {setupBucketTransfer}=await import('/assets/bucket-transfer.js');
  const {Writer}=await import('/assets/protocol.js');
  document.querySelector('#bucket-transfer-dialog').remove();
  const check=(value,message)=>{if(!value)throw new Error(message)},tick=()=>new Promise(resolve=>setTimeout(resolve,0));
  let state='running',pending,fail=false;const starts=[];
  const owner={request(op,body,id){
   if(op===0x2043){starts.push(id);if(fail)return Promise.reject(new Error('fixture destination not empty'));return new Promise(resolve=>{pending=resolve})}
   if(op===0x2045){state='failed';return Promise.resolve(new Uint8Array())}
   return Promise.resolve(new Writer().text(`{"state":"${state}","objects":9007199254740993,"bytes":10${state==='failed'?',"error":"fixture cancelled partial transfer"':''}}`).bytes())
  }};
  const api=setupBucketTransfer({connection:()=>owner,toast:()=>{}}),bucket={id:source,name:'controlled source'};
  const dialog=document.querySelector('#bucket-transfer-dialog'),form=dialog.querySelector('form'),field=name=>form.elements.namedItem(name);
  const fill=()=>{field('endpoint').value='http://target:7419';field('username').value='user';field('password').value='temporary-secret';field('bucket').value='target'};
  api.open(bucket);fill();form.requestSubmit();await tick();check(pending,'START was not sent');
  dialog.close();await tick();pending(new Uint8Array());await tick();api.open(bucket);await tick();
  check(field('password').value===''&&field('bucket').disabled,'reopen lost job or retained password');
  check(dialog.querySelector('[data-progress]').textContent.includes('9007199254740993'),'u64 progress lost precision');
  dialog.querySelector('[data-cancel]').click();await tick();await tick();
  check(dialog.querySelector('[data-error]').textContent.includes('partial transfer')&&!field('bucket').disabled,'cancel terminal state not exposed');
  api.open(bucket);fill();fail=true;form.requestSubmit();await tick();
  check(dialog.querySelector('[data-error]').textContent.includes('not empty')&&!field('bucket').disabled,'START error stranded disabled form');
  const retry=starts.at(-1);form.requestSubmit();await tick();check(starts.at(-1)===retry,'unchanged rejected retry replaced job identity');
  fail=false;form.requestSubmit();await tick();api.clear();pending(new Uint8Array());await tick();api.open(bucket);await tick();
  check(!field('bucket').disabled&&dialog.querySelector('[data-cancel]').hidden&&field('password').value==='','late START crossed cleared session');
  api.clear();dialog.remove();
 },cfg.source);
 console.log('bucket transfer dialog reopen/cancel/error/late-session/u64 guards verified');
}finally{await browser.close()}
