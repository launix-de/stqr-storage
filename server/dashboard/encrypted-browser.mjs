// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';

const require=createRequire(import.meta.url),{chromium}=require(process.env.STQR_TEST_BROWSER_MODULE);
let input='';for await(const chunk of process.stdin)input+=chunk;
const cfg=JSON.parse(input);
const browser=await chromium.launch({executablePath:process.env.STQR_TEST_BROWSER_EXECUTABLE??'/usr/bin/google-chrome',headless:true,args:['--no-sandbox']});
try{
  const page=await browser.newPage(),errors=[];
  page.setDefaultTimeout(20000);
  page.on('pageerror',error=>errors.push(error.message));
  const login=async()=>{
    await page.goto(cfg.url);
    await page.locator('#username').fill(cfg.username);
    await page.locator('#password').fill(cfg.password);
    await page.locator('#login-form button[type=submit]').click();
    await page.locator('[data-view="buckets"]').click();
  };
  const lookup=async()=>page.evaluate(async name=>{
    const {NodeConnection}=await import('/assets/protocol.js');
    const session=await(await fetch('/api/session')).json();
    const connection=new NodeConnection(session.csrf_token,()=>{},()=>{});
    try{
      await new Promise(resolve=>connection.onOpen=resolve);
      const result=await connection.listBucketsPage('',100,name);
      return result.buckets.find(bucket=>bucket.name===name);
    }finally{connection.stop()}
  },cfg.bucketName);
  const unlock=async(userID,password)=>{
    await page.locator('#bucket-key-dialog').waitFor({state:'visible'});
    await page.locator('#bucket-key-user').selectOption(userID);
    await page.locator('#bucket-key-password').fill(password);
    await page.locator('#bucket-key-form button[type=submit]').click();
    await page.locator('#bucket-key-dialog').waitFor({state:'hidden'});
  };
  const logout=async()=>{
    await page.locator('#logout').click();
    await page.locator('#login').waitFor({state:'visible'});
  };
  await login();
  await page.locator('#add-bucket').click();
  await page.locator('#bucket-name').fill(cfg.bucketName);
  await page.waitForFunction(()=>!document.getElementById('bucket-create-submit').disabled);
  await page.locator('#bucket-format').selectOption('fs');
  await page.locator('#bucket-owner').selectOption(cfg.firstUserID);
  await page.locator('#bucket-encrypted').check();
  await page.locator('#bucket-create-submit').click();
  await unlock(cfg.firstUserID,cfg.firstPassword);
  await page.waitForFunction(()=>!document.getElementById('bucket-create-dialog').open||document.getElementById('bucket-create-error').textContent);
  const creationError=await page.locator('#bucket-create-error').textContent();
  if(creationError)throw Error('encrypted creation: '+creationError);
  let bucket=await lookup();
  assert.equal(bucket.encrypted,true);
  assert.equal(bucket.grants.length,1);
  assert.ok(bucket.grants[0].packed_key);
  await page.locator(`[data-bucket="${bucket.id}"] [data-format-bucket]`).click();
  await page.locator('[data-stqr-plugin="fs"] .fs-tree').waitFor({state:'attached'});
  await page.locator('.plugin-window > .dialog-heading button').click();

  // Every read starts in a separate context with no dashboard cookie or key cache.
  async function checkAccess(username,password,write=false){
    const reader=await browser.newPage();
    try{
      await reader.goto(cfg.url);
      const result=await reader.evaluate(async ({username,password,bucket,write})=>{
        const {Client}=await import('/assets/sdk/index.mjs');
        const c=await Client.connect({endpoint:location.origin,username,password,bucket,format:'fs'});
        try{
          const id='fe'.repeat(32);
          if(write){
            const empty=await c.append(id,new Uint8Array());
            if(empty.startOffset!==0n)throw Error('wrong empty append offset');
            const requestId=crypto.randomUUID().replaceAll('-','');
            for(let attempt=0;attempt<2;attempt++){
              const result=await c.append(id,new TextEncoder().encode('ABCDE'),{requestId});
              if(result.startOffset!==0n)throw Error('wrong append offset');
            }
            await c.sync();
          }
          for(const method of ['subscribe','invalidate']){
            const sub=await c[method](id,{ranged:true,offset:1n,length:2n});
            const snapshot=sub.snapshot();
            if(new TextDecoder().decode(snapshot.data)!=='BC'||snapshot.info.length!==5n)
              throw Error('wrong encrypted '+method+' window');
            await sub.close();
          }
          return new TextDecoder().decode((await c.get(id)).data);
        }finally{c.close()}
      },{username,password,bucket:bucket.id,write});
      assert.equal(result,'ABCDE');
    }finally{await reader.close()}
  }
  await checkAccess(cfg.firstUser,cfg.firstPassword,true);

  await logout();
  await login();
  await page.locator(`[data-bucket-edit="${bucket.id}"]`).click();
  await page.locator('#bucket-grant-add').click();
  await page.locator('[data-grant-row]:last-child [data-grant-user]').selectOption(cfg.secondUserID);
  await page.locator('[data-grant-row]:last-child [data-raw-grant]').check();
  await page.locator('[data-grant-row]:last-child [data-grant-level]').selectOption('15');
  const upgrade=page.locator('[data-grant-unlock]');
  await upgrade.waitFor({state:'visible'});
  bucket=await lookup();
  const rawGrant=bucket.grants.find(g=>g.user_id===cfg.secondUserID);
  assert.equal(rawGrant.permissions,15);
  assert.ok(!rawGrant.packed_key);
  await upgrade.click();
  await unlock(cfg.firstUserID,cfg.firstPassword);
  await upgrade.waitFor({state:'detached'});
  await page.waitForFunction(id=>{
    const rows=[...document.querySelectorAll('#bucket-grants [data-grant-row]')];
    return rows.length===2&&!rows.some(row=>row.querySelector('[data-grant-user]'));
  },cfg.secondUserID);
  await page.locator('[data-close="bucket-create-dialog"]').first().click();
  bucket=await lookup();
  assert.equal(bucket.grants.length,2);
  assert.ok(bucket.grants.every(grant=>grant.packed_key));
  assert.equal(bucket.grants.find(g=>g.user_id===cfg.secondUserID).permissions,rawGrant.permissions);
  const oldPacked=bucket.grants.find(grant=>grant.user_id===cfg.firstUserID).packed_key;

  await page.locator('[data-view="users"]').click();
  await page.locator('#user-search').fill(cfg.firstUserID);
  await page.locator(`[data-user-password="${cfg.firstUserID}"]`).click();
  await page.locator('#user-old-password').fill(cfg.firstPassword);
  await page.locator('#user-new-password').fill('encrypted-browser-new-password');
  await page.locator('#user-password-form button[type=submit]').click();
  await page.locator('#user-password-dialog').waitFor({state:'hidden'});
  bucket=await lookup();
  const oldDenied=await page.evaluate(async({username,password,bucket})=>{
    const {authorizationHeader}=await import('/assets/sdk/auth.mjs');
    const {authorization}=await authorizationHeader(location.origin,username,password);
    const response=await fetch('/api/bucket-connect',{method:'POST',credentials:'omit',
      headers:{Authorization:authorization,'X-STQR-Bucket':bucket,'X-STQR-Format':'fs'}});
    return response.status;
  },{username:cfg.firstUser,password:cfg.firstPassword,bucket:bucket.id});
  assert.equal(oldDenied,401);
  await checkAccess(cfg.secondUser,cfg.secondPassword);
  await checkAccess(cfg.firstUser,'encrypted-browser-new-password');
  assert.notEqual(bucket.grants.find(grant=>grant.user_id===cfg.firstUserID).packed_key,oldPacked);

  await logout();
  await login();
  await page.locator(`[data-bucket="${bucket.id}"] [data-format-bucket]`).click();
  await unlock(cfg.secondUserID,cfg.secondPassword);
  await page.locator('[data-stqr-plugin="fs"] .fs-tree').waitFor({state:'attached'});
  await page.locator('.plugin-window > .dialog-heading button').click();
  await logout();
  await login();
  await page.locator(`[data-bucket="${bucket.id}"] [data-format-bucket]`).click();
  await unlock(cfg.firstUserID,'encrypted-browser-new-password');
  await page.locator('[data-stqr-plugin="fs"] .fs-tree').waitFor({state:'attached'});
  await page.locator('.plugin-window > .dialog-heading button').click();
  assert.deepEqual(errors,[]);
  console.log('ENCRYPTED_BROWSER_OK: creation, two wrapped grants, password rewrap, format read and key eviction on logout');
}finally{await browser.close()}
