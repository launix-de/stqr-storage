// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
const require=createRequire(import.meta.url),{chromium}=require(process.env.STQR_TEST_BROWSER_MODULE);
let input='';for await(const chunk of process.stdin)input+=chunk;
const cfg=JSON.parse(input),browser=await chromium.launch({executablePath:process.env.STQR_TEST_BROWSER_EXECUTABLE??'/usr/bin/google-chrome',headless:true,args:['--no-sandbox']});
try{
 const page=await browser.newPage({locale:'de-DE'}),errors=[];page.on('pageerror',e=>errors.push(e.message));
 await page.goto(cfg.url);await page.locator('#username').fill(cfg.username);await page.locator('#password').fill(cfg.password);await page.locator('#login-form button[type=submit]').click();
 async function openBucket(id,copies,inherit){
  await page.locator('[data-view="buckets"]').click();
  await page.locator(`[data-bucket-edit="${id}"]:enabled`).click();
  const field=page.locator('#bucket-replicas');
  assert.equal(await field.inputValue(),copies);
  assert.equal(await page.locator('#bucket-inherit-replicas').isChecked(),inherit);
  assert.equal(await field.isEditable(),!inherit);
  assert.equal(await field.getAttribute('min'),'1');
  assert.doesNotMatch(await page.locator('#bucket-create-dialog').textContent(),/Single-Node/);
  assert.match(await page.locator('#bucket-replicas-note').textContent(),/Minimum der PG: 1/);
 }
 async function close(){await page.locator('[data-close="bucket-create-dialog"]').last().click();await page.locator('#bucket-create-dialog').waitFor({state:'hidden'})}
 if(!cfg.verifyOnly){
  await openBucket(cfg.bucket,'1',true);
  await page.locator('#bucket-inherit-replicas').uncheck();await page.locator('#bucket-replicas').fill('2');
  await close();
  // Cancel must not publish the staged replica count or modify the shared PG.
  await openBucket(cfg.bucket,'1',true);
  await page.locator('#bucket-inherit-replicas').uncheck();await page.locator('#bucket-replicas').fill('2');
  await page.locator('#bucket-create-submit').click();try{await page.locator('#bucket-create-dialog').waitFor({state:'hidden'})}catch(e){throw Error(`${e.message}\nserver=${await page.locator('#bucket-create-error').textContent()}\ncapacity=${await page.locator('#bucket-quota-capacity').textContent()}\ninvalid=${await page.locator('#bucket-create-form :invalid').count()}\npage=${errors.join(';')}`)}
 }
 await openBucket(cfg.bucket,'2',false);await close();
 await openBucket(cfg.shared,'1',true);await close();
 assert.deepEqual(errors,[]);
 console.log('Bucket override retains its PG minimum, cancel preserves policy, other buckets keep one copy'+(cfg.verifyOnly?' after peer restart.':'.'));
}finally{await browser.close()}
