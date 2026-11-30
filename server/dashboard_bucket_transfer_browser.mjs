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
}finally{await browser.close()}
