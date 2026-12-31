// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
const require=createRequire(import.meta.url),{chromium}=require(process.env.STQR_TEST_BROWSER_MODULE);
let raw='';for await(const chunk of process.stdin)raw+=chunk;const cfg=JSON.parse(raw);
const browser=await chromium.launch({executablePath:process.env.STQR_TEST_BROWSER_EXECUTABLE??'/usr/bin/google-chrome',headless:true,args:['--no-sandbox']});
try{
 const page=await browser.newPage({locale:'de-DE'});page.setDefaultTimeout(12000);const errors=[];page.on('pageerror',e=>errors.push(e.message));
 await page.goto(cfg.url);await page.locator('#username').fill(cfg.username);await page.locator('#password').fill(cfg.password);await page.locator('#login-form button[type=submit]').click();await page.locator('[data-view=users]').click();
 const quotaCell=page.locator(`[data-user-quota-value="${cfg.user}"]`);await quotaCell.waitFor();assert.equal(await quotaCell.textContent(),'0 B');
 const open=async()=>{await page.locator('[data-user-quota="'+cfg.user+'"]').click();const d=page.locator('dialog').filter({has:page.locator('[data-bytes]')});await d.locator('[data-save]:enabled').waitFor();return d};
 let d=await open();
 const pg=d.locator('[data-prefix-group]');
 assert.equal(await pg.inputValue(),'ff5354515244454641554c5401000000');
 assert.equal(await pg.locator('option[value="53545152535953504701000000000000"]').count(),0);
 await pg.selectOption(cfg.group);
 await d.locator('[data-save]:enabled').waitFor();
 assert.equal(await d.locator('[data-bytes]').inputValue(),'0B');
 await d.locator('[data-bytes]').fill('2M');await d.locator('[data-bytes]').dispatchEvent('input');const selected=await d.locator('[data-range]').inputValue();assert.ok(Number(selected)>0);await d.locator('[data-save]').click();await d.waitFor({state:'hidden'});assert.equal(await quotaCell.textContent(),'2 MiB');
 d=await open();assert.equal(await pg.inputValue(),cfg.group);assert.equal(await d.locator('[data-bytes]').inputValue(),'2M');if(cfg.screenshot)await page.screenshot({path:cfg.screenshot});await d.locator('[data-bytes]').fill('1P');await d.locator('[data-bytes]').dispatchEvent('input');assert.equal(await d.locator('[data-save]').isDisabled(),true);assert.match(await d.locator('[data-error]').textContent(),/Maximal/);await d.locator('[data-bytes]').fill('1234567B');await d.locator('[data-bytes]').dispatchEvent('input');assert.equal(await d.locator('[data-save]').isDisabled(),false);const custom=await d.locator('[data-range]').inputValue();await d.locator('[data-range]').dispatchEvent('input');const customText=await d.locator('[data-bytes]').inputValue();assert.equal(await d.locator('[data-range]').inputValue(),custom);assert.notEqual(customText,'0B');await d.locator('[data-range]').fill('0');await d.locator('[data-range]').dispatchEvent('input');assert.equal(await d.locator('[data-bytes]').inputValue(),'0B');
 const maximum=await d.locator('[data-range]').getAttribute('max');assert.ok(Number(maximum)>0);await d.locator('[data-range]').fill(maximum);await d.locator('[data-range]').dispatchEvent('input');assert.notEqual(await d.locator('[data-bytes]').inputValue(),'0B');
 await d.locator('[data-unlimited]').check();await d.locator('[data-save]').click();await d.waitFor({state:'hidden'});assert.equal(await quotaCell.textContent(),'Unbegrenzt');d=await open();assert.equal(await d.locator('[data-unlimited]').isChecked(),true);assert.deepEqual(errors,[]);
 console.log('quota pretty slider, units, zero, exact max and unlimited persistence verified');
}finally{await browser.close()}
