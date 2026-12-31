// SPDX-License-Identifier: GPL-3.0-only
import {createRequire} from 'node:module';
const require=createRequire(import.meta.url),{chromium}=require(process.env.STQR_TEST_BROWSER_MODULE);
let input='';for await(const chunk of process.stdin)input+=chunk;
const cfg=JSON.parse(input),browser=await chromium.launch({executablePath:process.env.STQR_TEST_BROWSER_EXECUTABLE??'/usr/bin/google-chrome',headless:true,args:['--no-sandbox']});
try{
 const context=await browser.newContext({locale:'de-DE',timezoneId:'Europe/Berlin'});await context.grantPermissions(['clipboard-read','clipboard-write'],{origin:cfg.url});
 const page=await context.newPage();await page.clock.setFixedTime(new Date('2026-11-30T14:05:59+01:00'));await page.goto(cfg.url);
 await page.locator('#username').fill(cfg.username);await page.locator('#password').fill(cfg.password);await page.locator('#login-form button[type=submit]').click();await page.locator('[data-view="buckets"]').click();
 const id=cfg.id,button=page.locator(`[data-copy-bucket-name="${id}"]`);await button.waitFor();
 if(await button.textContent()!=='Name kopieren')throw Error('Wrong name-copy button label');
 await button.click();if(await page.evaluate(()=>navigator.clipboard.readText())!==cfg.name)throw Error('Clipboard API copied wrong name');
 if(await page.locator('#bucket-create-dialog').evaluate(e=>e.open))throw Error('Copy opened settings');
 // Ordinary intranet HTTP has no Clipboard API. Exercise the actual fallback.
 await page.evaluate(async()=>{await navigator.clipboard.writeText('fallback-control');window.readClipboard=navigator.clipboard.readText.bind(navigator.clipboard);if(await window.readClipboard()!=='fallback-control')throw Error('Clipboard control failed');Object.defineProperty(navigator,'clipboard',{configurable:true,value:undefined})});
 await button.click();if(await page.evaluate(()=>window.readClipboard())!==cfg.name)throw Error('HTTP fallback copied wrong name');
 const code=page.locator(`[data-bucket="${id}"] .bucket-id code`);if(await code.textContent()!==id || await code.evaluate(e=>getComputedStyle(e).userSelect)!=='text')throw Error('ID is not selectable');
 await code.click();if(await page.locator('#bucket-create-dialog').evaluate(e=>e.open))throw Error('Selecting ID opened settings');
 await page.evaluate(()=>{document.execCommand=()=>false});await button.click();await page.getByText('Kopieren nicht möglich.',{exact:false}).waitFor();
 // Exercise the distinct right-hand action through the actual WebSocket codec.
 await page.locator(`[data-bucket-action="clone"][data-id="${id}"]`).click();
 const expected=cfg.name+'-2026-11-30_14-05';
 if(await page.locator('#bucket-new-name').inputValue()!==expected)throw Error('Missing minute-accurate local backup name');
 await page.locator('#bucket-action-submit').click();
 await page.locator('#bucket-action-dialog:not([open]), #bucket-action-error:not(:empty)').first().waitFor({state:'attached'});
 const error=await page.locator('#bucket-action-error').textContent();if(error)throw Error('COW backup failed: '+error);
 await page.locator('[data-bucket-edit]').filter({hasText:expected}).waitFor();
 console.log('Bucket-name clipboard API and HTTP fallback, selectable ID, timestamped COW backup and native response passed');
}finally{await browser.close()}
