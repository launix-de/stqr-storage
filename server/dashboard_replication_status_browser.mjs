// SPDX-License-Identifier: GPL-3.0-only
import {createRequire} from 'node:module';
const require=createRequire(import.meta.url),{chromium}=require(process.env.STQR_TEST_BROWSER_MODULE);
let input='';for await(const chunk of process.stdin)input+=chunk;
const cfg=JSON.parse(input),browser=await chromium.launch({executablePath:process.env.STQR_TEST_BROWSER_EXECUTABLE??'/usr/bin/google-chrome',headless:true,args:['--no-sandbox']});
try{
 const page=await browser.newPage({locale:'de-DE'});
 await page.goto(cfg.url);await page.locator('#username').fill(cfg.username);await page.locator('#password').fill(cfg.password);await page.locator('#login-form button[type=submit]').click();
 await page.locator('[data-view="buckets"]').click();
 const row=page.locator(`[data-bucket="${cfg.bucket}"]`),warning=row.locator('[data-replication-warning]');await warning.waitFor();
 if(!(await warning.textContent()).includes('2/3 Kopien'))throw Error('Actual/target copy count missing');
 if(!(await row.locator('.state-badge').getAttribute('class')).includes('failed'))throw Error('Deficient bucket is not marked red');
 await page.locator('[data-view="groups"]').click();
 const group=page.locator('#pg-rows tr').filter({has:page.locator(`[data-edit-pg="${cfg.group}"]`)});
 await group.locator('[data-pg-replication-warning]').waitFor();
 await group.locator('[data-edit-pg]').click();
 if(await page.locator('#pg-replicas').inputValue()!=='3')throw Error('Requested copy count was silently reduced');
 console.log('Cached 2/3 copy deficit renders a red bucket and PG warning; requested count remains three.');
}finally{await browser.close()}
