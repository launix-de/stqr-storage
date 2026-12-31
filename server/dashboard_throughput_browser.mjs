// SPDX-License-Identifier: GPL-3.0-only
import {createRequire} from 'node:module';
import {mkdir} from 'node:fs/promises';
import {join} from 'node:path';
const require=createRequire(import.meta.url),{chromium}=require(process.env.STQR_TEST_BROWSER_MODULE);
let input='';for await(const chunk of process.stdin)input+=chunk;
const config=JSON.parse(input),browser=await chromium.launch({executablePath:process.env.STQR_TEST_BROWSER_EXECUTABLE??'/usr/bin/google-chrome',headless:true,args:['--no-sandbox']});
const output=process.env.STQR_TEST_BROWSER_OUTPUT_DIR??join(process.cwd(),'browser-output');await mkdir(output,{recursive:true});
// Physical occupancy and logical accounting can have different readiness. The
// primary amount/title belongs to physical usage; an unknown logical subtotal
// is not evidence that the physical measurement is missing. This fixture owns
// object data, so require a positive count without equating physical/logical bytes.
async function assertUnlimitedPhysicalUsage(usage,minimumBytes){
 const amount=usage.locator('.usage-label strong'),text=await usage.innerText(),title=await amount.getAttribute('title');
 const match=/^(\d+) Bytes belegt$/.exec(title??'');
 if(!text.includes('Unbegrenzt')||!text.includes('Physisch belegt')||!match||BigInt(match[1])<minimumBytes||!/[0-9].*(?:B|KiB|MiB|GiB|TiB)/.test(await amount.innerText()))throw Error('Unlimited bucket physical occupancy missing: '+text);
 if(await usage.locator('[role="progressbar"]').count())throw Error('Unlimited bucket displays a fabricated capacity percentage');
}
async function checkUnlimitedOccupancyControls(page){
 await page.evaluate(async()=>{
  const {quotaUsageBase}=await import('/assets/buckets.js'),{defaultBucketPolicy}=await import('/assets/bucket-codec.js');
  const root=document.createElement('div');root.id='occupancy-contract-controls';root.hidden=true;
  const base={name:'occupancy-control',policy:defaultBucketPolicy()};base.policy.limits.quota_accounting='logical';
  const controls=[['physical-known-logical-unknown','8192',null],['physical-known-logical-known','8192','4096'],['physical-missing-logical-known',null,'8192'],['physical-and-logical-missing',null,null],['physical-zero-with-owned-object','0','4096']];
  for(const [id,physical,logical]of controls){const item=document.createElement('div');item.id=id;item.innerHTML=quotaUsageBase({...base,occupied_physical_bytes:physical,used_bytes:logical},String);root.append(item)}
  document.body.append(root);
 });
 try{
  for(const id of ['physical-known-logical-unknown','physical-known-logical-known'])await assertUnlimitedPhysicalUsage(page.locator('#occupancy-contract-controls #'+id+' .bucket-usage'),1n);
  const unknown=await page.locator('#occupancy-contract-controls #physical-known-logical-unknown').innerText();
  if(!unknown.includes('logische Belegung nicht verfügbar'))throw Error('Control did not preserve unknown logical information');
  for(const id of ['physical-missing-logical-known','physical-and-logical-missing','physical-zero-with-owned-object']){
   let rejected=false;try{await assertUnlimitedPhysicalUsage(page.locator('#occupancy-contract-controls #'+id+' .bucket-usage'),1n)}catch(error){if(!error.message.startsWith('Unlimited bucket physical occupancy missing:'))throw error;rejected=true}
   if(!rejected)throw Error('Missing physical occupancy control was accepted: '+id);
  }
  console.log('Unlimited physical occupancy controls passed: known/unknown logical usage, missing physical usage and positive physical counter for owned data.');
 }finally{await page.locator('#occupancy-contract-controls').evaluate(root=>root.remove())}
}
try{
 const page=await browser.newPage({locale:'de-DE',bypassCSP:true,viewport:{width:1700,height:1050}}),errors=[];page.on('pageerror',e=>errors.push(e.message));
 await page.goto(config.url);await page.locator('#username').fill(config.username);await page.locator('#password').fill(config.password);await page.locator('#login-form button[type=submit]').click();
 // Both volume storage-access rates must be nonzero; mmap reads are included
 // once alongside positioned reads, without claiming physical-device traffic.
 await page.waitForFunction(id=>{const cell=document.querySelector(`[data-volume="${id}"] .io-rates`),rates=cell?.querySelectorAll('strong');return rates?.length===2&&[...rates].every(r=>!r.textContent.includes('—')&&r.textContent!=='0 B/s'&&r.parentElement.querySelector('.rate-average')?.textContent.startsWith('ø '))},config.volume);
 await page.waitForFunction(id=>{const summary=document.querySelector('#volume-error-summary'),node=document.querySelector(`.node-row[data-node] [data-error-rate]`),volume=document.querySelector(`[data-volume="${id}"] [data-error-rate]`);return [summary,node,volume].every(item=>item?.textContent.includes('Fehler/s')&&item.querySelector('.rate-average'))},config.volume);
 const tooltip=await page.locator(`[data-volume="${config.volume}"] .io-rates`).getAttribute('title');
 if(!tooltip?.includes('RAM/mmap')||!tooltip.includes('kein Datenträger-I/O'))throw Error('Volume access metric is mislabeled as physical disk I/O');
 const layout=await page.locator('#metric-read').evaluate(element=>{
  const current=element.querySelector('.rate-current'),average=element.querySelector('.rate-average');
  return {bold:Number(getComputedStyle(current).fontWeight),normal:Number(getComputedStyle(average).fontWeight),below:average.getBoundingClientRect().top>=current.getBoundingClientRect().bottom,text:element.textContent};
 });
 if(layout.bold<600||layout.normal>400||!layout.below||/Intervall|abgeschlossen/.test(layout.text))throw Error('Rate layout must show a bold value and a normal-weight average below: '+JSON.stringify(layout));
 await page.screenshot({path:join(output,'stqr-throughput-volumes.png')});
 await page.locator('[data-view="buckets"]').click();
 await page.waitForFunction(id=>{const cell=document.querySelector(`[data-bucket-throughput="${id}"]`);return cell&&!cell.textContent.includes('—')&&!cell.textContent.includes(' 0 B/s')&&cell.querySelectorAll('.rate-average').length===2},config.bucket);
 await page.screenshot({path:join(output,'stqr-throughput-buckets.png')});
 const occupancy=page.locator(`[data-bucket="${config.bucket}"] .bucket-usage`);
 await occupancy.waitFor();
 await assertUnlimitedPhysicalUsage(occupancy,1n);
 await checkUnlimitedOccupancyControls(page);

 const lateID=await page.evaluate(async source=>{
  const session=await(await fetch('/api/session')).json();const {NodeConnection,newID}=await import('/assets/protocol.js');
  return new Promise((resolve,reject)=>{const c=new NodeConnection(session.csrf_token,()=>{},()=>{});c.onOpen=async()=>{try{const original=(await c.listBuckets()).buckets.find(b=>b.id===source);const id=newID();await c.createBucket({...original,id,name:'late-created-bucket',grants:[]});resolve(id)}catch(e){reject(e)}finally{c.stop()}}});
 },config.bucket);
 await page.locator(`[data-bucket="${lateID}"]`).waitFor({timeout:12000});

 await page.locator('[data-view="users"]').click();
 await page.waitForFunction(()=>document.querySelectorAll('#user-rows [data-user]').length===4);
 await page.waitForFunction(()=>{const rows=[...document.querySelectorAll('#user-rows [data-user-throughput]')];return rows.length===4&&rows.every(r=>!r.textContent.includes('—')&&r.querySelectorAll('.rate-average').length===2)});
 const admin=page.locator(`[data-user="${config.user}"]`);
 if((await admin.locator('[data-user-throughput]').innerText()).includes('Schreiben 0 B/s'))throw Error('Active user throughput missing');

 await page.waitForFunction(()=>['read','write'].every(key=>{const metric=document.querySelector('#user-metric-'+key);return ['.rate-current','.rate-average'].every(selector=>{const text=metric.querySelector(selector)?.textContent;return text&&!text.includes('—')&&!text.endsWith('0 B/s')})}));
 if(await page.locator('#user-metric-count').textContent()!=='4')throw Error('User summary has the wrong total count');
 for(const key of ['read','write'])if((await page.locator('#user-metric-'+key+'-total').textContent())==='—')throw Error('Cumulative user '+key+' total is missing');
 await page.screenshot({path:join(output,'stqr-throughput-users.png')});
 if(errors.length)throw Error(errors.join('\n'));
 console.log('Nonzero volume storage-access and logical bucket/user rates, unlimited occupancy and all-user summaries render correctly; labels distinguish RAM/mmap from disk I/O.');
}finally{await browser.close()}
