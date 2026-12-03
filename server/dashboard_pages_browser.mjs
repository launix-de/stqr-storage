// SPDX-License-Identifier: GPL-3.0-only
import {createRequire} from 'node:module';
import {Reader} from './dashboard/protocol.js';
const require=createRequire(import.meta.url),{chromium}=require(process.env.STQR_TEST_BROWSER_MODULE);
let input='';for await(const chunk of process.stdin)input+=chunk;
const cfg=JSON.parse(input),browser=await chromium.launch({executablePath:process.env.STQR_TEST_BROWSER_EXECUTABLE??'/usr/bin/google-chrome',headless:true,args:['--no-sandbox']});
let page,phase='login';const protocol=new Map;let protocolOverflow=0;
function protocolFrame(direction,payload){
 try{const r=new Reader(Buffer.isBuffer(payload)?payload:Buffer.from(payload));if(r.u8()!==1)return;const kind=r.u8(),opcode=r.u16();r.id();const status=direction==='received'&&kind===2?Number(r.v()):null,key=JSON.stringify([direction,kind,opcode,status]);if(protocol.has(key))protocol.set(key,protocol.get(key)+1);else if(protocol.size<64)protocol.set(key,1);else protocolOverflow++}catch{protocolOverflow++}
}
const bounded=text=>{let value=String(text);for(const secret of [cfg.username,cfg.password])if(secret)value=value.split(secret).join('[redacted]');return value.slice(0,512)};
const errors=[],ops=[];
try{
 page=await browser.newPage({bypassCSP:true,viewport:{width:1280,height:800}});
 page.on('pageerror',e=>errors.push(e.message));page.on('websocket',ws=>{ws.on('framesent',({payload})=>{const b=Buffer.from(payload);if(b.length>=4)ops.push(b.readUInt16LE(2));protocolFrame('sent',payload)});ws.on('framereceived',({payload})=>protocolFrame('received',payload))});
 await page.goto(cfg.url);await page.locator('#username').fill(cfg.username);await page.locator('#password').fill(cfg.password);await page.locator('#login-form button[type=submit]').click();
 phase='users-initial';await page.locator('[data-view="users"]').click();await page.waitForFunction(()=>document.querySelectorAll('#user-rows [data-user]').length===50);
 await page.evaluate(()=>window.firstUserRow=document.querySelector('#user-rows [data-user]'));
 phase='users-append';await page.locator('#users-view .endless-status').scrollIntoViewIfNeeded();await page.waitForFunction(()=>document.querySelectorAll('#user-rows [data-user]').length>=100);
 if(!await page.evaluate(()=>window.firstUserRow===document.querySelector('#user-rows [data-user]')))throw Error('Appending users rebuilt existing rows');
 if(await page.locator('#user-rows [data-user]').count()>=221)throw Error('User list eagerly drained every API page');
 phase='users-search';await page.locator('#user-search').fill('tenant-user-219');await page.waitForFunction(()=>document.querySelectorAll('#user-rows [data-user]').length===1&&document.querySelector('#user-rows').textContent.includes('tenant-user-219'));
 phase='buckets-initial';await page.locator('[data-view="buckets"]').click();await page.waitForFunction(()=>document.querySelectorAll('#bucket-rows [data-bucket]').length===50);
 await page.evaluate(()=>window.firstBucketRow=document.querySelector('#bucket-rows [data-bucket]'));
 phase='buckets-append';await page.locator('#buckets-view .endless-status').scrollIntoViewIfNeeded();await page.waitForFunction(()=>document.querySelectorAll('#bucket-rows [data-bucket]').length>=100);
 if(!await page.evaluate(()=>window.firstBucketRow===document.querySelector('#bucket-rows [data-bucket]')))throw Error('Appending buckets rebuilt existing rows');
 if(await page.locator('#bucket-rows [data-bucket]').count()>=221)throw Error('Bucket list eagerly drained every API page');
 phase='buckets-search';await page.locator('#bucket-search').fill('tenant-bucket-219');await page.waitForFunction(()=>document.querySelectorAll('#bucket-rows [data-bucket]').length===1&&document.querySelector('#bucket-rows').textContent.includes('tenant-bucket-219'));
 if(await page.locator('#nav-users-count').textContent()!=='221'||await page.locator('#nav-buckets-count').textContent()!=='221')throw Error('Sidebar counts show only the loaded page');
 if(ops.includes(0x2021)||ops.includes(0x2022))throw Error('Dashboard still requests an unbounded legacy list');
 if(errors.length)throw Error(errors.join('\n'));console.log('Cursor pages, append-only endless scroll, server search and total counts passed for users and buckets.');
}catch(error){
 try{
  const state=await page.evaluate(()=>{
   const list=kind=>{const view=document.querySelector(`#${kind}-view`),rows=[...document.querySelectorAll(`#${kind==='users'?'user':'bucket'}-rows [data-${kind==='users'?'user':'bucket'}]`)],sentinel=view?.querySelector('.endless-status'),rect=sentinel?.getBoundingClientRect();return {rows:rows.length,uniqueIDs:new Set(rows.map(row=>row.dataset[kind==='users'?'user':'bucket'])).size,hidden:view?.hidden,status:sentinel?.textContent?.slice(0,512),error:document.querySelector(`#${kind}-error`)?.textContent?.slice(0,512),sentinel:rect?{top:rect.top,bottom:rect.bottom,height:rect.height}:null}};
   return {users:list('users'),buckets:list('buckets'),view:document.querySelector('[data-view].selected')?.dataset.view,scroll:{x:scrollX,y:scrollY,height:innerHeight},loginError:document.querySelector('#login-error')?.textContent?.slice(0,512)};
  });
  for(const key of ['users','buckets']){state[key].status=bounded(state[key].status??'');state[key].error=bounded(state[key].error??'')}
  state.loginError=bounded(state.loginError??'');
  console.error('PAGINATION_DIAGNOSTIC '+JSON.stringify({phase,state,errors:errors.slice(-16).map(bounded),protocol:[...protocol].map(([key,count])=>({frame:JSON.parse(key),count})),protocolOverflow}));
 }catch{console.error('PAGINATION_DIAGNOSTIC '+JSON.stringify({phase,unavailable:true}))}
 throw error;
}finally{await browser.close()}
