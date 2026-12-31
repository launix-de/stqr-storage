// SPDX-License-Identifier: GPL-3.0-only
import {createRequire} from 'node:module';
import {readFile} from 'node:fs/promises';
const require=createRequire(import.meta.url),{chromium}=require(process.env.STQR_TEST_BROWSER_MODULE);
const i18n=await readFile(new URL('./dashboard/i18n.js',import.meta.url));
const source=Buffer.from((await readFile(new URL('./dashboard/endless.js',import.meta.url),'utf8')).replace('./i18n.js','data:text/javascript;base64,'+i18n.toString('base64')));
const moduleURL='data:text/javascript;base64,'+source.toString('base64');
const browser=await chromium.launch({executablePath:process.env.STQR_TEST_BROWSER_EXECUTABLE,headless:true,args:['--no-sandbox']});
try{
 const page=await browser.newPage({viewport:{width:1280,height:800}});
 const result=await page.evaluate(async moduleURL=>{
  const {EndlessList}=await import(moduleURL),NativeObserver=IntersectionObserver;
  let captured,releaseCallback,firstResolve,calls=0;
  // Retain a genuinely observed entry across first-page rendering. Observer
  // entries describe their observation time, not the later delivery geometry.
  globalThis.IntersectionObserver=class{
   constructor(callback,options){this.native=new NativeObserver((entries,observer)=>{
    const positive=entries.find(entry=>entry.isIntersecting);
    if(positive&&!captured){captured={top:positive.boundingClientRect.top,intersect:positive.isIntersecting};releaseCallback=()=>callback(entries,observer)}
    else callback(entries,observer);
   },options)}
   observe(target){this.native.observe(target)}
   disconnect(){this.native.disconnect()}
  };
  const container=document.createElement('section'),rows=document.createElement('div');container.style.marginTop='100px';container.append(rows);document.body.append(container);
  const first=new Promise(resolve=>{firstResolve=resolve});
  const render=items=>items.map(item=>{const row=document.createElement('div');row.style.height='40px';row.textContent=item.id;return row});
  const list=new EndlessList({container,visible:()=>!container.hidden,fetchPage:()=>{calls++;return calls===1?first:Promise.resolve({items:Array.from({length:50},(_,i)=>({id:String(i+50)})),next:''})},onUpdate(items,{append,added}){if(append)rows.append(...render(added));else rows.replaceChildren(...render(items))}});
  const until=async predicate=>{const deadline=performance.now()+3000;while(!predicate()){if(performance.now()>deadline)throw Error('Real observer condition did not complete');await new Promise(requestAnimationFrame)}};
  try{
   const initial=list.reset();await until(()=>!!releaseCallback);
   firstResolve({items:Array.from({length:50},(_,id)=>({id:String(id)})),next:'50'});
   await initial;await new Promise(requestAnimationFrame);await new Promise(requestAnimationFrame);
   const before={calls,rows:list.items.length,currentTop:list.sentinel.getBoundingClientRect().top,viewport:innerHeight},firstRow=rows.firstElementChild;
   if(before.calls!==1||before.rows!==50||before.currentTop<=before.viewport+400)throw Error('Fixture did not isolate an offscreen completed first page');
   releaseCallback();await new Promise(requestAnimationFrame);
   if(calls!==1)throw Error('Queued stale observer fetched an offscreen page: '+JSON.stringify({captured,before,calls,currentTop:list.sentinel.getBoundingClientRect().top}));
   list.sentinel.scrollIntoView();await until(()=>calls===2&&list.items.length===100);
   if(rows.firstElementChild!==firstRow||rows.children.length!==100||rows.lastElementChild.textContent!=='99')throw Error('Real scroll did not append the exact second page without rebuilding');
   return {captured,before,after:{calls,rows:list.items.length,firstRowRetained:true}};
  }finally{list.destroy();globalThis.IntersectionObserver=NativeObserver}
 },moduleURL);
 console.log('STALE_NATIVE_OBSERVER_OK '+JSON.stringify(result));
}finally{await browser.close()}
