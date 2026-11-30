// SPDX-License-Identifier: GPL-3.0-only
import {Writer,Reader,newID} from './protocol.js';
import {parseBucketPage} from './bucket-codec.js';
import {formatBytes} from './numbers.js';
import {configureDialog} from './dialogs.js';
const START=0x2043,STATUS=0x2044,CANCEL=0x2045;
function decodeState(raw){const reader=new Reader(raw);const state=parseBucketPage(reader.text());reader.done();return state}

export function setupBucketTransfer({connection,toast}){
 const dialog=document.createElement('dialog');dialog.id='bucket-transfer-dialog';
 dialog.innerHTML=`<form><div class="dialog-heading"><h2>Bucket übertragen</h2><button type="button" class="icon-button" data-close aria-label="Schließen">×</button></div><p data-source></p><p class="field-note">Quelle und Ziel müssen ausgehängt sein. Der Ziel-Bucket darf noch keine Objekte enthalten.</p><label>Ziel-Server<input name="endpoint" type="url" placeholder="http://stqr:7419" required autocomplete="off"></label><label>Benutzername<input name="username" required autocomplete="off"></label><label>Passwort<input name="password" type="password" required autocomplete="new-password"></label><label>Ziel-Bucket<input name="bucket" required autocomplete="off"></label><label class="checkbox-option"><input name="create" type="checkbox"><span>Ziel-Bucket neu anlegen</span></label><p class="field-note">Neue Buckets eines Users müssen mit dessen Benutzernamen und einem Bindestrich beginnen.</p><p data-progress role="status"></p><p data-error class="error" role="alert"></p><div class="dialog-actions"><button type="button" class="secondary" data-cancel hidden>Übertragung abbrechen</button><button type="button" class="secondary" data-close>Schließen</button><button type="submit" class="primary">Übertragen</button></div></form>`;
 document.body.append(dialog);configureDialog(dialog);
 const form=dialog.querySelector('form'),field=name=>form.elements.namedItem(name);
 const submit=dialog.querySelector('[type=submit]'),progress=dialog.querySelector('[data-progress]');
 const error=dialog.querySelector('[data-error]'),cancel=dialog.querySelector('[data-cancel]');
 const active=new Map(); // IDs/nonsecret form values only; never retain passwords.
 let source,job,poll,scope,signature,epoch=0,session=0;
 function busy(value){for(const name of ['endpoint','username','password','bucket','create'])field(name).disabled=value;submit.disabled=value;cancel.hidden=!value}
 function stop(){clearTimeout(poll);poll=undefined}
 dialog.querySelectorAll('[data-close]').forEach(button=>button.onclick=()=>dialog.close());
 dialog.addEventListener('close',()=>{epoch++;stop();field('password').value='';signature=undefined});
 async function refresh(){
  if(!job||!dialog.open)return;
  const expected=job,owner=scope,generation=epoch,sourceID=source.id;
  try{
   const state=decodeState(await owner.request(STATUS,new Writer().id(expected).bytes()));
   if(generation!==epoch||job!==expected||!dialog.open)return;
   const label=state.state==='fulfilled'?'Abgeschlossen':state.state==='failed'?'Fehlgeschlagen':'Wird übertragen';
   progress.textContent=`${state.objects??0} Objekte · ${formatBytes(state.bytes??0)} · ${label}`;
   if(state.state==='running'){poll=setTimeout(refresh,1000);return}
   active.delete(sourceID);busy(false);field('password').value='';job=null;
   if(state.error)error.textContent=state.error;else toast('Bucket wurde übertragen.');
  }catch(failure){
   if(generation!==epoch||job!==expected||!dialog.open)return;
   error.textContent=failure.message;poll=setTimeout(refresh,3000);
  }
 }
 form.addEventListener('submit',async event=>{
  event.preventDefault();if(!source)return;
  error.textContent='';const owner=connection(),sourceID=source.id,generation=epoch,identity=session;
  const request={endpoint:field('endpoint').value.trim(),username:field('username').value,password:field('password').value,bucket:field('bucket').value.trim(),create:field('create').checked};
  const current=JSON.stringify([sourceID,request]);if(signature!==current){signature=current;job=newID()}
  const id=job;scope=owner;busy(true);
  try{
   const writer=new Writer().u16(1).id(sourceID).text(request.endpoint).text(request.username).text(request.password).text(request.bucket).bool(request.create);
   await owner.request(START,writer.bytes(),id);
   if(session!==identity||connection()!==owner)return;
   active.set(sourceID,{id,owner,endpoint:request.endpoint,username:request.username,bucket:request.bucket,create:request.create});
   if(generation!==epoch||job!==id)return;
   signature=undefined;field('password').value='';await refresh();
  }catch(failure){if(generation===epoch&&job===id){error.textContent=failure.message;busy(false)}}
 });
 cancel.onclick=async()=>{
  if(!job)return;const expected=job,generation=epoch,owner=scope;
  try{await owner.request(CANCEL,new Writer().id(expected).bytes());if(generation===epoch&&job===expected){stop();await refresh()}}
  catch(failure){if(generation===epoch&&job===expected)error.textContent=failure.message}
 };
 return {
  open(bucket){
   epoch++;stop();source=bucket;job=null;signature=undefined;form.reset();busy(false);progress.textContent='';error.textContent='';
   dialog.querySelector('[data-source]').textContent=`Quelle: ${bucket.name}`;field('bucket').value=bucket.name;
   const previous=active.get(bucket.id);
   if(previous){job=previous.id;scope=previous.owner;for(const name of ['endpoint','username','bucket'])field(name).value=previous[name];field('create').checked=previous.create;busy(true)}
   dialog.showModal();if(previous)refresh();else field('endpoint').focus();
  },
  clear(){session++;epoch++;active.clear();stop();dialog.close();source=null;job=null;signature=undefined;field('password').value=''}
 };
}
