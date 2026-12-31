// SPDX-License-Identifier: GPL-3.0-only
import {gettext} from './i18n.js';
import {formatNumber,formatBytes,ratePairHTML} from './numbers.js';
import {entityRate,throughputHTML,userTrafficSummary,recordRateSnapshot,recordAccumulatorRates,sumRatePairs} from './throughput.js';
import {EndlessList,bindSearch} from './endless.js';
import {newID} from './protocol.js';
import {setupS3Keys} from './s3-keys.js';
import {setupUserQuota} from './user-quota.js';
import {newPublicCredential,openCredential,parsePublicCredential,sealForCredential} from './auth.js';
const $=id=>document.getElementById(id);
const hexBytes=id=>Uint8Array.from(id.match(/../g),part=>parseInt(part,16));
const hex=bytes=>Array.from(bytes,byte=>byte.toString(16).padStart(2,'0')).join('');
async function encryptedGrantsFor(admin,userID){
 const found=[];let after='';const seen=new Set();
 for(;;){
  const page=await admin.listBucketsPage(after,1000);
  for(const bucket of page.buckets??[]){
   if(!bucket.encrypted)continue;
   const grant=(bucket.grants??[]).find(item=>item.user_id===userID);
   if(grant?.packed_key)found.push({bucket,grant});
  }
  if(!page.next)return found;
  if(seen.has(page.next))throw Error(gettext("Ungültige Bucket-Folgeseite."));
  seen.add(page.next);after=page.next;
 }
}

// The public credential contains the random salt (also the operation ID).
// Keep it across dashboard reloads until the account change is confirmed.
export async function rotateUserPassword(admin,user,oldPassword,password){
 const grants=await encryptedGrantsFor(admin,user.id);
 const storageKey='stqr.rotation.'+user.id+'.'+user.public_key;
 let id=newID(),publicKey;
 if(grants.length){
  if(!oldPassword)throw Error(gettext("Für verschlüsselte Buckets wird das bisherige Passwort benötigt."));
  if(!user.public_key)throw Error(gettext("Öffentlicher Schlüssel des Benutzers fehlt."));
  const old=await newPublicCredential(oldPassword,parsePublicCredential(user.public_key).salt);
  if(old!==user.public_key)throw Error(gettext("Das bisherige Passwort passt nicht zum Benutzerkonto."));
  const pending=localStorage.getItem(storageKey);
  if(pending){
   const salt=parsePublicCredential(pending).salt;
   publicKey=await newPublicCredential(password,salt);
   if(publicKey!==pending)
    throw Error(gettext("Bitte die unterbrochene Änderung mit demselben neuen Passwort fortsetzen."));
   id=hex(salt);
  }
 }
 publicKey??=await newPublicCredential(password,hexBytes(id));
 if(grants.length){
  const changes=[];
  for(const {bucket,grant} of grants){
   let key;
   try{key=await openCredential(oldPassword,user.public_key,grant.packed_key)}
   catch{
    try{key=await openCredential(password,publicKey,grant.packed_key)}
    catch{throw Error(gettext("Bucket „{0}“ kann mit keinem der beiden Passwörter geöffnet werden.", bucket.name))}
    key.fill(0);continue;
   }
   try{changes.push([bucket.id,user.id,grant.permissions,newID(),hex(await sealForCredential(publicKey,key))])}
   finally{key.fill(0)}
  }
  const active=localStorage.getItem(storageKey);
  if(active&&active!==publicKey)throw Error(gettext("Eine andere Passwortänderung läuft bereits."));
  localStorage.setItem(storageKey,publicKey);
  for(const args of changes)await admin.grantBucket(...args);
  // Check all grants again, including any added during the catalog walk.
  for(const {bucket,grant} of await encryptedGrantsFor(admin,user.id)){
   try{(await openCredential(password,publicKey,grant.packed_key)).fill(0)}
   catch{throw Error(gettext("Bucket „{0}“ ist noch nicht mit dem neuen Passwort erreichbar.", bucket.name))}
  }
 }
 await admin.setUserCredential(user.id,publicKey,id);
 if(grants.length)localStorage.removeItem(storageKey);
}

export const formatUserQuota=value=>BigInt(value??0)===-1n?gettext("Unbegrenzt"):formatBytes(value??'0');
export function setupUserViews({connection,currentUsername,escape,toast,showView,requireLogin,openBucketCreate,onUserDeleted=()=>{},statsEntries=()=>[]}){
 let users=[],createRetry,selected,deleteRetry,loading=0,pageMeta={};
 const keys=setupS3Keys({connection});
 const quota=setupUserQuota({connection,toast,onSaved:(user,bytes,group)=>{
  const listed=users.find(item=>item.id===user.id);if(listed){listed.prefix_quota=String(bytes);if(group)listed.prefix_group=group;}
  const cell=[...$('user-rows').querySelectorAll('[data-user-quota-value]')].find(item=>item.dataset.userQuotaValue===user.id);
  if(cell)cell.textContent=formatUserQuota(bytes);
 }});
 const traffic=new Map();let trafficPoll;
 const roleRetries=new Map(),deleteJobs=new Map();
 const utf8=new TextEncoder();
 function passwordValid(input){input.setCustomValidity(utf8.encode(input.value).length>72?gettext("Das Passwort darf maximal 72 UTF-8-Bytes lang sein."):'');return input.reportValidity()}
 function render({append=false,added=users,loading=false}={}){
 if(loading){if(!users.length)$('user-rows').innerHTML=`<tr><td colspan="6" class="empty">${gettext("Benutzer werden geladen …")}</td></tr>`;return}
  $('user-count').textContent=formatNumber(pageMeta.total??users.length);$('nav-users-count').textContent=formatNumber(pageMeta.all_total??users.length);
  refreshSummary();
  const html=(append?added:users).map(u=>{
   const self=u.name===currentUsername(),job=deleteJobs.get(u.id),pending=job?.state==='pending';
   return `<tr data-user="${u.id}"><td><div class="user-cell"><span class="user-avatar">${escape(u.name.slice(0,1).toUpperCase())}</span><div><div class="volume-name">${escape(u.name)}${self?`<span class="system-label">${gettext("DU")}</span>`:''}</div><div class="volume-path">${escape(u.id)}</div></div></div></td><td><select class="user-role-select" data-user-role="${u.id}" ${self?`disabled title="${gettext("Die eigene Rolle kann nicht geändert werden")}"`:pending?'disabled':''} aria-label="${gettext("Rolle für {0}", escape(u.name))}"><option value="0" ${u.role===0?'selected':''}>${gettext("Benutzerkonto")}</option><option value="1" ${u.role===1?'selected':''}>${gettext("Administrator")}</option></select></td><td class="user-quota-cell" data-user-quota-value="${u.id}">${formatUserQuota(u.prefix_quota)}</td><td data-user-throughput="${u.id}">${userThroughput(u.id)}</td><td><span class="state-badge ${pending?'draining':job?.state==='failed'?'failed':u.disabled?'detached':''}"><i></i>${pending?gettext("Löschung ausstehend"):job?.state==='failed'?gettext("Löschung fehlgeschlagen"):u.disabled?gettext("Deaktiviert"):gettext("Aktiv")}</span>${job?.state==='failed'?'<div class="error deletion-error">'+escape(job.error)+'</div>':''}</td><td><div class="row-actions"><button class="row-action" data-user-quota="${u.id}" ${pending?'disabled':''}>${gettext("Kontingent")}</button><button class="row-action" data-user-s3="${u.id}" ${pending?'disabled':''}>${gettext("S3-Schlüssel")}</button><button class="row-action" data-user-password="${u.id}" ${pending?'disabled':''}>${gettext("Passwort ändern")}</button><button class="row-action danger-action" data-user-delete="${u.id}" ${self?`disabled title="${gettext("Das eigene Konto kann nicht gelöscht werden")}"`:pending?'disabled':''}>${job?.state==='failed'?gettext("Erneut versuchen"):gettext("Löschen")}</button></div></td></tr>`;
  }).join('');if(append)$('user-rows').insertAdjacentHTML('beforeend',html);else $('user-rows').innerHTML=html||`<tr><td colspan="6">${gettext("Keine passenden Benutzer.")}</td></tr>`;
  for(const select of document.querySelectorAll('[data-user-role]'))select.onchange=()=>changeRole(select);
  for(const b of document.querySelectorAll('[data-user-quota]'))b.onclick=()=>quota.open(users.find(u=>u.id===b.dataset.userQuota));
  for(const b of document.querySelectorAll('[data-user-s3]'))b.onclick=()=>keys.open(users.find(u=>u.id===b.dataset.userS3));
  for(const b of document.querySelectorAll('[data-user-password]'))b.onclick=()=>openPassword(b.dataset.userPassword);
  for(const b of document.querySelectorAll('[data-user-delete]'))b.onclick=()=>openDelete(b.dataset.userDelete);
 }
 $('user-rows').closest('.storage-panel').querySelector('.panel-heading').insertAdjacentHTML('beforeend',`<label class="search"><span>⌕</span><input id="user-search" placeholder="${gettext("Name oder ID suchen …")}" aria-label="${gettext("Benutzer durchsuchen")}"></label>`);
 const pager=new EndlessList({container:$('user-rows').closest('.storage-panel'),visible:()=>!$('users-view').hidden,fetchPage:(after,limit,query)=>trafficPage(connection(),after,limit,query),entries:page=>page.users,onUpdate:(items,state)=>{if(!state.loading){users=items;pageMeta=state.meta;observeTraffic(state.meta);scheduleTraffic()}render(state)},onError:e=>{$('users-error').textContent=e.message},onLoading:busy=>{$('refresh-users').disabled=busy}});
 async function load(){loading++;$('users-error').textContent='';return pager.reset($('user-search').value.trim())}

 async function trafficPage(scoped,after,limit,query,ids=[]){
  const page=await scoped.listUsersPage(after,limit,query,ids);
  const wanted=[...new Set([...users.map(user=>user.id),...page.users.map(user=>user.id)])];page.rateFrames=[];
  try{
   if(!wanted.length)page.rateFrames.push(await scoped.getRates());
   for(let start=0;start<wanted.length;start+=1000)page.rateFrames.push(await scoped.getRates(wanted.slice(start,start+1000)));
  }catch(error){page.ratesError=error.message}
  return page;
 }
 function observeTraffic(page){
  if(!page.node||!page.boot||!page.captured_ns)return;
  const snapshot={node:page.node,boot:page.boot,captured:BigInt(page.captured_ns),io:{logicalRead:page.read_bytes_total==null?null:BigInt(page.read_bytes_total),logicalWrite:page.write_bytes_total==null?null:BigInt(page.write_bytes_total)},users:page.users.map(u=>({id:u.id,io:{logicalRead:BigInt(u.read_bytes??0),logicalWrite:BigInt(u.write_bytes??0)}}))};
  const old=traffic.get(page.node);
  if(page.ratesError)$('users-error').textContent=page.ratesError;
  else if(old?.ratesError&&$('users-error').textContent===old.ratesError)$('users-error').textContent='';
  const entry=old??{};
  if(!old||snapshot.boot!==old.snapshot.boot||snapshot.captured>old.snapshot.captured)recordRateSnapshot(entry,snapshot);
  for(const rates of page.rateFrames??[])recordAccumulatorRates(entry,rates);
  const visible=new Set(users.map(user=>user.id));
  for(const id of Object.keys(entry.userRateFrames??{}))if(!visible.has(id))delete entry.userRateFrames[id];
  entry.ratesError=page.ratesError;
  traffic.set(page.node,entry);
 }
 function userThroughput(id){
  const nodes=new Set(statsEntries().map(e=>e.snapshot.node));
  if(!nodes.size)for(const node of traffic.keys())nodes.add(node);
  const rates=['logicalRead','logicalWrite'].map(key=>sumRatePairs([...nodes].map(node=>entityRate(traffic.get(node),'users',id,key))));
  return throughputHTML(...rates,true);
 }
 function refreshSummary(){
  const nodes=new Set(statsEntries().map(e=>e.snapshot.node));if(!nodes.size)for(const node of traffic.keys())nodes.add(node);
  const summary=userTrafficSummary([...nodes].map(node=>({node,entry:traffic.get(node)})));
  $('user-metric-count').textContent=formatNumber(pageMeta.all_total??users.length);
  $('user-metric-total').textContent=summary.read==null||summary.write==null?'—':formatBytes(summary.read+summary.write);
  $('user-metric-read').innerHTML=ratePairHTML(summary.readRate);$('user-metric-write').innerHTML=ratePairHTML(summary.writeRate);
  $('user-metric-read-total').textContent=formatBytes(summary.read);$('user-metric-write-total').textContent=formatBytes(summary.write);
 }
 function refreshThroughput(){refreshSummary();for(const cell of $('user-rows').querySelectorAll('[data-user-throughput]'))cell.innerHTML=userThroughput(cell.dataset.userThroughput)}
 function scheduleTraffic(){clearTimeout(trafficPoll);if(!$('users-view').hidden)trafficPoll=setTimeout(refreshTraffic,3000)}
 async function refreshTraffic(){
  if($('users-view').hidden)return;
  const seq=loading,ids=users.slice(0,1000).map(u=>u.id);
  try{
   const connectionNow=connection();
   const page=await trafficPage(connectionNow,'',Math.max(1,ids.length),'',ids);if(seq!==loading)return;observeTraffic(page);
   const local=page.node;
   const remoteNodes=new Set(statsEntries().map(e=>e.snapshot.node));remoteNodes.delete(local);
   for(const node of remoteNodes){
    try{const remote=await trafficPage(connectionNow.forNode(node),'',Math.max(1,ids.length),'',ids);if(seq===loading)observeTraffic(remote)}catch(error){if(seq===loading)$('users-error').textContent=error.message}
   }
  }catch(e){if(seq===loading)$('users-error').textContent=e.message}finally{if(seq===loading){refreshThroughput();scheduleTraffic()}}
 }
 const search=bindSearch($('user-search'),()=>load(),{onChange:()=>{loading++;pager.cancel()}});
 $('refresh-users').onclick=load;
 $('add-user').onclick=()=>{createRetry=null;$('user-add-form').reset();$('user-password').setCustomValidity('');$('user-add-error').textContent='';$('user-add-dialog').showModal();$('user-name').focus()};
 $('user-create-bucket').onchange=()=>{$('user-add-submit').textContent=$('user-create-bucket').checked?gettext("User anlegen & weiter"):gettext("User anlegen")};
 $('user-password').addEventListener('input',()=>passwordValid($('user-password')));
 $('user-new-password').addEventListener('input',()=>{passwordValid($('user-new-password'))});
 for(const id of ['user-add-dialog','user-password-dialog'])$(id).addEventListener('cancel',event=>{if($(id).querySelector('button[type=submit]')?.disabled)event.preventDefault()});
 $('user-add-dialog').addEventListener('close',()=>{$('user-password').value='';createRetry=null;$('user-add-submit').textContent=gettext("User anlegen")});
 $('user-password-dialog').addEventListener('close',()=>{$('user-old-password').value='';$('user-new-password').value=''});
 $('user-add-form').addEventListener('submit',async e=>{
  e.preventDefault();if(!passwordValid($('user-password')))return;
  const name=$('user-name').value,password=$('user-password').value,bucket=$('user-create-bucket').checked,role=$('user-admin').checked?1:0,signature=JSON.stringify([name,password,role]);
  if(createRetry?.signature!==signature)createRetry={signature,id:newID(),userID:newID()};
  const retry=createRetry;e.submitter.disabled=true;$('user-add-error').textContent='';
  try{await connection().createUser({id:retry.userID,name,role},password,retry.id);$('user-add-dialog').close();toast(gettext("User „{0}“ wurde angelegt.", name));await load();if(bucket)await openBucketCreate({name,userID:retry.userID});else await quota.open({id:retry.userID,name,role})}
  catch(e){$('user-add-error').textContent=e.message}finally{e.submitter.disabled=false}
 });
 async function changeRole(select){
  const user=users.find(u=>u.id===select.dataset.userRole),role=Number(select.value);if(!user||role===user.role)return;if(user.name===currentUsername()){select.value=String(user.role);return;}
  const signature=JSON.stringify([user.id,user.name,user.disabled,role]);let retry=roleRetries.get(user.id);if(retry?.signature!==signature){retry={signature,id:newID()};roleRetries.set(user.id,retry)}
  select.disabled=true;const old=user.role;
  try{await connection().setUserRole(user,role,retry.id);roleRetries.delete(user.id);user.role=role;toast(gettext("Rolle für „{0}“ geändert.", user.name));await load()}
  catch(e){select.value=String(old);toast(e.message,true);await load()}
  finally{select.disabled=false}
 }
 function openPassword(id){selected=users.find(u=>u.id===id);$('user-old-password').value='';$('user-new-password').value='';$('user-new-password').setCustomValidity('');$('user-password-description').textContent=gettext("Neues Passwort für „{0}“.", selected.name);$('user-password-note').textContent=gettext("Bei verschlüsselten Buckets werden zuerst alle Freigabeschlüssel im Browser mit dem bisherigen und neuen Passwort neu verpackt. Danach wird das Kontopasswort geändert.");$('user-password-error').textContent='';$('user-password-dialog').showModal();$('user-new-password').focus()}
 async function openOwnPassword(){
  showView('users');
  const search=$('user-search');
  search.value=currentUsername();
  await load();
  const self=users.find(user=>user.name===currentUsername());
  if(!self)throw Error(gettext("Das eigene Benutzerkonto wurde nicht gefunden."));
  openPassword(self.id);
 }
 $('user-password-form').addEventListener('submit',async e=>{
  e.preventDefault();if(!passwordValid($('user-new-password')))return;
  const user=selected,password=$('user-new-password').value,oldPassword=$('user-old-password').value;
  e.submitter.disabled=true;$('user-password-error').textContent='';
  try{
   await rotateUserPassword(connection(),user,oldPassword,password);
   $('user-password-dialog').close();if(user.name===currentUsername())requireLogin(gettext("Passwort geändert. Bitte mit dem neuen Passwort anmelden."));else toast(gettext("Passwort für „{0}“ wurde geändert.", user.name))
  }
  catch(e){if(user.name===currentUsername()&&!connection()){$('user-password-dialog').close();requireLogin(gettext("Verbindung beendet. Bitte mit dem neuen Passwort erneut anmelden; bei unklarem Ausgang das bisherige Passwort versuchen."))}else $('user-password-error').textContent=e.message}
  finally{e.submitter.disabled=false}
 });
 function openDelete(id){selected=users.find(u=>u.id===id);if(!selected||selected.name===currentUsername())return;deleteRetry=deleteJobs.get(id)??null;$('user-delete-buckets').checked=deleteRetry?.deleteBuckets??true;$('user-delete-description').textContent=gettext("Soll „{0}“ wirklich gelöscht werden?", selected.name);$('user-delete-error').textContent='';$('user-delete-dialog').showModal()}
 $('user-delete-form').addEventListener('submit',async e=>{
  e.preventDefault();const user=selected,owner=connection();if(!user||deleteJobs.get(user.id)?.state==='pending')return;
  const deleteBuckets=$('user-delete-buckets').checked,signature=JSON.stringify([user.id,deleteBuckets]);
  if(deleteRetry?.signature!==signature)deleteRetry={signature,id:newID()};
  const job={...deleteRetry,deleteBuckets,state:'pending'};deleteJobs.set(user.id,job);
  $('user-delete-dialog').close();render();
  try{await owner.deleteUser(user.id,job.id,deleteBuckets)}catch(err){
   if(connection()!==owner)return;if(err.status!==404){job.state='failed';job.error=err.message;render();toast(gettext("User „{0}“ konnte nicht gelöscht werden: {1}", user.name, err.message),true);return;}
  }
  if(connection()!==owner)return;deleteJobs.delete(user.id);toast(gettext("User „{0}“ wurde gelöscht.", user.name));
  await Promise.allSettled([load(true),onUserDeleted()]);
 });
 return {load,openOwnPassword,refreshThroughput,clear(){quota.clear();keys.clear();loading++;clearTimeout(trafficPoll);traffic.clear();search.clear();pager.clear();pageMeta={};roleRetries.clear();deleteJobs.clear();users=[];render()}};
}
