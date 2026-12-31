// SPDX-License-Identifier: GPL-3.0-only
import {gettext} from './i18n.js';
import {finishBucketCreation} from './bucket-create.js';
import {migrationRecord,findMigrationForBucket,saveMigration,runBucketMigration} from './bucket-migration.js';
import {configureDialog} from './dialogs.js';
import {ui} from './plugin-ui.js';
import {copyText} from './clipboard.js';
import {bucketThroughput} from './throughput.js';
import {EndlessList,bindSearch} from './endless.js';
import {newID,Writer,ACCESS_LEVELS,effectiveAccess} from './protocol.js';
import {writeBucketPolicy,parseQuota,defaultBucketPolicy} from './bucket-codec.js';
import {formatSize,sizeLabel,sizeSteps} from './size.js';
import {deriveCredential,openCredential,parsePublicCredential,sealForCredential} from './auth.js';
const $=id=>document.getElementById(id),SYSTEM='53545152535953010000000000000000';
const quotaText=n=>BigInt(n)<1024n?`${n}B`:formatSize(BigInt(n));
const policyBytes=b=>String(writeBucketPolicy(new Writer(),b).bytes());
export function backupBucketName(name,now=new Date()){
 const pad=n=>String(n).padStart(2,'0'),suffix=`-${now.getFullYear()}-${pad(now.getMonth()+1)}-${pad(now.getDate())}_${pad(now.getHours())}-${pad(now.getMinutes())}`;
 // Native bucket names are limited to 255 UTF-8 bytes, not JS code units.
 const encoder=new TextEncoder();let prefix='',remaining=255-encoder.encode(suffix).length;
 for(const character of name){const bytes=encoder.encode(character).length;if(bytes>remaining)break;prefix+=character;remaining-=bytes}
 return prefix+suffix;
}
export function quotaUsageBase(b,escape){
 const l=b.policy.limits,accounting=l.quota_accounting==='logical'?gettext("Logisch"):gettext("Physisch");
 if(l.absolute_unlimited){
  const physical=b.occupied_physical_bytes==null?null:BigInt(b.occupied_physical_bytes),used=b.used_bytes==null?null:BigInt(b.used_bytes),shown=physical??used;
  const detail=physical!=null?gettext("Physisch belegt")+(l.quota_accounting==='logical'?(used==null?(" " + gettext("· logische Belegung nicht verfügbar")):' · '+(used<1024n?quotaText(used):sizeLabel(used))+(" " + gettext("logisch"))):''):accounting;
  return `<div class="bucket-usage"><div class="usage-label"><strong ${shown==null?'':`title="${gettext("{0} Bytes belegt", shown)}"`}>${shown==null?gettext("Belegung nicht verfügbar"):escape(shown<1024n?quotaText(shown):sizeLabel(shown))}</strong><span>${gettext("Unbegrenzt")}</span></div><div class="bucket-sub" title="${escape(gettext(b.usage_error??''))}">${escape(detail)}</div></div>`;
 }
 const quota=BigInt(l.absolute_quota_bytes);
 if(b.used_bytes==null)return `<span class="bucket-quota">${escape(sizeLabel(quota))}</span><div class="bucket-sub" title="${escape(gettext(b.usage_error??''))}">${gettext("Belegung nicht verfügbar · {0}", accounting)}</div>`;
 const used=BigInt(b.used_bytes),percent=quota>0n?Number((used*10000n/quota)>10000n?10000n:used*10000n/quota)/100:used>0n?100:0;
 return `<div class="bucket-usage"><div class="usage-label"><strong title="${gettext("{0} Bytes belegt", used)}">${escape(used<1024n?quotaText(used):sizeLabel(used))}</strong><span title="${gettext("{0} Bytes Kontingent", quota)}">${gettext("von {0}", escape(sizeLabel(quota)))}</span></div><div class="usage-track" role="progressbar" aria-label="${escape(gettext("Kontingent für {0}", b.name))}" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${percent}" aria-valuetext="${escape(quotaText(used)+(" " + gettext("von") + " ")+sizeLabel(quota))}"><i class="usage-used" data-percent="${percent}"></i></div><div class="bucket-sub">${accounting}</div></div>`;
}
function bucketUsage(b,escape){
 let html=quotaUsageBase(b,escape),g=BigInt(b.policy.limits.guaranteed_quota_bytes);if(g===0n)return html;
 html+=`<div class="bucket-sub">${gettext("{0} garantiert{1}", escape(sizeLabel(g)), b.guaranteed_remaining_physical!=null?' · '+escape(sizeLabel(b.guaranteed_remaining_physical))+(" " + gettext("physisch geschützt")):'')}</div>`;
 if(BigInt(b.guarantee_estimate_shortfall??0)>0n)html+=`<div class="error">${gettext("Zusicherung unterdeckt · {0} Reserve fehlt", escape(sizeLabel(b.guarantee_estimate_shortfall)))}</div>`;
 return html;
}
export function replicationWarning(status){
 if(!status)return '';
 if(status.underreplicated_ranges>0)return gettext("{0}/{1} Kopien · {2} Bereich(e) unvollständig · {3} Kopie(n) fehlen", status.minimum_copies, status.required_copies, status.underreplicated_ranges, status.missing_copies);
 if(status.failed_ranges>0)return gettext("{0} Bereich(e) nicht verfügbar", status.failed_ranges);
 return '';
}
const permissionLabels=[[1,gettext("Lesen")],[2,gettext("Schreiben")],[4,gettext("Anhängen")],[8,gettext("Löschen")]];
const customAccess=mask=>gettext("Benutzerdefiniert (")+permissionLabels.filter(([bit])=>mask&bit).map(([,label])=>label).join(', ')+')';
// Grants are chosen as access levels. Stored masks outside the presets remain
// visible as a custom level until an administrator picks a preset.
export function accessOptions(mask,escape){mask=effectiveAccess(mask);const preset=ACCESS_LEVELS.some(([level])=>level===mask);return (preset?'':`<option value="${mask}" selected disabled>${escape(customAccess(mask))}</option>`)+ACCESS_LEVELS.map(([level,label])=>`<option value="${level}" ${level===mask?'selected':''}>${escape(label)}</option>`).join('')}
export function setupBucketViews({connection,escape,toast,showView,onUsersChanged=()=>{},statsEntries=()=>[],formatPlugins}){
 const seenStats=new Set(),checkedCatalog=new Set(),pendingCatalog=new Set();let syncingCatalog=false;
 let groups=[],buckets=[],users=[],epoch=0,poll,editor,createProgress,access,grantRetry,action,actionRetry,editorPending=false;
 let pageMeta={},userChoices=[],userSearchTimer,userSearchEpoch=0;
 let quotaInfo=null,quotaSteps=[],quotaEpoch=0,quotaPoll,grantRows=[],lockRetry;
 const bucketKeys=new Map();
 let migrationRun=null,migrationProgressActive=false,migrationProgressStage='',migrationProgressCount=0;
 const keyDialog=document.createElement('dialog');keyDialog.id='bucket-key-dialog';
 keyDialog.innerHTML=`<form id="bucket-key-form"><div class="dialog-heading"><h2 id="bucket-key-title">${gettext("Bucket-Schlüssel")}</h2></div><p class="field-note">${gettext("Das Passwort bleibt in diesem Browser und wird nicht an den Server gesendet.")}</p><label for="bucket-key-user">${gettext("Bestehender Benutzer")}</label><select id="bucket-key-user" required></select><label for="bucket-key-password">${gettext("Passwort")}</label><input id="bucket-key-password" type="password" autocomplete="off" required><div class="dialog-actions"><button type="button" class="secondary" id="bucket-key-cancel">${gettext("Abbrechen")}</button><button type="submit" class="primary">${gettext("Weiter")}</button></div></form>`;
 document.body.append(keyDialog);
 const encryptedField=document.createElement('label');encryptedField.id='bucket-encrypted-field';encryptedField.className='checkbox-option compact';
 encryptedField.innerHTML=`<input id="bucket-encrypted" type="checkbox"><span>${gettext("Bucket Ende-zu-Ende verschlüsseln")}</span>`;
 $('bucket-format-field').before(encryptedField);
 async function askCredential(eligible,title){
  if(keyDialog.open)throw Error(gettext("Eine Schlüsselabfrage ist bereits geöffnet."));
  if(!eligible.length)throw Error(gettext("Kein Benutzer mit einem verpackten Bucket-Schlüssel vorhanden."));
  $('bucket-key-title').textContent=title;
  const select=$('bucket-key-user');select.replaceChildren(...eligible.map(user=>new Option(user.name,user.id)));
  const input=$('bucket-key-password');input.value='';keyDialog.showModal();input.focus();
  return new Promise((resolve,reject)=>{
   const cleanup=()=>{form.removeEventListener('submit',submit);cancel.removeEventListener('click',abort);keyDialog.removeEventListener('cancel',abort)};
   const form=$('bucket-key-form'),cancel=$('bucket-key-cancel');
   const abort=event=>{event.preventDefault();cleanup();input.value='';keyDialog.close();reject(Error(gettext("Schlüsselabfrage abgebrochen.")))};
   const submit=event=>{event.preventDefault();const user=eligible.find(candidate=>candidate.id===select.value);const password=input.value;cleanup();input.value='';keyDialog.close();resolve({user,password})};
   form.addEventListener('submit',submit);cancel.addEventListener('click',abort);keyDialog.addEventListener('cancel',abort);
  });
 }
 async function verifyCredential(user,password){
  if(!user?.public_key)throw Error(gettext("Für diesen Benutzer fehlt ein öffentlicher Schlüssel."));
  const derived=await deriveCredential(password,parsePublicCredential(user.public_key).salt);
  if(derived.credential!==user.public_key)throw Error(gettext("Das Passwort passt nicht zum Benutzerkonto."));
 }
 async function acquireKey(bucket){
  const cached=bucketKeys.get(bucket.id);if(cached)return cached;
  const grants=(bucket.grants??[]).filter(grant=>grant.packed_key);
  if(!grants.length)throw Error(gettext("Dieser verschlüsselte Bucket hat noch keine Freigabe."));
  const ids=grants.map(grant=>grant.user_id),result=await userCandidates('',ids);rememberUsers(result);
  const eligible=grants.map(grant=>users.find(user=>user.id===grant.user_id)).filter(Boolean);
  let {user,password}=await askCredential(eligible,gettext("Bucket-Schlüssel öffnen"));
  try{
   const grant=grants.find(item=>item.user_id===user.id);
   const key=await openCredential(password,user.public_key,grant.packed_key);
   if(key.length!==32)throw Error(gettext("Ungültiger Bucket-Schlüssel."));
   bucketKeys.set(bucket.id,key);return key;
  }finally{password=''}
 }
 async function fetchGroups(){const out=[];let after='';const seen=new Set;for(;;){const page=await connection().listPlacementGroups(after);out.push(...page.groups);if(!page.next)return out;if(seen.has(page.next))throw Error(gettext("Ungültige PG-Folgeseite."));seen.add(page.next);after=page.next}}
 function applyGroup(){const g=groups.find(g=>g.id===$('bucket-pg').value);if(!g)return;const p=(g.desired??g.effective).storage;$('bucket-storage').value=p.storage_strategy;$('bucket-placement').value=p.placement_mode;const minimum=p.redundancy.replicas||1;$('bucket-replicas').min=String(minimum);if($('bucket-inherit-replicas').checked||Number($('bucket-replicas').value)<minimum)$('bucket-replicas').value=minimum;$('bucket-replicas-note').textContent=gettext("Minimum der PG: {0}. Zusätzliche Kopien benötigen geeignete Nodes und freien Platz.", minimum);updateFields()}
 $('bucket-pg').onchange=()=>{applyGroup();refreshQuota()};
 const deletionJobs=new Map();
 // A reset keeps the old rows visible until the replacement page arrives.
 // Keep their descriptors available to the action handlers during that window.
 const pager=new EndlessList({container:$('bucket-rows').closest('.storage-panel'),visible:()=>!$('buckets-view').hidden,fetchPage:(after,limit,query)=>connection().listBucketsPage(after,limit,query),entries:page=>page.buckets,onUpdate:(items,state)=>{if(state.loading)return;buckets=items;pageMeta=state.meta;render(state);schedulePoll();syncStats()},onError:e=>{$('buckets-error').textContent=e.message},onLoading:busy=>{$('refresh-buckets').disabled=busy}});
 async function load(){checkedCatalog.clear();const seq=++epoch;clearTimeout(poll);$('buckets-error').textContent='';try{groups=await fetchGroups();if(seq!==epoch)return;await pager.reset($('bucket-search').value.trim())}catch(e){if(seq===epoch)$('buckets-error').textContent=e.message}}
 function schedulePoll(){clearTimeout(poll);if(!$('buckets-view').hidden&&buckets.length)poll=setTimeout(refreshVisible,3000)}
 async function refreshVisible(){
  if($('buckets-view').hidden)return;const seq=epoch;
  const ids=[...$('bucket-rows').querySelectorAll('[data-bucket]')].filter(row=>{const r=row.getBoundingClientRect();return r.bottom>=0&&r.top<=innerHeight}).map(row=>row.dataset.bucket);
  if(!ids.length){schedulePoll();return}
  try{const page=await connection().listBucketsPage('',Math.max(1,Math.min(1000,ids.length)),$('bucket-search').value.trim(),ids);if(seq!==epoch)return;
   const updates=new Map(page.buckets.map(b=>[b.id,b])),removed=new Set(ids.filter(id=>!updates.has(id)));pager.patch(page.buckets,{remove:[...removed],notify:false});buckets=pager.items;pageMeta.all_total=page.all_total;if(removed.size)pageMeta.total=Math.max(0,(pageMeta.total??buckets.length)-removed.size);
   for(const row of $('bucket-rows').querySelectorAll('[data-bucket]')){const b=updates.get(row.dataset.bucket);if(removed.has(row.dataset.bucket)){row.remove();continue}if(b){const wrapper=document.createElement('tbody');wrapper.innerHTML=rowHTML(b);row.replaceChildren(...wrapper.firstElementChild.childNodes)}}if(!buckets.length)$('bucket-rows').innerHTML=`<tr><td colspan="8" class="empty">${gettext("Keine passenden Buckets.")}</td></tr>`;bindRows();pager.status();$('bucket-count').textContent=String(pageMeta.total??buckets.length);$('nav-buckets-count').textContent=String(page.all_total);$('bucket-metric-count').textContent=String(page.all_total);
  }catch(e){if(seq===epoch)$('buckets-error').textContent=e.message}finally{if(seq===epoch)schedulePoll()}
 }
 function render({append=false,added=buckets,loading=false}={}){
  $('bucket-count').textContent=String(pageMeta.total??buckets.length);$('nav-buckets-count').textContent=String(pageMeta.all_total??buckets.length);
  const active=pageMeta.active??0,locked=pageMeta.locked??0;
  $('bucket-summary').textContent=(gettext("{0} aktiv{1}", active, locked?' · '+locked+(" " + gettext("gesperrt")):''));
  $('bucket-metric-count').textContent=String(pageMeta.all_total??buckets.length);$('bucket-metric-state').textContent=$('bucket-summary').textContent;
  if(loading&&!append)return;
  const table=$('bucket-rows');if(append)table.insertAdjacentHTML('beforeend',added.map(rowHTML).join(''));else{
   const previous=new Map([...table.querySelectorAll('[data-bucket]')].map(row=>[row.dataset.bucket,row]));
   const rows=buckets.map(b=>{const wrapper=document.createElement('tbody');wrapper.innerHTML=rowHTML(b);const next=wrapper.firstElementChild,row=previous.get(b.id);if(!row)return next;row.replaceChildren(...next.childNodes);return row});
   if(rows.length)table.replaceChildren(...rows);else table.innerHTML=`<tr><td colspan="8" class="empty">${gettext("Keine passenden Buckets.")}</td></tr>`;
  }bindRows();
 }
 function rowHTML(b){
   const p=b.policy,system=b.id===SYSTEM,job=deletionJobs.get(b.id),pending=job?.state==='pending',failed=job?.state==='failed',busy=b.state==='deleting'||pending,locked=b.state==='locked';
   const disabled=system||busy?'disabled':'',changing=!!b.desired_policy,replication=replicationWarning(b.replication);
   const migration=findMigrationForBucket(b.id);
   const migrationAction=system?'':migration?`<button class="row-action" data-bucket-action="resume-encrypt" data-id="${b.id}">${gettext("Verschlüsselung fortsetzen")}</button>`:!b.encrypted?`<button class="row-action" data-bucket-action="encrypt" data-id="${b.id}" ${disabled}>${gettext("Verschlüsseln")}</button>`:'';
return `<tr data-bucket="${b.id}"><td><div class="user-cell"><span class="bucket-avatar">▱</span><div><div class="volume-name"><button type="button" class="bucket-open" data-bucket-edit="${b.id}" ${disabled||changing?'disabled':''}>${escape(b.name)}</button>${system?`<span class="system-label">${gettext("SYSTEM")}</span>`:''}</div><div class="volume-path bucket-id"><code>${escape(b.id)}</code> <button type="button" class="row-action bucket-name-copy" data-copy-bucket-name="${b.id}" aria-label="${gettext("Bucket-Name kopieren")}" title="${gettext("Bucket-Name kopieren")}">${gettext("Name kopieren")}</button></div></div></div></td><td><span class="class-badge ${p.storage_strategy}">${p.storage_strategy.toUpperCase()}</span><div class="bucket-sub">${escape(groups.find(g=>g.id===p.placement_group)?.name??'PG')} · v${p.placement_mask_version??'—'}</div><div class="bucket-sub">${p.placement_mode==='everywhere'?gettext("Jede Node"):(p.redundancy.replicas===1?gettext("{0} Kopie", p.redundancy.replicas):gettext("{0} Kopien", p.redundancy.replicas))}</div></td><td class="bucket-format">${formatPlugins?.cell(b)??escape(b.format||'-')}</td><td>${bucketUsage(b,escape)}</td><td data-bucket-throughput="${b.id}">${bucketThroughput(statsEntries(),b.id)}</td><td>${system?gettext("Alle Admins"):gettext("{0} User", (b.grants??[]).length)}</td><td><span class="state-badge ${failed||replication?'failed':busy?'draining':locked?'detached':''}"><i></i>${pending?gettext("Löschung ausstehend"):failed?gettext("Löschung fehlgeschlagen"):busy?gettext("Wird gelöscht"):changing?gettext("Wird umgestellt · PG v")+(b.desired_policy.placement_mask_version??'—'):locked?gettext("Gesperrt"):gettext("Aktiv")}</span>${failed?'<div class="error deletion-error">'+escape(job.error)+'</div>':''}${replication?'<div class="error replication-error" data-replication-warning>'+escape(replication)+'</div>':''}</td><td><div class="row-actions bucket-actions">${migrationAction}<button class="row-action" data-bucket-action="clone" data-id="${b.id}" ${disabled}>${gettext("Kopieren")}</button><button class="row-action" data-bucket-action="rename" data-id="${b.id}" ${disabled}>${gettext("Umbenennen")}</button><button class="row-action danger-action" data-bucket-action="delete" data-id="${b.id}" ${disabled}>${failed?gettext("Erneut versuchen"):gettext("Löschen")}</button></div></td></tr>`;
 }
 function bindRows(){
  for(const button of $('bucket-rows').querySelectorAll('[data-format-bucket]'))button.onclick=()=>{const b=buckets.find(b=>b.id===button.dataset.formatBucket);if(b&&b.state!=='deleting')formatPlugins?.open(b)};
  for(const bar of $('bucket-rows').querySelectorAll('[data-percent]'))bar.style.width=bar.dataset.percent+'%';
  for(const b of document.querySelectorAll('[data-bucket-edit]'))b.onclick=()=>openEditor(b.dataset.bucketEdit);
  for(const row of document.querySelectorAll('[data-bucket]'))row.onclick=e=>{if(!e.target.closest('button,a,input,select,.bucket-id'))openEditor(row.dataset.bucket)};
  for(const button of document.querySelectorAll('[data-copy-bucket-name]'))button.onclick=async e=>{e.stopPropagation();const bucket=buckets.find(b=>b.id===button.dataset.copyBucketName);if(!bucket)return;try{await copyText(bucket.name);toast(gettext("Bucket-Name kopiert"))}catch(error){toast(error.message,true)}};
  for(const b of document.querySelectorAll('[data-bucket-action]'))b.onclick=()=>openAction(b.dataset.id,b.dataset.bucketAction);
 }
 $('refresh-buckets').onclick=async()=>{try{await formatPlugins?.refresh();await load()}catch(e){$('buckets-error').textContent=e.message}};const search=bindSearch($('bucket-search'),()=>load(),{onChange:()=>{epoch++;clearTimeout(poll);pager.cancel()}});$('add-bucket').onclick=()=>openCreate();
 function renderFormatChoices(){const select=$('bucket-format'),selected=select.value;select.replaceChildren(new Option(gettext("Noch nicht festlegen"),''));for(const format of formatPlugins?.formats()??[])select.add(new Option(format,format));select.value=[...select.options].some(o=>o.value===selected)?selected:''}
 async function refreshFormats(draft){try{await formatPlugins?.refresh();if(editor?.bucket!==draft||!$('bucket-create-dialog').open)return;renderFormatChoices();$('bucket-format-note').textContent=gettext("Ohne Auswahl wird das Format beim ersten Client-Zugriff festgelegt.")}catch(e){if(editor?.bucket===draft){$('bucket-format').value='';$('bucket-format-note').textContent=gettext("Formatliste nicht verfügbar. Ein Bucket ohne Format kann trotzdem angelegt werden: {0}", e.message)}}}
 function fillEditor(b,create){
  const p=b.policy,l=p.limits;editor={bucket:b,create,ready:!create};createProgress=null;
 $('bucket-pg').innerHTML=groups.filter(g=>g.id!=='53545152535953504701000000000000').map(g=>`<option value="${g.id}">${escape(g.name)}</option>`).join('');
  quotaInfo=null;quotaEpoch++;clearTimeout(quotaPoll);$('bucket-create-form').reset();userChoices=[];userSearchEpoch++;$('bucket-policy-fields').disabled=false;$('bucket-create-error').textContent='';$('bucket-editor-note').textContent='';
  $('bucket-editor-title').textContent=create?gettext("Bucket anlegen"):gettext("Einstellungen · {0}", b.name);$('bucket-create-submit').textContent=create?gettext("Bucket anlegen"):gettext("Änderungen speichern");$('bucket-create-submit').disabled=true;
  $('bucket-format-field').hidden=!create;renderFormatChoices();$('bucket-format').value='';$('bucket-format-note').textContent=gettext("Ohne Auswahl wird das Format beim ersten Client-Zugriff festgelegt.");
  $('bucket-encrypted-field').hidden=!create;$('bucket-encrypted').checked=!!b.encrypted;
  $('bucket-name').value=b.name;$('bucket-name').readOnly=!create;$('bucket-storage').value=p.storage_strategy;$('bucket-placement').value=p.placement_mode;
  $('bucket-pg').value=p.placement_group??groups.find(g=>g.name===gettext("Standard"))?.id??groups[0]?.id??'';$('bucket-inherit-replicas').checked=!(p.replica_override??0);$('bucket-replicas').value=String(p.redundancy.replicas||1);$('bucket-unlimited').checked=l.absolute_unlimited;$('bucket-quota').value=l.absolute_unlimited&&BigInt(l.absolute_quota_bytes)===0n?'1G':quotaText(l.absolute_quota_bytes);$('bucket-quota').setCustomValidity('');
  $('bucket-accounting').value=l.quota_accounting;$('bucket-guaranteed').value=quotaText(l.guaranteed_quota_bytes);$('bucket-object-size').innerHTML=(create||l.metadata_reserve_ppm===150000)?`<option value="5">${gettext("1M (Blockdevices)")}</option>`:`<option value="255">${gettext("Bestehende Einstellung")}</option>`;$('bucket-owner-section').hidden=!create;
  $('bucket-owner').innerHTML=`<option value="">${gettext("Keine zusätzliche Freigabe")}</option>`;
  $('bucket-access-section').hidden=create;$('bucket-state-section').hidden=create;access=null;grantRetry=null;
  applyGroup();updateFields();
 }
 async function userCandidates(query,ids=[]){
  const page=await connection().listUsersPage('',50,query),known=[];
  for(let i=0;i<ids.length;i+=1000){const selected=await connection().listUsersPage('',1000,'',ids.slice(i,i+1000));known.push(...selected.users)}
  return {choices:page.users,known};
 }
 function rememberUsers(result){const known=new Map(users.map(u=>[u.id,u]));for(const user of [...result.choices,...result.known])known.set(user.id,user);users=[...known.values()];userChoices=result.choices}
 function renderOwnerOptions(selected=''){
  const choices=[...userChoices],current=users.find(u=>u.id===selected);if(current&&!choices.some(u=>u.id===current.id))choices.unshift(current);
  $('bucket-owner').innerHTML=`<option value="">${gettext("Keine zusätzliche Freigabe")}</option>`+choices.map(u=>`<option value="${u.id}">${escape(u.name)}${u.disabled?(" " + gettext("(deaktiviert)")):''}</option>`).join('');$('bucket-owner').value=selected;
 }
 for(const id of ['bucket-owner-search','bucket-grant-search'])$(id).oninput=()=>{clearTimeout(userSearchTimer);const seq=++userSearchEpoch,owner=editor;userSearchTimer=setTimeout(async()=>{try{const selected=$('bucket-owner').value,result=await userCandidates($(id).value.trim());if(seq!==userSearchEpoch||editor!==owner)return;rememberUsers(result);if(id==='bucket-owner-search')renderOwnerOptions(selected);else renderAccess()}catch(e){if(seq===userSearchEpoch)$(id==='bucket-owner-search'?'bucket-create-error':'bucket-access-error').textContent=e.message}},250)};
 async function openCreate({name='',userID=''}={}){
  showView('buckets');groups=await fetchGroups();const draft={id:newID(),name,state:'active',policy:defaultBucketPolicy()};fillEditor(draft,true);$('bucket-create-dialog').showModal();$('bucket-name').focus();
  $('bucket-create-submit').disabled=true;let ready=false;const capacityReady=refreshQuota(),formatsReady=refreshFormats(draft);
  try{const result=await userCandidates('',userID?[userID]:[]);if(editor?.bucket!==draft||!$('bucket-create-dialog').open)return;rememberUsers(result);renderOwnerOptions(userID);
   if(userID){if(!users.some(u=>u.id===userID))throw Error(gettext("Der neue Benutzer ist nicht mehr vorhanden."));$('bucket-owner').value=userID}
   await Promise.all([capacityReady,formatsReady]);ready=!!quotaInfo;
  }catch(e){$('bucket-create-error').textContent=e.message;return}finally{if(editor?.bucket===draft){editor.ready=ready;$('bucket-create-submit').disabled=!ready}}
 }
 function openEditor(id){const b=buckets.find(b=>b.id===id);if(!b||b.id===SYSTEM||b.desired_policy||b.state==='deleting')return;fillEditor(b,false);$('bucket-create-dialog').showModal();refreshQuota();renderState(b);openAccess(id)}
 function renderMigrationProgress(){
  $('bucket-migration-progress').hidden=!migrationProgressActive;
  $('bucket-migration-stage').textContent=migrationProgressStage;
  $('bucket-migration-count').textContent=migrationProgressCount?(migrationProgressCount===1?gettext("In dieser Sitzung: {0} Objekt kopiert und verifiziert.", migrationProgressCount):gettext("In dieser Sitzung: {0} Objekte kopiert und verifiziert.", migrationProgressCount)):'';
 }
 function renderState(b){$('bucket-lock').checked=b.state==='locked';$('bucket-lock').disabled=false;$('bucket-encryption').checked=!!b.encrypted;$('bucket-encryption').disabled=!!b.encrypted||migrationProgressActive;$('bucket-state-error').textContent='';lockRetry=null;renderMigrationProgress()}
 $('bucket-lock').onchange=async()=>{
  const control=$('bucket-lock'),owner=editor,b=owner.bucket,locked=control.checked;
  if(lockRetry?.locked!==locked)lockRetry={locked,id:newID()};control.disabled=true;$('bucket-state-error').textContent='';
  try{await connection().lockBucket(b.id,locked,lockRetry.id);if(editor===owner)lockRetry=null;await load()}
  catch(e){if(editor===owner){control.checked=!locked;$('bucket-state-error').textContent=e.message}}
  finally{if(editor===owner)control.disabled=false}
 };
 $('bucket-encryption').onchange=async()=>{
  const control=$('bucket-encryption'),owner=editor,b=owner?.bucket;
  if(!b)return;
  if(!control.checked){control.checked=!!b.encrypted;return}
  if(migrationProgressActive){control.checked=false;$('bucket-state-error').textContent=gettext("Eine Bucket-Verschlüsselung läuft bereits.");return}
  control.disabled=true;$('bucket-state-error').textContent='';
  migrationProgressActive=true;migrationProgressStage=gettext("Migration wird vorbereitet …");migrationProgressCount=0;renderMigrationProgress();
  try{
   if(migrationRun)throw Error(gettext("Eine Bucket-Verschlüsselung läuft bereits."));
   await startEncryptionMigration(b,!!findMigrationForBucket(b.id));
   if(editor===owner)control.checked=true;
  }catch(error){
   if(editor===owner){control.checked=false;$('bucket-state-error').textContent=error.message}
  }finally{migrationProgressActive=false;renderMigrationProgress();if(editor===owner)control.disabled=!!control.checked||!!migrationRun}
 };
 function updateFields(){
  const ram=$('bucket-storage').value==='ram';$('bucket-storage-note').textContent=ram?gettext("RAM-Inhalte bleiben nur erhalten, solange eine Replik lebt."):gettext("HDD darf bei Bedarf auf SSD liegen. SSD bleibt auf SSD.");
  const unlimited=$('bucket-unlimited').checked;$('bucket-quota').disabled=unlimited;$('bucket-quota').required=!unlimited;if(unlimited)$('bucket-quota').setCustomValidity('');
  $('bucket-object-size').disabled=$('bucket-accounting').value==='physical';
  $('bucket-replicas-field').hidden=$('bucket-placement').value==='everywhere';$('bucket-replicas').disabled=$('bucket-inherit-replicas').checked;syncQuota();
 }
 $('bucket-inherit-replicas').onchange=()=>{applyGroup();refreshQuota()};$('bucket-replicas').oninput=()=>{if($('bucket-replicas').validity.valid)refreshQuota()};
 $('bucket-storage').onchange=()=>{updateFields();refreshQuota()};$('bucket-object-size').onchange=()=>refreshQuota();$('bucket-accounting').onchange=()=>{updateFields();refreshQuota()};for(const id of ['bucket-unlimited','bucket-placement'])$(id).onchange=updateFields;
 function replicaOverride(){const base=editor.bucket.policy,requested=Number($('bucket-replicas').value);if($('bucket-inherit-replicas').checked)return 0;return $('bucket-pg').value===base.placement_group&&requested===base.redundancy.replicas?(base.replica_override??requested):requested}
 async function refreshQuota(){
  clearTimeout(quotaPoll);const seq=++quotaEpoch,owner=editor,strategy=$('bucket-storage').value,profile=Number($('bucket-object-size').value);
  quotaInfo=null;syncQuota();$('bucket-create-submit').disabled=true;
  try{const info=await connection().bucketQuotaCapacity(owner.create?'0'.repeat(32):owner.bucket.id,strategy,profile,owner.bucket.policy.limits.metadata_reserve_ppm,$('bucket-pg').value,$('bucket-accounting').value,replicaOverride());
   if(seq!==quotaEpoch||editor!==owner||!$('bucket-create-dialog').open)return;
   quotaInfo=info;$('bucket-replicas').max=String($('bucket-storage').value==='ram'?1:Math.max(Number($('bucket-replicas').min),info.nodes,owner.bucket.policy.redundancy.replicas||1));const match=info.profiles.find(p=>p.overhead===info.overhead),selected=profile===255&&match?match.key:profile;
   $('bucket-object-size').innerHTML=(selected===255?`<option value="255">${gettext("Bestehende Einstellung")}</option>`:'')+info.profiles.map(p=>`<option value="${p.key}">${escape(gettext(p.label))}</option>`).join('');$('bucket-object-size').value=String(selected);
   if(owner.create&&!owner.initialCapacity&&parseQuota($('bucket-quota').value)>info.maximum)$('bucket-quota').value=quotaText(info.maximum);
   owner.initialCapacity=true;syncQuota();$('bucket-create-submit').disabled=editorPending||(owner.create&&!owner.ready);
  }catch(e){if(seq===quotaEpoch){$('bucket-quota-capacity').textContent=e.message;$('bucket-create-submit').disabled=true}}
  finally{if(seq===quotaEpoch&&$('bucket-create-dialog').open)quotaPoll=setTimeout(()=>{if(!editorPending)refreshQuota()},3000)}
 }
 function syncQuota(){
  const slider=$('bucket-quota-slider'),input=$('bucket-quota'),unlimited=$('bucket-unlimited').checked;
  $('bucket-quota-slider-wrap').hidden=false;$('bucket-quota-max').disabled=!quotaInfo;slider.disabled=!quotaInfo||unlimited;
  if(!quotaInfo){$('bucket-quota-capacity').textContent=gettext("Verfügbarer Platz wird ermittelt …");$('bucket-quota-limit').textContent='—';$('bucket-quota-value').textContent='—';input.setCustomValidity('');return}
  const info=quotaInfo;$('bucket-quota-capacity').textContent=(gettext("{0} frei{1}{2}", sizeLabel(info.available), info.reservedOther?' · '+sizeLabel(info.reservedOther)+(" " + gettext("geschützt")):'', info.used?' · '+sizeLabel(info.used)+(" " + gettext("bereits genutzt")):''));
  $('bucket-quota-min').textContent=sizeLabel(info.used);$('bucket-quota-limit').textContent=sizeLabel(info.maximum);$('bucket-quota-limit').title=info.maximum+(" " + gettext("Bytes"));
  try{const value=parseQuota(input.value);if(!unlimited&&(value<info.used||value>info.maximum))throw Error(gettext("Kontingent muss zwischen {0} und {1} liegen.", quotaText(info.used), quotaText(info.maximum)));
   input.setCustomValidity('');quotaSteps=sizeSteps(info.maximum,value,info.used,1n);slider.min='0';slider.max=String(Math.max(0,quotaSteps.length-1));slider.step='1';slider.value=String(Math.max(0,quotaSteps.indexOf(value)));$('bucket-quota-value').textContent=unlimited?gettext("Unbegrenzt"):sizeLabel(value);slider.setAttribute('aria-valuetext',unlimited?gettext("Unbegrenzt"):quotaText(value));
  }catch(e){input.setCustomValidity(unlimited?'':e.message)}
 }
 $('bucket-quota').oninput=syncQuota;
 $('bucket-quota').onchange=()=>{syncQuota();if($('bucket-quota').validity.valid)$('bucket-quota').value=quotaText(parseQuota($('bucket-quota').value))};
 $('bucket-quota-slider').oninput=()=>{const value=quotaSteps[Number($('bucket-quota-slider').value)];if(value===undefined)return;$('bucket-quota').value=quotaText(value);$('bucket-quota').setCustomValidity('');$('bucket-quota-value').textContent=sizeLabel(value);$('bucket-quota-slider').setAttribute('aria-valuetext',quotaText(value))};
 $('bucket-quota-max').onclick=async()=>{await refreshQuota();if(!quotaInfo)return;$('bucket-unlimited').checked=false;$('bucket-quota').value=quotaText(quotaInfo.maximum);updateFields()};
 $('bucket-create-dialog').addEventListener('close',()=>{quotaEpoch++;clearTimeout(quotaPoll)});

 function readEditor(){
  if(!quotaInfo)throw Error(gettext("Kapazität wird noch ermittelt."));const base=editor.bucket,p=structuredClone(base.policy),unlimited=$('bucket-unlimited').checked;
  const group=groups.find(g=>g.id===$('bucket-pg').value);if(!group)throw Error(gettext("Bitte eine Placement Group auswählen."));Object.assign(p,structuredClone((group.desired??group.effective).storage));p.placement_group=group.id;p.replica_override=replicaOverride();if(p.placement_mode==='count'&&p.replica_override>p.redundancy.replicas)p.redundancy={...p.redundancy,mode:'replication',replicas:p.replica_override};
  p.limits={...p.limits,quota_accounting:$('bucket-accounting').value,absolute_unlimited:unlimited,absolute_quota_bytes:unlimited?base.policy.limits.absolute_quota_bytes:parseQuota($('bucket-quota').value).toString(),metadata_reserve_ppm:quotaInfo.overhead,guaranteed_quota_bytes:parseQuota($('bucket-guaranteed').value).toString()};
  if(!unlimited&&BigInt(p.limits.guaranteed_quota_bytes)>BigInt(p.limits.absolute_quota_bytes))throw Error(gettext("Garantierter Platz darf die maximale Größe nicht überschreiten."));
  const name=$('bucket-name').value;if(!name||new TextEncoder().encode(name).length>255||name.includes('\0'))throw Error(gettext("Der Name muss 1 bis 255 UTF-8-Bytes lang sein."));
  return {...base,name,policy:p,encrypted:editor.create?$('bucket-encrypted').checked:!!base.encrypted,format:editor.create?$('bucket-format').value:base.format};
 }
 $('bucket-create-dialog').addEventListener('cancel',e=>{if(editorPending)e.preventDefault()});
 configureDialog($('bucket-create-dialog'),{canClose:async({signal})=>{if(editorPending)return false;if(createProgress?.created&&!createProgress.initialized)return ui.confirm({title:gettext("Initialisierung unvollständig"),message:gettext("Der Bucket ist bereits angelegt. Ohne erfolgreiche Initialisierung fortfahren und den Dialog schließen?"),confirmLabel:gettext("Trotzdem schließen"),cancelLabel:gettext("Erneut versuchen"),signal});return true}});
 $('bucket-create-form').addEventListener('submit',async e=>{
  e.preventDefault();$('bucket-create-error').textContent='';const submit=e.submitter;submit.disabled=true;editorPending=true;for(const b of document.querySelectorAll('[data-close="bucket-create-dialog"]'))b.disabled=true;
  try{
   if(!createProgress?.created){await refreshQuota();if(!$('bucket-unlimited').checked&&!$('bucket-quota').reportValidity())return}
   const b=createProgress?.created?createProgress.bucket:readEditor(),owner=createProgress?.created?createProgress.owner:$('bucket-owner').value;
   const signature=JSON.stringify([policyBytes(b),b.policy.placement_group,b.policy.replica_override??0,owner,b.format,b.encrypted]);if(createProgress?.signature!==signature)createProgress={signature,id:newID(),grantID:newID(),initializationID:newID(),initializationState:{},bucket:b,owner,created:false,initialized:false,granted:false};
   if(editor.create&&b.encrypted&&b.format&&!owner)throw Error(gettext("Für die Initialisierung eines verschlüsselten Formats zuerst einen Benutzer freigeben."));
   if(editor.create&&b.encrypted&&owner&&!createProgress.packedKey){
    const target=users.find(user=>user.id===owner);if(!target)throw Error(gettext("Benutzer nicht gefunden."));
    let {password}=await askCredential([target],gettext("Erste verschlüsselte Freigabe"));
    try{
     await verifyCredential(target,password);
     const key=crypto.getRandomValues(new Uint8Array(32));
     createProgress.bucketKey=key;
     createProgress.packedKey=Array.from(await sealForCredential(target.public_key,key),byte=>byte.toString(16).padStart(2,'0')).join('');
     bucketKeys.set(b.id,key);
    }finally{password=''}
   }
   let result;
   if(editor.create){
    await finishBucketCreation({connection:connection(),plugins:formatPlugins,progress:createProgress,onCreated:()=>{$('bucket-policy-fields').disabled=true}});
   }else{
    const base=editor.bucket;
    if(policyBytes(b)===policyBytes(base)&&b.policy.placement_group===base.policy.placement_group&&(b.policy.replica_override??0)===(base.policy.replica_override??0)){$('bucket-create-dialog').close();return}
    // A quota-only edit does not need a data/policy migration.
    const withoutQuota={...b,policy:{...b.policy,limits:base.policy.limits}};
    if(b.policy.placement_group!==base.policy.placement_group)result=await connection().setBucketPlacementGroup(b.id,base.policy.version,b.policy.placement_group,createProgress.id,b.policy.limits,b.policy.replica_override??0);
    else if(policyBytes(withoutQuota)===policyBytes(base)&&(b.policy.replica_override??0)===(base.policy.replica_override??0))result=await connection().setBucketQuota(b,base.policy.version,createProgress.id);
    else result=await connection().setBucketPlacementGroup(b.id,base.policy.version,b.policy.placement_group,createProgress.id,b.policy.limits,b.policy.replica_override??0)
   }
   $('bucket-create-dialog').close();toast(editor.create?gettext("Bucket wurde angelegt."):result?.state==='running'?gettext("Bucket wird umgestellt."):gettext("Bucket-Einstellungen gespeichert."));await load();
  }catch(err){$('bucket-create-error').textContent=createProgress?.created?(gettext("Bucket ist angelegt.") + " ")+(!createProgress.initialized?(gettext("Formatbindung oder Initialisierung fehlt noch:") + " "):(gettext("Die Benutzerfreigabe fehlt noch:") + " "))+err.message:err.message;if(createProgress?.created){submit.textContent=createProgress.initialized?gettext("Freigabe erneut versuchen"):gettext("Initialisierung erneut versuchen");await load()};if(err.status===409&&!editor.create){$('bucket-editor-note').textContent=gettext("Die Konfiguration wurde zwischenzeitlich geändert. Bitte schließen und erneut öffnen.");await load()}}
  finally{submit.disabled=false;editorPending=false;for(const b of document.querySelectorAll('[data-close="bucket-create-dialog"]'))b.disabled=false}
 });
 async function openAccess(id){
  const b=buckets.find(b=>b.id===id);if(!b||b.id===SYSTEM||b.state==='deleting')return;
  access=b;grantRows=[];grantRetry=new Map();$('bucket-access-error').textContent='';$('bucket-grant-add').disabled=true;$('bucket-grants').innerHTML=`<tr><td colspan="3" class="field-note">${gettext("Benutzer werden geladen …")}</td></tr>`;
  try{const result=await userCandidates('',(b.grants??[]).map(g=>g.user_id));if(access?.id!==id||!$('bucket-create-dialog').open)return;rememberUsers(result);grantRows=(b.grants??[]).map(g=>({user:g.user_id,mask:effectiveAccess(g.permissions)}));renderAccess()}catch(e){$('bucket-access-error').textContent=e.message}
 }
 function availableUsers(row){const choices=userChoices.filter(u=>!grantRows.some(other=>other!==row&&other.user===u.id));if(row?.user&&!choices.some(u=>u.id===row.user)){const current=users.find(u=>u.id===row.user);if(current)choices.unshift(current)}return choices}
 function renderAccess(){
  $('bucket-grants').innerHTML=grantRows.length?grantRows.map((row,i)=>{
   const u=users.find(u=>u.id===row.user),name=u?.name??gettext("Gelöschter User");
   const user=row.draft?`<select data-grant-user="${i}" aria-label="${gettext("Benutzer auswählen")}">${availableUsers(row).map(u=>`<option value="${u.id}" ${u.id===row.user?'selected':''}>${escape(u.name)}${u.disabled?(" " + gettext("(deaktiviert)")):''}</option>`).join('')}</select>`:`<strong>${escape(name)}</strong>`;
   let raw='';
   if(access.encrypted){
    if(row.draft)raw=`<label><input type="checkbox" data-raw-grant="${i}" ${row.raw?'checked':''}> ${gettext("Nur Chiffretext (Backup)")}</label>`;
    else if(!access.grants?.find(g=>g.user_id===row.user)?.packed_key){
     const canOpen=access.grants?.some(g=>g.packed_key);
     raw=`<div>${gettext("Nur Chiffretext")} · ${canOpen?`<button type="button" class="row-action" data-grant-unlock="${i}">${gettext("Entschlüsselung freigeben")}</button>`:gettext("Kein Schlüssel verfügbar")}</div>`;
    }
   }
   return `<tr data-grant-row="${i}"><td>${user}${raw}</td><td><select data-grant-level aria-label="${escape(gettext("Zugriff für {0}", name))}">${accessOptions(row.mask,escape)}</select></td><td><button type="button" class="icon-button danger-action" data-grant-remove="${i}" aria-label="${escape(gettext("Zugriff für {0} entfernen", name))}" title="${gettext("Benutzer entfernen")}">×</button></td></tr>`;
  }).join(''):`<tr><td colspan="3" class="field-note">${gettext("Noch keine Benutzer freigegeben.")}</td></tr>`;
  $('bucket-grant-add').disabled=!availableUsers(null).length;
  for(const button of document.querySelectorAll('[data-grant-unlock]'))button.onclick=()=>{
   const i=Number(button.dataset.grantUnlock);
   const grant=access.grants.find(g=>g.user_id===grantRows[i].user);
   if(grant?.permissions&&!grant.packed_key)saveGrant(i,grant.permissions,false,true);
  };
  for(const box of document.querySelectorAll('[data-raw-grant]'))box.onchange=()=>{grantRows[Number(box.dataset.rawGrant)].raw=box.checked};
  for(const select of document.querySelectorAll('[data-grant-user]'))select.onchange=()=>{grantRows[Number(select.dataset.grantUser)].user=select.value;renderAccess()};
  for(const control of document.querySelectorAll('[data-grant-level]'))control.onchange=()=>{
   const i=Number(control.closest('[data-grant-row]').dataset.grantRow),mask=Number(control.value);saveGrant(i,mask,!mask);
  };
  if(access?.encrypted)for(const control of document.querySelectorAll('[data-grant-level]'))control.querySelector('option[value="4"]')?.remove();
  for(const button of document.querySelectorAll('[data-grant-remove]'))button.onclick=()=>saveGrant(Number(button.dataset.grantRemove),0,true);
 }
 $('bucket-grant-add').onclick=()=>{const user=availableUsers(null)[0];if(!user)return;grantRows.push({user:user.id,mask:0,draft:true});renderAccess();$('bucket-grants').querySelector('[data-grant-row]:last-child select')?.focus()};
 async function saveGrant(index,mask,remove,unlock=false){
  const owner=access,row=grantRows[index];if(!owner||!row)return;
  if(remove&&owner.encrypted&&grantRows.length===1){$('bucket-create-dialog').close();openAction(owner.id,'delete');return}
  const signature=`${row.user}:${mask}:${!!row.raw}:${unlock}`;if(!grantRetry.has(signature))grantRetry.set(signature,newID());const operation=grantRetry.get(signature);
  for(const control of $('bucket-grants').querySelectorAll('input,select,button'))control.disabled=true;$('bucket-grant-add').disabled=true;$('bucket-access-error').textContent='';
  try{
   let packedKey=row.draft&&row.raw?'':undefined;
   if(mask&&owner.encrypted&&(unlock||row.draft&&!row.raw)){
    const target=users.find(user=>user.id===row.user);if(!target?.public_key)throw Error(gettext("Für diesen Benutzer fehlt ein öffentlicher Schlüssel."));
    let key;
    if((owner.grants??[]).some(grant=>grant.packed_key))key=await acquireKey(owner);
    else{
     if(unlock||owner.grants?.length)throw Error(gettext("Kein entschlüsselbarer Bucket-Schlüssel vorhanden. Bitte die ursprüngliche Freigabe wiederherstellen."));
     let {password}=await askCredential([target],gettext("Erste verschlüsselte Freigabe"));
     try{await verifyCredential(target,password);key=crypto.getRandomValues(new Uint8Array(32));bucketKeys.set(owner.id,key)}finally{password=''}
    }
    packedKey=Array.from(await sealForCredential(target.public_key,key),byte=>byte.toString(16).padStart(2,'0')).join('');
   }
   if(mask)await connection().grantBucket(owner.id,row.user,mask,operation,packedKey);else await connection().revokeBucket(owner.id,row.user,operation);
   if(access!==owner||!$('bucket-create-dialog').open)return;for(const key of grantRetry.keys())if(key.startsWith(row.user+':'))grantRetry.delete(key);row.mask=mask;row.draft=false;if(remove)grantRows.splice(index,1);
   // The current bucket may be outside the visible search page. Keep its grant
   // material current so a second grant reuses the same bucket key.
   const grants=(owner.grants??[]).filter(grant=>grant.user_id!==row.user);
   if(mask)grants.push({user_id:row.user,permissions:mask,packed_key:packedKey||(owner.grants??[]).find(grant=>grant.user_id===row.user)?.packed_key||''});
   access={...owner,grants};
   await load();
   const refreshed=buckets.find(bucket=>bucket.id===owner.id);if(refreshed){access=refreshed;grantRows=(refreshed.grants??[]).map(grant=>({user:grant.user_id,mask:effectiveAccess(grant.permissions)}))}
  }catch(e){if(access===owner)$('bucket-access-error').textContent=e.message}
  finally{if(access?.id===owner.id&&$('bucket-create-dialog').open)renderAccess()}
 }
 async function startEncryptionMigration(bucket,resume){
  if(migrationRun)return;
  let record=resume?findMigrationForBucket(bucket.id):null;
  if(resume&&!record)throw Error(gettext("Kein gespeicherter Migrationszustand gefunden."));
  if(!record){
   if(bucket.encrypted||bucket.state==='deleting')throw Error(gettext("Dieser Bucket kann nicht verschlüsselt werden."));
   const grants=bucket.grants??[];
   if(grants.some(grant=>(effectiveAccess(grant.permissions)&4)!==0&&(effectiveAccess(grant.permissions)&1)===0))
    throw Error(gettext("Eine bestehende Freigabe erlaubt Anhängen ohne Lesen. Bitte ihre Rechte vor der Verschlüsselung anpassen."));
   const ids=grants.map(grant=>grant.user_id),result=await userCandidates('',ids);rememberUsers(result);
   const recipients=ids.length?ids.map(id=>users.find(user=>user.id===id)):result.choices.filter(user=>!user.disabled&&user.public_key);
   if(!recipients.length||recipients.some(user=>!user?.public_key||user.disabled))throw Error(gettext("Für jede Freigabe wird ein aktiver Benutzer mit öffentlichem Schlüssel benötigt."));
   let {user,password}=await askCredential(recipients,gettext("Bucket-Verschlüsselung vorbereiten"));
   let bucketKey;
   try{await verifyCredential(user,password);bucketKey=crypto.getRandomValues(new Uint8Array(32))}finally{password=''}
   try{
    const packedKeys={};
    for(const recipient of (ids.length?recipients:[user])){
     const packed=await sealForCredential(recipient.public_key,bucketKey);
     packedKeys[recipient.id]=Array.from(packed,byte=>byte.toString(16).padStart(2,'0')).join('');
    }
    record=migrationRecord(bucket,packedKeys,user.id);
    saveMigration(record);
    bucketKeys.set(record.id,bucketKey);
   }catch(error){bucketKey.fill(0);throw error}
  }
  const keyUserID=record.keyUser;
  let bucketKey=bucketKeys.get(record.id);
  if(!bucketKey){
   const result=await userCandidates('',[keyUserID]);rememberUsers(result);
   const user=users.find(candidate=>candidate.id===keyUserID);
   if(!user?.public_key)throw Error(gettext("Der Benutzer für den Migrationsschlüssel ist nicht verfügbar."));
   let {password}=await askCredential([user],gettext("Bucket-Verschlüsselung fortsetzen"));
   try{await verifyCredential(user,password);bucketKey=await openCredential(password,user.public_key,record.packedKeys[keyUserID])}
   finally{password=''}
   if(bucketKey.length!==32)throw Error(gettext("Ungültiger Migrationsschlüssel."));
  }
  const controller=new AbortController(),admin=connection();
  migrationRun=controller;
  try{
   const {Client}=await import('/assets/sdk/index.mjs');
   await runBucketMigration(record,{admin,bucketKey,signal:controller.signal,
    connect:(id,format,key)=>Client.connect({endpoint:location.origin,bucket:id,format,csrf:admin.csrf,routing:'gateway',bucketKey:key,signal:controller.signal}),
    onObject:()=>{migrationProgressCount++;renderMigrationProgress()},
    progress:message=>{migrationProgressStage=message;renderMigrationProgress()}});
   toast(gettext("Bucket „{0}“ ist verschlüsselt.", record.name));
  }finally{
   bucketKey.fill(0);bucketKeys.delete(record.id);migrationRun=null;
   await load();
  }
 }
 function openAction(id,kind){
  if(kind==='encrypt'||kind==='resume-encrypt'){
   const bucket=buckets.find(item=>item.id===id);
   if(migrationProgressActive){toast(gettext("Eine Bucket-Verschlüsselung läuft bereits."),true);return}
   if(bucket){migrationProgressActive=true;migrationProgressStage=gettext("Migration wird vorbereitet …");migrationProgressCount=0;renderMigrationProgress();void startEncryptionMigration(bucket,kind==='resume-encrypt').catch(error=>toast(error.message,true)).finally(()=>{migrationProgressActive=false;renderMigrationProgress()})}
   return;
  }
  const b=buckets.find(b=>b.id===id);if(!b||b.id===SYSTEM||b.state==='deleting'||deletionJobs.get(b.id)?.state==='pending')return;action={bucket:b,kind};actionRetry=kind==='delete'?deletionJobs.get(b.id)??null:null;
  const locked=b.state==='locked',title=kind==='clone'?gettext("Bucket kopieren"):kind==='rename'?gettext("Bucket umbenennen"):kind==='delete'?gettext("Bucket löschen"):locked?gettext("Bucket entsperren"):gettext("Bucket sperren");
  $('bucket-action-title').textContent=title;$('bucket-action-submit').textContent=title;$('bucket-action-submit').classList.toggle('danger-button',kind==='delete');$('bucket-action-description').textContent=`„${b.name}“`;$('bucket-action-error').textContent='';
  $('bucket-delete-users-option').hidden=kind!=='delete';$('bucket-delete-users').checked=actionRetry?.deleteUsers??true;
  $('bucket-rename-field').hidden=!['rename','clone'].includes(kind);$('bucket-new-name').required=['rename','clone'].includes(kind);$('bucket-new-name').disabled=false;$('bucket-new-name').value=kind==='clone'?backupBucketName(b.name):b.name;
  $('bucket-action-note').hidden=kind==='rename';$('bucket-action-note').textContent=kind==='clone'?gettext("Erstellt einen neuen Bucket mit denselben Speichereinstellungen. Benutzerfreigaben werden separat vergeben."):kind==='delete'?gettext("Der Bucket und alle darin gespeicherten Objekte werden gelöscht."):locked?gettext("Schreibzugriffe werden wieder freigegeben."):gettext("Objekte bleiben lesbar. Schreibzugriffe werden gesperrt.");$('bucket-action-dialog').showModal();
 }
 $('bucket-action-form').addEventListener('submit',async e=>{
  e.preventDefault();e.submitter.disabled=true;$('bucket-action-error').textContent='';
  const {bucket:b,kind}=action,name=$('bucket-new-name').value,deleteUsers=$('bucket-delete-users').checked,signature=JSON.stringify([b.id,kind,['rename','clone'].includes(kind)?name:kind==='delete'?deleteUsers:b.state]);if(actionRetry?.signature!==signature)actionRetry={signature,id:newID(),createID:newID(),destination:newID(),created:false};
  if(kind==='delete'){
   if(deletionJobs.get(b.id)?.state==='pending'){e.submitter.disabled=false;return}
   const owner=connection(),job={...actionRetry,deleteUsers,state:'pending'};deletionJobs.set(b.id,job);
   $('bucket-action-dialog').close();e.submitter.disabled=false;render();
   try{await owner.deleteBucket(b.id,job.id,deleteUsers)}catch(err){if(connection()!==owner)return;if(err.status!==404){job.state='failed';job.error=err.message;render();toast(gettext("Bucket „{0}“ konnte nicht gelöscht werden: {1}", b.name, err.message),true);return}}
   if(connection()!==owner)return;deletionJobs.delete(b.id);toast(gettext("Bucket wird gelöscht."));await Promise.allSettled([load(),onUsersChanged()]);return;
  }
  try{if(kind==='clone'){if(!actionRetry.created){const destination={...b,id:actionRetry.destination,name,state:'active',policy:structuredClone(b.policy),grants:[]};await connection().createBucket(destination,actionRetry.createID);actionRetry.created=true;$('bucket-new-name').disabled=true}await connection().cloneBucket(b.id,actionRetry.destination,actionRetry.id)}else if(kind==='rename')await connection().renameBucket(b.id,name,actionRetry.id);else await connection().lockBucket(b.id,b.state!=='locked',actionRetry.id);
   $('bucket-action-dialog').close();toast(kind==='clone'?gettext("Bucket wurde kopiert. Benutzerfreigaben können jetzt eingerichtet werden."):kind==='rename'?gettext("Bucket wurde umbenannt."):b.state==='locked'?gettext("Bucket wurde entsperrt."):gettext("Bucket wurde gesperrt."));await load();
  }catch(err){$('bucket-action-error').textContent=kind==='clone'&&actionRetry.created?gettext("Der Zielbucket ist angelegt. Kopieren erneut versuchen: {0}", err.message):err.message;if(kind==='clone'&&actionRetry.created)e.submitter.textContent=gettext("Kopieren erneut versuchen")}finally{e.submitter.disabled=false}
 });

 function syncStats(snapshot){
  const prior=seenStats.size;
  for(const b of snapshot?.buckets??[]) {
   if(b.id===SYSTEM)continue;
   if(prior&&!seenStats.has(b.id))pendingCatalog.add(b.id);
   seenStats.add(b.id);
  }
  if(!pager.more&&buckets.length)for(const id of seenStats)if(!buckets.some(b=>b.id===id)&&!checkedCatalog.has(id))pendingCatalog.add(id);
  if(pendingCatalog.size&&!syncingCatalog)void fetchNewBuckets();
 }
 async function fetchNewBuckets(){
  syncingCatalog=true;const seq=epoch,ids=[...pendingCatalog].slice(0,1000);for(const id of ids)pendingCatalog.delete(id);
  try{
   const page=await connection().listBucketsPage('',ids.length,$('bucket-search').value.trim(),ids);
   if(seq!==epoch)return;for(const id of ids)checkedCatalog.add(id);
   const byID=new Map(buckets.map(b=>[b.id,b])),last=buckets.at(-1)?.name;
   for(const b of page.buckets)if(!pager.more||!last||b.name<=last)byID.set(b.id,b);
   buckets=[...byID.values()].sort((a,b)=>a.name<b.name?-1:a.name>b.name?1:0);pager.items=buckets;
   pageMeta.all_total=page.all_total;if(!$('bucket-search').value.trim())pageMeta.total=page.all_total;
   pager.meta={...pager.meta,...pageMeta};render();pager.status();
  }catch(e){if(seq===epoch)$('buckets-error').textContent=e.message}finally{syncingCatalog=false;if(pendingCatalog.size)void fetchNewBuckets()}
 }
 function refreshThroughput(){for(const cell of $('bucket-rows').querySelectorAll('[data-bucket-throughput]'))cell.innerHTML=bucketThroughput(statsEntries(),cell.dataset.bucketThroughput)}
 return {load,openCreate,render,refreshThroughput,syncStats,acquireKey,clear(){migrationRun?.abort();for(const key of bucketKeys.values())key.fill(0);bucketKeys.clear();deletionJobs.clear();epoch++;seenStats.clear();checkedCatalog.clear();pendingCatalog.clear();clearTimeout(poll);search.clear();pager.clear();pageMeta={};userSearchEpoch++;clearTimeout(userSearchTimer);userChoices=[];buckets=[];users=[];render()}};
}
