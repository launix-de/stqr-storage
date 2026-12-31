// SPDX-License-Identifier: GPL-3.0-only
import {gettext} from './i18n.js';
import {listGroups} from './placement-groups.js';
import {newID} from './protocol.js';
import {formatSize,sizeLabel,sizeSteps} from './size.js';
import {parseQuota} from './bucket-codec.js';

const DEFAULT_GROUP='ff5354515244454641554c5401000000',SYSTEM_GROUP='53545152535953504701000000000000';
// Reuse the dashboard's discrete exponential size steps. Both zero and the
// exact physical-free endpoint remain representable without rounding upward.
export function userQuotaSteps(maximum,custom){return sizeSteps(maximum,custom,0n,1n)}
const quotaText=bytes=>bytes<1024n?`${bytes}B`:formatSize(bytes);
export function setupUserQuota({connection,toast=()=>{},onSaved=()=>{}}){
 const dialog=document.createElement('dialog');dialog.id='user-quota-dialog';
 dialog.innerHTML=`<form><div class="dialog-heading"><div><span class="eyebrow">${gettext("BENUTZERKONTINGENT")}</span><h2>${gettext("Speicherbudget")}</h2></div><button type="button" class="icon-button" data-close aria-label="${gettext("Schließen")}">×</button></div><p class="dialog-subtitle" data-user></p><p class="field-note">${gettext("Das gemeinsame Budget gilt für alle mit dem Benutzernamen-Präfix angelegten Buckets. 0 ist ein Null-Byte-Budget und sperrt neue Buckets sowie zusätzlichen Speicher. Dafür muss die bisherige logische Nutzung 0 sein.")}</p><label>${gettext("Placement Group für neue Buckets")}<select data-prefix-group></select></label><label class="checkbox-option"><input type="checkbox" data-unlimited><span>${gettext("Unbegrenzt")}</span></label><label for="user-quota-bytes">${gettext("Speicherbudget (K/M/G/T/P)")}</label><input id="user-quota-bytes" data-bytes inputmode="decimal" placeholder="50M" required><input data-range type="range" min="0" max="1000" step="1" aria-label="${gettext("Speicherbudget")}"><p class="field-note"><span data-value></span>${" " + gettext("· 0 bis") + " "}<span data-maximum></span> ${gettext("verfügbar")}</p><p class="error" data-error role="alert"></p><div class="dialog-actions"><button type="button" class="secondary" data-close>${gettext("Abbrechen")}</button><button type="submit" class="primary" data-save>${gettext("Speichern")}</button></div></form>`;
 document.body.append(dialog);
 const el=selector=>dialog.querySelector(selector);
 const group=el('[data-prefix-group]');
 let capacityRequest=0,selected,maximum=0n,originalQuota=0n,steps=[0n],retry,epoch=0,pending=false,loading=false;
 function value(){const bytes=parseQuota(el('[data-bytes]').value);if(bytes>9223372036854775807n)throw Error(gettext("Das Byte-Budget ist zu groß."));if(bytes>maximum&&bytes!==originalQuota)throw Error(gettext("Maximal {0} verfügbar.", quotaText(maximum)));return bytes}
 function updateSteps(bytes){steps=userQuotaSteps(maximum,bytes);el('[data-range]').max=String(Math.max(0,steps.length-1));const position=steps.indexOf(bytes);el('[data-range]').value=String(position<0?Math.max(0,steps.length-1):position)}
 function refresh(){const unlimited=el('[data-unlimited]').checked;el('[data-bytes]').disabled=unlimited;el('[data-range]').disabled=unlimited||maximum===0n;el('[data-value]').textContent=unlimited?gettext("Unbegrenzt"):sizeLabel(value());el('[data-maximum]').textContent=sizeLabel(maximum);el('[data-bytes]').setCustomValidity('');el('[data-save]').disabled=pending||loading}
 for(const button of dialog.querySelectorAll('[data-close]'))button.onclick=()=>{if(!pending)dialog.close()};
 dialog.addEventListener('cancel',event=>{if(pending)event.preventDefault()});
 el('[data-range]').oninput=()=>{el('[data-bytes]').value=quotaText(steps[Number(el('[data-range]').value)]??0n);refresh();el('[data-error]').textContent=''};
 el('[data-bytes]').oninput=()=>{try{updateSteps(value());refresh();el('[data-error]').textContent=''}catch(error){el('[data-error]').textContent=error.message;el('[data-bytes]').setCustomValidity(error.message);el('[data-save]').disabled=true}};
 el('[data-unlimited]').onchange=()=>{try{refresh();el('[data-error]').textContent=''}catch(error){el('[data-error]').textContent=error.message;el('[data-bytes]').setCustomValidity(error.message);el('[data-save]').disabled=true}};
 dialog.querySelector('form').onsubmit=async event=>{
  event.preventDefault();if(pending||loading||!selected)return;
  const owner=connection(),user=selected,seq=epoch;let quota;
  try{quota=el('[data-unlimited]').checked?-1n:value()}catch(error){el('[data-error]').textContent=error.message;return}
  const assignment=group.value===(user.prefix_group||DEFAULT_GROUP)?undefined:group.value;
  const signature=`${user.id}:${quota}:${assignment??''}`;if(retry?.signature!==signature)retry={signature,id:newID()};
  pending=true;group.disabled=true;el('[data-save]').disabled=true;el('[data-error]').textContent='';
  try{await owner.setUserQuota(user.id,quota,retry.id,assignment);if(seq===epoch&&connection()===owner){dialog.close();onSaved(user,quota,assignment);toast(gettext("Speicherbudget für „{0}“ gespeichert.", user.name))}}catch(error){if(seq===epoch)el('[data-error]').textContent=error.message}finally{pending=false;if(seq===epoch){group.disabled=false;el('[data-save]').disabled=false}}
 };
 dialog.addEventListener('close',()=>{epoch++;selected=null;retry=null});
 async function capacity(scoped,seq){
  const id=group.value,request=++capacityRequest;
  loading=true;el('[data-save]').disabled=true;
  try{
   const result=await scoped.bucketQuotaCapacity('00000000000000000000000000000000','hdd',255,0,id,'physical');
   if(seq!==epoch||connection()!==scoped||request!==capacityRequest)return;
   maximum=BigInt(result.maximum);
   if(maximum>9223372036854775807n)maximum=9223372036854775807n;
   loading=false;
   if(el('[data-unlimited]').checked){updateSteps(0n);refresh();el('[data-error]').textContent=''}else el('[data-bytes]').oninput();
   if(originalQuota>maximum&&el('[data-bytes]').value===quotaText(originalQuota))el('[data-error]').textContent=gettext("Das bestehende Budget ist größer als der freie Speicher. Es kann unverändert bleiben.");
  }catch(error){if(seq===epoch&&request===capacityRequest)el('[data-error]').textContent=error.message}
 }
 return {async open(user){
  selected=user;retry=null;pending=false;loading=true;originalQuota=0n;
  const seq=++epoch,scoped=connection();
  el('[data-user]').textContent=gettext("{0} · Präfix {1}-", user.name, user.name);
  el('[data-error]').textContent='';el('[data-bytes]').value='0B';maximum=0n;
  group.replaceChildren();group.disabled=true;
  updateSteps(0n);el('[data-unlimited]').checked=false;refresh();dialog.showModal();
  try{
   const [quota,groups]=await Promise.all([scoped.getUserQuota(user.id),listGroups(scoped)]);
   if(seq!==epoch||connection()!==scoped)return;
   for(const g of groups)if(g.id!==SYSTEM_GROUP)group.add(new Option(g.name,g.id));
   group.value=user.prefix_group||DEFAULT_GROUP;
   if(!group.value)throw Error(gettext("Zugewiesene Placement Group fehlt."));
   group.disabled=false;group.onchange=()=>capacity(scoped,seq);
   originalQuota=quota;el('[data-unlimited]').checked=quota===-1n;
   el('[data-bytes]').value=quotaText(quota<0n?0n:quota);
   await capacity(scoped,seq);
  }catch(error){if(seq===epoch)el('[data-error]').textContent=error.message}
 },clear(){if(dialog.open)dialog.close()}};
}
