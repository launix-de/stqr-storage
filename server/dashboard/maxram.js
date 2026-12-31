// SPDX-License-Identifier: GPL-3.0-only
import {gettext} from './i18n.js';
import {sizeLabel} from './size.js';

// A cluster percentage applies independently to each node's physical RAM.
// Background refreshes update measured usage without overwriting an edit.
export function setupMaxRAM(elements,{save,onSaved=()=>{},onError=()=>{}}){
 const {form,input,slider,maximum,valueLabel,maximumLabel,summary,error}=elements;
 let memory=null,dirty=false,saving=false;
 function selected(){
  if(!/^\d+$/.test(input.value))throw Error(gettext("Bitte einen ganzzahligen Prozentwert von 1 bis 50 eingeben."));
  const n=Number(input.value);
  if(n<1||n>50)throw Error(gettext("Bitte einen Prozentwert von 1 bis 50 eingeben."));
  return n;
 }
 function controls(){
  input.disabled=slider.disabled=saving||!memory;
  maximum.disabled=saving||!memory;
  form.querySelector('[type=submit]').disabled=saving||!memory;
 }
 function position(n,writeInput=true){
  slider.min='1';slider.max='50';slider.value=String(n);
  if(writeInput)input.value=String(n);
  valueLabel.textContent=`${n} %`;maximumLabel.textContent='50 %';
  slider.setAttribute('aria-valuetext',gettext("{0} Prozent", n));
 }
 function validateInput(){
  try{const n=selected();input.setCustomValidity('');position(n,false);error.textContent='';return true}
  catch(e){input.setCustomValidity(e.message);error.textContent=e.message;return false}
 }
 input.addEventListener('input',()=>{dirty=true;validateInput()});
 input.addEventListener('change',()=>{if(validateInput())input.value=String(selected())});
 slider.addEventListener('input',()=>{
  const n=Number(slider.value);if(!Number.isInteger(n)||n<1||n>50)return;
  dirty=true;position(n);input.setCustomValidity('');error.textContent='';
 });
 maximum.addEventListener('click',()=>{
  if(!memory)return;
  dirty=true;position(50);
  input.setCustomValidity('');error.textContent='';controls();
 });
 form.addEventListener('submit',async event=>{
  event.preventDefault();if(saving||!memory||!validateInput())return;
  const n=selected();saving=true;controls();
  try{const view=await save({maxram:n});dirty=false;update(view);onSaved(view)}
  catch(e){error.textContent=e.message;onError(e)}
  finally{saving=false;controls()}
 });
 function update(view){
  memory=view?.memory??null;
  if(!memory){controls();return}
  summary.textContent=gettext("Aktuell genutzt: {0} von {1}. Arbeitsspeicher dieser Node: {2}. Mindestens 16 MiB pro Node.", sizeLabel(BigInt(memory.used)), sizeLabel(BigInt(memory.effective)), sizeLabel(BigInt(memory.physical)));
  if(!dirty){const n=Number(memory.configured)||25;position(n);input.setCustomValidity('');error.textContent=''}
  controls();
 }
 function reset(){memory=null;dirty=false;error.textContent='';controls()}
 reset();return {update,reset};
}
