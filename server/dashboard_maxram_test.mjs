// SPDX-License-Identifier: GPL-3.0-only
import test from 'node:test';
import assert from 'node:assert/strict';
import {setupMaxRAM} from './dashboard/maxram.js';
class Element{
 value='';checked=false;disabled=false;textContent='';validity='';listeners=new Map();attributes=new Map();
 addEventListener(type,fn){this.listeners.set(type,fn)}
 setCustomValidity(value){this.validity=value}
 setAttribute(key,value){this.attributes.set(key,value)}
 async emit(type){return this.listeners.get(type)?.({preventDefault(){}})}
}
const view=(configured='25',used='0')=>({memory:{configured,used,physical:'1073741824',effective:String(BigInt(configured||25)===0n?268435456n:[16777216n,1073741824n*BigInt(configured)/100n].reduce((a,b)=>a>b?a:b)),maximum:'536870912',connection:'107374182',minimum:'16777216',percent_maximum:'50'}});
function fixture(){
 const e=Object.fromEntries(['form','input','slider','maximum','valueLabel','maximumLabel','summary','error','submit'].map(name=>[name,new Element()]));
 e.form.querySelector=()=>e.submit;const requests=[];
 const controller=setupMaxRAM(e,{save:async patch=>{requests.push(patch);return view(String(patch.maxram))}});
 controller.update(view());return {e,controller,requests};
}
test('maxram default is25 percent with1..50 slider and effective byte summary',()=>{
 const {e}=fixture();assert.equal(e.input.value,'25');assert.equal(e.slider.disabled,false);assert.equal(e.slider.min,'1');assert.equal(e.slider.max,'50');assert.equal(e.maximumLabel.textContent,'50 %');assert.match(e.summary.textContent,/256 MiB/);assert.match(e.summary.textContent,/16 MiB/);
});
test('maxram integer percent input and slider bind both ways',async()=>{
 const {e}=fixture();e.input.value='40';await e.input.emit('input');assert.equal(e.input.validity,'');assert.equal(e.input.value,'40');assert.equal(e.slider.value,'40');assert.equal(e.valueLabel.textContent,'40 %');assert.equal(e.slider.attributes.get('aria-valuetext'),'40 Prozent');e.slider.value='12';await e.slider.emit('input');assert.equal(e.input.value,'12');assert.equal(e.valueLabel.textContent,'12 %');
});
test('maxram maximum and default save only a percentage cluster field',async()=>{
 const {e,requests}=fixture();await e.maximum.emit('click');await e.form.emit('submit');assert.deepEqual(requests,[{maxram:50}]);e.input.value='25';await e.input.emit('input');await e.form.emit('submit');assert.deepEqual(requests.at(-1),{maxram:25});assert.equal(e.input.value,'25');
});
test('maxram bytes, fractional, missing, zero and above-cap entries never submit',async()=>{
 const {e,requests}=fixture();for(const value of ['51','-1','1.5','garbage','0','50M','']){e.input.value=value;await e.input.emit('input');await e.form.emit('submit');assert.notEqual(e.input.validity,'');assert.equal(requests.length,0)}
});
test('maxram refresh updates bytes while preserving unsaved percent',async()=>{
 const {e,controller}=fixture();e.input.value='40';await e.input.emit('input');controller.update(view('25','1048576'));assert.equal(e.input.value,'40');assert.match(e.summary.textContent,/1 MiB/);controller.reset();controller.update(view('0'));assert.equal(e.input.value,'25');
});
