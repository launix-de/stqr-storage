// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import {filenameID,filename,listPage} from './format-plugins/fs-log.mjs';
for(const name of ['a','access.log','x'.repeat(32),'ä'.repeat(16)])
 assert.equal(filename(filenameID(name)),name);
assert.equal(filenameID('a'),'61'+'00'.repeat(31));
for(const name of ['','.', '..','a/b','a\0b','x'.repeat(33),'ä'.repeat(17)])
 assert.throws(()=>filenameID(name));
for(const id of ['00'.repeat(32),'61'+'00'.repeat(30)+'01','2e'+'00'.repeat(31),'2f'+'00'.repeat(31)])
 assert.throws(()=>filename(id));
let calls=0;
const id=filenameID('access.log');
const page=await listPage({scanObjects:async (after,limit,opts)=>{
 calls++; assert.equal(after,'');assert.equal(limit,20);assert.equal(opts.signal,'fixture');
 return {objects:[{id,info:{length:5n}}],next:'cursor'};
}},'',20,'access',{signal:'fixture'});
assert.equal(calls,1);assert.equal(page.next,'cursor');assert.equal(page.items[0].name,'access.log');
console.log('ISSUE220_PLUGIN_OK');
