// SPDX-License-Identifier: GPL-3.0-only
// Public object API for an encrypted bucket. The inner Client sees ciphertext.
import {CIPHER_BLOCK,PLAIN_BLOCK} from './encrypted.mjs';
import {newID} from './codec.mjs';

const MAX_OBJECT = 16 << 20;
const dataBytes = async value => value instanceof Uint8Array ? value :
  typeof Blob !== 'undefined' && value instanceof Blob ? new Uint8Array(await value.arrayBuffer()) : new Uint8Array(value);
const isMissing = error => error?.status === 404;
const isConflict = error => error?.status === 409 || error?.status === 412;
const clipped = (start,length,total) => start >= total ? 0n : length < total-start ? length : total-start;
const safeForward = new Set(['bucketAccess','space','pendingMark','syncThrough','captureFence','sync','close','reconnect','concurrentObjectRequests']);
const failedCondition = () => Object.assign(Error('Encrypted write precondition failed'),{status:412});

export class EncryptedClient {
  constructor(raw,codec) {
    this.raw=raw; this.codec=codec; this.appendAttempts=new Map();
    return new Proxy(this,{get:(target,name,receiver)=>{
      if(name in target) {
        const value=Reflect.get(target,name,receiver);
        return typeof value==='function'?value.bind(target):value;
      }
      const value=raw[name];
      if(typeof value==='function') {
        if(!safeForward.has(name)) throw Error('Unsupported encrypted bucket operation: '+String(name));
        return value.bind(raw);
      }
      return value;
    }});
  }
  async _id(oid) { return this.codec.objectID(oid); }
  _info(raw) { return {...raw,length:this.codec.plainLength(raw.length),payloadDigest:null}; }
  async _stat(oid,o={}) { return this.raw.stat(await this._id(oid),o); }
  async stat(oid,o={}) { return this._info(await this._stat(oid,o)); }
  async _wireOptions(oid,o,rawInfo){
    const wire={...o};delete wire.compare;delete wire.compareOffset;delete wire.expectedLength;
    if(o.expectedLength!=null){
      const expected=BigInt(o.expectedLength);
      if(expected<0n||expected!==(rawInfo?this.codec.plainLength(rawInfo.length):0n))throw failedCondition();
      wire.expectedLength=rawInfo?rawInfo.length:0n;
    }
    if(o.compare!=null){
      const expected=await dataBytes(o.compare),at=BigInt(o.compareOffset??0n);
      if(!rawInfo||at<0n||at+BigInt(expected.length)>this.codec.plainLength(rawInfo.length))throw failedCondition();
      if(expected.length){
        const first=at/BigInt(PLAIN_BLOCK),last=(at+BigInt(expected.length)-1n)/BigInt(PLAIN_BLOCK);
        const frames=[];let cursor=0;
        for(let index=first;index<=last;index++){
          const {cipher,plain}=await this._block(oid,index,rawInfo,o);
          const start=index*BigInt(PLAIN_BLOCK),begin=at>start?Number(at-start):0;
          const end=at+BigInt(expected.length)-start<BigInt(plain.length)?Number(at+BigInt(expected.length)-start):plain.length;
          const seen=plain.subarray(begin,end);
          if(seen.length!==end-begin||seen.some((value,i)=>value!==expected[cursor+i]))throw failedCondition();
          cursor+=seen.length;frames.push(cipher);
        }
        const size=frames.reduce((sum,frame)=>sum+frame.length,0);
        if(size>1<<20)throw RangeError('Encrypted comparison exceeds the protocol limit');
        wire.compare=new Uint8Array(size);let offset=0;
        for(const frame of frames){wire.compare.set(frame,offset);offset+=frame.length}
        wire.compareOffset=this.codec.cipherOffset(first);
      }
    }
    return wire;
  }
  async _mergeCompare(encryptedID,wire,compareOffset,compare,o){
    if(!wire.compare?.length)return {compareOffset,compare};
    const start=wire.compareOffset<compareOffset?wire.compareOffset:compareOffset;
    const end=wire.compareOffset+BigInt(wire.compare.length)>compareOffset+BigInt(compare.length)
      ?wire.compareOffset+BigInt(wire.compare.length):compareOffset+BigInt(compare.length);
    if(end-start>1n<<20n)throw RangeError('Encrypted comparison exceeds the protocol limit');
    const joined=(await this.raw.getRange(encryptedID,start,end-start,o)).data;
    const publicAt=Number(wire.compareOffset-start),oldAt=Number(compareOffset-start);
    if(joined.length!==Number(end-start)||
      wire.compare.some((value,i)=>joined[publicAt+i]!==value)||
      compare.some((value,i)=>joined[oldAt+i]!==value))throw failedCondition();
    return {compareOffset:start,compare:joined};
  }
  async _block(oid,index,rawInfo,o={}) {
    const offset=this.codec.cipherOffset(index);
    if(offset>=rawInfo.length) return {cipher:new Uint8Array(),plain:new Uint8Array()};
    const length=rawInfo.length-offset<BigInt(CIPHER_BLOCK)?rawInfo.length-offset:BigInt(CIPHER_BLOCK);
    const {data}=await this.raw.getRange(await this._id(oid),offset,length,o);
    return {cipher:data,plain:await this.codec.decryptBlock(oid,index,data)};
  }
  async _read(oid,offset,length,o={}) {
    offset=BigInt(offset);length=BigInt(length);
    if(offset<0n||length<0n||offset+length>0xffffffffffffffffn)throw RangeError('Invalid encrypted range');
    const rawInfo=await this._stat(oid,o), info=this._info(rawInfo), count=clipped(offset,length,info.length);
    if(count>BigInt(MAX_OBJECT))throw RangeError('Use getRangeTo for payloads above 16 MiB');
    const out=new Uint8Array(Number(count));
    if(count===0n)return {data:out,info};
    const first=offset/BigInt(PLAIN_BLOCK), last=(offset+count-1n)/BigInt(PLAIN_BLOCK);
    for(let i=first;i<=last;i++){
      const {plain}=await this._block(oid,i,rawInfo,o);
      const from=i*BigInt(PLAIN_BLOCK), begin=offset>from?Number(offset-from):0;
      const end=offset+count-from<BigInt(plain.length)?Number(offset+count-from):plain.length;
      if(end>begin)out.set(plain.subarray(begin,end),Number(from+BigInt(begin)-offset));
    }
    return {data:out,info};
  }
  async get(oid,o={}) { const info=await this.stat(oid,o);return this._read(oid,0n,info.length,o); }
  getRange(oid,offset,length,o={}) { return this._read(oid,offset,length,o); }
  async getTo(oid,sink,o={}) {
    const info=await this.stat(oid,o);
    for(let at=0n;at<info.length;at+=BigInt(PLAIN_BLOCK)){
      const {data}=await this._read(oid,at,BigInt(PLAIN_BLOCK),o);
      await sink(data);
    }
    return info;
  }
  async getRangeTo(oid,offset,length,sink,o={}) {
    offset=BigInt(offset);length=BigInt(length);
    const info=await this.stat(oid,o);
    const count=clipped(offset,length,info.length);
    for(let at=0n;at<count;at+=BigInt(PLAIN_BLOCK)){
      const take=count-at<BigInt(PLAIN_BLOCK)?count-at:BigInt(PLAIN_BLOCK);
      const {data}=await this._read(oid,offset+at,take,o);
      await sink(data);
    }
    return info;
  }
  async getRangeToMatching(oid,offset,length,condition,sink,o={}) {
    offset=BigInt(offset);length=BigInt(length);
    if(offset<0n||length<0n||typeof sink!=='function')throw RangeError('Invalid encrypted read');
    const encryptedID=await this._id(oid),rawInfo=await this.raw.stat(encryptedID,o);
    const info=this._info(rawInfo),count=clipped(offset,length,info.length);
    if(condition?.length!=null&&BigInt(condition.length)!==info.length)throw Error('Read condition failed');
    let compare=new Uint8Array(),compareOffset=0n;
    if(condition?.bytes!=null){
      const expected=await dataBytes(condition.bytes),at=BigInt(condition.offset??0n);
      if(at<0n||at+BigInt(expected.length)>info.length)throw Error('Read condition failed');
      if(expected.length){
        const first=at/BigInt(PLAIN_BLOCK),last=(at+BigInt(expected.length)-1n)/BigInt(PLAIN_BLOCK);
        const frames=[];let cursor=0;
        for(let index=first;index<=last;index++){
          const {cipher,plain}=await this._block(oid,index,rawInfo,o);
          frames.push(cipher);
          const start=index*BigInt(PLAIN_BLOCK),begin=at>start?Number(at-start):0;
          const end=at+BigInt(expected.length)-start<BigInt(plain.length)?Number(at+BigInt(expected.length)-start):plain.length;
          const seen=plain.subarray(begin,end);
          if(seen.length!==end-begin||seen.some((value,i)=>value!==expected[cursor+i]))throw Error('Read condition failed');
          cursor+=seen.length;
        }
        const size=frames.reduce((sum,frame)=>sum+frame.length,0);
        if(size>1<<20)throw RangeError('Encrypted read comparison exceeds the protocol limit');
        compare=new Uint8Array(size);let writeAt=0;for(const frame of frames){compare.set(frame,writeAt);writeAt+=frame.length}
        compareOffset=this.codec.cipherOffset(first);
      }
    }
    const wireCondition={length:rawInfo.length,offset:compareOffset,bytes:compare};
    if(count===0n){await this.raw.getRangeToMatching(encryptedID,0n,0n,wireCondition,async()=>{},o);return info}
    const first=offset/BigInt(PLAIN_BLOCK),last=(offset+count-1n)/BigInt(PLAIN_BLOCK);
    const start=this.codec.cipherOffset(first);
    const end=last===info.length/BigInt(PLAIN_BLOCK)&&info.length%BigInt(PLAIN_BLOCK)!==0n
      ?rawInfo.length:this.codec.cipherOffset(last+1n);
    let frameIndex=first,pending=new Uint8Array(),delivered=0n;
    const consume=async part=>{
      const merged=new Uint8Array(pending.length+part.length);merged.set(pending);merged.set(part,pending.length);pending=merged;
      while(frameIndex<=last){
        const frameSize=frameIndex===info.length/BigInt(PLAIN_BLOCK)&&info.length%BigInt(PLAIN_BLOCK)!==0n
          ?Number(rawInfo.length-this.codec.cipherOffset(frameIndex)):CIPHER_BLOCK;
        if(pending.length<frameSize)break;
        const frame=pending.subarray(0,frameSize),plain=await this.codec.decryptBlock(oid,frameIndex,frame);
        const blockStart=frameIndex*BigInt(PLAIN_BLOCK),begin=offset>blockStart?Number(offset-blockStart):0;
        const stop=offset+count-blockStart<BigInt(plain.length)?Number(offset+count-blockStart):plain.length;
        if(stop>begin){const output=plain.subarray(begin,stop);await sink(output);delivered+=BigInt(output.length)}
        pending=pending.slice(frameSize);frameIndex++;
      }
    };
    await this.raw.getRangeToMatching(encryptedID,start,end-start,wireCondition,consume,o);
    if(frameIndex!==last+1n||pending.length||delivered!==count)throw Error('Incomplete encrypted read');
    return info;
  }
  async put(oid,value,o={}) {
    const encryptedID=await this._id(oid);
    let rawInfo;try{rawInfo=await this.raw.stat(encryptedID,o)}catch(error){if(!isMissing(error))throw error}
    const wire=await this._wireOptions(oid,o,rawInfo);
    if(typeof Blob!=='undefined'&&value instanceof Blob&&value.size>MAX_OBJECT){
      const frames=[];
      for(let at=0,index=0;at<value.size;at+=PLAIN_BLOCK,index++){
        const plain=new Uint8Array(await value.slice(at,at+PLAIN_BLOCK).arrayBuffer());
        frames.push(await this.codec.encryptBlock(oid,BigInt(index),plain));
      }
      return this._info(await this.raw.put(encryptedID,new Blob(frames),wire));
    }
    const plain=await dataBytes(value);
    const cipher=await this.codec.encryptObject(oid,plain);
    return this._info(await this.raw.put(encryptedID,cipher,wire));
  }
  async _putRange(oid,offset,value,o={}) {
    offset=BigInt(offset);const data=await dataBytes(value);
    if(offset<0n||offset+BigInt(data.length)>0xffffffffffffffffn)throw RangeError('Invalid encrypted range');
    const encryptedID=await this._id(oid);
    let rawInfo;
    try {rawInfo=await this.raw.stat(encryptedID,o)} catch(error){
      if(!isMissing(error))throw error;
      if(offset+BigInt(data.length)>BigInt(MAX_OBJECT))throw RangeError('Sparse encrypted write too large');
      const plain=new Uint8Array(Number(offset)+data.length);plain.set(data,Number(offset));
      return this.put(oid,plain,{...o,absent:true});
    }
    if(o.absent)throw Error('Encrypted write requires an absent object');
    const oldLength=this.codec.plainLength(rawInfo.length);
    if(data.length===0){await this._wireOptions(oid,o,rawInfo);return this._info(rawInfo)}
    if(offset%BigInt(PLAIN_BLOCK)===0n&&data.length%PLAIN_BLOCK===0){
      for(let attempt=0;attempt<64;attempt++){
        rawInfo=await this.raw.stat(encryptedID,o);
        if(offset+BigInt(data.length)>this.codec.plainLength(rawInfo.length))break;
        const wire=await this._wireOptions(oid,o,rawInfo),frames=[];
        const first=offset/BigInt(PLAIN_BLOCK);
        for(let at=0;at<data.length;at+=PLAIN_BLOCK)
          frames.push(await this.codec.encryptBlock(oid,first+BigInt(at/PLAIN_BLOCK),data.subarray(at,at+PLAIN_BLOCK)));
        const cipher=new Uint8Array(frames.length*CIPHER_BLOCK);
        for(let index=0;index<frames.length;index++)cipher.set(frames[index],index*CIPHER_BLOCK);
        try{return this._info(await this.raw.putRange(encryptedID,this.codec.cipherOffset(first),cipher,{...wire,expectedLength:rawInfo.length}))}
        catch(error){if(!isConflict(error))throw error}
      }
    }
    let cursor=0n;
    let publicOptions=o;
    // Fill sparse gaps one block at a time; each block publication is atomic.
    const first=oldLength<offset?oldLength:offset;
    for(let block=first/BigInt(PLAIN_BLOCK);block*BigInt(PLAIN_BLOCK)<offset+BigInt(data.length);block++){
      const blockStart=block*BigInt(PLAIN_BLOCK), pieceStart=offset>blockStart?offset:blockStart;
      const pieceEnd=offset+BigInt(data.length)<blockStart+BigInt(PLAIN_BLOCK)?offset+BigInt(data.length):blockStart+BigInt(PLAIN_BLOCK);
      const hasData=pieceEnd>pieceStart;
      for(let attempt=0;;attempt++){
        if(attempt>=64)throw Error('Encrypted write contention');
        rawInfo=await this.raw.stat(encryptedID,o);
        const wire=await this._wireOptions(oid,publicOptions,rawInfo);
        const logical=this.codec.plainLength(rawInfo.length);
        if(blockStart>logical)throw Error('Encrypted sparse gap');
        const old=await this._block(oid,block,rawInfo,o);
        const required=hasData?Number(pieceEnd-blockStart):0;
        const size=Math.max(old.plain.length,required,blockStart<offset?Number((offset-blockStart)<BigInt(PLAIN_BLOCK)?offset-blockStart:BigInt(PLAIN_BLOCK)):0);
        if(size>PLAIN_BLOCK)throw Error('Encrypted block overflow');
        const next=new Uint8Array(size);next.set(old.plain);
        if(hasData){
          const begin=Number(pieceStart-offset),end=Number(pieceEnd-offset);
          next.set(data.subarray(begin,end),Number(pieceStart-blockStart));
        }
        if(next.length===old.plain.length&&next.every((v,i)=>v===old.plain[i]))break;
        const frame=await this.codec.encryptBlock(oid,block,next);
        try {
          if(frame.length===old.cipher.length){
            await this.raw.cas(encryptedID,this.codec.cipherOffset(block),old.cipher,frame,{...wire,scope:'range'});
          }else{
            const condition=await this._mergeCompare(encryptedID,wire,this.codec.cipherOffset(block),old.cipher,o);
            await this.raw.putRange(encryptedID,this.codec.cipherOffset(block),frame,{
              ...wire,expectedLength:rawInfo.length,...condition,
            });
          }
          publicOptions={};
          break;
        } catch(error){if(!isConflict(error))throw error}
      }
      if(hasData)cursor+=pieceEnd-pieceStart;
    }
    return this.stat(oid,o);
  }
  putRange(oid,offset,data,o={}) {return this._putRange(oid,offset,data,o)}
  async append(oid,value,o={}) {
    const data=await dataBytes(value),encryptedID=await this._id(oid),publicID=o.requestId??newID();
    const prior=this.appendAttempts.get(publicID);
    if(prior){
      if(prior.oid!==oid||prior.data.length!==data.length||prior.data.some((v,i)=>v!==data[i]))throw Error('Append request ID reused for different data');
      if(prior.result)return prior.result;
      try {
        const info=await this.raw[prior.method](encryptedID,...prior.args,{...prior.options,requestId:prior.rawID});
        const result={info:this._info(info),startOffset:prior.start};
        prior.result=result;return result;
      } catch(error){
        if(!isConflict(error)){error.requestId=publicID;throw error}
        this.appendAttempts.delete(publicID);
      }
    }
    if(data.length===0){const rawInfo=await this.raw.stat(encryptedID,o);await this._wireOptions(oid,o,rawInfo);const info=this._info(rawInfo);return {info,startOffset:info.length}}
    for(let attempt=0;attempt<64;attempt++){
      let rawInfo;
      try {rawInfo=await this.raw.stat(encryptedID,o)} catch(error){
        if(!isMissing(error))throw error;
        const wire=await this._wireOptions(oid,o,undefined);
        const cipher=await this.codec.encryptObject(oid,data);
        const state={oid,data:data.slice(),method:'put',args:[cipher],options:{...wire,absent:true},rawID:attempt?newID():publicID,start:0n};
        this.appendAttempts.set(publicID,state);
        try {const info=await this.raw.put(encryptedID,cipher,{...state.options,requestId:state.rawID});const result={info:this._info(info),startOffset:0n};state.result=result;return result}
        catch(writeError){if(isConflict(writeError)){this.appendAttempts.delete(publicID);continue}writeError.requestId=publicID;throw writeError}
      }
      if(o.absent)throw Error('Encrypted append requires an absent object');
      const wire=await this._wireOptions(oid,o,rawInfo);
      const start=this.codec.plainLength(rawInfo.length);
      const blockIndex=start/BigInt(PLAIN_BLOCK),old=await this._block(oid,blockIndex,rawInfo,o);
      const combined=new Uint8Array(old.plain.length+data.length);
      combined.set(old.plain);combined.set(data,old.plain.length);
      const frames=[];
      for(let at=0,part=0;at<combined.length;at+=PLAIN_BLOCK,part++)
        frames.push(await this.codec.encryptBlock(oid,blockIndex+BigInt(part),combined.subarray(at,at+PLAIN_BLOCK)));
      const cipher=new Uint8Array(frames.reduce((sum,frame)=>sum+frame.length,0));
      let at=0;for(const frame of frames){cipher.set(frame,at);at+=frame.length}
      const condition=await this._mergeCompare(encryptedID,wire,this.codec.cipherOffset(blockIndex),old.cipher,o);
      const state={oid,data:data.slice(),method:'putRange',args:[this.codec.cipherOffset(blockIndex),cipher],options:{
        ...wire,expectedLength:rawInfo.length,...condition,
      },rawID:attempt?newID():publicID,start};
      this.appendAttempts.set(publicID,state);
      try {
        const info=await this.raw.putRange(encryptedID,...state.args,{...state.options,requestId:state.rawID});
        const result={info:this._info(info),startOffset:start};state.result=result;return result;
      } catch(error){
        if(!isConflict(error)){error.requestId=publicID;throw error}
        this.appendAttempts.delete(publicID);
      }
    }
    throw Error('Encrypted append contention');
  }
  putAsync(oid,data,o={}) {return this.put(oid,data,o)}
  putRangeAsync(oid,offset,data,o={}) {return this.putRange(oid,offset,data,o)}
  async putFrom(oid,source,length,o={}) {return this.put(oid,await this._source(source,length),o)}
  async putRangeFrom(oid,offset,source,length,o={}) {return this.putRange(oid,offset,await this._source(source,length),o)}
  async appendFrom(oid,source,length,o={}) {return this.append(oid,await this._source(source,length),o)}
  async _source(source,length){
    length=BigInt(length);
    if(typeof Blob!=='undefined'&&source instanceof Blob){if(BigInt(source.size)!==length)throw RangeError('Source length mismatch');return source}
    if(length>BigInt(MAX_OBJECT))throw RangeError('Encrypted source too large');
    const out=new Uint8Array(Number(length));let at=0;
    for await(const part of source){const b=await dataBytes(part);if(at+b.length>out.length)throw RangeError('Source exceeds length');out.set(b,at);at+=b.length}
    if(at!==out.length)throw RangeError('Source shorter than length');
    return out;
  }
  async truncate(oid,length,o={}) {
    length=BigInt(length);if(length<0n||length>0xffffffffffffffffn)throw RangeError('Invalid encrypted length');
    const encryptedID=await this._id(oid);
    if(o.absent)throw Error('Encrypted truncate requires an absent object');
    for(let attempt=0;attempt<64;attempt++){
      const rawInfo=await this.raw.stat(encryptedID,o),oldLength=this.codec.plainLength(rawInfo.length);
      const wire=await this._wireOptions(oid,o,rawInfo);
      if(length===oldLength)return this._info(rawInfo);
      if(length>oldLength){
        const gap=length-oldLength;
        if(gap>BigInt(Number.MAX_SAFE_INTEGER))throw RangeError('Encrypted extension too large');
        return (await this.append(oid,new Uint8Array(Number(gap)),o)).info;
      }
      const block=length/BigInt(PLAIN_BLOCK),within=Number(length%BigInt(PLAIN_BLOCK));
      if(block===0n){
        const old=await this._block(oid,0n,rawInfo,o);
        const frame=await this.codec.encryptBlock(oid,0n,old.plain.subarray(0,within));
        try{
          const condition=await this._mergeCompare(encryptedID,wire,0n,old.cipher,o);
          if(rawInfo.length>BigInt(CIPHER_BLOCK))
            await this.raw.truncate(encryptedID,BigInt(CIPHER_BLOCK),{...wire,expectedLength:rawInfo.length,...condition});
          const currentLength=rawInfo.length>BigInt(CIPHER_BLOCK)?BigInt(CIPHER_BLOCK):rawInfo.length;
          const lastOptions=rawInfo.length>BigInt(CIPHER_BLOCK)?{expectedLength:currentLength,compareOffset:0n,compare:old.cipher}:{...wire,expectedLength:currentLength,...condition};
          return this._info(await this.raw.put(encryptedID,frame,lastOptions));
        }catch(error){if(!isConflict(error))throw error;continue}
      }
      const boundary=this.codec.cipherOffset(block);
      if(within===0){
        try{return this._info(await this.raw.truncate(encryptedID,boundary,{...wire,expectedLength:rawInfo.length}))}
        catch(error){if(!isConflict(error))throw error;continue}
      }
      const old=await this._block(oid,block,rawInfo,o);
      const frame=await this.codec.encryptBlock(oid,block,old.plain.subarray(0,within));
      try{
        const condition=await this._mergeCompare(encryptedID,wire,boundary,old.cipher,o);
        await this.raw.truncate(encryptedID,boundary,{...wire,expectedLength:rawInfo.length,...condition});
        return this._info(await this.raw.putRange(encryptedID,boundary,frame,{expectedLength:boundary}));
      }catch(error){if(!isConflict(error))throw error}
    }
    throw Error('Encrypted truncate contention');
  }
  trunc(oid,length,o={}){return this.truncate(oid,length,o)}
  async delete(oid,o={}) {
    const encryptedID=await this._id(oid);
    let rawInfo;try{rawInfo=await this.raw.stat(encryptedID,o)}catch(error){if(!isMissing(error))throw error}
    return this.raw.delete(encryptedID,await this._wireOptions(oid,o,rawInfo));
  }
  async cas(oid,offset,expected,replacement,o={}) {
    offset=BigInt(offset);expected=await dataBytes(expected);replacement=await dataBytes(replacement);
    for(let attempt=0;attempt<64;attempt++){
    if(o.scope==='object'||o.scope===1){
      if(offset!==0n)throw RangeError('Invalid CASObject');
      const encryptedID=await this._id(oid);
      let oldCipher,oldPlain,rawInfo;
      try {const got=await this.raw.get(encryptedID,o);oldCipher=got.data;rawInfo=got.info;oldPlain=await this.codec.decryptObject(oid,oldCipher)}
      catch(error){if(!isMissing(error))throw error;oldCipher=new Uint8Array();oldPlain=new Uint8Array()}
      if(oldPlain.length!==expected.length||oldPlain.some((v,i)=>v!==expected[i]))throw Error('CAS compare failed');
      const nextCipher=await this.codec.encryptObject(oid,replacement);
      const wireOptions=await this._wireOptions(oid,o,rawInfo);
      try{return this._info(await this.raw.cas(encryptedID,0n,oldCipher,nextCipher,{...wireOptions,scope:'object'}))}
      catch(error){if(isConflict(error))continue;throw error}
    }
    if(expected.length!==replacement.length)throw RangeError('Invalid CAS range');
    if(expected.length===0)return this.stat(oid,o);
    const encryptedID=await this._id(oid),rawInfo=await this.raw.stat(encryptedID,o);
    const plainLength=this.codec.plainLength(rawInfo.length);
    if(offset<0n||offset+BigInt(expected.length)>plainLength)throw Error('CAS compare failed');
    const first=offset/BigInt(PLAIN_BLOCK),last=(offset+BigInt(expected.length)-1n)/BigInt(PLAIN_BLOCK);
    const oldFrames=[],nextFrames=[];
    for(let index=first;index<=last;index++){
      const {cipher,plain}=await this._block(oid,index,rawInfo,o);
      const blockStart=index*BigInt(PLAIN_BLOCK);
      const from=offset>blockStart?offset:blockStart;
      const to=offset+BigInt(expected.length)<blockStart+BigInt(plain.length)?offset+BigInt(expected.length):blockStart+BigInt(plain.length);
      const begin=Number(from-offset),end=Number(to-offset),blockOffset=Number(from-blockStart);
      const seen=plain.subarray(blockOffset,blockOffset+end-begin);
      if(seen.length!==end-begin||seen.some((v,i)=>v!==expected[begin+i]))throw Error('CAS compare failed');
      const next=plain.slice();next.set(replacement.subarray(begin,end),blockOffset);
      oldFrames.push(cipher);nextFrames.push(await this.codec.encryptBlock(oid,index,next));
    }
    const join=chunks=>{const out=new Uint8Array(chunks.reduce((n,c)=>n+c.length,0));let at=0;for(const c of chunks){out.set(c,at);at+=c.length}return out};
    const wireOptions=await this._wireOptions(oid,o,rawInfo);
    try{return this._info(await this.raw.cas(encryptedID,this.codec.cipherOffset(first),join(oldFrames),join(nextFrames),{...wireOptions,scope:'range'}))}
    catch(error){if(isConflict(error))continue;throw error}
    }
    throw Error('Encrypted CAS contention');
  }
  async scanObjects(after='',limit=100,o={}) {
    const page=await this.raw.scanObjects(after?await this._id(after):'',limit,o);
    return {objects:await Promise.all(page.objects.map(async object=>({id:await this.codec.objectID(object.id,true),length:this.codec.plainLength(object.length)}))),next:page.next?await this.codec.objectID(page.next,true):''};
  }
  async subscribe(oid,o={}) {return this._subscribe(oid,o,false)}
  async invalidate(oid,o={}) {return this._subscribe(oid,o,true)}
  async share(oid,o={}) {
    const raw=await this.raw.share(await this._id(oid),o);
    const wrapped=new EncryptedSubscription(this,raw,oid,o);
    try { await wrapped.initialize(); return wrapped; }
    catch (error) { await raw.close(); throw error; }
  }
  async _subscribe(oid,o,invalidate){
    const raw=await this.raw[invalidate?'invalidate':'subscribe'](await this._id(oid),{...o,ranged:false});
    const wrapped=new EncryptedSubscription(this,raw,oid,o);
    await wrapped.initialize();return wrapped;
  }
}

class EncryptedSubscription {
  constructor(client,raw,oid,options){
    this.client=client;this.raw=raw;this.oid=oid;this.options=options;
    this.id=raw.id;this.cursor=raw.cursor;this.closed=false;
  }
  async initialize(){
    const snapshot=this.raw.snapshot();
    this.data=await this.client.codec.decryptObject(this.oid,snapshot.data);
    this.info=this.client._info(snapshot.info);
    this.cursor=snapshot.cursor;
  }
  snapshot(){
    if(this.closed)throw Error('Subscription closed');
    if(this.raw.cursor!==this.cursor)throw Error('Encrypted subscription has pending updates; consume next()');
    this.raw.snapshot();
    return {data:this.data.slice(),info:{...this.info,proof:{subscription:this.id,cursor:this.cursor}},cursor:this.cursor};
  }
  [Symbol.asyncIterator](){return this}
  async next(){
    const result=await this.raw.next();
    if(result.done)return result;
    const update=result.value;
    this.cursor=update.cursor;
    if(update.change===4||update.change===6){this.data=null;if(update.change===6)this.closed=true;return {value:{...update,data:new Uint8Array(),newLength:0n},done:false}}
    if(update.change!==0||update.parts!==1){
      await this.close();
      return {value:{...update,data:new Uint8Array(),change:5},done:false};
    }
    const data=await this.client.codec.decryptObject(this.oid,update.data);
    this.data=data;this.info={...this.info,length:BigInt(data.length)};
    return {value:{...update,data,newLength:BigInt(data.length),offset:0n,change:0},done:false};
  }
  async replace(data) {
    const copy=Uint8Array.from(data);
    this.raw.replace(await this.client.codec.encryptObject(this.oid,copy));
    this.data=copy;
    this.info={...this.info,length:BigInt(copy.length)};
  }
  async release(){return this.close()}
  async close(){this.closed=true;return this.raw.close()}
}
