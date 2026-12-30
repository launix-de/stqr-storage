// SPDX-License-Identifier: GPL-3.0-only
// Public object API for an encrypted bucket. The inner Client sees ciphertext.
import {CIPHER_BLOCK,PLAIN_BLOCK} from './encrypted.mjs';
import {newID,hex,range,sha256,UnknownOutcomeError,unhex} from './codec.mjs';

const APPEND_RECEIPTS = 4096;
function unknownAppend(id,cause){
  const error=new UnknownOutcomeError(id,cause);
  error.message=`Encrypted append ${id} requires reconciliation before retry`;
  return error;
}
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
  _info(raw) { return {...raw,length:this.codec.plainLength(raw.length)}; }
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
        const {offset,bytes}=await this._comparison(oid,at,expected,rawInfo,o,failedCondition);
        wire.compareOffset=offset;wire.compare=bytes;
      }
    }
    return wire;
  }
  async _comparison(oid,at,expected,rawInfo,o,fail){
    const block=BigInt(PLAIN_BLOCK),first=at/block;
    const offset=this.codec.cipherOffset(first);
    const limit=this.codec.cipherOffset((at+BigInt(expected.length)+block-1n)/block);
    const size=(limit<rawInfo.length?limit:rawInfo.length)-offset;
    if(size>(1n<<20n))throw RangeError('Encrypted comparison exceeds the protocol limit');
    const {data:bytes}=await this.raw.getRange(await this._id(oid),offset,size,o);
    if(BigInt(bytes.length)!==size)throw fail();
    let cursor=0;
    for(let pos=0,index=first;pos<bytes.length;pos+=CIPHER_BLOCK,index++){
      const plain=await this.codec.decryptBlock(oid,index,bytes.subarray(pos,pos+CIPHER_BLOCK));
      const begin=index===first?Number(at%block):0;
      const seen=plain.subarray(begin,begin+expected.length-cursor);
      if(seen.some((value,i)=>value!==expected[cursor+i]))throw fail();
      cursor+=seen.length;
    }
    if(cursor!==expected.length)throw fail();
    return {offset,bytes};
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
  async get(oid,o={}) {return this.getRange(oid,0n,0xffffffffffffffffn,o)}
  async getRange(oid,offset,length,o={}) {
    // All frames of one GET must come from the same raw snapshot.
    const chunks=[];let size=0;
    const info=await this.getRangeTo(oid,offset,length,part=>{
      size+=part.length;
      if(size>MAX_OBJECT)throw RangeError('Use getRangeTo for payloads above 16 MiB');
      chunks.push(part);
    },o);
    const data=new Uint8Array(size);let at=0;
    for(const part of chunks){data.set(part,at);at+=part.length}
    return {data,info};
  }
  async getTo(oid,sink,o={}) {return this.getRangeTo(oid,0n,0xffffffffffffffffn,sink,o)}
  async getRangeTo(oid,offset,length,sink,o={}) {
    return this.getRangeToMatching(oid,offset,length,null,sink,o);
  }
  async getRangeToMatching(oid,offset,length,condition,sink,o={}) {
    offset=BigInt(offset);length=BigInt(length);
    if(offset<0n||length<0n||offset+length>0xffffffffffffffffn||typeof sink!=='function')throw RangeError('Invalid encrypted read');
    const encryptedID=await this._id(oid),rawInfo=await this.raw.stat(encryptedID,o);
    const info=this._info(rawInfo),count=clipped(offset,length,info.length);
    if(condition?.length!=null&&BigInt(condition.length)!==info.length)throw Error('Read condition failed');
    let compare=new Uint8Array(),compareOffset=0n;
    if(condition?.bytes!=null){
      const expected=await dataBytes(condition.bytes),at=BigInt(condition.offset??0n);
      if(at<0n||at+BigInt(expected.length)>info.length)throw Error('Read condition failed');
      if(expected.length){
        const guard=await this._comparison(oid,at,expected,rawInfo,o,()=>Error('Read condition failed'));
        compare=guard.bytes;compareOffset=guard.offset;
      }
    }
    const wireCondition={length:rawInfo.length,offset:compareOffset,bytes:compare};
    if(count===0n&&info.length!==0n){await this.raw.getRangeToMatching(encryptedID,0n,0n,wireCondition,async()=>{},o);return info}
    // An empty encrypted value still contains one authenticated frame.
    const first=count?offset/BigInt(PLAIN_BLOCK):0n,last=count?(offset+count-1n)/BigInt(PLAIN_BLOCK):0n;
    const start=this.codec.cipherOffset(first),limit=this.codec.cipherOffset(last+1n);
    const end=limit<rawInfo.length?limit:rawInfo.length;
    let frameIndex=first,pending=new Uint8Array(),delivered=0n;
    const consume=async part=>{
      const merged=new Uint8Array(pending.length+part.length);merged.set(pending);merged.set(part,pending.length);pending=merged;
      while(frameIndex<=last){
        const left=end-this.codec.cipherOffset(frameIndex);
        const frameSize=left<BigInt(CIPHER_BLOCK)?Number(left):CIPHER_BLOCK;
        if(pending.length<frameSize)break;
        const frame=pending.subarray(0,frameSize),plain=await this.codec.decryptBlock(oid,frameIndex,frame);
        const blockStart=frameIndex*BigInt(PLAIN_BLOCK),begin=offset>blockStart?Number(offset-blockStart):0;
        const stop=offset+count-blockStart<BigInt(plain.length)?Number(offset+count-blockStart):plain.length;
        if(stop>begin){const output=plain.subarray(begin,stop);await sink(output);delivered+=BigInt(output.length)}
        pending=pending.subarray(frameSize);frameIndex++;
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
  async _writeRange(oid,offset,data,o,expected=null) {
    offset=BigInt(offset);
    const end=offset+BigInt(data.length);
    if(offset<0n||end>0xffffffffffffffffn)throw RangeError('Invalid encrypted range');
    const encryptedID=await this._id(oid),block=BigInt(PLAIN_BLOCK);
    const comparison=o.compare==null?null:await dataBytes(o.compare),at=BigInt(o.compareOffset??0);
    for(let attempt=0;attempt<64;attempt++){
      let rawInfo;
      try{rawInfo=await this.raw.stat(encryptedID,o)}catch(error){
        if(!isMissing(error))throw error;
        if(expected?.some(byte=>byte!==0))throw failedCondition();
        if(offset===0n)return this.put(oid,data,{...o,absent:true});
        if(end>BigInt(MAX_OBJECT))throw RangeError('Sparse encrypted write too large');
        const plain=new Uint8Array(Number(end));plain.set(data,Number(offset));
        return this.put(oid,plain,{...o,absent:true});
      }
      if(o.absent)throw Error('Encrypted write requires an absent object');
      const length=this.codec.plainLength(rawInfo.length);
      if(o.expectedLength!=null&&BigInt(o.expectedLength)!==length)throw failedCondition();
      if(comparison&&(at<0n||at+BigInt(comparison.length)>length))throw failedCondition();
      if(!data.length){await this._wireOptions(oid,o,rawInfo);return this._info(rawInfo)}
      let first=(length<offset?length:offset)/block,limit=end;
      if(comparison?.length){
        if(at/block<first)first=at/block;
        if(at+BigInt(comparison.length)>limit)limit=at+BigInt(comparison.length);
      }
      const start=this.codec.cipherOffset(first),base=first*block;
      const wire={...o,expectedLength:rawInfo.length};
      delete wire.compare;delete wire.compareOffset;
      if(attempt)wire.requestId=newID();
      // Whole frames need no old payload. For partial frames or a predicate
      // take one snapshot, then compare the entire affected ciphertext span.
      const direct=!expected&&!comparison?.length&&offset<=length&&offset===base&&(end%block===0n||end>=length);
      let before=new Uint8Array(),plain=data;
      if(!direct){
        const stop=this.codec.cipherOffset((limit+block-1n)/block);
        const size=(stop<rawInfo.length?stop:rawInfo.length)-start;
        if(size>BigInt(MAX_OBJECT)||limit-base>BigInt(MAX_OBJECT))throw RangeError('Encrypted comparison too large');
        if(size){
          const got=await this.raw.getRange(encryptedID,start,size,o);
          if(got.info.length!==rawInfo.length||BigInt(got.data.length)!==size)continue;
          before=got.data;
        }
        const oldSize=size?Number(this.codec.plainLength(size)):0;
        plain=new Uint8Array(Math.max(oldSize,Number(end-base)));
        for(let pos=0,i=0;pos<before.length;pos+=CIPHER_BLOCK,i++){
          plain.set(await this.codec.decryptBlock(oid,first+BigInt(i),before.subarray(pos,pos+CIPHER_BLOCK)),i*PLAIN_BLOCK);
        }
        if(comparison?.some((v,i)=>plain[Number(at-base)+i]!==v))throw failedCondition();
        if(expected?.some((v,i)=>plain[Number(offset-base)+i]!==v))throw failedCondition();
        plain.set(data,Number(offset-base));
      }
      const cipher=new Uint8Array(Number(this.codec.cipherLength(plain.length)));
      for(let pos=0,i=0;pos<plain.length;pos+=PLAIN_BLOCK,i++){
        cipher.set(await this.codec.encryptBlock(oid,first+BigInt(i),plain.subarray(pos,pos+PLAIN_BLOCK)),i*CIPHER_BLOCK);
      }
      try{
        if(direct||before.length!==cipher.length&&before.length<=(1<<20)){
          if(before.length){wire.compareOffset=start;wire.compare=before}
          return this._info(await this.raw.putRange(encryptedID,start,cipher,wire));
        }
        // CAS compares bytes beyond EOF as zero. Bind the old length too.
        if(before.length!==cipher.length){
          const padded=new Uint8Array(cipher.length);padded.set(before);before=padded;
        }
        return this._info(await this.raw.cas(encryptedID,start,before,cipher,{...wire,scope:'range'}));
      }catch(error){if(!isConflict(error))throw error}
    }
    throw Error('Encrypted write contention');
  }
  async putRange(oid,offset,data,o={}) {return this._writeRange(oid,offset,await dataBytes(data),o)}
  async append(oid,value,o={}) {
    const data=await dataBytes(value), explicit=o.requestId!=null;
    const id=explicit?hex(unhex(o.requestId,16)):newID();
    // Ciphertext PUTs have no permanent APPEND receipt. Never evict an ID
    // and then mistake a retry for an unrelated fresh append.
    let fingerprint;
    if(explicit){
      fingerprint=JSON.stringify([oid,hex(sha256(data)),!!o.absent,!!o.accepted,
        o.expectedLength==null?null:String(range(o.expectedLength)),
        o.compare==null?null:[String(range(o.compareOffset??0n)),hex(sha256(await dataBytes(o.compare)))]]);
      const prior=this.appendAttempts.get(id);
      if(prior){
        if(prior.fingerprint && prior.fingerprint!==fingerprint)throw Error('Append request ID reused for different arguments');
        if(!prior.result)throw unknownAppend(id);
        const result=await prior.result;
        return {info:{...result.info},startOffset:result.startOffset};
      }
      if(this.appendHistoryLost||this.appendAttempts.size>=APPEND_RECEIPTS)
        throw unknownAppend(id,Error('Encrypted append history exhausted'));
    }
    const result=this._append(oid,data,o,id);
    if(explicit)this.appendAttempts.set(id,{fingerprint,result});
    try{
      const answer=await result;
      if(explicit)this.appendAttempts.set(id,{fingerprint,result:{info:{...answer.info},startOffset:answer.startOffset}});
      return answer;
    } catch(error){
      if(explicit)this.appendAttempts.delete(id);
      if(error instanceof UnknownOutcomeError){
        if(this.appendAttempts.size<APPEND_RECEIPTS)this.appendAttempts.set(id,{fingerprint});
        else this.appendHistoryLost=true; // Other pending reservations might later be released.
        throw unknownAppend(id,error);
      }
      throw error;
    }
  }
  async _append(oid,data,o,id){
    const encryptedID=await this._id(oid);
    for(let attempt=0;attempt<64;attempt++){
      let rawInfo;
      try {rawInfo=await this.raw.stat(encryptedID,o)} catch(error){if(!isMissing(error))throw error}
      if(rawInfo&&o.absent)throw failedCondition();
      const wire=await this._wireOptions(oid,o,rawInfo);
      wire.requestId=attempt?newID():id;
      const start=rawInfo?this.codec.plainLength(rawInfo.length):0n;
      if(rawInfo&&!data.length)return {info:this._info(rawInfo),startOffset:start};
      let submitted=false;
      try{
        let info;
        if(!rawInfo){
          const cipher=await this.codec.encryptObject(oid,data);
          submitted=true;
          info=await this.raw.put(encryptedID,cipher,{...wire,absent:true});
        }else{
          const index=start/BigInt(PLAIN_BLOCK),offset=this.codec.cipherOffset(index);
          const old=await this._block(oid,index,rawInfo,o);
          const combined=new Uint8Array(old.plain.length+data.length);
          combined.set(old.plain);combined.set(data,old.plain.length);
          const frames=[];
          for(let at=0,part=0;at<combined.length;at+=PLAIN_BLOCK,part++)
            frames.push(await this.codec.encryptBlock(oid,index+BigInt(part),combined.subarray(at,at+PLAIN_BLOCK)));
          const cipher=new Uint8Array(frames.reduce((sum,frame)=>sum+frame.length,0));
          let at=0;for(const frame of frames){cipher.set(frame,at);at+=frame.length}
          const condition=await this._mergeCompare(encryptedID,wire,offset,old.cipher,o);
          submitted=true;
          info=await this.raw.putRange(encryptedID,offset,cipher,{...wire,expectedLength:rawInfo.length,...condition});
        }
        return {info:this._info(info),startOffset:start};
      }catch(error){
        if(isConflict(error))continue;
        if(submitted&&error.status==null)throw unknownAppend(id,error);
        throw error;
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
    if(o.scope!=='object'&&o.scope!==1){
      if(expected.length!==replacement.length)throw RangeError('Invalid CAS range');
      return this._writeRange(oid,offset,replacement,o,expected);
    }
    for(let attempt=0;attempt<64;attempt++){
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
    throw Error('Encrypted CAS contention');
  }
  async scanObjects(after='',limit=100,o={}) {
    const page=await this.raw.scanObjects(after?await this._id(after):'',limit,o);
    return {objects:await Promise.all(page.objects.map(async object=>({id:await this.codec.objectID(object.id,true),length:this.codec.plainLength(object.length)}))),next:page.next?await this.codec.objectID(page.next,true):''};
  }
  async subscribe(oid,o={}) {return this._subscribe(oid,o,false)}
  async invalidate(oid,o={}) {return this._subscribe(oid,o,true)}
  async _subscribe(oid,o,invalidate){
    const offset=o.ranged?range(o.offset??0n):0n;
    const length=o.ranged?range(o.length??0n):null;
    if(length!==null)range(offset+length);
    const raw=await this.raw[invalidate?'invalidate':'subscribe'](await this._id(oid),{...o,ranged:false,offset:0n,length:0n});
    const wrapped=new EncryptedSubscription(this,raw,oid,offset,length);
    try {await wrapped.initialize();return wrapped}
    catch(error){await wrapped.close();throw error}
  }
}

class EncryptedSubscription {
  constructor(client,raw,oid,offset,length){
    this.client=client;this.raw=raw;this.oid=oid;this.offset=offset;this.length=length;
    this.id=raw.id;this.cursor=raw.cursor;this.closed=false;
  }
  async replace(cipher,info){
    const plain=await this.client.codec.decryptObject(this.oid,cipher);
    this.info={...info,length:BigInt(plain.length)};
    this.data=this.length===null?plain:plain.slice(Number(this.offset),Number(this.offset+this.length));
  }
  async initialize(){
    const snapshot=this.raw.snapshot();
    await this.replace(snapshot.data,snapshot.info);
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
    if(this.closed)return {done:true};
    const result=await this.raw.next();
    if(result.done)return result;
    const update=result.value;
    if(update.change===4||update.change===6){
      this.cursor=update.cursor;this.data=null;if(update.change===6)this.closed=true;
      return {value:{...update,data:new Uint8Array(),newLength:0n},done:false};
    }
    if(update.change!==0||update.parts!==1){
      await this.close();
      return {value:{...update,data:new Uint8Array(),offset:0n,newLength:0n,change:5},done:false};
    }
    try {await this.replace(update.data,this.info)}
    catch(error){await this.close();throw error}
    this.cursor=update.cursor;
    return {value:{...update,data:this.data.slice(),newLength:this.info.length,offset:this.offset},done:false};
  }
  async close(){this.closed=true;return this.raw.close()}
}
