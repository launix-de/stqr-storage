// SPDX-License-Identifier: GPL-3.0-only
// Shared encrypted-bucket format, version 1. This module has no server access.
export const PLAIN_BLOCK = 4096;
export const CIPHER_BLOCK = PLAIN_BLOCK + 28;
const enc = new TextEncoder();
const idDomain = enc.encode('STQR id v1');
const roundDomain = enc.encode('STQR id round v1');
const valueDomain = enc.encode('STQR object v1\0');
const toHex = value => Array.from(value, b => b.toString(16).padStart(2, '0')).join('');
const fromHex = value => {
  if (!/^(?:[0-9a-f]{2})+$/i.test(value)) throw Error('Invalid hex');
  return Uint8Array.from(value.match(/../g), part => parseInt(part, 16));
};
const xor = (a,b) => Uint8Array.from(a, (v,i) => v ^ b[i]);

export class EncryptedBucketCodec {
  constructor(key) {
    if (!(key instanceof Uint8Array) || key.length !== 32) throw Error('Invalid bucket key');
    this.key = key.slice();
    this.aes = globalThis.crypto.subtle.importKey('raw', this.key, 'AES-GCM', false, ['encrypt','decrypt']);
    this.idKey = (async () => {
      const base = await globalThis.crypto.subtle.importKey('raw', this.key, {name:'HMAC', hash:'SHA-256'}, false, ['sign']);
      const derived = await globalThis.crypto.subtle.sign('HMAC', base, idDomain);
      return globalThis.crypto.subtle.importKey('raw', derived, {name:'HMAC', hash:'SHA-256'}, false, ['sign']);
    })();
  }
  async round(index, right) {
    const message = new Uint8Array(roundDomain.length + 1 + 16);
    message.set(roundDomain);
    message[roundDomain.length] = index;
    message.set(right, roundDomain.length + 1);
    return new Uint8Array(await globalThis.crypto.subtle.sign('HMAC', await this.idKey, message)).subarray(0,16);
  }
  async objectID(id, decrypt = false) {
    const raw = typeof id === 'string' ? fromHex(id) : id;
    if (!(raw instanceof Uint8Array) || raw.length !== 32) throw Error('Invalid object ID');
    let left = raw.slice(0,16), right = raw.slice(16);
    if (decrypt) {
      for (let i=7;i>=0;i--) [left,right] = [xor(right, await this.round(i,left)),left];
    } else {
      for (let i=0;i<8;i++) [left,right] = [right,xor(left,await this.round(i,right))];
    }
    const result = new Uint8Array(32);
    result.set(left); result.set(right,16);
    return toHex(result);
  }
  aad(id, index) {
    const raw = typeof id === 'string' ? fromHex(id) : id;
    if (!(raw instanceof Uint8Array) || raw.length !== 32) throw Error('Invalid object ID');
    const result = new Uint8Array(valueDomain.length+32+8);
    result.set(valueDomain); result.set(raw,valueDomain.length);
    new DataView(result.buffer).setBigUint64(valueDomain.length+32,BigInt(index),true);
    return result;
  }
  async encryptBlock(id, index, plain) {
    if (!(plain instanceof Uint8Array)) plain = new Uint8Array(plain);
    if (plain.length > PLAIN_BLOCK) throw Error('Encrypted block too large');
    const frame = new Uint8Array(12);
    globalThis.crypto.getRandomValues(frame);
    const data = new Uint8Array(await globalThis.crypto.subtle.encrypt({name:'AES-GCM',iv:frame,additionalData:this.aad(id,index),tagLength:128}, await this.aes, plain));
    const out = new Uint8Array(frame.length+data.length);
    out.set(frame); out.set(data,frame.length);
    return out;
  }
  async decryptBlock(id, index, frame) {
    if (!(frame instanceof Uint8Array) || frame.length < 28 || frame.length > CIPHER_BLOCK) throw Error('Invalid encrypted block');
    return new Uint8Array(await globalThis.crypto.subtle.decrypt({name:'AES-GCM',iv:frame.subarray(0,12),additionalData:this.aad(id,index),tagLength:128}, await this.aes, frame.subarray(12)));
  }
  plainLength(cipherLength) {
    const n = BigInt(cipherLength);
    if (n < 28n) throw Error('Invalid encrypted length');
    const blocks = n / BigInt(CIPHER_BLOCK), rest = n % BigInt(CIPHER_BLOCK);
    if (rest === 0n) return blocks * BigInt(PLAIN_BLOCK);
    if (rest < 28n || (rest === 28n && blocks !== 0n)) throw Error('Invalid encrypted length');
    return blocks * BigInt(PLAIN_BLOCK) + rest - 28n;
  }
  cipherLength(plainLength) {
    const n=BigInt(plainLength);
    if(n<0n)throw RangeError('Invalid encrypted length');
    const blocks=n/BigInt(PLAIN_BLOCK),rest=n%BigInt(PLAIN_BLOCK);
    return blocks*BigInt(CIPHER_BLOCK)+(rest?rest+28n:blocks?0n:28n);
  }
  cipherOffset(index) { return BigInt(index) * BigInt(CIPHER_BLOCK); }
  async encryptObject(id, plain) {
    if (!(plain instanceof Uint8Array)) plain = new Uint8Array(plain);
    const count = Math.max(1,Math.ceil(plain.length/PLAIN_BLOCK));
    const chunks = [];
    for (let i=0;i<count;i++) chunks.push(await this.encryptBlock(id,i,plain.subarray(i*PLAIN_BLOCK,(i+1)*PLAIN_BLOCK)));
    const out = new Uint8Array(chunks.reduce((sum,c)=>sum+c.length,0));
    let at=0; for(const chunk of chunks){out.set(chunk,at);at+=chunk.length}
    return out;
  }
  async decryptObject(id, cipher) {
    if (!(cipher instanceof Uint8Array)) cipher = new Uint8Array(cipher);
    const length = this.plainLength(cipher.length);
    if (length > BigInt(Number.MAX_SAFE_INTEGER)) throw Error('Encrypted object too large');
    const out = new Uint8Array(Number(length));
    let index=0, at=0;
    while(at<cipher.length){
      const end=Math.min(at+CIPHER_BLOCK,cipher.length);
      const block=await this.decryptBlock(id,index,cipher.subarray(at,end));
      out.set(block,index*PLAIN_BLOCK);
      at=end;index++;
    }
    return out;
  }
}
