// SPDX-License-Identifier: GPL-3.0-only
// Version 1: PBKDF2-SHA256 separates the Ed25519 signing seed and X25519
// encryption seed. This module runs in browsers and recent Node runtimes.
const bytes = value => new TextEncoder().encode(value);
const hex = data => Array.from(data, b => b.toString(16).padStart(2, '0')).join('');
const unhex = value => {
  if (!/^(?:[0-9a-f]{2})+$/i.test(value)) throw Error('Invalid hex');
  return Uint8Array.from(value.match(/../g), pair => parseInt(pair, 16));
};
const b64url = value => Uint8Array.from(atob(value.replace(/-/g, '+').replace(/_/g, '/')), c => c.charCodeAt(0));
const pkcs8 = (oid, seed) => Uint8Array.from([...unhex('302e020100300506032b65'), oid, ...unhex('04220420'), ...seed]);

export async function deriveCredential(password, salt) {
  if (!password) throw Error('Empty password');
  if (typeof salt === 'string') salt = unhex(salt);
  if (salt.length !== 16) throw Error('Invalid salt');
  const crypto = globalThis.crypto;
  const passwordKey = await crypto.subtle.importKey('raw', bytes(password), 'PBKDF2', false, ['deriveBits']);
  const domain = bytes('STQR public credential v1\0');
  const pbkdfSalt = new Uint8Array(domain.length + salt.length);
  pbkdfSalt.set(domain); pbkdfSalt.set(salt, domain.length);
  const material = new Uint8Array(await crypto.subtle.deriveBits({name:'PBKDF2',hash:'SHA-256',salt:pbkdfSalt,iterations:200000}, passwordKey, 512));
  const signing = await crypto.subtle.importKey('pkcs8', pkcs8(0x70, material.slice(0,32)), 'Ed25519', true, ['sign']);
  const encryption = await crypto.subtle.importKey('pkcs8', pkcs8(0x6e, material.slice(32)), 'X25519', true, ['deriveBits']);
  material.fill(0);
  const signPublic = b64url((await crypto.subtle.exportKey('jwk', signing)).x);
  const encPublic = b64url((await crypto.subtle.exportKey('jwk', encryption)).x);
  return {signing, encryption, credential:`stqr-pk1:${hex(salt)}:${hex(signPublic)}:${hex(encPublic)}`};
}

export function parsePublicCredential(raw) {
  const parts = raw.split(':');
  if (parts.length !== 4 || parts[0] !== 'stqr-pk1') throw Error('Invalid public credential');
  const salt = unhex(parts[1]), signing = unhex(parts[2]), encryption = unhex(parts[3]);
  if (salt.length !== 16 || signing.length !== 32 || encryption.length !== 32) throw Error('Invalid public credential');
  return {salt, signing, encryption};
}

async function sealedKey(secret, ephemeral, recipient) {
  const info = new Uint8Array(bytes('STQR sealed credential v1\0').length + 64);
  info.set(bytes('STQR sealed credential v1\0'));
  info.set(ephemeral, info.length - 64);
  info.set(recipient, info.length - 32);
  const material = await globalThis.crypto.subtle.importKey('raw', secret, 'HKDF', false, ['deriveKey']);
  return globalThis.crypto.subtle.deriveKey({name:'HKDF', hash:'SHA-256', salt:new Uint8Array(), info}, material, {name:'AES-GCM',length:256}, false, ['encrypt','decrypt']);
}

// Matches Go SealForCredential/OpenCredential. The frame carries no plaintext key.
export async function sealForCredential(raw, plaintext) {
  const {encryption} = parsePublicCredential(raw);
  const peer = await globalThis.crypto.subtle.importKey('raw', encryption, 'X25519', false, []);
  const ephemeral = await globalThis.crypto.subtle.generateKey('X25519', true, ['deriveBits']);
  const ephemeralPublic = new Uint8Array(await globalThis.crypto.subtle.exportKey('raw', ephemeral.publicKey));
  const secret = new Uint8Array(await globalThis.crypto.subtle.deriveBits({name:'X25519', public:peer}, ephemeral.privateKey, 256));
  const key = await sealedKey(secret, ephemeralPublic, encryption);
  secret.fill(0);
  const frame = new Uint8Array(45);
  frame[0] = 1;
  frame.set(ephemeralPublic, 1);
  globalThis.crypto.getRandomValues(frame.subarray(33));
  const encrypted = new Uint8Array(await globalThis.crypto.subtle.encrypt({name:'AES-GCM', iv:frame.subarray(33), additionalData:frame.subarray(0,33), tagLength:128}, key, plaintext));
  const result = new Uint8Array(frame.length + encrypted.length);
  result.set(frame); result.set(encrypted, frame.length);
  return result;
}

export async function openCredential(password, raw, frame) {
  const parsed = parsePublicCredential(raw);
  const derived = await deriveCredential(password, parsed.salt);
  if (derived.credential !== raw) throw Error('Wrong password');
  if (typeof frame === 'string') frame = unhex(frame);
  if (!(frame instanceof Uint8Array) || frame.length < 61 || frame[0] !== 1) throw Error('Invalid sealed credential frame');
  const peer = await globalThis.crypto.subtle.importKey('raw', frame.subarray(1,33), 'X25519', false, []);
  const secret = new Uint8Array(await globalThis.crypto.subtle.deriveBits({name:'X25519', public:peer}, derived.encryption, 256));
  const key = await sealedKey(secret, frame.subarray(1,33), parsed.encryption);
  secret.fill(0);
  return new Uint8Array(await globalThis.crypto.subtle.decrypt({name:'AES-GCM', iv:frame.subarray(33,45), additionalData:frame.subarray(0,33), tagLength:128}, key, frame.subarray(45)));
}

export async function newPublicCredential(password, salt = globalThis.crypto.getRandomValues(new Uint8Array(16))) {
  return (await deriveCredential(password, salt)).credential;
}

export async function signChallenge(username, password, salt, nonce) {
  if (!username || username.includes(':') || !/^[0-9a-f]{64}$/.test(nonce)) throw Error('Invalid challenge');
  const {signing} = await deriveCredential(password, salt);
  const signature = new Uint8Array(await globalThis.crypto.subtle.sign('Ed25519', signing, bytes(`challenge=STQR auth v1\0${username}\0${nonce}`)));
  return `STQR ${username}:${nonce}:${hex(signature)}`;
}

export async function authorizationHeader(endpoint, username, password, fetchFn = fetch, signal) {
  const url = new URL('/api/auth/challenge', endpoint);
  url.searchParams.set('username', username);
  const response = await fetchFn(url, {signal, credentials:'same-origin', redirect:'error'});
  if (!response.ok) throw Error(`Challenge rejected: ${response.status}`);
  const {salt, nonce} = await response.json();
  return {authorization:await signChallenge(username, password, salt, nonce), publicKey:null};
}
