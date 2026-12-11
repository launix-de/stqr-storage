// SPDX-License-Identifier: GPL-3.0-only
// Version 1: PBKDF2-SHA256 separates the Ed25519 signing seed and X25519
// encryption seed. All operations run in client JavaScript, including on HTTP
// LAN origins where browsers do not expose crypto.subtle.
import {deriveMaterial, signingPublic, encryptionPublic, sharedSecret, hkdfSHA256, aesGcmEncrypt, aesGcmDecrypt, sign} from './crypto_primitives.mjs';

const bytes = value => new TextEncoder().encode(value);
const hex = data => Array.from(data, b => b.toString(16).padStart(2, '0')).join('');
const unhex = value => {
  if (!/^(?:[0-9a-f]{2})+$/i.test(value)) throw Error('Invalid hex');
  return Uint8Array.from(value.match(/../g), pair => parseInt(pair, 16));
};

export async function deriveCredential(password, salt, includeEncryption = false) {
  if (!password) throw Error('Empty password');
  if (typeof salt === 'string') salt = unhex(salt);
  if (salt.length !== 16) throw Error('Invalid salt');
  const domain = bytes('STQR public credential v1\0');
  const pbkdfSalt = new Uint8Array(domain.length + salt.length);
  pbkdfSalt.set(domain);
  pbkdfSalt.set(salt, domain.length);
  const material = await deriveMaterial(bytes(password), pbkdfSalt);
  try {
    const signing = material.slice(0, 32);
    const signPublic = signingPublic(signing);
    const encPublic = encryptionPublic(material.slice(32));
    return {signing, encryption:includeEncryption ? material.slice(32) : undefined, credential:`stqr-pk1:${hex(salt)}:${hex(signPublic)}:${hex(encPublic)}`};
  } finally {
    material.fill(0);
  }
}

export function parsePublicCredential(raw) {
  const parts = raw.split(':');
  if (parts.length !== 4 || parts[0] !== 'stqr-pk1') throw Error('Invalid public credential');
  const salt = unhex(parts[1]), signing = unhex(parts[2]), encryption = unhex(parts[3]);
  if (salt.length !== 16 || signing.length !== 32 || encryption.length !== 32) throw Error('Invalid public credential');
  return {salt, signing, encryption};
}

function sealedKey(secret, ephemeral, recipient) {
  const domain = bytes('STQR sealed credential v1\0');
  const info = new Uint8Array(domain.length + 64);
  info.set(domain);
  info.set(ephemeral, domain.length);
  info.set(recipient, domain.length + 32);
  return hkdfSHA256(secret, info);
}

// Matches Go SealForCredential/OpenCredential, including on HTTP LAN origins.
export async function sealForCredential(raw, plaintext) {
  const {encryption} = parsePublicCredential(raw);
  const ephemeralSeed = globalThis.crypto.getRandomValues(new Uint8Array(32));
  let secret, key;
  try {
    const ephemeralPublic = encryptionPublic(ephemeralSeed);
    secret = sharedSecret(ephemeralSeed, encryption);
    key = sealedKey(secret, ephemeralPublic, encryption);
    const frame = new Uint8Array(45);
    frame[0] = 1;
    frame.set(ephemeralPublic, 1);
    globalThis.crypto.getRandomValues(frame.subarray(33));
    const encrypted = aesGcmEncrypt(key, frame.subarray(33), frame.subarray(0,33), plaintext);
    const result = new Uint8Array(frame.length + encrypted.length);
    result.set(frame);
    result.set(encrypted, frame.length);
    return result;
  } finally {
    ephemeralSeed.fill(0);
    secret?.fill(0);
    key?.fill(0);
  }
}

export async function openCredential(password, raw, frame) {
  const parsed = parsePublicCredential(raw);
  const derived = await deriveCredential(password, parsed.salt, true);
  let secret, key;
  try {
    if (derived.credential !== raw) throw Error('Wrong password');
    if (typeof frame === 'string') frame = unhex(frame);
    if (!(frame instanceof Uint8Array) || frame.length < 61 || frame[0] !== 1) throw Error('Invalid sealed credential frame');
    secret = sharedSecret(derived.encryption, frame.subarray(1,33));
    key = sealedKey(secret, frame.subarray(1,33), parsed.encryption);
    return aesGcmDecrypt(key, frame.subarray(33,45), frame.subarray(0,33), frame.subarray(45));
  } finally {
    derived.signing.fill(0);
    derived.encryption.fill(0);
    secret?.fill(0);
    key?.fill(0);
  }
}

export async function newPublicCredential(password, salt = globalThis.crypto.getRandomValues(new Uint8Array(16))) {
  const {signing, credential} = await deriveCredential(password, salt);
  signing.fill(0);
  return credential;
}

export async function signChallenge(username, password, salt, nonce) {
  if (!username || username.includes(':') || !/^[0-9a-f]{64}$/.test(nonce)) throw Error('Invalid challenge');
  const {signing} = await deriveCredential(password, salt);
  let signature;
  try {
    signature = sign(bytes(`challenge=STQR auth v1\0${username}\0${nonce}`), signing);
  } finally {
    signing.fill(0);
  }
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
