// SPDX-License-Identifier: GPL-3.0-only
// Version 1: PBKDF2-SHA256 separates the Ed25519 signing seed and X25519
// encryption seed. All operations run in client JavaScript, including on HTTP
// LAN origins where browsers do not expose crypto.subtle.
import {deriveMaterial, signingPublic, encryptionPublic, sign} from './crypto_primitives.mjs';

const bytes = value => new TextEncoder().encode(value);
const hex = data => Array.from(data, b => b.toString(16).padStart(2, '0')).join('');
const unhex = value => {
  if (!/^(?:[0-9a-f]{2})+$/i.test(value)) throw Error('Invalid hex');
  return Uint8Array.from(value.match(/../g), pair => parseInt(pair, 16));
};

export async function deriveCredential(password, salt) {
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
    return {signing, credential:`stqr-pk1:${hex(salt)}:${hex(signPublic)}:${hex(encPublic)}`};
  } finally {
    material.fill(0);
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
