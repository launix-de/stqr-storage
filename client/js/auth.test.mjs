import assert from 'node:assert/strict';
import {webcrypto} from 'node:crypto';
import test from 'node:test';
import {newPublicCredential, signChallenge} from './auth.mjs';

test('browser credential and prefixed challenge match the protocol vectors', async () => {
  const salt = Uint8Array.from({length: 16}, (_, i) => i);
  const nonce = 'ab'.repeat(32);
  const credential = await newPublicCredential('secret-password', salt);
  const proof = await signChallenge('alice', 'secret-password', salt, nonce);
  assert.equal(credential, 'stqr-pk1:000102030405060708090a0b0c0d0e0f:93ce7689471b47de075acc18ea9e6660f766770bb23701ed3cf0600a7600358d:4a284d1b239d41d1393b5b48c6e5b1302eb96bbd5055e88ae22455d745169523');
  assert.equal(proof, 'STQR alice:abababababababababababababababababababababababababababababababab:1cf7fbecf37f0778fb1d8a26c388780cde4fd2104975aa8bcbf230cdfbd43890310253153f24a6ffedeb0641d2e2d18d780a342d3bbdb5ac49d73078cdca3805');
  // The protocol result is independent of the browser's secure-context API.
  const original = globalThis.crypto;
  Object.defineProperty(globalThis, 'crypto', {configurable: true, value: {getRandomValues: webcrypto.getRandomValues.bind(webcrypto)}});
  try {
    assert.equal(await newPublicCredential('secret-password', salt), credential);
    assert.equal(await signChallenge('alice', 'secret-password', salt, nonce), proof);
  } finally {
    Object.defineProperty(globalThis, 'crypto', {configurable: true, value: original});
  }
});
