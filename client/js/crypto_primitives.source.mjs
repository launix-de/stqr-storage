import {pbkdf2Async} from '@noble/hashes/pbkdf2.js';
import {sha256} from '@noble/hashes/sha2.js';
import {hmac} from '@noble/hashes/hmac.js';
import {hkdf} from '@noble/hashes/hkdf.js';
import {ed25519, x25519} from '@noble/curves/ed25519.js';
import {gcm} from '@noble/ciphers/aes.js';

export const deriveMaterial = (password, salt) => pbkdf2Async(sha256, password, salt, {c: 200000, dkLen: 64});
export const signingPublic = seed => ed25519.getPublicKey(seed);
export const encryptionPublic = seed => x25519.getPublicKey(seed);
export const sharedSecret = (seed, publicKey) => x25519.getSharedSecret(seed, publicKey);
export const sign = (message, seed) => ed25519.sign(message, seed);
export const hmacSHA256 = (key, message) => hmac(sha256, key, message);
export const hkdfSHA256 = (secret, info) => hkdf(sha256, secret, new Uint8Array(), info, 32);
export const aesGcmEncrypt = (key, nonce, aad, plaintext) => gcm(key, nonce, aad).encrypt(plaintext);
export const aesGcmDecrypt = (key, nonce, aad, ciphertext) => gcm(key, nonce, aad).decrypt(ciphertext);
