import {pbkdf2Async} from '@noble/hashes/pbkdf2.js';
import {sha256} from '@noble/hashes/sha2.js';
import {ed25519, x25519} from '@noble/curves/ed25519.js';

export const deriveMaterial = (password, salt) => pbkdf2Async(sha256, password, salt, {c: 200000, dkLen: 64});
export const signingPublic = seed => ed25519.getPublicKey(seed);
export const encryptionPublic = seed => x25519.getPublicKey(seed);
export const sign = (message, seed) => ed25519.sign(message, seed);
