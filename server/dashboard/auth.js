// SPDX-License-Identifier: GPL-3.0-only
// The dashboard SDK is served at /assets/sdk; local Node tests import its source.
const source = import.meta.url.startsWith('file:')
  ? new URL('../../client/js/auth.mjs', import.meta.url)
  : '/assets/sdk/auth.mjs';
export const {
  authorizationHeader,
  deriveCredential,
  newPublicCredential,
  openCredential,
  parsePublicCredential,
  sealForCredential,
  signChallenge,
} = await import(source);
