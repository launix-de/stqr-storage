// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import {Client, StatusError} from '../client/js/index.mjs';
const env=process.env;
let c;
try {
 c=await Client.connect({endpoint:env.STQR_TEST_URL,username:env.STQR_TEST_USER,password:env.STQR_TEST_PASSWORD,bucket:env.STQR_TEST_BUCKET,format:env.STQR_TEST_FORMAT,routing:'direct',requestTimeout:env.STQR_TEST_MODE==='cancel'?150:20000});
 assert.ok(['release','acquire'].includes(env.STQR_TEST_MODE));
 if(env.STQR_TEST_MODE==='acquire')await c.beginObjectLease(false);
} catch(error) {
 if(env.STQR_TEST_MODE==='cancel')assert.ok(error.name==='TimeoutError'||error.name==='AbortError');
 else {assert.ok(error instanceof StatusError);assert.equal(error.status,env.STQR_TEST_MODE==='auth'?401:409);}
} finally {await c?.close();}
console.log('TEMPORARY_EXCLUSION_VERIFIED');
