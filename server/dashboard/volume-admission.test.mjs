// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import {test} from 'node:test';
import {admitVolume} from './volume-admission.js';

for (const approve of [false, true]) {
  test(approve ? 'format only the inspected disk, retry with the same ID' : 'release without a second request', async () => {
    const token = 'f'.repeat(64), request = {path:'/dev/test'};
    const retry = {request, id:1}, calls = [];
    const connection = {async addVolume(req, id) {
      calls.push([req, id]);
      if (id === 1) throw Object.assign(Error('unknown; format-if='+token), {status:409});
      if (calls.length === 2) throw Error('lost response');
      return {volume_id:'created'};
    }};
    const run = () => admitVolume(connection, retry, () => 2, q => {
      assert.equal(q, request);
      return approve;
    });
    if (approve) {
      await assert.rejects(run, /lost response/);
      assert.equal((await run()).volume_id, 'created');
      assert.deepEqual(calls[1], [{...request, formatIf:token}, 2]);
      assert.deepEqual(calls[2], calls[1]);
    } else {
      assert.equal(await run(), null);
      assert.equal(calls.length, 1);
    }
  });
}
