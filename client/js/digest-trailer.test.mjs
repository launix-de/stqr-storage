// SPDX-License-Identifier: GPL-3.0-only
import test from 'node:test';
import assert from 'node:assert/strict';
import { Client, Writer, Reader, sha256, OP, CAPABILITY_DIGEST_TRAILER, CAPABILITY_RAW_TRANSFER } from './index.mjs';
const ZERO = '0'.repeat(32),
  BUCKET = '1'.repeat(32),
  OID = '2'.repeat(64),
  ID = '3'.repeat(32);
const info = (w, n) => w.u64(n).bool(false).u32(0).id(ZERO).u16(1);
class Socket extends EventTarget {
  constructor() {
    super();
    this.protocol = 'stqr.v2';
    this.bufferedAmount = 0;
    queueMicrotask(() => this.onopen?.());
  }
  send(data) {
    const r = new Reader(data);
    r.u8();
    r.u8();
    const op = r.u16(),
      id = r.id();
    if (op !== 1) return;
    const result = new Writer().u16(2).u64(8192n | CAPABILITY_DIGEST_TRAILER).id(ID).id(BUCKET).u64(1).u64(1).bytes();
    const reply = new Writer().u8(1).u8(2).u16(op).id(id).v(200).blob(new Writer().v(0).bytes()).raw(result).bytes();
    queueMicrotask(() => this.onmessage?.({
      data: reply.buffer
    }));
  }
  close() {
    queueMicrotask(() => this.onclose?.());
  }
}
async function fixture() {
  const c = await Client.connect({
    endpoint: 'http://localhost',
    bucket: BUCKET,
    format: 'opaque',
    WebSocket: Socket,
    fetch: async () => ({
      ok: true,
      json: async () => ({
        bucket: BUCKET
      })
    })
  });
  return {
    c,
    t: [...c.transports.values()][0]
  };
}
async function stream(t, data, {
  trailer = true,
  bad = false,
  truncated = false
} = {}) {
  const p = {
    maxBuffered: 16 << 20,
    cleanup() {},
    reject() {}
  };
  t.pending.set(ID, p);
  let begin = new Writer().id(ID).u64(data.length);
  if (!trailer) begin.raw(sha256(data));
  begin.bool(false).bool(false);
  await t.stream(13, begin.bytes());
  if (data.length) await t.stream(5, new Writer().id(ID).u64(0).u64(0).blob(data).bytes());
  const digest = t.capabilities & CAPABILITY_RAW_TRANSFER ? new Uint8Array(32) : sha256(data);
  if (bad) digest[0] ^= 1;
  await t.stream(6, new Writer().id(ID).u64(data.length).raw(truncated ? digest.subarray(0, 31) : digest).bytes());
  return p.stream;
}
for (const trailer of [false, true]) for (const size of [0, 7]) test(`buffered GET verifies ${trailer ? 'trailer' : 'legacy'} END, size ${size}`, async () => {
  const {
    c,
    t
  } = await fixture();
  try {
    t.capabilities = trailer ? CAPABILITY_DIGEST_TRAILER : 0n;
    const data = new Uint8Array(size).fill(7),
      s = await stream(t, data, {
        trailer
      });
    const result = info(new Writer(), size).u8(trailer ? 2 : 1).u64(size);
    if (!trailer) result.raw(sha256(data));
    result.blob(new Uint8Array());
    c.call = async () => ({
      result: result.bytes(),
      transport: t,
      stream: s
    });
    assert.deepEqual((await c.get(OID)).data, data);
  } finally {
    c.close();
  }
});
for (const variation of [{
  bad: true
}, {
  truncated: true
}]) test(`invalid END cannot publish success ${JSON.stringify(variation)}`, async () => {
  const {
    c,
    t
  } = await fixture();
  try {
    await assert.rejects(stream(t, new Uint8Array([1, 2]), variation));
    assert.equal(t.pending.get(ID).stream.ended, false);
  } finally {
    c.close();
  }
});
test('range GET accepts short readable transfer and requires negotiated matching mode', async () => {
  const {
    c,
    t
  } = await fixture();
  try {
    const data = new Uint8Array([8, 9]),
      s = await stream(t, data);
    const result = info(new Writer(), 5).u64(3).u64(2).u64(5).u8(2).u64(2).blob(new Uint8Array()).bytes();
    c.call = async () => ({
      result,
      transport: t,
      stream: s
    });
    assert.deepEqual((await c.getRange(OID, 3n, 8n)).data, data);
    t.capabilities = 0n;
    await assert.rejects(c.getRange(OID, 3n, 8n));
    t.capabilities = CAPABILITY_DIGEST_TRAILER;
    s.digestTrailer = false;
    await assert.rejects(c.getRange(OID, 3n, 8n));
  } finally {
    c.close();
  }
});
for (const capability of [0n, CAPABILITY_DIGEST_TRAILER]) test(`upload uses selected owner's capabilities ${capability}`, async () => {
  const c = new Client({
    endpoint: 'http://localhost',
    bucket: BUCKET,
    format: 'opaque',
    WebSocket: Socket
  });
  c.bucket = BUCKET;
  c.capabilities = capability ? 0n : CAPABILITY_DIGEST_TRAILER;
  const data = new Uint8Array((1 << 20) + 7).fill(19),
    received = [];
  let mode, endDigest;
  const transport = {
    capabilities: capability,
    pending: new Map(),
    send: async (op, body) => {
      const r = new Reader(body);
      r.id();
      if (op === 5) {
        r.u64();
        r.u64();
        received.push(r.blob());
      } else {
        assert.equal(op, 6);
        assert.equal(r.u64(), BigInt(data.length));
        endDigest = r.take(32);
      }
      r.done();
    },
    request: async (op, body, o) => {
      assert.equal(op, OP.PUT);
      const r = new Reader(body);
      r.take(80);
      assert.equal(r.bool(), false);
      assert.equal(r.bool(), false);
      assert.equal(r.bool(), false);
      mode = r.u8();
      assert.equal(mode, capability ? 2 : 1);
      assert.equal(r.u64(), BigInt(data.length));
      if (!capability) assert.deepEqual(r.take(32), sha256(data));
      assert.equal(r.blob().length, 0);
      r.done();
      transport.pending.set(ID, {});
      await o.upload(transport, ID, o.signal);
      return {
        result: info(new Writer(), data.length).bytes()
      };
    }
  };
  c.establish = async () => transport;
  let sourceReads = 0;
  class Source extends Blob {
    slice(...args) {
      const part = super.slice(...args);
      return { arrayBuffer: () => { sourceReads++; return part.arrayBuffer(); } };
    }
  }
  try {
    await c.put(OID, new Source([data]));
    assert.equal(sourceReads, capability ? 2 : 4);
    assert.equal(received.reduce((n, b) => n + b.length, 0), data.length);
    assert.deepEqual(endDigest, sha256(data));
  } finally {
    c.close();
  }
});
test('submitted APPEND transport error is uncertain and never silently replayed', async () => {
  const c = new Client({
    endpoint: 'http://localhost',
    bucket: BUCKET,
    format: 'opaque',
    WebSocket: Socket
  });
  c.bucket = BUCKET;
  let calls = 0;
  c.establish = async () => ({
    capabilities: 0n,
    request: async () => {
      calls++;
      throw Error('link lost');
    }
  });
  try {
    await assert.rejects(c.append(OID, new Uint8Array([1])), {
      name: 'UnknownOutcomeError'
    });
    assert.equal(calls, 1);
  } finally {
    c.close();
  }
});
test('async iterable staging rejects oversized declarations before pulling and bounds concurrent staging', async () => {
  const c = new Client({
    endpoint: 'http://localhost',
    bucket: BUCKET,
    format: 'opaque',
    WebSocket: Socket
  });
  let pulls = 0;
  const source = {
    async *[Symbol.asyncIterator]() {
      pulls++;
      yield new Uint8Array([1]);
    }
  };
  try {
    await assert.rejects(c.putFrom(OID, source, BigInt((16 << 20) + 1)), RangeError);
    assert.equal(pulls, 0);
    c.stagedSources = 12;
    await assert.rejects(c.putFrom(OID, source, 1n), {
      status: 429
    });
    assert.equal(pulls, 0);
    c.stagedSources = 0;
    c.write = async (_op, _oid, data) => {
      assert.deepEqual(data, new Uint8Array([1]));
      throw Error('rejected');
    };
    await assert.rejects(c.putFrom(OID, source, 1n), /rejected/);
    assert.equal(c.stagedSources, 0);
  } finally {
    c.close();
  }
});
test('async iterable staging rejects oversized yielded chunks and releases its slot', async () => {
  const c = new Client({
    endpoint: 'http://localhost',
    bucket: BUCKET,
    format: 'opaque',
    WebSocket: Socket
  });
  try {
    await assert.rejects(c.putFrom(OID, async function* () {
      yield new Uint8Array(2);
    }(), 1n), RangeError);
    assert.equal(c.stagedSources, 0);
  } finally {
    c.close();
  }
});
test('subscription snapshots verify the same negotiated END and reject missing completion', async () => {
  const {
    c,
    t
  } = await fixture();
  try {
    const data = new Uint8Array([5]),
      s = await stream(t, data);
    let result = info(new Writer().id(ID).u64(1), 1).u8(2).u64(1).blob(new Uint8Array()).bytes();
    c.call = async () => ({
      result,
      transport: t,
      stream: s
    });
    const sub = await c.subscribe(OID, {
      id: ID
    });
    assert.deepEqual(sub.data, data);
    c.subscriptions.delete(ID);
    s.ended = false;
    await assert.rejects(c.subscribe(OID, {
      id: ID
    }));
    assert.equal(c.subscriptions.size, 0);
  } finally {
    c.subscriptions.clear();
    c.close();
  }
});
test('ranged INVALIDATE returns data once and retires on a payload-free update', async () => {
  const { c, t } = await fixture();
  try {
    const initial = new Uint8Array([98]), empty = new Uint8Array();
    c.call = async (op, body) => {
      assert.equal(op, OP.INVALIDATE);
      const request = new Reader(body);
      request.take(80);
      assert.equal(request.id(), ID);
      assert.equal(request.bool(), true);
      assert.equal(request.u64(), 1n);
      assert.equal(request.u64(), 1n);
      return { result: info(new Writer().id(ID).u64(1), 3).u8(0).u64(1)
        .raw(sha256(initial)).blob(initial).bytes(), transport: t };
    };
    const sub = await c.invalidate(OID, { id: ID, ranged: true, offset: 1n, length: 1n });
    assert.deepEqual(sub.snapshot().data, initial);
    c.update(t, new Writer().id(ID).u64(2).u32(0).u32(1).u8(6)
      .u64(0).u64(3).u8(0).u64(0).raw(sha256(empty)).blob(empty).bytes());
    assert.equal((await sub.next()).value.change, 6);
    assert.deepEqual(await sub.next(), { done: true });
    assert.throws(() => sub.snapshot(), /invalidated/);
    assert.equal(c.subscriptions.size, 0);
    await sub.close();
  } finally {
    c.subscriptions.clear();
    c.close();
  }
});
test('INVALIDATE update arriving before the initial reply cannot publish a stale snapshot', async () => {
  const { c, t } = await fixture();
  try {
    const data = new Uint8Array([5]), empty = new Uint8Array();
    c.call = async () => {
      c.update(t, new Writer().id(ID).u64(2).u32(0).u32(1).u8(6)
        .u64(0).u64(1).u8(0).u64(0).raw(sha256(empty)).blob(empty).bytes());
      return { result: info(new Writer().id(ID).u64(1), 1).u8(0).u64(1)
        .raw(sha256(data)).blob(data).bytes(), transport: t };
    };
    const sub = await c.invalidate(OID, { id: ID });
    assert.throws(() => sub.snapshot(), /invalidated/);
    assert.equal((await sub.next()).value.change, 6);
    assert.equal(c.subscriptions.size, 0);
    await sub.close();
  } finally {
    c.subscriptions.clear();
    c.close();
  }
});
test('inline final replies cannot follow a streamed snapshot', async () => {
  const {
    c,
    t
  } = await fixture();
  try {
    const data = new Uint8Array([1]),
      s = await stream(t, data),
      result = info(new Writer(), 1).u8(0).u64(1).raw(sha256(data)).blob(data).bytes();
    c.call = async () => ({
      result,
      transport: t,
      stream: s
    });
    await assert.rejects(c.get(OID));
  } finally {
    c.close();
  }
});

test("raw transfers keep exact length and reserved END bytes", async () => {
  const { c, t } = await fixture();
  try {
    t.capabilities = CAPABILITY_RAW_TRANSFER | CAPABILITY_DIGEST_TRAILER;
    const data = new Uint8Array(100).fill(7);
    const received = await stream(t, data);
    assert.equal(received.hash, null);
    assert.equal(received.ended, true);
    await assert.rejects(stream(t, data, { bad: true }));
  } finally { c.close(); }
});
