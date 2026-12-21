// SPDX-License-Identifier: GPL-3.0-only
import test from 'node:test';
import assert from 'node:assert/strict';
import { Client, Writer, Reader, OP, StatusError } from './index.mjs';
const ZERO = '0'.repeat(32),
  BUCKET = '1'.repeat(32),
  OID = '2'.repeat(64),
  ID = '3'.repeat(32);
const info = (w, n) => w.u64(n).u32(0).id(ZERO).u16(1);
class Socket extends EventTarget {
  constructor() {
    super();
    this.protocol = 'stqr.v3';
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
    const result = new Writer().u16(3).u64(8192n).id(ID).id(BUCKET).u64(1).u64(1).bytes();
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
  bad = false,
  truncated = false
} = {}) {
  const p = {
    maxBuffered: 16 << 20,
    cleanup() {},
    reject() {}
  };
  t.pending.set(ID, p);
  p.op = OP.GET;
  const frame = new Writer().id(ID).u64(data.length).u64(Number(bad)).blob(data).bytes();
  await t.stream(OP.GET, truncated ? frame.slice(0,-1) : frame);
  return p.stream;
}
for (const size of [0,7]) test(`buffered GET verifies length, size ${size}`, async () => {
  const {
    c,
    t
  } = await fixture();
  try {
    const data = new Uint8Array(size).fill(7),
      s = size ? await stream(t, data) : null;
    const result = info(new Writer(), size).u8(size ? 2 : 0).u64(size);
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
}]) test(`invalid body cannot publish success ${JSON.stringify(variation)}`, async () => {
  const {
    c,
    t
  } = await fixture();
  try {
    await assert.rejects(stream(t, new Uint8Array([1, 2]), variation));
    assert.ok(!t.pending.get(ID).stream?.ended);
  } finally {
    c.close();
  }
});
test('range GET accepts short readable transfer and requires completion', async () => {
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
    s.ended = false;
    await assert.rejects(c.getRange(OID, 3n, 8n));
  } finally {
    c.close();
  }
});
test('stream upload reads each chunk once', async () => {
  const c = new Client({
    endpoint: 'http://localhost',
    bucket: BUCKET,
    format: 'opaque',
    WebSocket: Socket
  });
  c.bucket = BUCKET;
  const data = new Uint8Array((1 << 20) + 7).fill(19),
    received = [];
  let mode, ended;
  const transport = {
    pending: new Map(),
    send: async (op, body, id, kind) => {
      const r = new Reader(body);
      r.id();
      assert.equal(op, OP.PUT);
      assert.equal(kind, 4);
      assert.equal(r.u64(), BigInt(data.length));
      const offset = r.u64();
      received.push(r.blob());
      ended = offset + BigInt(received.at(-1).length) === BigInt(data.length);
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
      assert.equal(mode, 2);
      assert.equal(r.u64(), BigInt(data.length));
      assert.equal(r.blob().length, 0);
      r.done();
      transport.pending.set(ID, {op});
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
    assert.equal(sourceReads, 2);
    assert.equal(received.reduce((n, b) => n + b.length, 0), data.length);
    assert.ok(ended);
  } finally {
    c.close();
  }
});
test('lost APPEND reply replays the original request once and returns its offset', async () => {
  const c = new Client({
    endpoint: 'http://localhost',
    bucket: BUCKET,
    format: 'opaque',
    WebSocket: Socket
  });
  c.bucket = BUCKET;
  const receipts = new Map(), data = [42], calls = [];
  c.establish = async () => ({
    request: async (op, body, {requestId}) => {
      assert.equal(op, OP.APPEND);
      calls.push({requestId,body});
      if (!receipts.has(requestId)) {
        const offset = data.length;
        data.push(body.at(-1));
        receipts.set(requestId, {result:info(new Writer(),data.length).u64(offset).bytes()});
      }
      if (calls.length === 1) throw Error('reply lost');
      return receipts.get(requestId);
    }
  });
  try {
    assert.equal((await c.append(OID, new Uint8Array([1]))).startOffset, 1n);
    assert.deepEqual(data, [42,1]);
    assert.equal(calls.length, 2);
    assert.deepEqual(calls[0], calls[1]);
    const controller = new AbortController();
    c.establish = async () => ({request: async () => {
      controller.abort();
      throw Error('lost');
    }});
    await assert.rejects(c.append(OID, new Uint8Array([1]), {signal:controller.signal,requestId:ID}),
      {name:'UnknownOutcomeError',requestId:ID});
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
test('subscription snapshots verify the declared length and reject missing completion', async () => {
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
        .blob(initial).bytes(), transport: t };
    };
    const sub = await c.invalidate(OID, { id: ID, ranged: true, offset: 1n, length: 1n });
    assert.deepEqual(sub.snapshot().data, initial);
    c.update(t, new Writer().id(ID).u64(2).u32(0).u32(1).u8(6)
      .u64(0).u64(3).u8(0).u64(0).blob(empty).bytes());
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
        .u64(0).u64(1).u8(0).u64(0).blob(empty).bytes());
      return { result: info(new Writer().id(ID).u64(1), 1).u8(0).u64(1)
        .blob(data).bytes(), transport: t };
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
      result = info(new Writer(), 1).u8(0).u64(1).blob(data).bytes();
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

test('streaming redirects follow NEW OLD NEW only before delivery', async () => {
  for (const ranged of [false, true]) for (const partial of [false, true]) {
    const c = new Client({endpoint:'http://localhost', bucket:BUCKET, format:'opaque', WebSocket:Socket});
    c.bucket = BUCKET;
    const owner = endpoint => ({endpoint, node:ID, revision:1n, epoch:1n, runtime:ZERO});
    const calls = [], output = [];
    c.route = () => ({...owner('old'), next:{...owner('new'), begin:OID}});
    c.learn = (_, oid, temporary) => {
      assert.equal(oid, OID);
      assert.equal(temporary, true);
      return owner(calls.length === 1 ? 'old' : 'new');
    };
    c.establish = async endpoint => ({request: async (op, body, {sink, requestId}) => {
      calls.push(endpoint);
      if (partial || calls.length === 3) await sink(Uint8Array.of(7));
      if (calls.length < 3) throw new StatusError(302, 'moving', requestId, new Map());
      const w = info(new Writer(), 1);
      if (ranged) w.u64(0).u64(1).u64(1);
      return {result:w.u8(1).u64(1).blob(new Uint8Array()).bytes(), stream:{ended:true,length:1n}};
    }});
    const sink = bytes => output.push(...bytes);
    try {
      const read = ranged ? c.getRangeTo(OID, 0n, 1n, sink) : c.getTo(OID, sink);
      if (partial) await assert.rejects(read, {status:302});
      else await read;
      assert.deepEqual(calls, partial ? ['new'] : ['new','old','new']);
      assert.deepEqual(output, [7]);
    } finally { c.close(); }
  }
});
