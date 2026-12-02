// SPDX-License-Identifier: GPL-3.0-only
import test from "node:test";
import assert from "node:assert/strict";
import { Client, Reader, Writer, StatusError, ProtocolError } from "./index.mjs";
const BUCKET = "1".repeat(32),
  BOOT = "2".repeat(32);
class FakeWebSocket extends EventTarget {
  static hangClose = false;
  static failOpens = 0;
  static answerSync = false;
  constructor() {
    super();
    this.protocol = "stqr.v2";
    this.readyState = 0;
    this.bufferedAmount = 0;
    queueMicrotask(() => {
      if (FakeWebSocket.failOpens) { FakeWebSocket.failOpens--; this.onerror?.(); return; }
      this.readyState = 1;
      this.onopen?.();
    });
  }
  send(data) {
    const r = new Reader(data);
    r.u8();
    r.u8();
    const op = r.u16(),
      id = r.id();
    if (op === 0x119 && FakeWebSocket.answerSync) {
      const reply = new Writer().u8(1).u8(2).u16(op).id(id).v(200)
        .blob(new Writer().v(0).bytes()).raw(new Writer().id(BOOT).u64(7n).bytes()).bytes();
      queueMicrotask(() => this.onmessage?.({ data: reply.buffer })); return;
    }
    if (op !== 1) return;
    const result = new Writer()
        .u16(2)
        .u64(8192n | (1n << 22n))
        .id("3".repeat(32))
        .id("4".repeat(32))
        .u64(1)
        .u64(1)
        .bytes(),
      reply = new Writer()
        .u8(1)
        .u8(2)
        .u16(op)
        .id(id)
        .v(200)
        .blob(new Writer().v(0).bytes())
        .raw(result)
        .bytes();
    queueMicrotask(() => this.onmessage?.({ data: reply.buffer }));
  }
  close() {
    this.readyState = 2;
    if (FakeWebSocket.hangClose) return;
    queueMicrotask(() => {
      this.readyState = 3;
      this.onclose?.();
      this.dispatchEvent(new Event("close"));
    });
  }
}
async function fixture(timeout = 40) {
  const c = await Client.connect({
    endpoint: "http://localhost",
    bucket: BUCKET,
    format: "opaque",
    requestTimeout: timeout,
    WebSocket: FakeWebSocket,
    fetch: async () => ({ ok: true, json: async () => ({ bucket: BUCKET }) }),
  });
  return { c, t: [...c.transports.values()][0] };
}
async function alive(fn) {
  const timer = setInterval(() => {}, 1000);
  try {
    return await fn();
  } finally {
    clearInterval(timer);
  }
}
test("raw sync requests obey default timeout and caller abort", () =>
  alive(async () => {
    const { c, t } = await fixture();
    try {
      t.durability.set(BOOT, 1n);
      await assert.rejects(c.sync(), { name: "TimeoutError" });
      const abort = new AbortController(),
        promise = c.sync({ signal: abort.signal });
      abort.abort();
      await assert.rejects(promise, { name: "AbortError" });
      assert.equal(t.pending.size, 0);
    } finally {
      await c.close();
    }
  }));
test("syncThrough and native unsubscribe obey central timeout", () =>
  alive(async () => {
    const { c, t } = await fixture();
    try {
      t.durability.set(BOOT, 1n);
      await assert.rejects(c.syncThrough(c.pendingMark()), {
        name: "TimeoutError",
      });
      await assert.rejects(t.request(0x111, new Writer().id(BOOT).bytes()), {
        name: "TimeoutError",
      });
      assert.equal(t.pending.size, 0);
    } finally {
      await c.close();
    }
  }));
test("lease teardown close wait observes abort and default deadline", () =>
  alive(async () => {
    FakeWebSocket.hangClose = true;
    try {
      for (const callerAbort of [false, true]) {
        const { c, t } = await fixture();
        c.lease = "local";
        c.leaseTransport = t;
        const abort = new AbortController(),
          promise = c.endMaintenance({
            signal: callerAbort ? abort.signal : undefined,
          });
        if (callerAbort) abort.abort();
        await assert.rejects(promise, {
          name: callerAbort ? "AbortError" : "TimeoutError",
        });
        assert.equal(t.closed, true);
        await c.close();
      }
    } finally {
      FakeWebSocket.hangClose = false;
    }
  }));

test("unknown additive capability preserves legacy connection behavior", async () => {
  const { c, t } = await fixture();
  try {
    assert.equal(t.capabilities, 8192n | (1n << 22n));
    assert.equal(c.clusterRouting, false);
  } finally {
    await c.close();
  }
});

test("recovery never replays tentative read bytes into a sink", () =>
  alive(async () => {
    const { c, t } = await fixture(2000);
    const failure = new Error("connection reset after a partial stream");
    let submissions = 0;
    const delivered = [];
    t.request = async (_op, _body, options) => {
      submissions++;
      await options.sink(new Uint8Array([1, 2, 3]));
      throw failure;
    };
    try {
      await assert.rejects(c.getTo("0".repeat(64), (part) => delivered.push(...part)),
        (error) => error === failure);
      assert.equal(submissions, 1);
      assert.deepEqual(delivered, [1, 2, 3]);
    } finally { await c.close(); }
  }));

const markReply = (boot = BOOT, sequence = 7n) => ({
  result: new Writer().id(boot).u64(sequence).bytes(),
});
test("prefix fences retry 503 with the same request and boot-qualified cut", async () => {
  for (const method of ["sync", "syncThrough"]) {
    const { c, t } = await fixture(2000), calls = [];
    t.durability.set(BOOT, 7n);
    t.request = async (op, body, o) => {
      calls.push({ op, body: body.slice(), id: o.requestId });
      if (calls.length === 1) throw new StatusError(503, "recovering");
      return markReply();
    };
    try {
      await (method === "sync" ? c.sync() : c.syncThrough(c.pendingMark()));
      assert.equal(calls.length, 2);
      assert.equal(calls[0].op, 0x119);
      assert.equal(calls[0].id, calls[1].id);
      assert.deepEqual(calls[0].body, calls[1].body);
      assert.equal(t.durability.size, 0);
    } finally { await c.close(); }
  }
});
test("connection fence retries only its captured cut without replaying writes", async () => {
  const { c, t } = await fixture(2000), calls = [];
  t.noAck.set("first", {});
  t.request = async (op, body, o) => {
    calls.push({ op, id: o.requestId });
    assert.equal(body.length, 0);
    if (calls.length === 1) {
      t.noAck.set("later", {});
      throw new StatusError(503, "checkpoint unavailable");
    }
    return markReply();
  };
  try {
    await c.syncConnection(t);
    assert.equal(calls.length, 2);
    assert.equal(calls[0].op, 0x122);
    assert.equal(calls[0].id, calls[1].id);
    assert.deepEqual([...t.noAck.keys()], ["later"]);
    t.noAck.clear();
  } finally { await c.close(); }
});
test("a deferred write 503 is surfaced instead of hidden by a later fence", async () => {
  const { c, t } = await fixture(2000);
  let attempts = 0;
  const failure = new StatusError(503, "write rejected");
  t.noAck.set("write", { error: failure });
  t.request = async () => { attempts++; throw new StatusError(503, "write rejected"); };
  try {
    await assert.rejects(c.syncConnection(t), (error) => error === failure);
    assert.equal(attempts, 1);
  } finally { await c.close(); }
});
test("prefix recovery reconnects on transport loss without replaying mutations", async () => {
  const { c, t } = await fixture(2000), calls = [];
  t.durability.set(BOOT, 7n);
  t.request = async (op, body, o) => {
    calls.push({ op, body: body.slice(), id: o.requestId });
    t.closed = true;
    throw new DOMException("socket lost", "AbortError");
  };
  c.establish = async () => ({ request: async (op, body, o) => {
    calls.push({ op, body: body.slice(), id: o.requestId }); return markReply();
  }});
  try {
    await c.syncThrough(c.pendingMark());
    assert.equal(calls.length, 2);
    assert.equal(calls[0].op, 0x119);
    assert.equal(calls[0].id, calls[1].id);
    assert.deepEqual(calls[0].body, calls[1].body);
    assert.equal(t.durability.size, 0);
  } finally { t.closed = false; await c.close(); }
});
test("terminal prefix/protocol failures retain unconfirmed marks", async () => {
  for (const failure of [new StatusError(410, "gone"), new ProtocolError()]) {
    const { c, t } = await fixture(2000); let attempts = 0;
    t.durability.set(BOOT, 7n);
    t.request = async () => { attempts++; throw failure; };
    try {
      await assert.rejects(c.syncThrough(c.pendingMark()), (error) => error === failure);
      assert.equal(attempts, 1);
      assert.equal(t.durability.get(BOOT), 7n);
    } finally { await c.close(); }
  }
});
test("503 fence retries obey one overall timeout and caller cancellation", () => alive(async () => {
  for (const callerAbort of [false, true]) {
    const { c, t } = await fixture(50), controller = new AbortController();
    t.durability.set(BOOT, 7n);
    t.request = async () => { throw new StatusError(503, "busy"); };
    try {
      const promise = c.syncThrough(c.pendingMark(), { signal: controller.signal });
      if (callerAbort) controller.abort();
      await assert.rejects(promise, { name: callerAbort ? "AbortError" : "TimeoutError" });
      assert.equal(t.durability.get(BOOT), 7n);
    } finally { await c.close(); }
  }
}));

test("healthy-transport local exceptions are terminal, not outage retries", async () => {
  const { c, t } = await fixture(2000); let attempts = 0;
  t.durability.set(BOOT, 7n);
  const failure = new TypeError("local request validation failed");
  t.request = async () => { attempts++; throw failure; };
  try {
    await assert.rejects(c.syncThrough(c.pendingMark()), (error) => error === failure);
    assert.equal(attempts, 1);
    assert.equal(t.durability.get(BOOT), 7n);
  } finally { await c.close(); }
});

test("prefix recovery waits through a failed reconnect and offline native preflight", async () => {
  const { c, t } = await fixture(2000);
  t.durability.set(BOOT, 7n);
  t.fail(new DOMException("socket lost", "AbortError"));
  FakeWebSocket.failOpens = 1;
  FakeWebSocket.answerSync = true;
  let preflights = 0;
  c.fetch = async () => {
    preflights++;
    throw new TypeError("network disconnected");
  };
  try {
    await c.syncThrough(c.pendingMark());
    assert.equal(preflights, 1);
    assert.equal(t.durability.size, 0);
  } finally {
    FakeWebSocket.failOpens = 0; FakeWebSocket.answerSync = false;
    await c.close();
  }
});

test("malformed native JSON after a failed upgrade is terminal", async () => {
  const { c, t } = await fixture(2000);
  t.durability.set(BOOT, 7n);
  t.fail(new DOMException("socket lost", "AbortError"));
  FakeWebSocket.failOpens = 1;
  let preflights = 0;
  c.fetch = async () => { preflights++; return { ok: true, json: async () => null }; };
  try {
    await assert.rejects(c.syncThrough(c.pendingMark()), TypeError);
    assert.equal(preflights, 1);
    assert.equal(t.durability.get(BOOT), 7n);
  } finally { FakeWebSocket.failOpens = 0; await c.close(); }
});

test("a prefix fence can stop waiting for another caller's reconnect", () => alive(async () => {
  for (const callerAbort of [true, false]) {
    const { c, t } = await fixture(50);
    t.durability.set(BOOT, 7n);
    t.fail(new DOMException("socket lost", "AbortError"));
    let finishConnect;
    const shared = new Promise((resolve) => { finishConnect = resolve; });
    const key = c.routing === "gateway" ? t.proxyNode ?? "seed" : t.endpoint;
    c.connecting.set(key, shared);
    const controller = new AbortController();
    let outcome = "pending";
    const pending = c.syncThrough(c.pendingMark(), { signal: controller.signal })
      .then(() => { outcome = "success"; }, (error) => { outcome = error.name; });
    if (callerAbort) controller.abort();
    try {
      await Promise.race([pending, new Promise((resolve) => setTimeout(resolve, 250))]);
      assert.equal(outcome, callerAbort ? "AbortError" : "TimeoutError");
      assert.equal(t.durability.get(BOOT), 7n);
      assert.equal(c.connecting.get(key), shared);
      // Stopping this waiter must not cancel the shared reconnect or a peer
      // waiter whose own deadline still permits it to finish.
      const peer = c.establish(t.endpoint);
      const replacement = { request: async () => markReply() };
      finishConnect(replacement);
      assert.equal(await peer, replacement);
    } finally {
      finishConnect({ request: async () => markReply() });
      await pending;
      c.connecting.delete(key);
      await c.close();
    }
  }
}));

test("a terminal connection fence retires its reported no-ACK cut", async () => {
  const { c, t } = await fixture(2000);
  const id = "a".repeat(32);
  t.noAck.set(id, { oid: "b".repeat(64), error: null });
  c.fenceRequest = async () => {
    throw new StatusError(412, `request ${id} opcode 0118: volumes: precondition failed`, "c".repeat(32));
  };
  try {
    await assert.rejects(c.sync(), (error) =>
      error instanceof StatusError && error.status === 412 && error.requestId === id);
    assert.equal(t.noAck.size, 0);
    await c.sync();
  } finally { await c.close(); }
});

test("an unadmitted connection fence preserves its uncertain no-ACK cut", async () => {
  const { c, t } = await fixture(2000);
  const id = "a".repeat(32);
  t.noAck.set(id, { oid: "b".repeat(64), error: null });
  c.fenceRequest = async () => {
    throw new StatusError(412, "connection fence was not admitted", "c".repeat(32));
  };
  try {
    await assert.rejects(c.sync(), { status: 412 });
    assert(t.noAck.has(id));
  } finally { await c.close(); }
});
