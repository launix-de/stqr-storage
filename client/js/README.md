# Native JavaScript bucket SDK

`index.mjs` is a dependency-free ESM client for browsers and Node 22+ (or a runtime
providing WHATWG fetch, WebSocket, Blob and AbortSignal). The server serves it at
`/assets/sdk/index.mjs`. It uses the canonical native binary protocol. Application
formats belong entirely to callers; the SDK and tunnel never interpret them.

## Same-origin gateway

```js
import {Client} from '/assets/sdk/index.mjs';
const session = await (await fetch('/api/session')).json();
const bucket = await Client.connect({
  endpoint: location.origin,
  bucket: 'my-bucket', // name, name:literal-name, or canonical hexadecimal ID
  format: 'my-application', // required, opaque and case sensitive
  routing: 'gateway', // default; no plaintext dashboard login password
  csrf: session.csrf_token,
});
try {
  const {data, info} = await bucket.get(objectID);
  console.log(info.length); // BigInt
} finally {
  await bucket.close();
}
```

The HttpOnly session and CSRF token authenticate the seed. The client learns each
object's committed owner and opens `/api/bucket-tunnel?node=<node-id>` on that same
gateway for remote owners. Only committed membership supplies upstream addresses;
arbitrary destination URLs are never accepted. The relay forwards unchanged native
binary WebSocket frames with native framing limits and TCP backpressure. It costs
another network hop and connection/bandwidth resources on the gateway.

Scoped delegation credentials stay **on the server**. They bind the original
account incarnation, live originating request, bucket and format; the owner
verifies the issuer's live grant over its authenticated peer channel. JavaScript
receives neither a delegated credential nor the user's plaintext password. The
original session and effective grant are rechecked each second: logout, expiry,
account disablement and grant removal terminate the tunnel. Ordinary seed sockets
use the existing capability-revocation policy and reject further operations even
if their TCP socket remains open. Close the SDK when logging out.

## Direct node connections

```js
const bucket = await Client.connect({
  endpoint: 'http://seed.example:7419', bucket: 'documents', format: 'my-format',
  routing: 'direct',
  credentials: async () => ({username, password}),
});
```

Direct mode authenticates each node independently and validates HELLO node/cluster
identities against learned routing information. The credentials callback obtains
credentials on demand; the SDK writes none to browser storage. Explicit
`username`/`password` options support native-style automation and retain those
strings in process memory until close. The dashboard uses cookie-only gateway
mode instead. Gateway mode also supports an explicit credentials callback.

A page's own response headers cannot grant it CORS access to other nodes. Set the
origin policy **on each addressed node**, in YAML:

```yaml
browser_origins:
  - http://console.example:8080
  - http://10.42.0.0/16
  - http://[::1]:8080
```

Exact origins include scheme and port. CIDR entries accept literal-IP page origins
in that subnet, with the specified scheme and any port; hostnames are not resolved
against CIDRs. The default is same-origin only. `allow_subnets` separately limits
the caller's IP. Allowed browser connection endpoints return matching CORS and
preflight headers; that does not confer authentication or administrative rights.
WebSocket origin checks use the same policy. Native selectors travel in encoded
WebSocket subprotocol offers because browser WebSockets cannot set HTTP headers;
credentials never appear in URL query parameters.

The embedding page must permit owner nodes in CSP `connect-src`. CORS cannot
override mixed-content blocking, HTTPS-to-HTTP restrictions or browser Private /
Local Network Access prompts. The daemon's committed addresses remain native HTTP;
use the same-origin tunnel when browsers cannot reach those addresses directly.

## Native API parity

All operations are Promises and may complete out of order. Await dependent
operations before using their results. Durability fences capture receipt marks
already observed and no-ACK submissions already sent. Await ordinary mutation
Promises before capturing a fence; an unresolved Promise is not a fence target.
IDs are canonical hexadecimal native addresses:
64 digits for objects, 32 for buckets/request IDs. The SDK never rehashes caller
object IDs. Lengths and offsets use BigInt; unsafe Number integers are rejected.

| Go / C native functionality | JavaScript API |
|---|---|
| Dial / dial_bucket; canonical bucket ID | `Client.connect(options)`, `client.bucket` |
| Get / GetRange / Stat | `get(id) -> {data,info}`, `getRange(id,offset,length,options)`, `stat(id)` |
| GetTo / GetRangeTo / conditional reads | `getTo(id,sink,options)`, `getRangeTo(id,offset,length,sink,options)`, `getRangeToMatching(id,offset,length,condition,sink,options)` |
| Put / PutRange / Append | `put(id,bytes,options)`, `putRange(id,offset,bytes,options)`, `append(id,bytes,options) -> {info,startOffset}` |
| PutFrom / PutRangeFrom / AppendFrom | `putFrom(id,source,length,options)`, `putRangeFrom(id,offset,source,length,options)`, `appendFrom(id,source,length,options)` |
| Trunc / Delete / CAS | `truncate` / `trunc`, `delete`, `cas(id,offset,expected,replacement,options)` |
| No-success-ACK async writes | `putAsync`, `putRangeAsync`; `sync()` reports late failures |
| Accepted ACK / commit marks / durability | `{accepted:true}`, `pendingMark`, `syncThrough`, `noteDurable`, `sync` |
| C split / combined fences | `captureFence`, exported `Fence.add`, `waitOne`, `wait`, `apply`, `reset`, `close` |
| Native inventory / maintenance inventory | `scanObjects(after,limit,options) -> {objects:[{id,length}],next}`, `{maintenance:true}` |
| BucketAccess / Space | `bucketAccess`, `space` |
| Object lease / maintenance / release | `beginObjectLease(readonly,options)`, `beginMaintenance`, `endMaintenance` |
| Subscriptions / snapshot / unsubscribe | `subscribe(id,options)`, `subscription.snapshot()`, async iteration, `subscription.close()` |
| Reconnect / close | `reconnect`, `close` |
| C completion/readable/update/poll callbacks | Browser event loop, Promises and async iteration; no manual polling |
| C allocation/free and ID helpers | Garbage collection, exported `newID`, `hex`, `unhex` |

Options include `signal`; mutations also accept `requestId`, `expectedLength`,
`absent`, `compare`, `compareOffset`, and `accepted`. CAS has `scope:'range'`
(equal-size byte ranges, at most 1 MiB) or `'object'` (whole-object replacement,
offset zero, at most 1 MiB). Atomic read conditions are `{offset,bytes,length?}`;
pass them through `getRange(...,{condition})` or the conditional sink method.
Reference methods take an object ID and caller-owned 128-bit token retained until
release. Graph interpretation remains caller code.

Requests default to a 30-second deadline (`requestTimeout`). Automatic transport
and 503 retries preserve logical request identities. `StatusError` retains native
status, headers and request ID. `UnknownOutcomeError` carries the request ID when
cancellation or network loss leaves a mutation uncertain. For native APPEND,
retry identical input with the same ID.

Encrypted APPEND uses a conditional ciphertext write. It requires read and
write access because extending a partial frame replaces its authenticated tail.
The server has no native APPEND receipt for that write. **Reconcile an unknown
outcome with application state before issuing another append**, including after
restarting the client. A fresh client cannot recognize IDs from a previous one.
Within one encrypted client, recognized retries with explicit IDs return their
original offset. It tracks up to 4096 caller IDs and unresolved outcomes without
retaining payloads. At capacity, unrecognized explicit IDs fail closed with
`UnknownOutcomeError`. Appends without a caller ID continue and discard
successful results.

Negotiated object leases (capability
bit 24) resume their existing authenticated token after socket/server loss; they
never acquire a new grant on reconnect. Acquire/release use a dedicated coordinator
and drain the client's own auxiliary connections; unrelated clients still block
exclusivity. A lost acquisition reply is retried using the same request ID and separate private token.
Cancellation attempts an explicit release; an unproven release retains the token
for `endMaintenance` retry. Offline maintenance and legacy object leases remain
pinned and fail closed on owner loss. Retries observe `requestTimeout` and caller
abort; a read sink that may already contain tentative bytes is never replayed.


Buffered reads are limited to 16 MiB. Sink methods await each chunk. Delivered bytes
remain tentative until the method resolves. WebSockets can buffer incoming
frames while a sink is slow. Native v3 uploads read Blob/File slices once
per attempt. Receivers verify stream order, offsets and final length.
Caller-owned Blob/File sources may be larger than 16 MiB. One-shot iterable
sources are copied into a bounded buffer (at most 16 MiB, at most 12 active
staging calls per client) so redirects can replay them. Oversized iterable
sources fail locally before consumption; excess concurrent staging returns 429.
Retries never silently repeat a submitted mutation with an uncertain outcome.

Subscriptions maintain replacement snapshots and a bounded update queue, ACKing
complete update cursors. Deletes, resync requests, unsupported deltas, source loss
and moves explicitly invalidate the snapshot; callers must resubscribe. These
cursors describe subscription progress, never object versions. `close()` is
idempotent, releases local leases by socket close and distributed leases by native
release, and should be awaited. It is not a durability barrier.

`get` reads once. `subscribe` reads once and streams replacement snapshots on
changes. `invalidate` also reads once, but emits one payload-free invalidation
notice on the first change and then retires the listener. All three accept a
whole object or a range. After invalidation, discard the cached snapshot and
subscribe again before using it. Transport loss and resync also end coverage.

Explicit fences retry their own temporary `503` replies within one
`requestTimeout`/caller-abort scope. A connection fence retains its captured
no-ACK cut and request ID; deferred write errors remain visible. A known
boot-qualified prefix can reconnect to its original owner after transport loss
and request that same proof. Unanswered mutations, missing incarnation proofs,
protocol/authorization errors and local validation errors remain failures. No
mutation is replayed by fence recovery and ordinary writes add no implicit sync.

## Verification

`auth.mjs` derives and signs credentials in browser JavaScript on both HTTP LAN
and secure origins. `crypto_primitives.mjs` is a browser bundle of
`crypto_primitives.source.mjs` with `@noble/curves@2.5.0` and
`@noble/hashes@2.5.0` and `@noble/ciphers@2.5.0`. Their MIT licenses are stored beside the bundle. To
regenerate it, install those exact packages and `esbuild@0.28.2` in a temporary
directory, copy the source file there as `src.mjs`, and run:

```sh
esbuild src.mjs --bundle --platform=browser --format=esm --target=es2020 --minify --legal-comments=external --outfile=crypto_primitives.mjs
```

The protocol vectors in `auth.test.mjs` cover the generated bundle and the
`challenge=` signature without relying on `crypto.subtle`.

```sh
node --test client/js/*.test.mjs
go test ./server -run '^TestJSClient' -count=1 -v -timeout=3m
STQR_TEST_BROWSER_MODULE=/path/to/playwright go test ./server -run '^TestJSClientBrowser$' -count=1 -v
```

Real-server tests cover single-node and two-node direct/gateway operations,
stream framing, references, subscriptions, read conditions, accepted/no-ACK
writes, durability fences, inventory and lease release/reacquisition. Chrome
tests actual cookie/CSRF tunnel use, direct cross-origin owner connections and
logout. Negative cases include origin policy, selectors, unknown targets,
forged/wrong-bucket/wrong-format/released grants, disabled users and revoked ACLs.
