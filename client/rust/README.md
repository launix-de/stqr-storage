# STQR for Rust

The `stqr` crate connects directly to an STQR v3 bucket. It uses blocking
WebSockets and OpenSSL. Applications can share a client between threads.
Independent calls borrow separate connections when a socket is busy, including
while a durability fence is outstanding. Each live subscription owns a socket.

Build with current stable Rust and Cargo. Linux builds need a C compiler,
pkg-config and OpenSSL development headers. From the repository root run
`cargo test --locked --manifest-path client/rust/Cargo.toml`. Add the checkout
as a path dependency in your application.

```toml
[dependencies]
stqr = { path = "../stqr-storage/client/rust" }
```

```rust
use std::time::Duration;
use stqr::{Client, ObjectId, Precondition};

fn store(user: &str, password: &str, bucket: &str, key: ObjectId) -> stqr::Result<()> {
    let c = Client::connect("https://storage.example", user, password,
                            bucket, "example", Duration::from_secs(30))?;
    c.put(key, b"hello", Precondition::default())?;
    c.sync()?;
    assert_eq!(c.get_range(key, 1, 3)?.data, b"ell");
    Ok(())
}
```

Pass a bucket selector and the format identifier for that bucket. A first
open can bind the format. Use HTTPS or WSS outside isolated test networks.
Password derivation, challenge signing, unwrapping the granted bucket key,
object ID permutation and value encryption run locally. The SDK pins the
cluster and canonical bucket on reconnect. It learns committed owner ranges
and follows temporary redirects for the current operation only.

For opaque replication, use `account::Account::login` and `Account::raw`
with the expected encryption flag. This mode preserves stored IDs and bytes,
including ciphertext, and routes through the seed gateway. The normal
`Client::connect` continues to require a usable key on encrypted buckets.
`scan_with_generation` adds a logical mutation generation per row. It can
repeat across writes. Plain `scan` keeps the compact wire representation.

## Operations

- Use `get`, `get_range`, conditional `read` and `stat` for reads. Offsets and
  lengths refer to plaintext bytes. `put`, `put_range`, `append`, `truncate`,
  `delete` and `cas` take a `Precondition`. A failed comparison returns
  `Error::Status(412)`. `Scope::Range(offset)` compares equal-sized spans.
  `Scope::Object` compares the complete old value.
- Use `space`, paged `scan`, `ping` and `refresh_owner` for bucket queries.
  Pass the previous page's `after` back to `scan` until it returns `None`.
- `subscribe` and `invalidate` return an initial snapshot and a handle.
  Call `next_change` to wait for an update. Discard cached bytes after a
  one-shot invalidation or any error and take a fresh snapshot. Multipart
  events, cursor gaps and unsupported deltas require resynchronization.
  There is no automatic cursor resume. Call `unsubscribe` to end a watch.
- Only a successful explicit `sync` guarantees persistence of prior
  acknowledged mutations. It checks each owner's boot and sequence prefix.
  Failed fences leave unconfirmed prefixes pending. Concurrent writes after
  the snapshot can require another sync.
- Transport retries reuse the mutation ID and ciphertext. The timeout
  governs individual socket waits and the retry window. It is not a hard
  deadline for a multi-step call. An `Error::Unknown(id)` requires
  reconciliation before issuing another non-idempotent mutation.

## Scope

The crate buffers object bytes in memory. Large GET and PUT transfers use
continuation frames under one operation ID. The current wire encoding of
CAS and inline conditions must fit the 16 MiB envelope. Oversized requests
return `Error::WireLimit` without splitting the mutation. Encrypted partial
writes protect the entire aligned edit with one comparison. Encrypted
truncate uses whole-object CAS. Encrypted append needs read and write
permissions. Encrypted range subscriptions filter full snapshots locally.
Direct routing uses the first advertised primary address. The account API
also provides the control operations used by the backup tool.

## Interoperability

Run the following command at the repository root with Go and Rust installed.
The test builds the Rust example and starts isolated Go servers on loopback.
Set `STQR_RUST_TARGET` to an absolute Cargo target directory to reuse builds.

```sh
go test -tags rustintegration ./server -run '^TestRustProtocol$' -count=1 -v -timeout=5m
```

The test checks plain and encrypted buckets with Go readback, sparse CAS,
multi-frame values, subscriptions, invalidation, a lost APPEND reply and
an explicit sync verified on two independent owners.
