# Linux VM metadata and write hotpaths

These changes preserve object IDs, native storage format and explicit durability.
The server continues to handle opaque bucket objects. The measurements below are
controlled fixtures, not a claim about a production VM's total throughput.

## Optional kernel caches

Raw metadata and decoded directory copies use the existing vmalloc-capable
`sq_alloc`/`sq_free` pair. A failed optional directory/cache snapshot copy falls
back to the authoritative read path. Its actual I/O, permission and out-of-memory
errors still propagate; cache pressure is never translated into an absent file.

A warm ordinary lookup/revalidation searches the immutable cached directory
under its short cache mutex and copies one object ID. No directory pointer
escapes that lock. The mutex is released before the existing owner-head guard,
child validation or network work. Mutation and enumeration callers retain their
owned-array interface. Subscription loss and changed heads still invalidate the
observation, including negative dentries. Cache memory stays under the existing
budget; there is no new object-count-sized or retired-array cache.

An actual-source host fixture with 512 entries measures 100 warm lookups:

| Work | Original path | New path |
|---|---:|---:|
| Decoded-directory array copies | 14,774,400 B | 0 B |
| Owner-head guard allocations | 3,200 B | 3,200 B |
| Owner-head guards | 100 | 100 |

Allocation-failure, wrong-free, stale-absence and old-copy controls deliberately
fail the regression oracle. The guarded owner read remains a cost; this change
makes no claim that all directory RPCs or mutations have become zero-copy.

SHA1/SHA256 transforms now belong to the existing module/transport lifetime.
They initialize before registration and are freed after queued work drains.
Every hash has its own wiped stack descriptor; there is no per-call transform
allocation or new global hashing lock. Known vectors, concurrent calls, startup
failures and teardown ordering are exercised by actual-source host tests.

## RAW range updates

A small RAW range update previously allocated its entire checksum chunk, up to
1 MiB, copied old data into it, verified the old CRC, then patched that copy.
The new path owns only the replacement bytes and calculates the original and
prospective CRCs over borrowed transaction pages. It still checks the **complete
original checksum chunk before publishing any changed page**. Private pages,
spills, accepted overlays and active checkpoint shadows retain their precedence.
No borrowed memory is modified or retained after the operation.

This removes a large scratch allocation/copy, not the checksum's read coverage.
The storage-access byte counter need not decrease. Changing checksum granularity
would be a separate storage-format decision and is not included.

## Explicit fences

The modern connection fence already starts independent touched volumes in
parallel and coalesces covered native generations. The legacy bucket-mark fence
now does the same. A blocked owner cannot hold up the *start* of another owner's
checkpoint, but success still waits for every required owner. Errors or cancelled
requests do not prune unconfirmed bookkeeping.

A controlled two-volume fixture with 5 ms per physical Sync measures the legacy
path at about 41.3 ms before and 20.6 ms after. The modern path was already about
20.7 ms. Both perform eight physical Sync calls. This legacy correction is not
claimed as a new modern-kernel throughput improvement.

One native checkpoint's four physical barriers preserve redo payload, commit
anchor, protected-page publication and canonical superblock ordering. Thirty-two
same-cut waiters plus thirty-two covered repeats share four physical barriers in
the regression test. A later write needs a separately requested fence. Physical
barrier counts are therefore not one-to-one counts of application `fsync` calls.
Ordinary accepted writes and disconnects introduce no new durability requests.

## Reproducible amplification comparison

Run on an otherwise quiet host:

```sh
go test ./server -run '^$' -bench '^BenchmarkFilesystemWriteAmplification$' -benchtime=128x -count=3 -timeout=4m
```

The fixture uses the real Go SDK, WebSocket, placement and native volume paths on
an isolated RAM-backed node. Setup and its initial Sync are excluded. Each
operation writes 4 KiB into a preallocated 1 MiB object/file. Buffered variants
include final publication; only the named Sync variants request durability.
`view-read-B/op` counts memory-backed storage access, not device traffic.

Median of three 128-operation samples on Ryzen 9 7900X3D:

| Workload | Heap B/op before | Heap B/op after | MB/s before | MB/s after |
|---|---:|---:|---:|---:|
| Native object range | 1,128,522 | 83,493 | 12.36 | 19.71 |
| Direct filesystem writes | 1,951,527 | 906,363 | 1.74 | 1.79 |
| Existing filesystem write buffer | 279,502 | 275,427 | 39.42 | 41.55 |
| Filesystem Sync after each write | 2,052,042 | 1,006,764 | 1.58 | 1.66 |
| Filesystem one final Sync | 1,975,452 | 930,274 | 1.66 | 1.69 |

A separate fixed-offset range-size check (`BenchmarkNativeRangePayloadSize`,
three samples of 64 writes) measured 4 KiB at 11.49→19.26 MB/s, 64 KiB at
117.47→139.33 MB/s, and 1 MiB at 270.94→271.24 MB/s. Full-chunk replacements
hash their already-owned replacement as one contiguous slice while still
verifying every original page. These samples check the large-write tradeoff;
they do not establish device or production-VM bandwidth.

The comparison changes the RAW checksum scratch path only. Existing client
buffering's advantage is not credited to a newly implemented buffer. Direct
filesystem writes still have substantial format/protocol overhead (roughly
6,000 allocations per 4 KiB operation in this fixture). This patch does not
introduce a new paged directory/file-index format or remove required fsyncs.

For deployment measurements, distinguish delivered object bytes, native
metadata/payload accesses, OS/device traffic, checkpoint count, physical barrier
count and summed flush time. Legacy wire fields named `PhysicalReadBytes`
include mmap/RAM views and are not measurements of disk reads. Summed flush time
can overlap across volumes and is not elapsed wall-clock stall time.

## Cold accounting reads

Before starting a census, startup reuses an exact header-bound accounting
witness. A restored optional cut with no protected or free dirty pages and an
unchanged canonical header does not invalidate its sidecar merely by retaining
an empty deferred container. Generation equality alone is insufficient.

Cached ordinary/imported range totals describe physical records independently
of placement. When the ownership key changes, startup may select a fresh owned
map from those exact totals under the current range proof. It never trusts the
old owned map or invents missing split counts. Unknown coverage stays cold;
corrupt or header-mismatched witnesses remain cache misses.

An absent accounting witness still requires one bounded, resumable metadata
census before quota admission. On Linux, that census borrows from a separate
read-only mapping with `MADV_RANDOM`. Sparse object headers therefore do not
trigger speculative reads of nearby payload pages. Ordinary payload reads keep
their existing mapping and sequential readahead policy.

The second mapping is lazy virtual address space, not a second resident copy or
an object index. Each scan page retains the owning Volume's shared lifetime lock;
resize and close invalidate both mappings under the exclusive lifetime contract.
Unsupported mappings/advice retain the existing read path. No volume format,
additional census, foreground metadata cache or persistence barrier is added.

Tests inspect the actual Linux VMA flags and exercise grow/rescan/shrink, borrow
lifetimes, cancellation, fallback and accounting equality. Cold-device wall time
and physical read amplification must be measured separately from mmap access
counters; these tests do not establish a hardware throughput figure.
