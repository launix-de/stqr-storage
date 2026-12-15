# Warm metadata probes for #366

Run `benchmarks/fs-baseline/run.sh --metadata > metadata.jsonl` with the
[baseline prerequisites](README.md). Render results with
`python3 benchmarks/fs-baseline/report.py --metadata < metadata.jsonl`.
The original five-workload profile remains the default.

Each backend has 32 files of 4096 bytes in one directory. A single worker cycles
through stat, read-only open followed by close without reading payload, and stat
of 32 missing names. Each phase warms all 32 names and validates the expected
results before and during timing. A missing name must return ENOENT. Cache
state is warm, and file creation and initial fsync are outside timing.

## Go client cost

Run the following command on the same machine with client/filesystem_warm_bench_test.go
present on both revisions.

```sh
go test ./client -run '^$' -bench '^BenchmarkWarmFilesystem$' -benchmem -count=3
```

The test seeds subscription snapshots with a one-entry directory and a 4 KiB
inline file. Lookup-open includes Lookup, Stat, Retain and Release on a
read-only filesystem. The table shows median nanoseconds per operation on a
Ryzen 9 7900X3D with Go 1.24.0, excluding kernel and transport overhead.

| Operation | Before | After | Allocations before | After |
|---|---:|---:|---:|---:|
| Stat | 3,466 | 44.51 | 4 | 0 |
| Lookup-open | 12,036 | 399.3 | 17 | 0 |
| Missing lookup | 878.1 | 118.7 | 5 | 0 |

## Mounted FUSE results

The [before run](metadata-before.jsonl) used the client from `8986e71`.
The [after run](metadata-after.jsonl) used this change. Both ran the same
metadata profile with the same KVM settings, a disposable disk backed by
the host's ext4 workspace and the default 32 MiB FUSE metadata budget.
The guest benchmark process runs with Go asynchronous preemption disabled
to avoid interrupting FUSE close calls. Any close error aborts the run.

| Operation | Before ops/s | After ops/s | Before p50 µs | After p50 µs |
|---|---:|---:|---:|---:|
| Stat | 8,595 | 15,567 | 106.32 | 57.64 |
| Open and close | 5,689 | 7,616 | 150.48 | 125.19 |
| Missing stat | 14,894 | 18,432 | 59.72 | 49.33 |

These are single runs. Other backends also varied between runs. The client
microbenchmark isolates the eliminated allocations. The mounted measurements
include kernel crossings, scheduling and FUSE request handling.

The Go client reuses attributes only while the same subscription and cursor
remain valid. Missing names use the existing bounded directory cache, with
no independent negative TTL. Transaction views and explicit owner reads
bypass this optimization. KSTQR uses the checks added in #377.
