# Filesystem baseline for [#350](https://github.com/launix-de/stqr-storage/issues/350)

[Warm metadata measurements](metadata.md) cover stat, open/close and missing names.

On 2026-12-14 we ran all four backends in one disposable guest per run.
[Before](before.jsonl) uses `aac1493c920de68397adee13030690e7c244ae0f`
plus this harness. [After](results.jsonl) adds the KSTQR inode change.
The measurements include operation counts, elapsed seconds,
offered concurrency, guest CPU usage, throughput and latency in nanoseconds.

## Reproduce

Run from the repository root on x86-64 Ubuntu with KVM access. The host needs
Go 1.24, GCC with static libc, make, matching kernel headers and modules,
kmod, zstd, busybox-static, cpio, e2fsprogs, fuse3, Python 3 and QEMU.
The tested kernel has ext4, FUSE and virtio-blk built in and Zstandard-compressed
NFS modules. The commands below unpack the matching kernel and NFS tools
without installing a host NFS server. Their shared libraries must be installed.

```sh
set -e
deps=$(mktemp -d)
release=$(uname -r)
(
  cd "$deps"
  apt-get download "linux-image-$release" nfs-common nfs-kernel-server
  for deb in *.deb; do dpkg-deb -x "$deb" root; done
)
NFS_ROOT="$deps/root" STQR_KERNEL_IMAGE="$deps/root/boot/vmlinuz-$release" \
  TMPDIR=/tmp benchmarks/fs-baseline/run.sh > /tmp/fs-baseline.jsonl
python3 benchmarks/fs-baseline/report.py < /tmp/fs-baseline.jsonl
```

With a readable matching kernel and installed NFS tools, run
`benchmarks/fs-baseline/run.sh > /tmp/fs-baseline.jsonl` directly.
The script builds KSTQR on the host and loads it only in the guest.
It sends diagnostics to stderr and emits JSON Lines only after the guest
succeeds and all 20 rows pass validation. Use `ACCEL=tcg` for functional
checks without KVM. Keep emulated timings separate from the KVM comparison.

## Conditions and interpretation

- AMD Ryzen 9 7900X3D, QEMU 10.2.1 with KVM, two vCPUs, 1536 MiB RAM,
  Linux 7.0.0-48-generic, Go 1.24.0, NFS utilities 2.8.5.
  Guest CPU is the busy fraction of both vCPUs from /proc/stat over each
  phase, including server and kernel work. Idle, iowait and steal are excluded
  from busy time. One fully busy vCPU accounts for about 50%.
- A fresh 1 GiB raw virtio disk with QEMU cache=none holds one ext4 filesystem.
  Host /tmp is tmpfs. The guest has only loopback networking. These numbers
  measure local software paths and warm caches. The backing store is volatile,
  so the sync test measures acknowledgement latency and cannot establish
  power-loss durability or physical drive throughput.
- ext4 uses a local directory. Linux NFSv4.1 over TCP uses a synchronous
  export on that same ext4 filesystem, four nfsd threads and 256 KiB rsize
  and wsize. FUSE and KSTQR use separate fresh buckets on one STQR test
  node with a 256 MiB file-backed volume on the same filesystem. Both use
  default writable mount settings. File fsync requests the ext4 file barrier,
  stable NFS writes or COMMIT as needed, or the STQR client sync fence,
  respectively. Directory persistence and crash recovery are outside this run.
- Each backend receives the same 8 MiB from Go math/rand seed 350
  (SHA-256 `e9790598c9a084e978b27faf1dc58880d3980cba5c99a83b27cc84531196b128`).
  The first 32 blocks also seed 32 separate 4 KiB files. Setup fsyncs each
  file outside timing. One worker issues one operation at a time in table
  order. Each phase runs one untimed cycle, then complete cycles for at least
  500 ms and 100 operations. Caches are never dropped. Warm means previously
  accessed, with no assumption that a given client retains every page.
- A cycle stats all 32 files, opens/reads/closes all 32 files, reads the
  large file in 64 sequential 128 KiB requests, or visits all 2048 blocks in
  a fixed random permutation, depending on the row. Large reads reuse one
  open descriptor. Read latency includes byte comparison. The write cycle
  alternates two different 4 KiB overwrites at offset zero on a separate
  file, each immediately followed by file fsync. One latency sample includes
  both the write and its sync. The final content is checked after reopening.
- Percentiles use nearest ranks over individual operations. Throughput uses
  elapsed wall time including loop overhead. Metadata carries no payload.
  Each run uses a fixed order with no CPU pinning. Small differences
  should be checked across repeated runs.

The KSTQR rows include per-phase counter deltas from /proc/self/mountstats.
The driver counts raw snapshot copies through ks_cache_get as cache_hits.
A direct check of an existing inode against its subscription does not copy
a snapshot. rpc_get counts logical GET calls and excludes subscriptions.

## Warm KSTQR comparison

| Workload | Before ops/s | After ops/s | Before p50 µs | After p50 µs |
|---|---:|---:|---:|---:|
| stat | 25,571 | 920,281 | 37.03 | 0.67 |
| open_read_close | 3,977 | 5,730 | 238.59 | 168.12 |
| sequential_read | 91,516 | 117,471 | 9.31 | 7.15 |
| random_read | 493,828 | 1,702,573 | 1.86 | 0.46 |
| write_fsync | 813 | 933 | 1163.12 | 1009.91 |

Warm stat dropped from three raw cache hits per operation to zero.
Both runs recorded zero GETs for stat. Both large-file read workloads
dropped from one raw cache hit per read to zero. Reopening a small file
still issues one GET to validate the inode at its owner. The two runs
show variation in the other backends too. The sync path is unchanged
and these numbers do not establish an improvement in durability costs.

## KVM results after the change

| Backend | Workload | Ops/s | MiB/s | CPU % | p50 µs | p95 µs | p99 µs |
|---|---|---:|---:|---:|---:|---:|---:|
| ext4 | stat | 1,997,863.9 | 0.00 | 51.5 | 0.41 | 0.60 | 0.81 |
| ext4 | open_read_close | 607,674.9 | 2373.73 | 50.5 | 1.49 | 2.17 | 2.77 |
| ext4 | sequential_read | 167,161.8 | 20895.23 | 50.5 | 5.48 | 8.04 | 12.11 |
| ext4 | random_read | 2,220,416.1 | 8673.50 | 50.5 | 0.36 | 0.57 | 0.77 |
| ext4 | write_fsync | 17,346.6 | 67.76 | 19.0 | 49.42 | 154.14 | 201.77 |
| nfs | stat | 1,255,816.2 | 0.00 | 51.0 | 0.69 | 0.95 | 1.38 |
| nfs | open_read_close | 102,271.8 | 399.50 | 45.2 | 8.62 | 14.12 | 20.37 |
| nfs | sequential_read | 164,464.4 | 20558.05 | 50.5 | 5.58 | 7.89 | 13.12 |
| nfs | random_read | 1,921,721.5 | 7506.72 | 51.0 | 0.40 | 0.71 | 0.94 |
| nfs | write_fsync | 9,012.7 | 35.21 | 31.0 | 92.42 | 230.09 | 281.13 |
| fuse | stat | 10,471.2 | 0.00 | 49.0 | 85.59 | 121.97 | 289.69 |
| fuse | open_read_close | 5,777.6 | 22.57 | 50.0 | 152.38 | 227.19 | 423.92 |
| fuse | sequential_read | 666.6 | 83.33 | 55.5 | 1443.83 | 1843.10 | 2165.37 |
| fuse | random_read | 1,542.7 | 6.03 | 54.4 | 523.99 | 642.31 | 965.17 |
| fuse | write_fsync | 879.9 | 3.44 | 48.4 | 1062.37 | 1378.78 | 1968.53 |
| kstqr | stat | 920,280.9 | 0.00 | 56.8 | 0.67 | 0.93 | 1.33 |
| kstqr | open_read_close | 5,730.2 | 22.38 | 53.3 | 168.12 | 219.90 | 273.49 |
| kstqr | sequential_read | 117,471.1 | 14683.89 | 50.5 | 7.15 | 15.23 | 21.32 |
| kstqr | random_read | 1,702,572.9 | 6650.68 | 52.0 | 0.46 | 0.86 | 1.19 |
| kstqr | write_fsync | 933.0 | 3.64 | 47.9 | 1009.91 | 1495.75 | 2000.06 |
