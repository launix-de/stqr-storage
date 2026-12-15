# KSTQR metadata retention and read-ahead

Both runs used the same disposable KVM guest configuration (Ubuntu
7.0.0-48-generic, two vCPUs, 1 GiB RAM, 4 KiB pages), host server, local
virtual network and workload. The baseline at `6dc11c8` adds the probe,
accounting and 128 MiB option to `de49fec`, keeping its 8 MiB fixed default
and Linux 1 MiB read-ahead ceiling. The second commit adds adaptation.
Use the [VM setup](../../docs/kstqr.md#isolated-kernel-tests) with
`STQR_KERNEL_ADAPTIVE=1` on each revision. The additional pressure and remote
EOF checks run only on the adaptive revision, outside timed sections.

## Metadata

Two read-only mounts of one bucket each read the same 160 xattrs of 60 KiB
three times in order. There is a one-second pause after the first pass.
The table sums both mounts. GET, range and subscription counts are logical
requests before retries. Charged bytes include snapshots, entry descriptors
and decoded directories at the end of the run. Kernel allocator overhead,
page cache and socket state are separate. A budget is a ceiling, so increasing
it above the working set does not allocate the difference.

| Budget per mount | Hits | Misses | GET | Range | Subscribe | Charged bytes |
|---|---:|---:|---:|---:|---:|---:|
| Disabled | 0 | 0 | 4,802 | 2,880 | 0 | 0 |
| 8 MiB (old default) | 1,124 | 582 | 634 | 6 | 582 | 16,675,454 |
| 32 MiB | 1,280 | 322 | 322 | 6 | 322 | 19,888,274 |
| 64 MiB | 1,280 | 322 | 322 | 6 | 322 | 19,888,274 |
| 128 MiB | 1,280 | 322 | 322 | 6 | 322 | 19,888,274 |
| Adaptive (8 to 16 MiB) | 1,234 | 414 | 414 | 6 | 414 | 19,888,274 |

The fixed-budget results matched across both revisions. Adaptive mode used
3.06 MiB more across the two mounts and reduced the three request counts
combined from 1,222 to 834 (32%). Growth depends on the timing of the sample.
A fixed 32 MiB budget covered this particular working set from the first pass.

The pressure probe faults anonymous memory into the guest until available
memory falls below 90 MiB. The first mount reclaimed from 9,944,137 to
1,047,443 charged bytes with a 1 MiB budget. A third mount changed both
recent and old entries during eviction. Both readers saw the changes. A
warmed mapping and buffered descriptor also observed a remote overwrite,
three-byte truncation, short read, EOF and zeroed page tail.

## File reads

Each trial opens the same 8 MiB file through a fresh mount. Sequential
trials consume every page. Sparse trials sample one page every 128 KiB.
Random trials use the same 64 distinct pages in a deterministic permutation
for pread and mmap. The guest verifies every requested byte. Times are
medians of three trials in milliseconds. Bytes count data filled by KSTQR
read windows, excluding protocol headers and metadata.

| Pattern | Before ms | After ms | Before bytes | After bytes | Windows before / after |
|---|---:|---:|---:|---:|---:|
| Sequential pread | 47.42 | 45.95 | 8,388,608 | 8,388,608 | 13 / 13 |
| Sparse pread | 59.95 | 51.10 | 274,432 | 274,432 | 64 / 64 |
| Random pread | 59.35 | 54.60 | 262,144 | 262,144 | 64 / 64 |
| Sequential mmap | 42.54 | 47.02 | 8,388,608 | 8,388,608 | 8 / 8 |
| Random mmap | 45.23 | 54.36 | 8,265,728 | 290,816 | 10 / 64 |

Random mmap fetched 96.5% fewer bytes. It also took 9.13 ms longer on this
local link as GET and range calls rose from 23 + 19 to 131 + 67. The policy
favors limiting speculation on discontinuous faults. The buffered patterns
already benefited from Linux access tracking. Three local timing samples
are insufficient to predict latency on a WAN or a busy host.

The [raw counters](samples.jsonl) include each mount and timing sample.
