# Small file writeback on KSTQR

Each sample creates 48 files in a fresh directory, writes one buffer per file
and closes each descriptor. The fsync cases call fsync on **every** descriptor
before close. Serial runs handle one file at a time. Bursts create and write
16 files before processing their descriptors in order. All files are reopened
and checked after timing.

Median files/s over six samples per cell. The last column gives physical
backend Sync calls per sample before and after the change.

| Open files | Bytes | Operation | 8986e71 | Patched | Change | Sync calls |
|---:|---:|---|---:|---:|---:|---:|
| 1 | 512 | close | 410.5 | 409.9 | -0.1% | 0 → 0 |
| 1 | 4096 | close | 374.8 | 386.8 | +3.2% | 0 → 0 |
| 16 | 512 | close | 390.8 | 400.0 | +2.4% | 0 → 0 |
| 16 | 4096 | close | 373.2 | 385.5 | +3.3% | 0 → 0 |
| 1 | 512 | fsync + close | 142.0 | 144.1 | +1.5% | 192 → 192 |
| 1 | 4096 | fsync + close | 133.0 | 139.2 | +4.7% | 192 → 192 |
| 16 | 512 | fsync + close | 149.6 | 302.7 | +102.3% | 192 → 12 |
| 16 | 4096 | fsync + close | 141.1 | 295.6 | +109.5% | 192 → 12 |

Only the burst fsync workload shows a large improvement. Starting nearby
dirty files early lets multiple publications reach the same checkpoint.
Each fsync still waits for its own file and requests a checkpoint. Close
waits for publication without promising durability. Small differences in
the other cases may be run-to-run variation.

## Reproduce

Use the [kernel test prerequisites](../../kernel/kstqr/README.md) with
a matching image, headers and any required preload module.

```sh
STQR_TEST_KERNEL=1 STQR_KERNEL_WRITE_BENCHMARK=1 \
  STQR_KERNEL_IMAGE="$IMAGE" STQR_KERNEL_PRELOAD_MODULE="$PRELOAD" \
  go test -v -count=1 ./server -run '^TestKSTQRVirtualMachine$'
```

Keep the benchmark from this branch in both cases. For the baseline set
STQR_KERNEL_MODULE to the separately built 8986e71 module. Unset it for
the patched runs. [Raw samples](results.jsonl) contain the files/s records
from KSTQR_WRITE_BENCH in execution order (origC, syncA, syncB, origD),
three repetitions per VM.

Measured on one Ryzen 7900X3D host with QEMU/KVM, two guest CPUs, 1 GiB
guest RAM, Linux 7.0.0-48-generic, virtio user networking and a single
host test server with a disposable file-backed volume on ext4. Network
latency, storage barriers and competing workloads can change these ratios.
