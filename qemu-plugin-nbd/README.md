# STQR named block devices over NBD

`stqr-nbd` opens one authenticated STQR bucket and exposes its named virtual
block devices through a private Unix NBD socket. QEMU's existing NBD driver
connects without rebuilding QEMU. QMP `blockdev-add`/`device_add` can hot-plug
devices; sync and unmount the guest filesystem before removal.

## Which program do I need?

Use `stqr-nbd` to create, inspect, grow, and serve virtual disks stored in a
STQR bucket. It authenticates to STQR and serves every named disk in that bucket
as an NBD export on a **local Unix socket**. QEMU can connect to that socket.

Use `stqr-nbd-client` to attach an NBD export from a **TCP/IPv4 server** to a
Linux `/dev/nbdN` device, primarily during network boot. It does not open a
STQR bucket or connect to the Unix socket created by `stqr-nbd serve`. The TCP
endpoint must already provide the NBD export. The client requests the server's
default export (the empty export name).

## `stqr-nbd` command reference

```text
stqr-nbd [-config FILE] (-bucket NAME | -bucket-id HEX32) [OPTIONS] create DEVICE
stqr-nbd [-config FILE] (-bucket NAME | -bucket-id HEX32) list
stqr-nbd [-config FILE] (-bucket NAME | -bucket-id HEX32) info DEVICE
stqr-nbd [-config FILE] (-bucket NAME | -bucket-id HEX32) -size BYTES resize DEVICE
stqr-nbd -socket PATH -size BYTES resize DEVICE
stqr-nbd [-config FILE] (-bucket NAME | -bucket-id HEX32) -socket PATH [OPTIONS] serve
```

Put options before the command. `-config` selects a STQR YAML or private JSON
credentials file; the default is `stqr.yaml`. Select a bucket by name or by its
32-digit hexadecimal ID. The bucket must already exist and the credentials must
have the required grants. `create`, `list`, `info`, and `resize` print JSON.

| Command | What it does |
| --- | --- |
| `create DEVICE` | Creates a sparse disk of `-size` bytes. Requires write access. |
| `list` | Lists all named disks in the bucket. |
| `info DEVICE` | Shows one disk's metadata. |
| `resize DEVICE` | Grows a disk to `-size` bytes. With `-socket`, asks the running exporter through its local control socket, without loading credentials. Requires a writable exporter. |
| `serve` | Serves all named disks over the private Unix socket given by `-socket`. |

`-size` is an absolute size in bytes, positive and a multiple of 512, up to
`2^63-1`. Shrinking is unsupported. `-readonly` opens a bucket for reading and
disallows create and resize. `-default-export NAME` selects the disk returned
when an NBD client asks for an empty export name. `-max-connections N` limits
simultaneous NBD connections (default 64). `-connect-timeout DURATION` limits
the initial STQR connection (default 25s).

For `create`, `-manufacturer` (default `STQR`), `-model` (default `Striped block
device`), and `-serial` (default: device UUID) set disk metadata. Each disk is
stored in 1-MiB stripes. The exporter has no payload cache. Run `stqr-nbd -h`
for the complete option list.

```sh
stqr-nbd -bucket vm-disks -size 10737418240 create rootfs
stqr-nbd -bucket vm-disks list
stqr-nbd -bucket vm-disks info rootfs
stqr-nbd -bucket vm-disks -size 21474836480 resize rootfs
stqr-nbd -bucket vm-disks -socket /run/stqr-nbd.sock -default-export rootfs serve
# In a separate shell, while the exporter is running:
stqr-nbd -socket /run/stqr-nbd.sock -size 32212254720 resize rootfs
```

## `stqr-nbd-client` command reference

```text
stqr-nbd-client IPv4 PORT /dev/nbdN [--root-storage]
```

`IPv4` is a numeric IPv4 address, `PORT` is a TCP port from 1 to 65535, and
`/dev/nbdN` is the Linux NBD device to attach. The program performs the NBD
newstyle handshake, requests the default export, and returns after Linux reports
the export's full size for the block device. The export must be writable and its
size must be nonzero and divisible by 4096. The kernel NBD driver and permission
to configure the chosen device are required. A disk created by `stqr-nbd` can
have a size divisible by 512 but not 4096; such a disk cannot be attached with
this client.

```sh
stqr-nbd-client 192.168.1.50 10809 /dev/nbd0
stqr-nbd-client 10.0.0.10 10809 /dev/nbd0 --root-storage
```

By default, the client leaves a background handler running for the legacy NBD
ioctl connection. It moves that handler into a new session and changes its root
to `/run`, so it does not keep the temporary initramfs mounted. With
`--root-storage`, it instead attaches through the kernel's NBD Generic Netlink
interface and exits once the device size is ready. This mode requires kernel
support for that interface; it leaves the connection attached after the client
process exits, including across service restarts. Neither mode encrypts the
TCP connection; use a trusted network or a separately secured transport.

## Build and run

```sh
make nbd
# Private credentials file, chmod 600:
# {"uri":"http://localhost:7419","username":"vm-user","password":"..."}

qemu-plugin-nbd/bin/stqr-nbd --config /private/credentials.json \
  --bucket vm-disks --size 34359738368 create system
qemu-plugin-nbd/bin/stqr-nbd --config /private/credentials.json \
  --bucket vm-disks --size 68719476736 --manufacturer STQR --model Data create data
qemu-plugin-nbd/bin/stqr-nbd --config /private/credentials.json --bucket vm-disks list
qemu-plugin-nbd/bin/stqr-nbd --config /private/credentials.json \
  --bucket vm-disks --socket /private/vm-disks.sock serve

qemu-system-x86_64 \
  -blockdev '{"driver":"nbd","server":{"type":"unix","path":"/private/vm-disks.sock"},"export":"system","node-name":"system","discard":"unmap"}' \
  -device virtio-blk-pci,drive=system \
  -blockdev '{"driver":"nbd","server":{"type":"unix","path":"/private/vm-disks.sock"},"export":"data","node-name":"data","discard":"unmap"}' \
  -device virtio-blk-pci,drive=data
```

`--config` is optional: by default the tool reads the existing `./stqr.yaml`
(node listen address and bootstrap administrator credentials). The private JSON
shown above can be used for a dedicated non-administrator.
Startup waits at most 25 seconds to connect. `--connect-timeout DURATION`
adjusts that limit. The limit applies only before the export starts; a
running NBD service is not stopped by it. The exporter holds no server-side
bucket lease. Run only one writable exporter for a device at a time.

Create the bucket and grant the user READ+WRITE first. Names resolve through
the authenticated WebSocket upgrade; `--bucket-id` accepts a hexadecimal bucket ID instead. Flags precede
the command. `--readonly` needs READ only. `--default-export NAME` optionally
supports clients that request an empty export name. `-h` lists all flags.
Credentials stay in the private exporter process; QEMU receives only the socket.
Manufacturer/model/serial are metadata and NBD descriptions. Configure QEMU's
guest-facing hardware properties separately when a guest needs a specific vendor.

## Growing devices

Grow a device while its exporter is stopped, using the usual bucket credentials:

```sh
stqr-nbd --config /private/credentials.json --bucket vm-disks \
  --size 68719476736 resize system
```

With an exporter running, send the request to that process instead. This
uses its existing STQR connection:

```sh
stqr-nbd --socket /private/vm-disks.sock --size 68719476736 resize system
```

The exporter creates `/private/vm-disks.sock.control`, a Unix control socket with
mode 0600. Keep both sockets in a private directory. Readonly exporters reject
resize requests. A stale socket is an error; the command never falls back to a
second connection or removes another process's socket.

Sizes are absolute bytes, positive multiples of 512, at most `2^63-1`. Only
growth is supported. Resize atomically compares/replaces the existing descriptor
without an implicit flush. Device generation, serial, existing stripe IDs and
data remain unchanged; the extension stays sparse and reads as zeros. No disk
format change or stripe rewrite is involved. Use an explicit FLUSH/Sync to make
the new descriptor durable; retrying the same size does not imply a fence.

An established NBD connection retains its negotiated size. Reconnect the NBD
client to discover the extension; this does not restart the exporter or affect
other disks. This does not resize an attached guest's partition/filesystem or
provide automatic live capacity notifications to QEMU/the Linux NBD client.

## Storage format

Ordinary writes retain the device generation and its deterministic stripe object
IDs. Full-stripe requests use native PUT; partial requests use native PUT_RANGE.
Descriptor growth uses CAS at the existing metadata ID. Repeated overwrites do
not create a new stripe index, device identity or per-write object graph. Native
storage decides whether existing physical allocations can hold the replacement.

TRIM deletes complete stored stripes and zeroes only stored portions at the
edges. With WRITE but no DELETE permission, a complete stripe is replaced by an
empty object instead. The distinction affects live object counts, not the
zero-filled read result. FLUSH/FUA uses the ordinary native durability barrier.

`Catalog.Collect` is an explicit offline collection operation: stop every
exporter and writer of this bucket before invoking it. It retains
named device descriptors, their current stripes and the supplied opaque object
roots, and removes orphan generations. It does not inspect a guest filesystem
or discover application snapshots. A caller must preserve those references
explicitly; collection must not run concurrently with open exports or writers.
The catalog tracks writable and readonly local exports and rejects collection
until the last one closes. It excludes new local export claims during the sweep.
Other processes must cooperate with that offline rule; the server does not
hold a lease for the collector.

Each device has exactly one binary metadata object: `STNBD001`, version u16=1,
stripe size u32=1048576, virtual byte size u64, generation ID (16 bytes), followed
by native Text fields for name, manufacturer, model and serial. Integers are
little endian, as in the shared native codec. Device sizes must be positive
multiples of 512 bytes.

Metadata addresses have eight zero bytes followed by the first 24 bytes of
SHA-256(`"STQR NBD metadata v1\0" + name`). A sorted object scan lists descriptors
without reading stripe payloads. Creation uses absent-object CAS.

Stripe addresses are computed from device generation and stripe number; **there
is no stripe/segment list**. Let H be SHA-256(`"STQR NBD stripe v1\0" + generation
+ stripe-number-u64-BE`). The address is H[0:16], generation[0:8], stripe number
u64-BE. If the first eight bytes are all zero, byte zero becomes 1. The hashed
high bits distribute placement; the low bits allow offline orphan collection.
The full generation participates in the hash. Bucket cloning preserves IDs.

Stripes cover 1 MiB each. Missing stripes and unwritten tails read as zeros.
Full-stripe I/O uses Get/Put; smaller I/O uses GetRange/PutRange, split at stripe
boundaries. Partial writes do not fetch/rewrite the whole stripe. A new sparse
device writes only its descriptor. There is no client payload cache; repeated
reads go to STQR. Guest operating systems can use their normal caches.

## Durability and exclusion

Writes and catalog create/resize/cleanup use native accepted operations. An
ordinary write acknowledgement confirms visibility, not physical persistence.
NBD FLUSH and FUA request explicit bucket Sync barriers. Ordinary writes, resize,
NBD DISC, connection close and exporter shutdown do not flush. A later FLUSH/FUA
is required for durable completion; disconnecting is not a substitute for it.

Each connection pipelines up to 16 requests with at most 32 MiB of owned request
and reply buffers by default. `Options.MaxInFlightRequests` and
`Options.MaxInFlightBytes` configure those limits (the byte minimum is one 32-MiB
maximum request). The reader applies backpressure before allocating a payload.
Independent ranges proceed while another request waits for storage. Overlapping
mutations/reads retain wire admission order; complete reply frames can arrive out
of order and are identified by their NBD handles. Slow reply readers retain their
buffer budget but do not retain completed storage dependencies.

FLUSH captures preceding admitted work across every export sharing the catalog;
subsequent operations wait for the barrier. FUA holds one global reservation over
its mutation and its single explicit fence. All stripe writes use accepted ACKs,
including FUA, preserving the SDK's per-request busy/redirect retries and stable
request identities. Errors remain NBD errors, including ENOSPC; the exporter
never replays an uncertain mutation or an entire partly completed FUA request.

The existing `PutAsync`/`PutRangeAsync` success-free API was evaluated and is not
used here. It requires physical Sync before dependent reads/overlapping writes,
which would add unwanted ordinary I/O barriers. It also exposes only the first
aggregated deferred failure, without the complete failed subset needed to retry
a multi-stripe FUA safely after busy/placement responses. Replaying all stripes
could repeat successful or uncertain writes; ignoring failures could acknowledge
lost data. Accepted ACKs retain visibility and individual retry results without
a physical fence per ordinary write. There is no payload cache hiding these
dependencies. Cancellation joins all admitted workers before
releasing export ownership and never adds a close-time Sync. On Linux, native
sockets also watch hang-up/error events without consuming input, so peer closure
cancels work even while admission is waiting for its buffer budget. Other
platforms and custom transports detect closure through normal I/O; server context
cancellation still wakes blocked admission and joins workers.

The exporter uses ordinary bucket object operations and per-operation grants.
It admits one writer per named device on its local connection; different
devices can proceed concurrently. The NBD multi-connection flag for concurrent
writers to the same device is not advertised. Multiple exporters must
coordinate device ownership as clients; STQR does not hold a bucket-wide lease.
Reads, writes and Sync route to the owning cluster nodes as usual. A failed
connection is handled by the SDK's request-result and explicit Sync rules.

Writable exports advertise NBD TRIM. Enable `discard=unmap` on QEMU's NBD block
node (the networkboot builder does this automatically), then run `fstrim` inside
the guest. With DELETE permission a discarded complete 1-MiB stripe is deleted
as a native object. With WRITE permission alone, the client replaces its payload
with an empty object instead; its small object header remains. Both forms release
the stripe payload allocation. Partial stripes are zeroed through
PUT_RANGE; adjacent data survives. Missing stripes and sparse tails remain
unallocated. Repeated partial discards do not accumulate a bitmap: only a single
request covering a complete stripe deletes that stripe. FLUSH/FUA also persist
discard operations. Readonly exports reject TRIM.

Native DELETE requires DELETE permission; the WRITE-only fallback belongs to the
NBD client, and the server never recognizes disk/stripe metadata. TRIM
releases space inside STQR volumes; it does not shrink the configured volume file
or promise a physical SSD discard through the host storage stack. WRITE_ZEROES,
automatic live NBD capacity notifications and structured allocation-status replies
remain unimplemented.

Clean close ends local export ownership without an implicit Sync.
Device shrinking, write-zeroes and snapshots remain unimplemented.

The older filesystem-backed disk format is rejected rather than reformatted.
Export old disks with the previous version and copy into a fresh striped bucket.
A block-device bucket is not a native FUSE filesystem: do not mount it with FUSE
or run filesystem `--fsck` on it. Networkboot's bundle-aware collector preserves
all named devices and current boot artifacts. The static Linux NBD connector
used by the networkboot initramfs lives in `linux-client/`. It waits for the
expected block capacity before returning. The boot hook passes `--root-storage`
to attach through generic netlink: the kernel owns the connection after setup,
with no userspace handler for systemd to interrupt during shutdown. This mode
requires a kernel with NBD generic-netlink support. Ordinary attaches keep the
legacy ioctl path for compatibility.


Run `make -C qemu-plugin-nbd check` for range/sparse/format/NBD tests. The real
STQR/QEMU integration is `STQR_TEST_NETWORKBOOT=1 go test ./server -run
'^TestNetworkbootNBDWithQEMU$' -count=1` after `make networkboot`.

Disk management belongs to `stqr-nbd` and its private local control socket.
The storage dashboard displays only the bucket format string; it does not list
or modify disk descriptors. The NBD client declares the opaque format `bd`
when connecting to its bucket.
