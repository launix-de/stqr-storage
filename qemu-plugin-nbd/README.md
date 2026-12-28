# STQR named block devices over NBD

`stqr-nbd` opens one authenticated STQR bucket and exposes its named virtual
block devices through a private Unix NBD socket. QEMU's existing NBD driver
connects without rebuilding QEMU. QMP `blockdev-add`/`device_add` can hot-plug
devices; sync and unmount the guest filesystem before removal.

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
bucket lease. Assign a single QEMU client to each named disk.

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
A live local NBD session prevents an offline sweep. A sweep that has already
started finishes before new sessions can negotiate an export.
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

## Request ordering and durability

Assign one consumer per named disk when launching QEMU. The exporter neither
checks for other writers nor advertises NBD multi-connection access to one
device. Multiple named devices can share a bucket and one listening socket.

Each connection pipelines up to 16 requests with at most 32 MiB of owned request
and reply buffers by default. `Options.MaxInFlightRequests` and
`Options.MaxInFlightBytes` configure those limits. The byte limit must allow one
32 MiB request. The reader applies backpressure before allocating a payload.
Overlapping reads and writes on that connection retain wire order whenever
one request changes data. Independent requests may complete out of order.
NBD handles identify the replies.

Stripe writes and trims use STQR accepted acknowledgements. FLUSH waits for
preceding writes and trims on the connection to finish. FUA also includes its
own mutation. Both call the native STQR client's `Sync` once and report any
failure to QEMU. Other requests can use the visible data while Sync waits for
persistence. The SDK may cover accepted writes from other exports sharing the
same bucket connection. No export waits for another export's NBD workers.

The exporter never replays an uncertain mutation or an entire partly completed
FUA request. Ordinary writes, create, resize, cleanup, disconnect and shutdown
do not force persistence. Issue FLUSH before disconnecting to confirm durability.
Cancellation joins all admitted workers. On Linux, socket hang-up detection
also cancels work while the reader is waiting for its buffer budget.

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
