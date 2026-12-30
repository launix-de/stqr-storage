# kstqr

Standalone Linux kernel filesystem client for STQR, using the native C protocol
core. The server may run on the same host. The mount helper exits after mounting;
no resident client daemon, Go runtime or FUSE process is required.

Build from the repository root with `make kernel` (module and mount helper),
or use `make kernel-module` and `make kernel-helper` individually. Matching
Matching headers are required; select them with `KDIR=/path/to/kernel/build`.
The module is built against Ubuntu 6.8 and Linux 7.0 kernel APIs. Other kernel
families need separate validation before use.

See [the kernel client guide](../../docs/kstqr.md) for credentials, mount syntax,
implemented filesystem operations, current limits and isolated QEMU tests.

`-o bd` exports an existing named block-device bucket as real Linux block nodes;
`-o bd,device=NAME` selects one device and exposes it as `bd`. It shares the NBD
stripe format and runs without an NBD process. See the
[block-device and fstab instructions](../../docs/kstqr.md#native-block-device-buckets--o-bd).

Filesystem payload and index pages use the same stable addresses and recoverable
inode intents as the Go client. Replaced/truncated upper pages are retired by
the decided intent; lower overlay pages are never deleted by an upper mutation.
With the object-reference capability, regular-file/directory opens acquire durable
upper/lower inode pins, including readonly server grants. Dup/fork and mmap keep
the same file reference alive. Final release flushes dirty pages before dropping
the pin. Unlink and rename-overwrite atomically enroll zero-link inodes in the
shared Go/kernel orphan queue. A writable mounted client retries bounded cleanup
after the last cooperating handle closes; it never performs an online namespace
sweep. Virtual removed-directory metadata is pruned under the same exclusive
claim, retaining parent whiteouts. Legacy/shared data blocks whose ownership is
not provable remain for offline collection.
Symlink, FIFO and socket metadata are retained for offline collection because
special-file operations bypass these open hooks. O_PATH handles also bypass
these hooks: their metadata lifetime and reopening an unlinked O_PATH target
are not covered by the online-reclamation guarantee. Ordinary read/write file
handles, directory handles and mmap lifetimes are covered.

Crashes and failed releases retain durable pins; exclusive offline filesystem
recovery handles abandoned open references. Persistent lower dependency pins
remain distinct and must preserve the referenced graph, including bucket COW
snapshots. Their canonical tokens are reserved in the shared STLA lower-anchor ledger
before publication and recorded in existing trusted xattrs. Failed copy-up
retries reuse the same owner/target token. Offline graph recovery releases an
unused anchor only when the server proves no live bucket clone still inherits
it; deleting one upper inode alone never releases it. Bucket-level
COW and replica lifetime remain server-owned. Servers without the capability
use the earlier conservative offline-only inode lifecycle. Existing overlay
metadata created by clients without dependency anchors is not automatically
migrated by the kernel; validate such dependencies during an offline upgrade
before enabling lower online reclamation.

Modern inode intents pin their temporary decision object until the origin has
observed its outcome. One exclusive finalizer applies all redo, publishes inode
heads and retires the temporary decision; delayed helpers cannot overwrite a
subsequent mutation. A WRITE-only account lacking DELETE can retain compact
receipts for an authorized later collector.
The VFS exposes ordinary file operations, not a separate user-visible CAS or
snapshot-creation API; its internal inode publication uses native object CAS.

### Watching changes from another mount

On plain filesystem mounts with metadata caching and INVALIDATE support,
inotify watches can receive remote changes to cached files and directory
entries. Watch the containing directory for editors that replace a file by
renaming a temporary file. An inode watch stays on the original inode.
Remote writes have no observable close operation. Use `IN_MODIFY` for direct
writes and `IN_MOVED_TO` or `IN_CREATE` for replacement.

Remote events are hints. They cover live subscriptions, and several edits
may collapse into one observed change. Large directories need a cached
listing to identify changed names. Eviction, memory pressure, interrupted
transactions or a disconnect can leave gaps. Re-read state after reconnect.
Overlay mounts only provide the normal local VFS events.

Run `tools/ci/kstqr-vm.sh INOTIFY` with the guest kernel, matching headers
and a private `TMPDIR` to test two independent mounts of a disposable bucket.

Named block devices keep deterministic stripe object IDs. Overwrites update the
same stripe objects; full-stripe discard deletes them and partial discard zeros
the addressed range. This adapter does not implement a filesystem collector for
the filesystem inside a block device, nor a user-visible block CAS operation.

The isolated overlay observation-proof regression uses a disposable server and
QEMU guest, never the running cluster or a host module:

```sh
STQR_TEST_KERNEL=1 STQR_KERNEL_IMAGE=/path/to/vmlinuz \
STQR_KERNEL_HEADERS=/path/to/headers STQR_KERNEL_OVERLAY_PROOF=1 \
go test ./server -run '^TestKSTQRVirtualMachine$' -count=1 -v
```

Set `STQR_KERNEL_TCG=1` when KVM is unavailable. The focused proof fixture uses
1 GiB guest RAM and actual function tracing: a cold lookup is a positive control;
32 warm directory observations must perform zero namespace lookups after both an
identical-content root replacement and a guest subscription reconnect. Optional
`STQR_KERNEL_OVERLAY_PROOF_CASE=replace` or `reconnect` isolates either case.
The immutable decoded overlay state is reusable only for the same root bytes,
runtime, subscription ID and cursor. It never promotes old bytes using a newer
unobserved proof or mutates an existing shared state's observation in place.

The plain filesystem binding regression uses `STQR_KERNEL_PLAIN_BIND=1` with
the same command. It mounts an additional disposable filesystem twice, checks
that local and independent-mount sibling edits preserve a file bind mount, and
checks that replacement, removal and recreation still invalidate cached names.
It also mounts tmpfs through a merged-/usr alias and stacks nested tmpfs mounts
on a `/sys/fs/cgroup`-shaped namespace. Local and independent-mount edits at
each ancestor must preserve the reached mount, its device identity and contents;
unmounting must reveal the original covered STQR directory contents.
The existing complete-suite transaction recovery fixture remains unchanged.

Set `STQR_KERNEL_ENCRYPTED=1` for the encrypted bucket interoperability test.
A non-admin test account mounts a disposable encrypted filesystem, writes a
file and overwrites bytes across a 4096-byte encryption boundary. After a
remount the guest checks the edit and the host Go client verifies every byte.
The kernel needs HMAC-SHA256, AES-GCM and Curve25519 available in the guest.

### QEMU CI modes

The KSTQR guest workflow runs seven isolated modes on Ubuntu 24.04 for
driver, C client and fixture changes. It can also be started manually.
The guest kernel and headers must match. Only the guest loads modules.
Install QEMU x86, static BusyBox, cpio, squashfs-tools, Go, static SQLite development files and the kernel
build toolchain. Supply uncompressed module dependencies in load order
as a colon-separated list. Omit the list for built-in dependencies.

```sh
export STQR_KERNEL_IMAGE=/path/to/vmlinuz
export STQR_KERNEL_HEADERS=/path/to/kernel/headers
export STQR_KERNEL_PRELOAD_MODULE=/path/to/libcurve25519-generic.ko:/path/to/curve25519-x86_64.ko
export TMPDIR="$PWD/.check/tmp"
mkdir -p "$TMPDIR"
for mode in OVERLAY DIRECTORY_CACHE PLAIN_BIND LOOP READ_WINDOW EDIT_RETRY ENCRYPTED
do
    tools/ci/kstqr-vm.sh "$mode" || exit 1
done
```

The wrapper uses TCG when KVM is unavailable. A missing test, skip, missing
guest pass marker or failed command fails the job. Raw serial and test
logs stay in the private runner directory. Only the filtered marker log
is uploaded. Locally the files are under TMPDIR when RUNNER_TEMP is unset.
