# Filesystem and blockdevice client

Writable mounts initialize a missing native root automatically; existing or
malformed content is never reset. Readonly mounts and exports never initialize.
A filesystem bucket is format-pinned on first use. If its root is absent, writable
initialization creates only the missing root with create-if-absent CAS and keeps
existing objects; fsck can subsequently reclaim dangling metadata from a damaged
filesystem. No bucket inventory is required to initialize the root.
`--init` has been removed. Examples use a one-line password file rather than
putting a password in the process arguments.

```sh
stqr-fuse --uri http://localhost:7419 --username alice --password-file /run/stqr-password --bucket alice-files /mnt/files
stqr-fuse --uri http://localhost:7419 --username alice --password-file /run/stqr-password --bucket alice-files --export-tar backup.tar
stqr-fuse --uri http://localhost:7419 --username alice --password-file /run/stqr-password --bucket alice-files --import-tar backup.tar --sync
stqr-fuse --uri http://localhost:7419 --username alice --password-file /run/stqr-password --bucket alice-disks --device root --export-raw disk.img
stqr-fuse --uri http://localhost:7419 --username alice --password-file /run/stqr-password --bucket alice-disks --device restored --import-raw disk.img --sync
```

Archive actions do not take a mountpoint. `-` means stdin/stdout. A password and
input archive cannot both use stdin. Raw import infers a regular input file's
size; streams require `--raw-size BYTES`. A missing named device is created;
an existing device keeps its identity and must have exactly the input size.
Raw transfers use ordinary object operations. Stop or coordinate competing
writers before a raw import or export. The server treats all format data as opaque.

Tar extraction is incremental by default: equal type/size/mtime skips payload
writes and newer same-type destination files are retained. This is a metadata
quick check, not a content checksum. Use `--incremental=false` to overwrite file
contents regardless of timestamps. File inode IDs remain stable for compatible
updates. Names absent from the archive are kept. Replacing a nonempty directory
is refused rather than deleting its unarchived children. Parent symlinks are
never followed; hardlinks, symlink text, FIFO nodes, modes, numeric ownership,
nanosecond timestamps and supported xattrs are preserved. Unsupported node types
or POSIX ACL records return an error rather than being silently discarded.

An existing shared inode is separated before an update could change another
name's contents or metadata. Explicit tar hardlinks establish the archive's
desired sharing; an unchanged incremental hardlink group keeps its existing IDs.

Use a quiescent source or COW snapshot for a consistent tar export. Imports are
normal filesystem/block writes, not a whole-archive transaction: interrupted
imports may have partial progress. Ordinary operations and disconnects do not
request durability. `--sync` explicitly fences the successfully completed import
once, across the involved owner connections. A failed fence has an unknown
durable outcome and is reported without an automatic import retry.

## FUSE write buffering

Ordinary writes use mount-local byte-range staging by default. Adjacent writes
are combined into requests with at most 8 MiB of staged and in-flight payload
across the mount. Only bytes supplied by the writer are staged. Four bounded
background workers publish independent inodes, with a 10 ms batching window;
completion schedules further work immediately. A write to the same inode can
stage its next range while an earlier ACK remains outstanding. Publication is
ordered per inode, and failed snapshots retry before newer overlapping writes.
Backpressure applies at the payload bound or at 1024 deferred inode releases.

Reads entirely covered by local writes use those exact bytes directly. Other
reads, append and attribute changes publish the relevant buffered data first.
Unknown remote data is never substituted with zeros. Shutdown stops background
scheduling, drains pending data and requests the connection durability fence
with a live context before closing bucket connections. Getattr overlays pending EOF and timestamps without draining.

Writable handles deliberately retain `FOPEN_DIRECT_IO`. This lets Linux
invalidate cached readonly descriptors and readonly mappings after a local
write; a subsequent read uses fully covered local bytes or publishes before
fetching remote data.
The adapter does not enable FUSE's kernel `WRITEBACK_CACHE`, whose EOF/append and
remote mutation assumptions do not match independent STQR writers. Metadata
queries report the pending local size and timestamps without forcing a write
publication for every query.

Publication and durability are separate:

- Ordinary write completion can mean data is in the bounded client buffer.
- FUSE `Flush` and native `Release` acknowledge local ownership without waiting
  for publication. `Release` transfers the inode token to the buffer until its
  bytes are accepted and the release succeeds. Background errors survive retries
  until a later flush, explicit sync or shutdown observes them.
- `fsync`, `fdatasync`, `O_SYNC` and `O_DSYNC` publish first and then request the
  existing filesystem durability fence.
- Append publishes pending ranges first, then chooses EOF in the remote atomic
  append transaction, preserving independent-mount append behavior.

Other clients see data after accepted publication. Failed publication retains
its exact bytes for retry; deferred close publication retains the open inode pin
rather than permitting orphan reclamation. A successful retry publishes the
bytes and retires the closed handle's pin; the ordinary explicit sync path
then confirms durability. Unsynced
buffered data has no client-process crash durability guarantee.

This batches the filesystem's transaction overhead. It does not change the
on-disk format or replace the shared core's segment-index update algorithm.

Focused validation:

```sh
go test ./client ./cmd/stqr-fuse -count=1
go test -race ./client -run '^(TestFileWriteBuffer|TestFilesystemFUSE)' -count=1
STQR_TEST_FUSE=1 go test ./client -run '^(TestFilesystemKernelMount|TestFilesystemPOSIXKernelMount|TestFilesystemFUSEBufferedKernelReads)$' -count=1 -v
```

The last command mounts only fresh temporary test filesystems. It covers cached
readonly descriptors and readonly mmap read-after-write beside a staged writer,
ordinary close publication, and existing POSIX operations.

## Flat log files

```sh
stqr-fuse --format=fs-log --uri=http://node:7419 --username=logger --password-file=/run/stqr-password --bucket=logs /mnt/logs
```

`fs-log` maps each filename directly to one bucket object. Names contain at most
32 bytes; there are no subdirectories or hidden filesystem metadata objects.
Use `--readonly-bucket=logs` instead of `--bucket=logs` for an explicitly readonly
mount. The default format remains `fs`.

An append-only bucket permits listing, metadata and opening files, including
`O_RDWR`. Payload reads and interior writes are denied. `O_APPEND` uses atomic
object APPEND; positioned writes by append-only users compare the expected EOF
inside that operation. Creating an empty file also uses APPEND. Opening with
`O_TRUNC` succeeds for an append-only user only while the file remains empty.
Ordinary writes and close do not sync; `fsync`, `fdatasync` and `O_SYNC` do.

Modes, owners and timestamps are synthesized for the mount rather than stored.
Directory creation, rename, links and persistent attribute changes are not
supported. Tar/fsck operations and overlays use the normal `fs` format.

Reproduce the slow-backend comparison (32 writes, 1 ms artificial ACK delay):

```sh
go test ./client -run '^$' -bench BenchmarkFilesystemFUSESlowACK -benchtime=5x
STQR_TEST_FUSE=1 go test -race ./client -run 'TestFilesystemKernelMountCloseWhileACKHeld|TestFilesystemFUSEHeldACK|TestFileWriteBuffer'
```

The comparison includes the final publication drain in both cases; only explicit
sync requests add durability fences. Native Windows coverage is described in
`windows/README.md`.
