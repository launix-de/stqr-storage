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
Raw transfers acquire the existing generic object lease, so competing clients
must disconnect first. The server continues to treat all format data as opaque.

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
