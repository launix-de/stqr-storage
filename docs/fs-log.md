# Flat append-log filesystem (`fs-log`)

`fs-log` mounts a bucket as one flat directory of files. Each file is exactly
one ordinary object, containing only the file bytes. There is no root object,
filename table, inode record or application header. The format is selected on
connection; an existing `fs` bucket cannot be mounted as `fs-log`.

A filename is 1–32 bytes (not characters), excluding NUL, slash, `.` and `..`.
The 256-bit object ID is the filename bytes followed by zero padding. Names
of exactly 32 bytes use the entire ID. This literal, reversible addressing is
an intentional exception to hashed IDs: it permits directory listing without
additional objects or headers. Renaming or cloning the bucket preserves IDs.
Files are not split, even when they grow beyond 1 MiB. Object size remains
subject to bucket quotas and available storage, rather than a format limit.

Bucket rights decide what is allowed. File ownership, modes and timestamps are
not persisted. A reader can list and read; a writer can edit file data. An
append-only account can list names and lengths, open files and append. It cannot
read payloads, overwrite existing bytes, delete files or truncate nonempty files.
`O_RDWR` opens are accepted for compatibility; individual reads still fail.
`O_TRUNC` succeeds for an append-only account only when the file is empty.
Directories, symlinks, hardlinks and rename are not supported.

`O_APPEND` writes use the atomic object APPEND operation. Positioned writes by
append-only accounts use APPEND with the expected length equal to the requested
offset: stale or interior writes fail rather than overwrite or silently relocate
bytes. Creating an empty file uses APPEND with an absence precondition. Checking
an empty file for `O_TRUNC` uses an empty APPEND with expected length zero, so a
concurrent append is never lost. Each logical mutation retains a request ID
across transport retries.

Opening or closing a file does not request durable storage. Explicit `fsync`
requests a connection/bucket sync; the filesystem does not add a sync to each
write. The server interprets only ordinary object operations and bucket grants.
STAT and paginated LIST permit READ or APPEND grants; payload GET still requires
READ. This metadata capability applies to all formats.

Unlike a general POSIX filesystem, a file descriptor addresses its stable
filename-derived object ID. Deleting and recreating that filename does not keep
a separate unlinked inode alive for old descriptors. Use a new filename when
rotating logs; rename and hardlink operations are intentionally unsupported.

FUSE example (credentials remain in a file):

```sh
stqr-fuse --format=fs-log --uri=http://localhost:7419 --username=logger \
  --password-file=/run/secrets/stqr --bucket=logs /mnt/logs
```

Use `--readonly-bucket=logs` instead of `--bucket=logs` to force a read-only
mount. Combining an upper and lower bucket is not supported by this format.
The ordinary `fs` format remains the default when `--format` is omitted.

Native Linux mount (the credentials file contains `username=…` and
`password=…`, with mode 0600):

```sh
mount.kstqr --format=fs-log --uri=http://localhost:7419 --bucket=logs \
  --credentials=/run/secrets/stqr-mount /mnt/logs
# Equivalent fstab/mount option:
mount -t kstqr http://localhost:7419 /mnt/logs \
  -o format=fs-log,bucket=logs,credentials=/run/secrets/stqr-mount
```

Use `--readonly` or `-o ro` for a native read-only mount. The format is visible
in the mount options. The dashboard's `fs-log` plugin lists files and lengths,
previews the last 64 KiB, creates or appends logs and permits deletion according
to the same bucket grants. Its separate synchronization button explicitly
requests durability; ordinary edits do not add a fence.
