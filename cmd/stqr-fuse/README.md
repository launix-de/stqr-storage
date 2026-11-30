# FUSE write buffering

Ordinary writes use mount-local byte-range staging by default. Adjacent writes
are combined into requests of at most 1 MiB, with at most 1 MiB of pending payload
across the mount. Only bytes supplied by the writer are staged: the client does
not cache a complete remote page and later overwrite unrelated remote changes.
Nonadjacent writes, capacity pressure, reads, append, attribute changes and close
publish the relevant buffered data. An idle open writer can keep its final range
pending until one of these publication boundaries. The executable also drains
pending data before closing its bucket connections at shutdown.

Writable handles deliberately retain `FOPEN_DIRECT_IO`. This lets Linux
invalidate cached readonly descriptors and readonly mappings after a local
write; a subsequent read publishes the pending range before fetching its data.
The adapter does not enable FUSE's kernel `WRITEBACK_CACHE`, whose EOF/append and
remote mutation assumptions do not match independent STQR writers. Metadata
queries report the pending local size and timestamps without forcing a write
publication for every query.

Publication and durability are separate:

- Ordinary write completion can mean data is in the bounded client buffer.
- FUSE `Flush` waits for accepted object publication and reports errors to
  `close`, without a disk checkpoint. Native `Release` is one-shot and cannot
  report a later error to the application; failed final cleanup transfers its
  bytes and inode protection to the mount for retry on publication/shutdown.
- `fsync`, `fdatasync`, `O_SYNC` and `O_DSYNC` publish first and then request the
  existing filesystem durability fence.
- Append publishes pending ranges first, then chooses EOF in the remote atomic
  append transaction, preserving independent-mount append behavior.

Other clients see data after accepted publication. Failed publication retains
its exact bytes for retry; failed close publication retains the open inode pin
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
