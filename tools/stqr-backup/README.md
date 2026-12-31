# STQR pull backups

Run this Rust tool at the backup site. It uses two independent STQR accounts.
The production cluster never needs a credential for the archive. Build from
the repository root with Rust 1.89 or later, pkg-config and OpenSSL headers.

```sh
cargo build --release --locked --manifest-path tools/stqr-backup/Cargo.toml
install -Dm755 tools/stqr-backup/target/release/stqr-backup ~/.local/bin/stqr-backup
```

## Source setup

Use an ordinary account with a nonzero prefix quota, in the same placement
group as the source buckets. Give it READ on the buckets to protect. For
encrypted buckets select **Nur Chiffretext (Backup)** when adding the grant.
This sends an explicit empty packed key. Keep at least one usable recovery
credential separately. A raw grant cannot unlock the data.

Configure the source node in its STQR YAML. Apply priorities to all owners.
The optional priority classes affect admission of native object operations.
Lower classes yield for up to 25 ms when a higher class is active.
Unlisted users get default priority. This is cooperative scheduling.

```yaml
backup_readers: [reader]
client_priorities:
  interactive: realtime
  applications: default
  reader: background
```

The backup reader list permits exporting recipient names, public credentials,
permissions and wrapped keys for readable buckets. It grants no bucket access.
Use dedicated accounts per placement group. Temporary private COW clones
are charged to the source account. Reserve the reader-@pull- prefix for them.

Expose one source node through an externally managed SSH forward. For example
with a local daemon listening on port 8080 on the SSH host, run

```sh
ssh -N -o ExitOnForwardFailure=yes -L 127.0.0.1:18080:127.0.0.1:8080 storage-gateway
```

The SDK contacts only the configured endpoint. It opens owner WebSockets via
/api/bucket-tunnel on that endpoint. Cluster-internal traffic still uses the
cluster network. Use a protected network or authenticated tunnel for each
plain HTTP endpoint.

## Destination and schedule

Create a dedicated ordinary account with sufficient prefix quota on the
archive. Keep its credentials and the metadata bucket private. Use a single
writer and configuration per destination account. The process locks the
configuration file during each run and restore. This lock is local.

Copy [example.yaml](example.yaml), edit the endpoints and put passwords in
separate mode 0600 files relative to the YAML. Authentication proofs are
computed locally. The daemon needs only source and destination credentials.

```sh
stqr-backup --config backup.yaml
stqr-backup --config backup.yaml --install
stqr-backup --list
```

A plain invocation runs once. Installation writes a user service per canonical
config path, reloads systemd, enables the unit and restarts it with --daemon.
Keep the binary and YAML at stable paths. Listing shows the installed backup
unit files in the current user's systemd directory and their config paths.

Each run inventories readable grants. Regular expressions match the original
source name. An empty include list matches everything and exclusions win.
Each matching snapshot group keeps its own history. In the example rootfs
buckets have a current mirror only. User buckets get a six-hour history
except for caches. Changing or removing a group leaves any unmanaged copies
in place. A vanished source bucket never causes deletion of its mirror.

The destination username prefixes the mirrors, for example archive-prod.
Reserve archive-@metadata and the generated @GROUP-UNIXTIME suffixes.
STQR's 255-byte name limit applies to generated names too. Source renames
produce a new mirror. Reusing an old name with a different source ID fails.

## Data flow and recovery

A private source COW clone fixes one bucket boundary. The merge walks
ordered storage IDs on both sides in pages of 1000 entries. Each worker
copies a whole native object or deletes a missing key. Memory usage depends
on parallelism and the sizes of in-flight objects. Matching IDs and lengths
skip transfer only for generations strictly below the last successful cut.
After all workers finish, the tool calls sync once on the destination bucket
before marking the transfer complete. A read-only pass has no pending writes
to flush. Metadata writes rely on regular server checkpoints. A destination
crash before the next checkpoint can lose recent catalog changes, including
grant manifests and snapshot references.

The catalog stores a grant manifest for each retained COW snapshot. If it
marks a transfer incomplete, the working mirror remains unavailable for
restore until a successful full reconciliation.
Retained snapshots remain usable. This is per-bucket consistency. Coordinate
applications that require a common cut across multiple buckets.

Use a separate recovery server with an administrative credential. Supply
the optional recovery section when restoring. Use the original source name
and optionally the full destination snapshot name. For example

```sh
stqr-backup --config backup.yaml --restore prod --as recovered
stqr-backup --config backup.yaml --restore prod --snapshot archive-prod@hourly-1798675200 --as earlier --create-users
```

Restore creates a new bucket, copies the raw objects, syncs them and applies
the original grants. Existing account names must have matching public
credentials. The optional --create-users creates missing recipients as
disabled ordinary users from saved public credentials. Review and enable
them explicitly. Keep credentials from the selected backup epoch available.
An interrupted restore can leave a partially populated new bucket or partial
grant set. Inspect it before retrying with a fresh name. The mirror, its
snapshots and the metadata bucket must remain together. These snapshots
are deletable by the archive operator. They provide no WORM guarantee.

## Tests

```sh
cargo test --locked --manifest-path tools/stqr-backup/Cargo.toml
go test -tags rustintegration ./server -run '^TestRust(Protocol|PullBackup)$' -count=1
```

## End-to-end benchmark

Run from the repository root. Set `TMPDIR` to an absolute directory on the
device under test. The tests use disposable volumes on that filesystem.
The largest case needs space for three 2 GiB copies plus metadata. Each
case starts three separate single-node servers on loopback. The source
account has background priority. There is no SSH or replication in this test.

```sh
cargo build --release --locked --manifest-path tools/stqr-backup/Cargo.toml
mkdir -p tools/stqr-backup/target/bench-tmp
TMPDIR="$PWD/tools/stqr-backup/target/bench-tmp" go test -tags backupbench ./server \
  -run '^TestRustBackupThroughput$/^(512.*|50000.*)$' -count=3 -timeout=25m -v
# Optional large-object comparison. Choose a tmpfs with enough free space.
TMPDIR=/dev/shm go test -tags backupbench ./server \
  -run '^TestRustBackupThroughput$/^128.*$' -count=3 -timeout=25m -v
```

Each `MEASURE` line identifies object count, bytes per object and worker
count. Wall time covers a fresh release CLI process from start through exit.
It includes authentication, a per-bucket COW cut on backup, paged inventory,
transfer, destination sync and catalog updates. The first run also creates
the daily archive snapshot. Preparing and syncing the source fixture and
verifying restored data happen outside the timer. No caches are flushed.

Compare the median of three fresh fixtures per case. Use MiB/s for full
copies and restores, and elapsed time for idle and delta runs. Rates use
logical object bytes. The transfer counters count successful work after all
workers have joined. They exclude transport framing, retries and metadata.
The test requires zero copies on the unchanged pass and five copies on the
same-length overwrite pass. It restores to a third server and checks the
five changed objects and five unchanged neighbours against the source.
