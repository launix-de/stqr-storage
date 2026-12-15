# Local validation, 2026-11-23

All services and storage used disposable fixtures. No production bucket, host
PAM stack, host kernel mount or LAN DHCP configuration was changed.

- Go race tests: SDK, clear/clone replay, maintenance, accepted-write barriers,
  filesystem checks and the new networkboot integration fixtures passed.
- `qemu-io` wrote, flushed and verified a real STQR-backed NBD disk. A cloned
  bucket read back the same sectors. The exclusive path was checked to actually
  negotiate accepted writes, with durable barriers at flush/FUA.
- Actual libguestfs appliance negotiation against the same NBD endpoint passed.
  Its host appliance used a readable Linux 7.0.0-38 kernel copy via
  `SUPERMIN_KERNEL`, with matching `SUPERMIN_MODULES`; default `/boot` permissions
  otherwise prevented appliance generation for the unprivileged build user.
- Publish/fetch checksummed artifacts round-tripped, including an artifact over
  1 MiB. The bundle-aware collector retained the current artifacts and disk.
- Per-MAC session allocation exposed only a loopback-scoped test TCP endpoint;
  QEMU read/write/flush passed, and disconnect cleared/deleted its private bucket.
- The real gateway started in an isolated user namespace, with DHCP disabled and
  loopback HTTP/NFS endpoints. Publishing a second manifest and sending SIGHUP
  updated the next boot script. Both old and new versioned kernel URLs continued
  returning the correct bytes.
- A separate QEMU VM booted Linux 7.0.0-38 from the userspace NFS server, mounted
  its SquashFS lower and switched root with a private upper. Both tmpfs and
  kernel-NBD/ext4 upper paths passed; the latter used the new static connector
  against a standard QEMU NBD server, complementing the STQR/QEMU protocol test.
- PAM compiled with `-Wall -Wextra -Werror`. A real libpam conversation/module
  harness exercised password success/failure, open/close callbacks and rejection
  of option-like usernames, using a test-only helper. No host PAM rule was added.
- dnsmasq accepted the generated proxy configuration in `--test` mode. Python
  workflow/help tests, shell syntax checks, `go vet`, builds and staged `make
  install DESTDIR=...` passed.

Not exercised: a full interactive Ubuntu installer run, physical firmware PXE /
UEFI / Secure Boot interoperability, or a real desktop login with a kernel home
mount. The current distribution adapter is Ubuntu/Debian initramfs-tools;
exclusive block writers and bucket clear/clone still require single-node
membership. These are explicit acceptance boundaries, not passing test claims.

## Named striped devices, 2026-11-24

The NBD adapter now lives in `qemu-plugin-nbd/`. The new format was tested with
disposable server/volume fixtures:

- A sparse 32-GiB device initially contains exactly one metadata object. Two
  named devices remain independent; duplicate creation and duplicate writers
  are rejected. Export LIST and unknown-export negotiation passed.
- Small writes call PutRange directly without full-stripe reads or writes.
  Boundary splits, sparse zero padding, full-stripe Put, repeated uncached reads
  and bounds rejection passed under the race detector.
- The collector retains actual live stripes of a 1-PiB virtual device without
  constructing a stripe list, removes orphan/out-of-range objects, preserves
  opaque artifact roots and rejects the old filesystem-backed disk format.
- Real QEMU wrote/flushed/read the named `data` export across a stripe boundary
  while `disk.raw` stayed connected. NBD disconnect flushed/released the writer;
  cloned disk readback, publish/fetch/GC and gateway/session fixtures passed.
- Native block-lease ranged writes and Sync passed; a second bucket connection
  was excluded, and even an administrator could not write/delete through a
  readonly block lease. Existing filesystem-maintenance exclusion tests passed.
- Root SDK/server tests, focused race tests, standalone/static connector builds,
  networkboot race/Python/shell checks and CLI help passed. The PAM test was
  skipped in this run because development headers were not configured; PAM code
  was not changed.

This run did not repeat the interactive installer or guest kernel boot tests.
Cluster-wide exclusion, Trim and Resize remain unimplemented.

## Cluster maintenance, 2026-11-24

This supersedes the earlier single-node-only exclusion boundary. Disposable
production daemon fixtures now pass:

- Two-owner ranged read/write and Sync under one ALL-member lease, with normal
  clients excluded and readonly mutation denied on both nodes.
- Passive participant restart retaining its durable fence; the owning client
  reauthenticates its auxiliary socket and reads the preserved HDD data.
- Abrupt original-socket loss followed by ALL orphan release, with no SDK
  reconnect of the old owner. Retired prepares cannot resurrect a lease, and
  delayed release cannot clear the next lease.
- Clear/clone through either node, with globally committed receipts protecting
  later writes against clear replay. A production one-node daemon also retains
  those receipts across restart.
- Real QEMU across a two-node deployment: named disk creation, stripe-boundary
  write, flush/readback, publish/GC/fetch, clone, clear and delete.
- The existing single-node QEMU/gateway/session fixture still passes. CLI
  operational failures exit without Python tracebacks. Full Go tests and focused
  race tests passed; Python, shell checks and helper builds passed.

An interactive Ubuntu installer and physical PXE firmware remain outside this
fixture. The scripts do not hide those untested end-to-end steps.

## 2026-11-24: installed Ubuntu 26.04.1 image

A user-installed Ubuntu 26.04.1 image (Linux 7.0.0-44-generic) was inspected and
published on the two-node deployment. The 12,254,074,880-byte root archive and
other artifacts round-tripped with full SHA-256 verification using bounded
64-MiB ranged transfers. Failed export/upload staging is retained for retry.

Real QEMU iPXE boot was exercised over private DHCP/NAT, with HTTP kernel/initrd
loading and a userspace NFS/SquashFS lower. Both a RAM upper and a temporary
STQR/NBD upper booted the actual installed root, verified its package database
and GNOME binary, and wrote/read a file through the overlay. A further boot
started systemd to the multi-user target and powered off without NBD I/O errors.
All temporary STQR upper buckets from these tests were deleted after disconnect.

Ubuntu's update-initramfs shim uses Dracut, so it does not execute our
initramfs-tools hook. The builder now explicitly creates a separate network
initrd with mkinitramfs and verifies that it contains scripts/stqr. The ordinary
VM initrd remains separate. Root-storage NBD uses generic netlink, allowing the
connector to exit after the kernel confirms capacity. This avoids legacy ioctl
handlers being interrupted by systemd's global SIGSTOP/SIGCONT shutdown pass.
Readonly lower/NFS mounts can remain busy until kernel poweroff; no shutdown
journal abort or NBD write error occurred in the final test.

The boot tests did not exercise graphical desktop login, PAM home mounts,
physical LAN Proxy-DHCP/TFTP, Secure Boot or UEFI firmware. The template does not
automatically install/enable STQR PAM homes or provision Unix accounts.

## Native STOR/STOM kernel root, 2026-11-24

The current gateway boots one native kstqr overlay mount. It imports an immutable STFS release
bucket and provisions a temporary STOR/STOM upper using the same format as
Go/FUSE. The root's TCP credentials are claimed once; no userspace filesystem
process remains after the mount helper exits.

Disposable QEMU kernel fixtures pass with the race detector. They cover a
Go-created upper read and modified by the kernel, kernel-created upper
initialization, matching/mismatched persisted whitelists, inherited hardlink
reads, range copy-up and mmap/msync, metadata and xattrs, deletion markers,
rename, symlinks, remount, and changes from external Go lower/upper clients.
Go reads the resulting upper and validates it with the overlay fsck. The boot
claim/control socket remains open until the kernel superblock is released.
The ordinary standalone kstqr filesystem fixture also passes.

The C client's range-owner redirects have a separate two-daemon integration
fixture, including accepted writes and Sync across owners. Tar import tests
check bounded concurrent publication, sparse content, hardlinks, metadata,
xattrs, invalid paths and failed stream verification before root publication.
Gateway/PAM Python tests and the networkboot Go tests pass. Physical PXE,
Secure Boot and a graphical STQR/PAM login remain deployment acceptance tests.

## PAM home across local Ubuntu and PXE

Use two disposable Ubuntu guests and a dedicated STQR test account named
`pamfixture` with quota for its own home, no local namesake and no existing
`probe` file. Point both home configurations at the same test server. Install
the Debian package on the disk guest and publish the matching login payload
and module for the PXE guest. Keep the PXE root credentials separate.

Build with libpam0g-dev and copy the executable to /root in each guest.

```sh
cc -std=c11 -Wall -Wextra -Werror networkboot/tests/pam_guest.c -lpam -o pam-guest
```

As root in each test guest, use Bash to exercise the installed PAM stacks.
Start with `local write`, then repeat with `local read` after a kernel upgrade
and with `pxe read` on a fresh COW boot.

```bash
printf '%s\n' '@include common-auth' '@include common-account' '@include common-session' >/etc/pam.d/stqr-fixture
read -rs -p 'Fixture password: ' secret
printf '%s\n' "$secret" | /root/pam-guest local write
unset secret
```

Expect `PAM_GUEST_OK`. Each run checks rejection of an incorrect password,
two concurrent sessions, file access as the authenticated UID after one
session closes, and the final close. Local homes unmount on last close.
PXE homes remain mounted for the lifetime of the guest.

## Firefox Snap after GDM login

Use an isolated PXE test service and a fresh disposable root per run. Prepare
two disposable PAM accounts with fresh home buckets, one plain and one encrypted.
Verify encryption and record both bucket IDs during provisioning. The driver
exposes the bucket ID, not encryption state. Use an Ubuntu fixture containing
Firefox Snap with geckodriver, Python 3 and a test user with journal read access.
Stage firefox_guest.py in the fixture under /opt/stqr-tests before boot.

Boot with ./networkboot/test-boot against that service. Log in through GDM
and run the matching command in a graphical terminal as the test user.
Replace each variable with its provisioned 32-character lowercase hex ID.
Shut down the guest and repeat with a fresh boot for the second account.

    python3 /opt/stqr-tests/firefox_guest.py plain "$PLAIN_HOME_ID"
    python3 /opt/stqr-tests/firefox_guest.py encrypted "$ENCRYPTED_HOME_ID"

Keep both JSON reports. Each launch has a 120-second default deadline.
Times measure WebDriver readiness through screenshot capture. Cold refers
to a new profile, warm to reopening it after a WebDriver quit and process exit.
The probe uses a loopback page and deletes its own temporary profile. A null
journal result means incomplete diagnostics and fails the run. Preserve the
guest serial log as well in case a panic prevents JSON output. Discard both
accounts and test buckets after the runs.

## APT upgrade on a temporary PXE root

Use an isolated STQR test service and a published Ubuntu image with a clean
dpkg database, systemd, Python 3, findmnt, apt and dpkg. The host needs the
normal networkboot prerequisites plus dpkg-dev, cpio and initramfs-tools-core.
Allow space for a private copy and unpacking of the initramfs in the work
directory. From the repository root run

```sh
make networkboot
python3 -m unittest networkboot/tests/test_apt_cow.py
python3 networkboot/tests/apt_cow.py ubuntu --config networkboot/admin.json
```

The runner uses the named-image test-boot gateway twice, each time with a
fresh MAC and a temporary writable bucket clone. It checks the release digest
between boots. The test service and the local package index travel in a
private initramfs extension and run from guest RAM. No package is installed
on the host. APT uses only the generated file repository for installation.

The first guest checks a clean package database, installs version 1.0, upgrades
to 2.0 and compares each revision to its own SHA-256 manifest. The test checks
the old payload disappeared, the relative symlink resolves, and restarting
the systemd unit produced the current revision. The second guest checks
package absence, the original clean database and absence of payload, unit and
runtime marker. Expect both STQR_APT upgrade PASS and STQR_APT sibling PASS.

On failure keep only the phase, step, expected result and observed status.
Never publish raw serial output. Both boots use normal gateway teardown.
Private files are removed unless pending session records require recovery.
