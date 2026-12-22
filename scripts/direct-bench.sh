#!/bin/bash
# Run from a Linux x86-64 host with matching headers, readable kernel,
# static BusyBox, QEMU/KVM, Go, Python 3.10+, kmod, cpio and e2fsprogs. Example full matrix:
# for mib in 10240 102400; do
#   for op in fdatasync fsync; do scripts/direct-bench.sh "$mib" "$op" || exit; done
# done
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ $# != 2 || ! $1 =~ ^[1-9][0-9]{0,5}$ || $1 -gt 102400 || ! $2 =~ ^(fsync|fdatasync)$ ]]; then
    echo "Usage: $0 MiB(1..102400) fsync|fdatasync" >&2
    exit 2
fi
image=${STQR_KERNEL_IMAGE:-/boot/vmlinuz-$(uname -r)}
[[ -r $image ]] || { echo "Set STQR_KERNEL_IMAGE to a readable kernel matching uname -r" >&2; exit 1; }
work=$(mktemp -d "${TMPDIR:-$PWD}/direct-bench.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
export TMPDIR=$work
volume=$(( $1 * 3 / 2 + 512 ))
disk=$(( volume + volume / 8 + 512 ))
available=$(df -Pm "$work" | awk 'END {print $4}')
(( available > disk + 16384 )) || { echo "Insufficient space for ${disk} MiB disk with 16 GiB reserve" >&2; exit 1; }

root=$work/root
mkdir -p "$root"/{dev,proc,sys,bin,run,tmp,ext4,kstqr,modules} "$work/kernel"
ln -s "$PWD/client" "$work/client"
cp -R kernel/kstqr "$work/kernel/"
make -C "$work/kernel/kstqr" clean >&2
make -C "$work/kernel/kstqr" -j4 >&2
cp "$work/kernel/kstqr/kstqr.ko" "$root/"
cc -static -O2 kernel/kstqr/mount.c -o "$root/mount.kstqr"
cc -static -std=c11 -O2 -Wall -Wextra -Werror kernel/kstqr/tests/direct_bench.c -o "$root/bench"

# Add a guest-only server fixture through a Go build overlay. Request metrics
# over FIFOs so that collecting counters generates no loopback traffic.
fixture=$PWD/server/direct_bench_linux_test.go
cat > "$work/node.go" <<'GO'
package server

import (
	"fmt"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"

	"github.com/launix-de/stqr-storage/volume"
)

func TestDirectBenchNode(t *testing.T) {
	mib, err := strconv.ParseInt(os.Getenv("DIRECT_VOLUME_MIB"), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	s := storageTestServer(t)
	addTestVolume(t, s, "direct", "hdd", mib<<20)
	b, _ := createProtocolBucket(t, s, "kstqr")
	node := httptest.NewServer(s.Handler())
	defer node.Close()
	reply := func(line string) {
		if err := os.WriteFile("/run/reply", []byte(line+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	reply(node.URL + " " + b.ID().String() + " " + s.cfg.Auth.BootstrapAdmin.Username)
	for {
		cmd, err := os.ReadFile("/run/command")
		if err != nil {
			t.Fatal(err)
		}
		if string(cmd) == "stop\n" {
			return
		}
		var stores []*volume.Volume
		s.mu.RLock()
		for _, v := range s.volumes {
			stores = append(stores, v.store)
		}
		s.mu.RUnlock()
		var total volume.IOStats
		for _, v := range stores {
			io := v.IOStats()
			total.SyncOps += io.SyncOps
			total.WriteBytes += io.WriteBytes
			total.Errors += io.Errors
		}
		reply(fmt.Sprintf("volume_write_bytes=%d sync_ops=%d errors=%d",
			total.WriteBytes, total.SyncOps, total.Errors))
	}
}
GO
python3 -c 'import json,sys; print(json.dumps({"Replace":{sys.argv[1]:sys.argv[2]}}))' \
    "$fixture" "$work/node.go" > "$work/overlay.json"
CGO_ENABLED=0 go test -buildvcs=false -overlay "$work/overlay.json" -c -o "$root/node" ./server
cp "$(command -v busybox)" "$root/bin"
ln -s busybox "$root/bin/sh"
touch "$root/load"
for module in virtio_pci virtio_blk ext4 $(modinfo -F depends "$root/kstqr.ko" | tr , " "); do
    modprobe --show-depends "$module"
done | awk '$1=="insmod" && !seen[$2]++ {print $2}' | while read -r path; do
    name=$(basename "${path%%.ko*}").ko
    case $path in
        *.zst) zstd -dc "$path" ;;
        *.xz) xz -dc "$path" ;;
        *.gz) gzip -dc "$path" ;;
        *.ko) cat "$path" ;;
        *) exit 1 ;;
    esac > "$root/modules/$name"
    echo "insmod /modules/$name" >> "$root/load"
done

cat > "$root/init" <<'GUEST'
#!/bin/sh
set -eu
export PATH=/bin
/bin/busybox --install -s /bin
trap 'echo DIRECT_FAIL; poweroff -f' EXIT
mount -t proc proc /proc
mount -t sysfs sys /sys
mount -t devtmpfs dev /dev
ip link set lo up
. /load
mount -t ext4 /dev/vda /ext4
insmod /kstqr.ko
mkfifo /run/reply /run/command
TMPDIR=/ext4 DIRECT_VOLUME_MIB=$3 /node -test.run '^TestDirectBenchNode$' &
node=$!
timeout 120 cat /run/reply > /run/endpoint
read -r uri bucket user < /run/endpoint
umask 077
printf 'username=%s\npassword=test-bootstrap-password\n' "$user" > /run/credentials
mount_client() {
    /mount.kstqr --uri "$uri" --bucket "$bucket" --credentials /run/credentials /kstqr
}
# Absolute counters. Loopback TX counts both directions once, including TCP/IP.
# Guest disk writes include ext4 metadata and journal, in 512-byte sectors.
snapshot() {
    echo stats > /run/command
    read -r counters < /run/reply
    echo "DIRECT_COUNTERS phase=$1 $counters lo_tx_bytes=$(cat /sys/class/net/lo/statistics/tx_bytes) vda_sectors_written=$(awk '{print $7}' /sys/block/vda/stat)"
    grep 'stqr: ' /proc/self/mountstats
}
mount_client
sync
snapshot before
/bench "$1" "$2"
snapshot closed
sleep 10
snapshot idle_10s
umount /kstqr
mount_client
/bench "$1" verify
umount /kstqr
echo stop > /run/command
wait "$node"
umount /ext4
echo DIRECT_PASS
trap - EXIT
poweroff -f
GUEST
chmod +x "$root/init"
(cd "$root" && find . -print0 | cpio --quiet --null -o -H newc --owner=0:0) > "$work/initrd"
truncate -s "${disk}M" "$work/disk"
mkfs.ext4 -q -m 0 -E lazy_itable_init=0,lazy_journal_init=0 "$work/disk"
timeout 7200 qemu-system-x86_64 -machine q35 -accel kvm -cpu host -m 4096 -smp 4 \
    -display none -serial stdio -monitor none -no-reboot -nic none \
    -kernel "$image" -initrd "$work/initrd" \
    -append "console=ttyS0 panic=1 oops=panic panic_on_warn=1 rdinit=/init quiet -- $1 $2 $volume" \
    -drive "file=$work/disk,format=raw,if=virtio,cache=none" | stdbuf -oL tr -d '\r' | tee "$work/log"
grep -qx DIRECT_PASS "$work/log"
# Fail closed on missing counters. The idle delta excludes read verification.
python3 - "$work/log" <<'PYTHON'
import re
import sys

lines = open(sys.argv[1]).read().splitlines()
def counters(tag):
    return [dict((k, int(v)) for k, v in re.findall(r"(\w+)=(\d+)", line))
            for line in lines if tag in line]

before, closed, idle = [dict(a, **b) for a, b in
                        zip(counters("DIRECT_COUNTERS "), counters("stqr: "), strict=True)]
for phase, a, b in (("write", before, closed), ("idle", closed, idle)):
    delta = {key: b[key] - a[key] for key in
             ("volume_write_bytes", "sync_ops", "errors", "lo_tx_bytes",
              "writeback_bytes", "writeback_errors", "writeback_batches", "write_retries")}
    delta["guest_disk_bytes"] = (b["vda_sectors_written"] - a["vda_sectors_written"]) * 512
    print("DIRECT_DELTA", phase, *(f"{k}={v}" for k, v in delta.items()))
    if delta["errors"] or delta["writeback_errors"] or min(delta.values()) < 0:
        sys.exit("invalid counters or I/O errors")
    if phase == "idle" and any(delta[k] for k in ("volume_write_bytes", "sync_ops", "writeback_bytes")):
        sys.exit("unexpected idle writeback")
PYTHON
