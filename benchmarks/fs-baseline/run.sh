#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/../.."
src=benchmarks/fs-baseline
if (( $# > 1 )) || [[ $# == 1 && $1 != --metadata ]]; then
    echo "Usage: $0 [--metadata]" >&2
    exit 2
fi
work=$(mktemp -d "${TMPDIR:-$PWD/$src}/fs-baseline.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
root=$work/root
mkdir -p "$root"/{dev,proc,sys,bin,run,tmp,etc,ext4,nfs,fuse,kstqr,var/lib/nfs,modules}
export CGO_ENABLED=0
make -C kernel/kstqr -j4 >&2
cp kernel/kstqr/kstqr.ko "$root"
cc -static -O2 kernel/kstqr/mount.c -o "$root/mount.kstqr"
go build -buildvcs=false -o "$root/stqr-fuse" ./cmd/stqr-fuse
go test -buildvcs=false -tags fsbaseline -c -o "$root/node" ./server
go build -buildvcs=false -o "$root/bench" ./$src
cp "$src/init" "$root/init"
cp /etc/{protocols,services,netconfig} "$root/etc/"
cp "$(command -v busybox)" "$root/bin"
ln -s busybox "$root/bin/sh"
for exe in /usr/bin/fusermount3 "${NFS_ROOT:-}"/usr/sbin/{rpc.mountd,exportfs,mount.nfs}; do
    cp "$exe" "$root/bin/"
    ldd "$exe" | awk '/=> \// {print $3} /^\s*\// {print $1}' | xargs -r cp -L --parents -t "$root"
done
for module in nfsd nfsv4 $(modinfo -F depends "$root/kstqr.ko" | tr , " "); do
    modprobe --show-depends "$module"
done | awk '$1=="insmod" && !seen[$2]++ {print $2}' | while read -r path; do
    name=$(basename "$path" .zst)
    zstd -dc "$path" > "$root/modules/$name"
    echo "insmod /modules/$name" >> "$root/load"
done
(cd "$root" && find . -print0 | cpio --quiet --null -o -H newc --owner=0:0) > "$work/initrd"
truncate -s 1G "$work/disk"
mkfs.ext4 -q -E lazy_itable_init=0,lazy_journal_init=0 "$work/disk"
timeout 600 qemu-system-x86_64 -machine q35 -accel "${ACCEL:-kvm}" -m 1536 -smp 2 \
    -display none -serial stdio -monitor none -no-reboot -nic none \
    -kernel "${STQR_KERNEL_IMAGE:-/boot/vmlinuz-$(uname -r)}" -initrd "$work/initrd" \
    -append "console=ttyS0 panic=1 rdinit=/init quiet -- $*" \
    -drive "file=$work/disk,format=raw,if=virtio,cache=none" | tr -d '\r' | tee "$work/log" >&2
grep -qx BASELINE_PASS "$work/log"
sed -n 's/^RESULT //p' "$work/log" > "$work/results.jsonl"
python3 "$src/report.py" "$@" < "$work/results.jsonl" >&2
cat "$work/results.jsonl"
