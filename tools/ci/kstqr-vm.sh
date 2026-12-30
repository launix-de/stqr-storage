#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set -euo pipefail
mode=${1:?provide a focused VM mode}
case "$mode" in
  OVERLAY|DIRECTORY_CACHE|INOTIFY|PLAIN_BIND|LOOP|READ_WINDOW|UDP_GET|EDIT_RETRY|ENCRYPTED|OUTAGE) ;;
  *) echo "Unsupported VM mode $mode" >&2; exit 2 ;;
esac
: "${STQR_KERNEL_IMAGE:?set a readable guest kernel image}"
: "${STQR_KERNEL_HEADERS:?set matching kernel headers}"
test -r "$STQR_KERNEL_IMAGE"
test -f "$STQR_KERNEL_HEADERS/Makefile"
for tool in cc make busybox cpio qemu-system-x86_64 go; do command -v "$tool" >/dev/null; done
if [[ $mode == LOOP ]]; then command -v mksquashfs >/dev/null; fi
if [[ ! -w /dev/kvm ]]; then export STQR_KERNEL_TCG=1; fi
export STQR_TEST_KERNEL=1 "STQR_KERNEL_$mode=1"
logs=${RUNNER_TEMP:-${TMPDIR:?provide a private test directory}}
export STQR_KERNEL_LOG="$logs/$mode.serial"
umask 077
# Only stable fixture markers and kernel fault categories leave the runner.
# The complete guest console and test output can include ephemeral credentials.
summarize() {
  if [[ -f $STQR_KERNEL_LOG ]]; then
    grep -aoE 'KSTQR_[A-Z0-9_]+|Kernel panic|BUG:|WARNING:|Oops:|KASAN:|Call Trace:' "$STQR_KERNEL_LOG" > "$logs/$mode.log" || true
    # Before module load there is no guest connection or user input. Keep
    # boot warning text to distinguish CPU/firmware messages from driver faults.
    awk '/kstqr: loading/{exit} /^\[ *[0-9.]+\].*WARNING:/ {print substr($0,1,200)}' "$STQR_KERNEL_LOG" >> "$logs/$mode.log"
    cat "$logs/$mode.log"
  fi
}
trap summarize EXIT
go test -timeout 10m -count=1 -v ./server -run '^TestKSTQRVirtualMachine$' >"$logs/$mode.test" 2>&1 || {
  grep -E '^--- FAIL:|^# |^.*\.go:[0-9]+:[0-9]+:' "$logs/$mode.test" >&2 || true
  exit 1
}
grep -q '^--- PASS: TestKSTQRVirtualMachine ' "$logs/$mode.test"
grep -aq 'KSTQR_VM_PASS' "$STQR_KERNEL_LOG"
