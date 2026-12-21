// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package server

import (
	"bytes"
	"context"
	"fmt"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

// The native module is loaded only in a disposable VM, never in the host.
// This complements the first-driver FUSE test with actual kernel syscalls and
// verifies that Go and native clients see exactly the same raw file objects.
func TestFSLogKernelVirtualMachine(t *testing.T) {
	if os.Getenv("STQR_TEST_KERNEL") != "1" {
		t.Skip("set STQR_TEST_KERNEL=1 and STQR_KERNEL_IMAGE for the isolated guest")
	}
	image := os.Getenv("STQR_KERNEL_IMAGE")
	if image == "" {
		t.Fatal("STQR_KERNEL_IMAGE is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	root, err := filepath.Abs("../kernel/kstqr")
	if err != nil {
		t.Fatal(err)
	}
	run := func(name string, args ...string) {
		t.Helper()
		out, err := exec.CommandContext(ctx, name, args...).CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %v\n%s", name, err, out)
		}
	}
	module := os.Getenv("STQR_KERNEL_MODULE")
	if module == "" {
		args := []string{"-C", root, "-j2"}
		if h := os.Getenv("STQR_KERNEL_HEADERS"); h != "" {
			args = append(args, "KDIR="+h)
		}
		run("make", args...)
		module = filepath.Join(root, "kstqr.ko")
	}
	s := storageTestServer(t)
	addTestVolume(t, s, "kernel-log", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, s, "kernel-log")
	user := bucketProtocolUser(t, s)
	d := b.Describe()
	d.Grants = []BucketGrant{{UserID: user.ID, Permissions: BucketAppend}}
	if _, err := s.buckets.Save(d, d.Revision); err != nil {
		t.Fatal(err)
	}
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	dir := t.TempDir()
	for _, name := range []string{"bin", "dev", "proc", "sys", "rw", "append", "tmp"} {
		if err := os.Mkdir(filepath.Join(dir, name), 0755); err != nil {
			t.Fatal(err)
		}
	}
	copyFile := func(src, dst string, mode os.FileMode) {
		t.Helper()
		data, err := os.ReadFile(src)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, dst), data, mode); err != nil {
			t.Fatal(err)
		}
	}
	busybox, err := exec.LookPath("busybox")
	if err != nil {
		t.Fatal(err)
	}
	copyFile(busybox, "bin/busybox", 0755)
	if err = os.Symlink("busybox", filepath.Join(dir, "bin/sh")); err != nil {
		t.Fatal(err)
	}
	copyFile(module, "kstqr.ko", 0600)
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(dir, "mount.kstqr"), filepath.Join(root, "mount.c"))
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(dir, "fslog-test"), filepath.Join(root, "tests/fslog.c"))
	admin := s.cfg.Auth.BootstrapAdmin
	for name, data := range map[string]string{"admin-credentials": "username=" + admin.Username + "\npassword=" + admin.Password + "\n", "append-credentials": "username=" + user.Name + "\npassword=bucket-test-password\n"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	address, _ := url.Parse(host.URL)
	guest := "http://10.0.2.2:" + address.Port()
	init := fmt.Sprintf(`#!/bin/sh
set -eu
export PATH=/bin
/bin/busybox --install -s /bin
trap 'echo KSTQR_FSLOG_VM_FAIL; poweroff -f' EXIT
mount -t proc proc /proc
mount -t sysfs sys /sys
mount -t devtmpfs dev /dev
echo 30 > /proc/sys/kernel/hung_task_timeout_secs
ip link set lo up
ip link set eth0 up
ip addr add 10.0.2.15/24 dev eth0
ip route add default via 10.0.2.2
insmod /kstqr.ko
/mount.kstqr --uri %[1]s --bucket %[2]s --format fs-log --credentials /admin-credentials /rw
/mount.kstqr %[1]s /append -o format=fs-log,bucket=%[2]s,credentials=/append-credentials
/fslog-test /rw /append
umount /append
umount /rw
rmmod kstqr
if dmesg | grep -E 'BUG:|WARNING:|Oops:|KASAN:'; then exit 1; fi
echo KSTQR_FSLOG_VM_PASS
trap - EXIT
poweroff -f
`, guest, b.ID().String())
	if err = os.WriteFile(filepath.Join(dir, "init"), []byte(init), 0755); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(t.TempDir(), "initrd.cpio")
	out, err := os.Create(archive)
	if err != nil {
		t.Fatal(err)
	}
	pack := exec.CommandContext(ctx, "sh", "-c", "find . -print0 | cpio --null -o -H newc --owner=0:0")
	pack.Dir = dir
	pack.Stdout = out
	var packErrors bytes.Buffer
	pack.Stderr = &packErrors
	if err = pack.Run(); err != nil {
		out.Close()
		t.Fatalf("cpio: %v %s", err, packErrors.String())
	}
	if err = out.Close(); err != nil {
		t.Fatal(err)
	}
	args := []string{"-machine", "q35", "-m", "512M", "-smp", "2", "-display", "none", "-serial", "stdio", "-monitor", "none", "-no-reboot", "-kernel", image, "-initrd", archive, "-append", "console=ttyS0 panic=1 oops=panic panic_on_warn=1 rdinit=/init loglevel=6", "-nic", "user,model=virtio-net-pci"}
	if os.Getenv("STQR_KERNEL_TCG") != "1" {
		args = append(args, "-enable-kvm", "-cpu", "host")
	}
	output, err := exec.CommandContext(ctx, "qemu-system-x86_64", args...).CombinedOutput()
	if log := os.Getenv("STQR_KERNEL_LOG"); log != "" {
		if writeErr := os.WriteFile(log, output, 0600); writeErr != nil {
			t.Fatal(writeErr)
		}
	}
	if err != nil || !bytes.Contains(output, []byte("KSTQR_FSLOG_PASS")) || !bytes.Contains(output, []byte("KSTQR_FSLOG_VM_PASS")) || bytes.Contains(output, []byte("KSTQR_FSLOG_VM_FAIL")) {
		t.Fatalf("kernel fs-log VM: %v\n%s", err, output)
	}
	c, err := client.Dial(ctx, host.URL, admin.Username, admin.Password, client.BucketID(b.ID()), client.FSLogFormat)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	records, next, err := c.ScanObjects(ctx, nil, 1000)
	if err != nil || next != nil || len(records) != 3 {
		t.Fatalf("inventory %v %v %v", records, next, err)
	}
	expected := map[string]string{"native.log": "fXrend", "empty.log": "ab", "12345678901234567890123456789012": ""}
	for _, record := range records {
		name, err := client.FSLogFilename(record.ID)
		want, exists := expected[name]
		if err != nil || !exists {
			t.Fatalf("native driver created unexpected object %s (%q): %v", record.ID, name, err)
		}
		data, _, err := c.Get(ctx, record.ID)
		if err != nil {
			t.Fatalf("Go read of native file %q: %v", name, err)
		}
		if name == "native.log" {
			if len(data) != 14 || !bytes.HasPrefix(data, []byte(want)) {
				t.Fatalf("lost native append: %q", data)
			}
			for digit := byte('0'); digit <= '7'; digit++ {
				if bytes.Count(data[6:], []byte{digit}) != 1 {
					t.Fatalf("lost/duplicate native append %q: %q", digit, data)
				}
			}
		} else if string(data) != want {
			t.Fatalf("Go read of native file %q: %q, want %q", name, data, want)
		}
		delete(expected, name)
	}
	if len(expected) != 0 {
		t.Fatalf("missing native files: %v", expected)
	}
	t.Logf("ISSUE220_KERNEL_VM_OK (%d raw file objects; no metadata)", len(records))
}
