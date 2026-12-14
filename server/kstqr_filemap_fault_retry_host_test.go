//go:build linux

// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestKernelFilemapFaultRetryHost(t *testing.T) {
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("C compiler required")
	}
	raw, err := os.ReadFile("../kernel/kstqr/vfs.c")
	if err != nil {
		t.Fatal(err)
	}
	source := string(raw)
	start := strings.Index(source, "static vm_fault_t ks_filemap_fault(")
	if start < 0 {
		t.Fatal("actual fault callback missing")
	}
	end := strings.Index(source[start:], "static vm_fault_t ks_filemap_map_pages(")
	if end < 0 {
		t.Fatal("actual fault callback boundary missing")
	}
	actual := source[start : start+end]
	legacy := `static vm_fault_t ks_filemap_fault(struct vm_fault *vmf) {
 struct file *file=vmf->vma->vm_file;
 if (READ_ONCE(KS_I(file_inode(file))->invalidate) || READ_ONCE(KS_I(file_inode(file))->revalidate)) {
 int err=ks_revalidate_cache(file); if(err) return vmf_error(err);
 }
 return filemap_fault(vmf);
 }
 `
	for _, mode := range []string{"actual", "sanitized", "legacy-negative", "locking-negative"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			body := actual
			if mode == "legacy-negative" {
				body = legacy
			}
			if mode == "locking-negative" {
				start := strings.Index(body, "\t\tif (fault_flag_allow_retry_first(vmf->flags)) {")
				if start < 0 {
					t.Fatal("early-unlock branch missing")
				}
				end := strings.Index(body[start:], "\t\terr = ks_revalidate_cache(file);")
				if end < 0 {
					t.Fatal("early-unlock branch missing")
				}
				body = body[:start] + body[start+end:]
			}
			if err := os.WriteFile(filepath.Join(dir, "filemap_fault_actual.h"), []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
			bin := filepath.Join(dir, "fault-retry")
			args := []string{"-std=c11", "-pthread", "-Wall", "-Wextra", "-Werror", "-Wno-unused-function", "-I" + dir, "../kernel/kstqr/tests/filemap_fault_retry.c", "-o", bin}
			if mode == "sanitized" {
				args = append(args, "-fsanitize=address,undefined", "-fno-omit-frame-pointer")
			}
			if out, err := exec.Command(cc, args...).CombinedOutput(); err != nil {
				t.Fatalf("compile actual callback: %v\n%s", err, out)
			}
			cmd := exec.Command(bin)
			if mode == "locking-negative" {
				cmd = exec.Command(bin, "writer-negative")
			}
			cmd.Env = append(os.Environ(), "ASAN_OPTIONS=detect_leaks=0")
			out, err := cmd.CombinedOutput()
			if mode == "legacy-negative" || mode == "locking-negative" {
				marker := "METADATA_WITH_FAULT_LOCK"
				if mode == "locking-negative" {
					marker = "MMAP_WRITER_BLOCKED_BY_METADATA"
				}
				if err == nil || !strings.Contains(string(out), marker) {
					t.Fatalf("old callback must fail transient-retry contract: %v\n%s", err, out)
				}
				t.Log("Old callback blocks metadata under the fault lock")
			} else if err != nil || !strings.Contains(string(out), "FILEMAP_FAULT_RETRY_PASS 336 cases") {
				t.Fatalf("actual callback: %v\n%s", err, out)
			} else {
				t.Log(string(out))
			}
		})
	}
}

func TestKernelReadWindowRetryHost(t *testing.T) {
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("C compiler required")
	}
	bin := filepath.Join(t.TempDir(), "read-window-retry")
	if out, err := exec.Command(cc, "-std=c11", "-Wall", "-Wextra", "-Werror", "../kernel/kstqr/tests/read_window_retry.c", "-o", bin).CombinedOutput(); err != nil {
		t.Fatalf("compile read window test: %v\n%s", err, out)
	}
	if out, err := exec.Command(bin).CombinedOutput(); err != nil {
		t.Fatalf("read window retry: %v\n%s", err, out)
	}
}
