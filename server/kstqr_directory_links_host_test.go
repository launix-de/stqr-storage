// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package server

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestKernelDirectoryLinksHost(t *testing.T) {
	raw, e := os.ReadFile("../kernel/kstqr/objects.c")
	if e != nil {
		t.Fatal(e)
	}
	s := string(raw)
	a := strings.Index(s, "static int entry_cmp(")
	if a < 0 {
		t.Fatal("directory source start")
	}
	z := strings.Index(s[a:], "int ks_initialize(")
	if z < 0 {
		t.Fatal("directory source boundaries")
	}
	actual := s[a : a+z]
	for _, mode := range []string{"actual", "sanitized", "old-census-negative"} {
		t.Run(mode, func(t *testing.T) {
			source := actual
			if mode == "old-census-negative" {
				// Restore the old unconditional census inside the actual helper; leave the
				// current signature/caller deltas so this is a runtime cost control.
				start := strings.Index(source, "\tint err = directory_links(f, node, e, n, link_delta);")
				if start < 0 {
					t.Fatal("old census start")
				}
				endOffset := strings.Index(source[start:], "\tsort(e, n,")
				if endOffset < 0 {
					t.Fatal("old census boundary")
				}
				end := start + endOffset
				source = source[:start] + `(void)link_delta; node->links=2; for(i=0;i<n;i++){struct ks_snapshot child;int err=ks_snapshot(f,e[i].id,&child);if(err)return err;if(child.node.kind==2)node->links++;ks_snapshot_free(&child);}
` + source[end:]
			}
			dir := t.TempDir()
			if e := os.WriteFile(filepath.Join(dir, "directory_links_actual.h"), []byte(source), 0600); e != nil {
				t.Fatal(e)
			}
			bin := filepath.Join(dir, "links")
			args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-Wno-misleading-indentation", "-O1", "-g", "-I" + dir, "../kernel/kstqr/tests/directory_links.c", "-o", bin}
			if mode == "sanitized" {
				args = append(args, "-fsanitize=address,undefined", "-fno-omit-frame-pointer")
			}
			if out, e := exec.Command("cc", args...).CombinedOutput(); e != nil {
				t.Fatalf("compile %v: %s", e, out)
			}
			out, e := exec.Command(bin).CombinedOutput()
			if mode == "old-census-negative" {
				if e == nil || !strings.Contains(string(out), "unrelated child snapshots: 1574") {
					t.Fatalf("negative %v: %s", e, out)
				}
			} else if e != nil || !strings.Contains(string(out), "KSTQR_DIRECTORY_LINKS_PASS") {
				t.Fatalf("actual %v: %s", e, out)
			} else {
				t.Log(string(out))
			}
		})
	}
}
