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

func TestKernelReferencePairHost(t *testing.T) {
	read := func(path string) string {
		raw, e := os.ReadFile(path)
		if e != nil {
			t.Fatal(e)
		}
		return string(raw)
	}
	span := func(s, a, b string) string {
		i := strings.Index(s, a)
		if i < 0 {
			t.Fatal(a)
		}
		j := strings.Index(s[i:], b)
		if j < 0 {
			t.Fatal(b)
		}
		return s[i : i+j]
	}
	objects := read("../kernel/kstqr/objects.c")
	vfs := read("../kernel/kstqr/vfs.c")
	completion := span(objects, "struct ks_async_result {", "struct ks_rpc *ks_rpc_lock(")
	single := span(objects, "static int ks_object_reference_retry(", "/* These are independent namespace clients")
	pair := span(objects, "void ks_object_reference_pair(", "static int get_object_locked(")
	refs := span(vfs, "struct ks_file_reference {", "void ks_schedule_orphans(")
	for _, mode := range []string{"actual", "sanitized", "old-helper-serial-negative", "old-open-serial-negative"} {
		t.Run(mode, func(t *testing.T) {
			helper, callers := pair, refs
			if mode == "old-helper-serial-negative" {
				helper = `void ks_object_reference_pair(struct ks_fs*a,stqr_id ta,struct ks_fs*b,stqr_id tb,stqr_object_id id,unsigned action,int outcome[2]) {outcome[0]=a?ks_object_reference(a,id,ta,action):0;outcome[1]=b?ks_object_reference(b,id,tb,action):0;}`
			}
			if mode == "old-open-serial-negative" {
				start := strings.Index(callers, "ks_object_reference_pair(f->references ? f : NULL")
				if start < 0 {
					t.Fatal("open paired call")
				}
				end := strings.Index(callers[start:], "outcome);")
				if end < 0 {
					t.Fatal("open paired call end")
				}
				end += start + len("outcome);")
				callers = callers[:start] + `outcome[0]=f->references?ks_object_reference(f,id,ref->upper,0):0;outcome[1]=f->lower&&f->lower->references?-ECANCELED:0;if(!outcome[0]&&f->lower&&f->lower->references)outcome[1]=ks_object_reference(f->lower,id,ref->lower,0);` + callers[end:]
			}
			dir := t.TempDir()
			for path, body := range map[string]string{"pair_completion_actual.h": completion, "pair_single_actual.h": single, "pair_helper_actual.h": helper, "pair_vfs_actual.h": callers} {
				if e := os.WriteFile(filepath.Join(dir, path), []byte(body), 0600); e != nil {
					t.Fatal(e)
				}
			}
			binary := filepath.Join(dir, "pair")
			args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-Wno-unused-function", "-O1", "-g", "-pthread", "-I" + dir, "../kernel/kstqr/tests/reference_pair.c", "-o", binary}
			if mode == "sanitized" {
				args = append(args, "-fsanitize=address,undefined", "-fno-omit-frame-pointer")
			}
			if out, e := exec.Command("cc", args...).CombinedOutput(); e != nil {
				t.Fatalf("compile %v: %s", e, out)
			}
			out, e := exec.Command(binary).CombinedOutput()
			if strings.HasSuffix(mode, "-negative") {
				if e == nil || !strings.Contains(string(out), "requests >= expected") {
					t.Fatalf("negative %v: %s", e, out)
				}
			} else if e != nil || !strings.Contains(string(out), "KSTQR_REFERENCE_PAIR_PASS") {
				t.Fatalf("actual %v: %s", e, out)
			}
		})
	}
}
