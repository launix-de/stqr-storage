// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestKernelRedoPayloadPipelineHost(t *testing.T) {
	raw, err := os.ReadFile("../kernel/kstqr/redo.c")
	if err != nil {
		t.Fatal(err)
	}
	source := string(raw)
	start := strings.Index(source, "static int intent_store_at(")
	end := strings.Index(source, "static int intent_store(")
	if start < 0 || end <= start {
		t.Fatal("intent source boundaries")
	}
	source = source[start:end]
	for _, negative := range []bool{false, true} {
		t.Run(map[bool]string{false: "actual", true: "per-block-wait-control"}[negative], func(t *testing.T) {
			body := source
			if negative {
				old := "if(!err)err=edit_submit(f,job);"
				if !strings.Contains(body, old) {
					t.Fatal("submission boundary")
				}
				body = strings.Replace(body, old, old+"\n   if(!err)err=edit_complete(f,job);", 1)
			}
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "redo_pipeline_actual.h"), []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
			executable := filepath.Join(dir, "pipeline")
			args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-O1", "-I" + dir, "../kernel/kstqr/tests/redo_pipeline.c", "-o", executable}
			if !negative {
				args = append(args, "-fsanitize=address,undefined", "-fno-omit-frame-pointer")
			}
			if out, err := exec.Command("cc", args...).CombinedOutput(); err != nil {
				t.Fatalf("compile: %v\n%s", err, out)
			}
			out, err := exec.Command(executable).CombinedOutput()
			if negative {
				if err == nil || !strings.Contains(string(out), "ACK_WAIT_BEFORE_WINDOW") {
					t.Fatalf("missed serialized control: %v\n%s", err, out)
				}
				return
			}
			if err != nil || !strings.Contains(string(out), "KERNEL_REDO_PIPELINE_PASS") {
				t.Fatalf("pipeline: %v\n%s", err, out)
			}
			t.Log(string(out))
		})
	}
}
