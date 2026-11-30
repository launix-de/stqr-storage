// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestCReferenceUsesMappedOwnerCapabilities(t *testing.T) {
	root, err := filepath.Abs("../client/c")
	if err != nil {
		t.Fatal(err)
	}
	binary := filepath.Join(t.TempDir(), "owner-cap")
	args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-O1", "-g", "-I" + filepath.Join(root, "include"), "-I" + filepath.Join(root, "src"), filepath.Join(root, "tests/reference_owner_capability.c"), filepath.Join(root, "src/posix.c"), "-lcrypto", "-o", binary, "-fsanitize=address,undefined", "-fno-omit-frame-pointer"}
	if out, e := exec.Command("cc", args...).CombinedOutput(); e != nil {
		t.Fatalf("compile %v: %s", e, out)
	}
	out, e := exec.Command(binary).CombinedOutput()
	if e != nil || !strings.Contains(string(out), "C_REFERENCE_OWNER_CAPABILITY_PASS") {
		t.Fatalf("owner capability %v: %s", e, out)
	}
}
