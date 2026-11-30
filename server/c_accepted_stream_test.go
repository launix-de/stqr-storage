// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCClientAcceptedStreamNeverSyncsImplicitly(t *testing.T) {
	if os.Getenv("STQR_TEST_C") != "1" {
		t.Skip("set STQR_TEST_C=1; requires cc/OpenSSL")
	}
	root, err := filepath.Abs("../client/c")
	if err != nil {
		t.Fatal(err)
	}
	binary := filepath.Join(t.TempDir(), "accepted-stream")
	args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-g", "-O1", "-I" + filepath.Join(root, "include"), "-I" + filepath.Join(root, "src"), filepath.Join(root, "src/core.c"), filepath.Join(root, "src/posix.c"), filepath.Join(root, "tests/accepted_stream.c"), "-lcrypto", "-pthread", "-o", binary}
	if os.Getenv("STQR_C_SANITIZE") == "1" {
		args = append(args, "-fsanitize=address,undefined", "-fno-omit-frame-pointer")
	}
	if out, err := exec.Command("cc", args...).CombinedOutput(); err != nil {
		t.Fatalf("build %v: %s", err, out)
	}
	daemon := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false)
	s := daemon.node
	addTestVolume(t, s, "accepted-stream", "hdd", 64<<20)
	b, _ := createProtocolBucket(t, s, "accepted-stream")
	var dataVolume *volume.Volume
	s.mu.RLock()
	for _, managed := range s.volumes {
		if managed.config.Name == "accepted-stream" {
			dataVolume = managed.store
		}
	}
	s.mu.RUnlock()
	if dataVolume == nil {
		t.Fatal("missing native data volume")
	}
	before := dataVolume.IOStats().SyncOps
	t.Logf("native data-volume SyncOps before accepted writes: %d", before)
	admin := s.cfg.Auth.BootstrapAdmin
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary)
	cmd.Env = append(os.Environ(), "STQR_TEST_URL="+s.cfg.Node.Advertise, "STQR_TEST_USER="+admin.Username, "STQR_TEST_PASSWORD="+admin.Password, "STQR_TEST_BUCKET="+client.ID(b.ID()).String())
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(stdout)
	accepted := 0
	fenced := false
	passed := false
	for scanner.Scan() {
		line := scanner.Text()
		t.Log(line)
		if strings.HasPrefix(line, "ACCEPTED ") {
			accepted++
			if got := dataVolume.IOStats().SyncOps; got != before {
				cancel()
				_ = cmd.Wait()
				t.Fatalf("accepted operation%d started%d physicalSyncs; %s", accepted, got-before, stderr.String())
			}
			_, err = fmt.Fprintln(stdin)
			if err != nil {
				t.Fatal(err)
			}
		} else if line == "FENCED" {
			fenced = true
			t.Logf("native data-volume SyncOps after explicit fence: %d", dataVolume.IOStats().SyncOps)
			if got := dataVolume.IOStats().SyncOps; got <= before {
				cancel()
				_ = cmd.Wait()
				t.Fatal("explicit sync failed to request physical durability")
			}
			_, err = fmt.Fprintln(stdin)
			if err != nil {
				t.Fatal(err)
			}
		} else if line == "C_ACCEPTED_STREAM_NO_IMPLICIT_SYNC_PASS" {
			passed = true
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("C SDK %v: %s", err, stderr.String())
	}
	if accepted != 10 || !fenced || !passed {
		t.Fatalf("incomplete evidence accepted%d fenced%v passed%v stderr%s", accepted, fenced, passed, stderr.String())
	}
}
