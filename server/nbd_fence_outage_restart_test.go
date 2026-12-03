// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	nbd "github.com/launix-de/stqr-storage/qemu-plugin-nbd"
)

// A real native-volume restart must preserve an acknowledged accepted prefix.
// A new connection's empty fence is not evidence for the old connection.
func TestNBDFenceAcrossServerRestart(t *testing.T) {
	if trustedWritebackOSBoot() == (client.ID{}) {
		t.Skip("trusted host boot identity unavailable")
	}
	d := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil)
	addTestVolume(t, d.node, "nbd-restart", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, d.node, "nbd-restart")
	admin := d.node.cfg.Auth.BootstrapAdmin
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	disk, err := nbd.Open(ctx, d.node.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(b.ID()), false)
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	m, err := disk.Create(ctx, nbd.Metadata{Name: "system", Size: 2 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if err = disk.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte{0x5a}, 512)
	if err = disk.WriteAt(ctx, m, payload, 0); err != nil {
		t.Fatal(err)
	}
	d.close()
	done := make(chan error, 1)
	go func() { done <- disk.Sync(ctx) }()
	select {
	case err = <-done:
		t.Fatalf("accepted prefix was lost while owner temporarily offline: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
	d = restartDaemonTestNode(t, d)
	select {
	case err = <-done:
		if err != nil {
			t.Fatalf("old accepted prefix not recovered: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("restart fence did not finish", ctx.Err())
	}
	got := make([]byte, len(payload))
	if err = disk.ReadAt(ctx, m, got, 0); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("recovered disk payload: %v %x", err, got)
	}
	payload[0] = 0x7b
	if err = disk.WriteAt(ctx, m, payload, 0); err != nil {
		t.Fatal("subsequent write", err)
	}
	if err = disk.Sync(ctx); err != nil {
		t.Fatal("subsequent explicit fence", err)
	}
	if err = disk.ReadAt(ctx, m, got, 0); err != nil || !bytes.Equal(got, payload) {
		t.Fatal("subsequent readback", err)
	}
}
