//go:build linux

// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"context"
	"errors"
	"github.com/launix-de/stqr-storage/client"
	nbd "github.com/launix-de/stqr-storage/qemu-plugin-nbd"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestArchiveOutputKeepsPreviousFileOnError(t *testing.T) {
	name := filepath.Join(t.TempDir(), "archive.tar")
	if e := os.WriteFile(name, []byte("previous"), 0600); e != nil {
		t.Fatal(e)
	}
	want := errors.New("source failed")
	if e := archiveOutput(name, func(w io.Writer) error { w.Write([]byte("partial")); return want }); !errors.Is(e, want) {
		t.Fatal(e)
	}
	data, _ := os.ReadFile(name)
	if string(data) != "previous" {
		t.Fatal("failed export destroyed prior output")
	}
	if e := archiveOutput(name, func(w io.Writer) error { _, e := w.Write([]byte("complete")); return e }); e != nil {
		t.Fatal(e)
	}
	data, _ = os.ReadFile(name)
	if string(data) != "complete" {
		t.Fatal(string(data))
	}
	entries, _ := os.ReadDir(filepath.Dir(name))
	if len(entries) != 1 {
		t.Fatal("temporary export leaked", entries)
	}
}

type archiveCatalogStore struct {
	*client.MemoryFilesystemStore
	syncs int
}

func (s *archiveCatalogStore) Put(ctx context.Context, id client.ObjectID, data []byte, opt client.PutOptions) (client.ObjectInfo, error) {
	old, _, err := s.Get(ctx, id)
	if errors.Is(err, client.ErrNotFound) {
		old = nil
		opt.Absent = true
	} else if err != nil {
		return client.ObjectInfo{}, err
	}
	return s.CAS(ctx, id, 0, old, data, client.CASOptions{Scope: client.CASObject, MutationOptions: opt})
}
func (s *archiveCatalogStore) ScanObjects(context.Context, *client.ObjectID, uint32) ([]client.ObjectEntry, *client.ObjectID, error) {
	return nil, nil, client.ErrNotImplemented
}
func (s *archiveCatalogStore) Sync(context.Context) error { s.syncs++; return nil }
func TestRawArchiveUsesNativeCatalogWithoutImplicitSync(t *testing.T) {
	ctx := context.Background()
	store := &archiveCatalogStore{MemoryFilesystemStore: client.NewMemoryFilesystemStore()}
	catalog := nbd.NewCatalog(store)
	payload := bytes.Repeat([]byte{1, 0, 2, 3}, (1<<20)/4+128)
	metadata, e := catalog.Create(ctx, nbd.Metadata{Name: "disk", Size: uint64(len(payload))})
	if e != nil {
		t.Fatal(e)
	}
	device := archiveDevice{catalog, metadata}
	if e = client.ImportBlockDeviceRaw(ctx, device, metadata.Size, bytes.NewReader(payload)); e != nil {
		t.Fatal(e)
	}
	var out bytes.Buffer
	if e = client.ExportBlockDeviceRaw(ctx, device, metadata.Size, &out); e != nil || !bytes.Equal(out.Bytes(), payload) {
		t.Fatal(e)
	}
	again, e := catalog.Lookup(ctx, "disk")
	if e != nil || again.ID != metadata.ID || store.syncs != 0 {
		t.Fatal("identity changed or implicit Sync", again, e, store.syncs)
	}
}
