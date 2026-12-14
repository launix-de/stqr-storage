// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"fmt"
	"syscall"
	"testing"
)

func BenchmarkCachedDirectoryLookup(b *testing.B) {
	ctx := context.Background()
	f, err := OpenFilesystem(ctx, NewMemoryFilesystemStore(), FSOptions{Create: true})
	if err != nil {
		b.Fatal(err)
	}
	root := FilesystemRootID()
	entries := make([]FSEntry, 4096)
	for i := range entries {
		entries[i] = FSEntry{Name: fmt.Sprintf("file-%05d", i), ID: ObjectID{1, byte(i >> 8), byte(i)}}
	}
	if err = f.editDirectory(ctx, root, 0, func([]FSEntry) ([]FSEntry, error) { return entries, nil }); err != nil {
		b.Fatal(err)
	}
	if _, err = f.ReadDir(ctx, root); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := f.Lookup(ctx, root, "file-02800.tmp"); err != syscall.ENOENT {
			b.Fatal(err)
		}
	}
}
