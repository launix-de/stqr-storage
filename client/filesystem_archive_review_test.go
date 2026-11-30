// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"
)

func TestReviewArchiveTimestampRejectsNanosecondOverflow(t *testing.T) {
	if got, err := archiveTime(time.Unix(0, math.MaxInt64)); err != nil || got != math.MaxInt64 {
		t.Fatal("boundary positive control", got, err)
	}
	if _, err := archiveTime(time.Unix(math.MaxInt64/1_000_000_000, 999999999)); err == nil {
		t.Fatal("out-of-range nanoseconds wrapped through UnixNano")
	}
}

func TestReviewArchiveReadonlyDirectoriesRemainExtractable(t *testing.T) {
	f, _ := archiveFS(t)
	stamp := time.Unix(1700000000, 0)
	raw := importArchive(t, []*tar.Header{{Name: "readonly", Typeflag: tar.TypeDir, Mode: 0555, Uid: 1000, Gid: 1000, ModTime: stamp}, {Name: "readonly/child", Typeflag: tar.TypeReg, Mode: 0444, Uid: 1000, Gid: 1000, Size: 4, ModTime: stamp}}, map[string][]byte{"readonly/child": []byte("data")})
	if _, err := ExtractFilesystemTar(context.Background(), f, bytes.NewReader(raw), FSArchiveImportOptions{}); err != nil {
		t.Fatal(err)
	}
	info, data := archiveReadPath(t, f, "readonly/child")
	if info.Mode != 0444 || string(data) != "data" {
		t.Fatal(info, string(data))
	}
	dir, _ := archiveReadPath(t, f, "readonly")
	if dir.Mode != 0555 {
		t.Fatal("directory mode not restored", dir.Mode)
	}
}

func TestReviewAutoinitRepairsMissingRootAndFsckReclaimsDanglingMetadata(t *testing.T) {
	ctx := context.Background()
	store := &fsckMemory{MemoryFilesystemStore: NewMemoryFilesystemStore()}
	f, err := OpenFilesystem(ctx, store, FSOptions{})
	if err != nil {
		t.Fatal(err)
	}
	child, err := f.Create(ctx, FilesystemRootID(), "lost-root-child", 0600, 0, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.WriteAt(ctx, child.ID, []byte("recoverable old inode"), 0); err != nil {
		t.Fatal(err)
	}
	if err = store.Delete(ctx, FilesystemRootID(), DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	repaired, err := OpenFilesystem(ctx, store, FSOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = store.Get(ctx, child.ID); err != nil {
		t.Fatal("autoinit changed dangling metadata", err)
	}
	entries, err := repaired.ReadDir(ctx, FilesystemRootID())
	if err != nil || len(entries) != 0 {
		t.Fatal("new root", entries, err)
	}
	result, err := checkFilesystem(ctx, store)
	if err != nil || result.Deleted == 0 {
		t.Fatal("offline fsck did not repair dangling graph", result, err)
	}
	if _, _, err = store.Get(ctx, child.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("dangling inode not reclaimed", err)
	}
	if root, err := repaired.Stat(ctx, FilesystemRootID()); err != nil || !root.Directory {
		t.Fatal("repair lost initialized root", root, err)
	}
}

func TestReviewArchiveDistinctFilesDoNotReuseOneDestinationHardlink(t *testing.T) {
	for _, incremental := range []bool{false, true} {
		t.Run(fmt.Sprint(incremental), func(t *testing.T) {
			ctx := context.Background()
			f, _ := archiveFS(t)
			a, err := f.Create(ctx, FilesystemRootID(), "a", 0600, 0, 0, false)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = f.WriteAt(ctx, a.ID, []byte("old"), 0); err != nil {
				t.Fatal(err)
			}
			if err = f.SetXattr(ctx, a.ID, "user.unlisted", []byte("keep"), 0); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"b", "extra"} {
				if _, err = f.Link(ctx, FilesystemRootID(), name, a.ID); err != nil {
					t.Fatal(err)
				}
			}
			stamp := time.Unix(1700000000, 0)
			oldTime := uint64(stamp.Add(-time.Hour).UnixNano())
			if _, err = f.SetAttributes(ctx, a.ID, FSAttributes{MtimeNS: &oldTime}); err != nil {
				t.Fatal(err)
			}
			raw := importArchive(t, []*tar.Header{{Name: "a", Typeflag: tar.TypeReg, Mode: 0600, Size: 5, ModTime: stamp}, {Name: "b", Typeflag: tar.TypeReg, Mode: 0600, Size: 10, ModTime: stamp}, {Name: "alias-a", Typeflag: tar.TypeLink, Linkname: "a", ModTime: stamp}}, map[string][]byte{"a": []byte("new-a"), "b": []byte("long-new-b")})
			if _, err = ExtractFilesystemTar(ctx, f, bytes.NewReader(raw), FSArchiveImportOptions{Incremental: incremental}); err != nil {
				t.Fatal(err)
			}
			ai, ad := archiveReadPath(t, f, "a")
			bi, bd := archiveReadPath(t, f, "b")
			if string(ad) != "new-a" || string(bd) != "long-new-b" || ai.ID == bi.ID {
				t.Fatal("independent archive files alias one destination inode", string(ad), string(bd), ai.ID == bi.ID)
			}
			alias, _ := archiveReadPath(t, f, "alias-a")
			extra, data := archiveReadPath(t, f, "extra")
			if alias.ID != ai.ID || extra.ID != a.ID || string(data) != "old" {
				t.Fatal("explicit hardlink or unarchived alias changed", alias, extra, string(data))
			}
			for _, id := range []ObjectID{ai.ID, bi.ID} {
				got, err := f.GetXattr(ctx, id, "user.unlisted")
				if err != nil || string(got) != "keep" {
					t.Fatal("retained xattr lost", string(got), err)
				}
			}
		})
	}
}

func TestReviewArchiveTimestampOverflowDoesNotMutateFilesystem(t *testing.T) {
	for _, field := range []string{"mtime", "atime", "ctime"} {
		t.Run(field, func(t *testing.T) {
			f, store := archiveFS(t)
			before := store.mutations
			h := &tar.Header{Name: "bad-time", Typeflag: tar.TypeReg, Mode: 0600, Size: 1, ModTime: time.Unix(1700000000, 0), Format: tar.FormatPAX}
			bad := time.Unix(math.MaxInt64/1_000_000_000, 999999999)
			switch field {
			case "mtime":
				h.ModTime = bad
			case "atime":
				h.AccessTime = bad
			case "ctime":
				h.ChangeTime = bad
			}
			raw := importArchive(t, []*tar.Header{h}, map[string][]byte{"bad-time": []byte("x")})
			if _, err := ExtractFilesystemTar(context.Background(), f, bytes.NewReader(raw), FSArchiveImportOptions{}); !errors.Is(err, ErrFSFormat) {
				t.Fatal("overflow accepted", err)
			}
			if store.mutations != before {
				t.Fatal("invalid header changed destination", store.mutations-before)
			}
		})
	}
}
