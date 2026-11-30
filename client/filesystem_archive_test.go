// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"syscall"
	"testing"
	"time"
)

type archiveCountingStore struct {
	*MemoryFilesystemStore
	mutations, syncs int
}

func (s *archiveCountingStore) CAS(ctx context.Context, id ObjectID, o uint64, a, b []byte, opt CASOptions) (ObjectInfo, error) {
	s.mutations++
	return s.MemoryFilesystemStore.CAS(ctx, id, o, a, b, opt)
}
func (s *archiveCountingStore) Sync(context.Context) error { s.syncs++; return nil }
func archiveFS(t *testing.T) (*Filesystem, *archiveCountingStore) {
	t.Helper()
	s := &archiveCountingStore{MemoryFilesystemStore: NewMemoryFilesystemStore()}
	f, err := OpenFilesystem(context.Background(), s, FSOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	return f, s
}
func archiveReadPath(t *testing.T, f FilesystemView, name string) (FSInfo, []byte) {
	t.Helper()
	ctx := context.Background()
	info, e := archiveLookup(ctx, f, name)
	if e != nil {
		t.Fatal(name, e)
	}
	data := make([]byte, info.Size)
	if info.Kind == FSRegular {
		n, e := f.ReadAt(ctx, info.ID, data, 0)
		if e != nil && e != io.EOF || n != len(data) {
			t.Fatal(n, e)
		}
	}
	return info, data
}
func TestFilesystemArchiveRoundTripIncrementalAndMetadata(t *testing.T) {
	ctx := context.Background()
	f, store := archiveFS(t)
	stamp := time.Unix(1700000000, 123456789)
	payload := bytes.Repeat([]byte("content!"), FSObjectSize/8+3)
	headers := []*tar.Header{{Name: ".", Typeflag: tar.TypeDir, Mode: 0750, Uid: 42, Gid: 12, ModTime: stamp}, {Name: "alias", Typeflag: tar.TypeLink, Linkname: "dir/file", ModTime: stamp}, {Name: "dir", Typeflag: tar.TypeDir, Mode: 02770, ModTime: stamp}, {Name: "dir/file", Typeflag: tar.TypeReg, Mode: 0640, Uid: 5, Gid: 6, Size: int64(len(payload)), ModTime: stamp, PAXRecords: map[string]string{"SCHILY.xattr.security.capability": "cap\x00bytes", "SCHILY.xattr.user.note": "note"}, Format: tar.FormatPAX}, {Name: "sym", Typeflag: tar.TypeSymlink, Linkname: "/absolute/target", Mode: 0777, ModTime: stamp}, {Name: "pipe", Typeflag: tar.TypeFifo, Mode: 0600, ModTime: stamp}}
	raw := importArchive(t, headers, map[string][]byte{"dir/file": payload})
	if _, e := ExtractFilesystemTar(ctx, f, bytes.NewReader(raw), FSArchiveImportOptions{}); e != nil {
		t.Fatal(e)
	}
	info, data := archiveReadPath(t, f, "dir/file")
	alias, _ := archiveReadPath(t, f, "alias")
	if !bytes.Equal(data, payload) || alias.ID != info.ID || info.Nlink != 2 || info.Mode != 0640 || info.UID != 5 || info.GID != 6 || info.MtimeNS != uint64(stamp.UnixNano()) {
		t.Fatal("roundtrip metadata", info, alias)
	}
	node, _, _ := f.load(ctx, info.ID)
	if !bytes.Equal(node.xattrs["security.capability"], []byte("cap\x00bytes")) {
		t.Fatal("security xattr lost")
	}
	var out bytes.Buffer
	if e := ExportFilesystemTar(ctx, f, &out); e != nil {
		t.Fatal(e)
	}
	g, target := archiveFS(t)
	if _, e := ExtractFilesystemTar(ctx, g, bytes.NewReader(out.Bytes()), FSArchiveImportOptions{}); e != nil {
		t.Fatal(e)
	}
	copied, got := archiveReadPath(t, g, "dir/file")
	other, _ := archiveReadPath(t, g, "alias")
	if !bytes.Equal(got, payload) || copied.ID != other.ID || copied.Nlink != 2 {
		t.Fatal("hardlink or payload lost")
	}
	root, _ := g.Stat(ctx, FilesystemRootID())
	if root.Mode != 0750 || root.UID != 42 {
		t.Fatal(root)
	}
	sym, _ := archiveLookup(ctx, g, "sym")
	link, e := g.Readlink(ctx, sym.ID)
	if e != nil || string(link) != "/absolute/target" {
		t.Fatal(string(link), e)
	}
	before := target.mutations
	r, e := ExtractFilesystemTar(ctx, g, bytes.NewReader(out.Bytes()), FSArchiveImportOptions{Incremental: true})
	if e != nil || r.Bytes != 0 || r.Written != 0 || target.mutations != before {
		t.Fatal("unchanged archive rewrote data", r, target.mutations-before, e)
	}
	if store.syncs != 0 || target.syncs != 0 {
		t.Fatal("archive implicitly synced")
	}
}
func TestFilesystemArchiveIncrementalPreservesIDsNewerFilesAndExtras(t *testing.T) {
	ctx := context.Background()
	f, _ := archiveFS(t)
	stamp := time.Unix(1700000000, 0)
	makeTar := func(data string, when time.Time) []byte {
		return importArchive(t, []*tar.Header{{Name: "file", Mode: 0600, Typeflag: tar.TypeReg, Size: int64(len(data)), ModTime: when}}, map[string][]byte{"file": []byte(data)})
	}
	if _, e := ExtractFilesystemTar(ctx, f, bytes.NewReader(makeTar("old", stamp)), FSArchiveImportOptions{}); e != nil {
		t.Fatal(e)
	}
	before, _ := archiveReadPath(t, f, "file")
	extra, e := f.Create(ctx, FilesystemRootID(), "extra", 0600, 0, 0, false)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = ExtractFilesystemTar(ctx, f, bytes.NewReader(makeTar("new-data", stamp.Add(time.Second))), FSArchiveImportOptions{Incremental: true}); e != nil {
		t.Fatal(e)
	}
	after, data := archiveReadPath(t, f, "file")
	if after.ID != before.ID || string(data) != "new-data" {
		t.Fatal("stable inode lost", before, after, string(data))
	}
	r, e := ExtractFilesystemTar(ctx, f, bytes.NewReader(makeTar("older", stamp)), FSArchiveImportOptions{Incremental: true})
	if e != nil || r.Skipped != 1 {
		t.Fatal(r, e)
	}
	_, data = archiveReadPath(t, f, "file")
	if string(data) != "new-data" {
		t.Fatal("newer destination overwritten")
	}
	if _, e = f.Stat(ctx, extra.ID); e != nil {
		t.Fatal("extra deleted", e)
	}
}
func TestFilesystemArchiveRejectsTraversalSymlinkParentsAndUnsupportedNodes(t *testing.T) {
	ctx := context.Background()
	for _, name := range []string{"../escape", "/absolute", "a/../escape"} {
		f, _ := archiveFS(t)
		raw := importArchive(t, []*tar.Header{{Name: name, Typeflag: tar.TypeReg, Mode: 0600, Size: 1}}, map[string][]byte{name: []byte("x")})
		if _, e := ExtractFilesystemTar(ctx, f, bytes.NewReader(raw), FSArchiveImportOptions{}); e == nil {
			t.Fatal("accepted unsafe path", name)
		}
	}
	f, _ := archiveFS(t)
	if _, e := f.Symlink(ctx, FilesystemRootID(), "link", "/", 0, 0); e != nil {
		t.Fatal(e)
	}
	raw := importArchive(t, []*tar.Header{{Name: "link/escape", Typeflag: tar.TypeReg, Size: 1}}, map[string][]byte{"link/escape": []byte("x")})
	if _, e := ExtractFilesystemTar(ctx, f, bytes.NewReader(raw), FSArchiveImportOptions{}); !errors.Is(e, syscall.ENOTDIR) {
		t.Fatal("followed symlink", e)
	}
	for _, h := range []*tar.Header{{Name: "bad", Typeflag: tar.TypeChar, Devmajor: 1, Devminor: 3}, {Name: "bad", Typeflag: tar.TypeLink, Linkname: "../outside"}, {Name: "bad", Typeflag: tar.TypeLink, Linkname: "missing"}, {Name: "bad", Typeflag: tar.TypeReg, PAXRecords: map[string]string{"SCHILY.acl.access": "acl"}, Format: tar.FormatPAX}} {
		raw = importArchive(t, []*tar.Header{h}, nil)
		if _, e := ExtractFilesystemTar(ctx, f, bytes.NewReader(raw), FSArchiveImportOptions{}); e == nil {
			t.Fatal("accepted unsupported metadata", h)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if e := ExportFilesystemTar(canceled, f, io.Discard); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
}

func TestFilesystemArchiveErrorsKeepExtraDirectoryDataAndRejectTruncatedPayload(t *testing.T) {
	ctx := context.Background()
	f, s := archiveFS(t)
	dir, e := f.Create(ctx, FilesystemRootID(), "dir", 0755, 0, 0, true)
	if e != nil {
		t.Fatal(e)
	}
	extra, e := f.Create(ctx, dir.ID, "extra", 0600, 0, 0, false)
	if e != nil {
		t.Fatal(e)
	}
	raw := importArchive(t, []*tar.Header{{Name: "dir", Typeflag: tar.TypeReg, Size: 1}}, map[string][]byte{"dir": []byte("x")})
	if _, e = ExtractFilesystemTar(ctx, f, bytes.NewReader(raw), FSArchiveImportOptions{}); !errors.Is(e, syscall.ENOTEMPTY) {
		t.Fatal(e)
	}
	if _, e = f.Stat(ctx, extra.ID); e != nil {
		t.Fatal("unarchived child lost", e)
	}
	raw = importArchive(t, []*tar.Header{{Name: "partial", Typeflag: tar.TypeReg, Size: 1024}}, map[string][]byte{"partial": make([]byte, 1024)})
	if _, e = ExtractFilesystemTar(ctx, f, bytes.NewReader(raw[:700]), FSArchiveImportOptions{}); e == nil {
		t.Fatal("truncated payload reported success")
	}
	if s.syncs != 0 {
		t.Fatal("error path synced")
	}
}

func TestFilesystemArchiveHardlinkDependenciesAndOverlayExport(t *testing.T) {
	ctx := context.Background()
	f, _ := archiveFS(t)
	raw := importArchive(t, []*tar.Header{{Name: "a", Typeflag: tar.TypeLink, Linkname: "b"}, {Name: "b", Typeflag: tar.TypeLink, Linkname: "file"}, {Name: "file", Typeflag: tar.TypeReg, Size: 4, Mode: 0644}}, map[string][]byte{"file": []byte("data")})
	if _, e := ExtractFilesystemTar(ctx, f, bytes.NewReader(raw), FSArchiveImportOptions{}); e != nil {
		t.Fatal(e)
	}
	a, _ := archiveReadPath(t, f, "a")
	b, _ := archiveReadPath(t, f, "b")
	file, _ := archiveReadPath(t, f, "file")
	if a.ID != file.ID || b.ID != file.ID || file.Nlink != 3 {
		t.Fatal("hardlink chain lost")
	}
	for _, headers := range [][]*tar.Header{{{Name: "x", Typeflag: tar.TypeLink, Linkname: "y"}, {Name: "y", Typeflag: tar.TypeLink, Linkname: "x"}}, {{Name: "same", Typeflag: tar.TypeReg}, {Name: "same", Typeflag: tar.TypeReg}}} {
		if _, e := ExtractFilesystemTar(ctx, f, bytes.NewReader(importArchive(t, headers, nil)), FSArchiveImportOptions{}); e == nil {
			t.Fatal("accepted hardlink cycle/duplicate path")
		}
	}
	upper := &archiveCountingStore{MemoryFilesystemStore: NewMemoryFilesystemStore()}
	overlay, e := OpenOverlayFilesystem(ctx, f.store, upper, OverlayOptions{Create: true, LowerBucketID: BucketID{7}})
	if e != nil {
		t.Fatal(e)
	}
	before := upper.mutations
	var out bytes.Buffer
	if e = ExportFilesystemTar(ctx, overlay, &out); e != nil {
		t.Fatal(e)
	}
	if upper.mutations != before || upper.syncs != 0 {
		t.Fatal("overlay export mutated source")
	}
	restored, _ := archiveFS(t)
	if _, e = ExtractFilesystemTar(ctx, restored, bytes.NewReader(out.Bytes()), FSArchiveImportOptions{}); e != nil {
		t.Fatal(e)
	}
	_, data := archiveReadPath(t, restored, "a")
	if string(data) != "data" {
		t.Fatal(string(data))
	}
}

func TestFilesystemArchiveUpdatesKeepMutablePayloadAndSymlinkIDs(t *testing.T) {
	ctx := context.Background()
	f, _ := archiveFS(t)
	stamp := time.Unix(1700000000, 0)
	payload := bytes.Repeat([]byte("x"), FSObjectSize+17)
	makeTar := func(target string, when time.Time) []byte {
		return importArchive(t, []*tar.Header{{Name: "large", Typeflag: tar.TypeReg, Size: int64(len(payload)), ModTime: when}, {Name: "sym", Typeflag: tar.TypeSymlink, Linkname: target, ModTime: when}}, map[string][]byte{"large": payload})
	}
	if _, e := ExtractFilesystemTar(ctx, f, bytes.NewReader(makeTar("old", stamp)), FSArchiveImportOptions{}); e != nil {
		t.Fatal(e)
	}
	old, _ := archiveLookup(ctx, f, "large")
	sym, _ := archiveLookup(ctx, f, "sym")
	before, _, e := f.load(ctx, old.ID)
	if e != nil {
		t.Fatal(e)
	}
	oldSegments, e := f.segmentsReadOnly(ctx, before.blob)
	if e != nil {
		t.Fatal(e)
	}
	payload[0] = 'n'
	if _, e = ExtractFilesystemTar(ctx, f, bytes.NewReader(makeTar("new-target", stamp.Add(time.Second))), FSArchiveImportOptions{Incremental: true}); e != nil {
		t.Fatal(e)
	}
	current, data := archiveReadPath(t, f, "large")
	newSym, _ := archiveLookup(ctx, f, "sym")
	after, _, _ := f.load(ctx, current.ID)
	newSegments, e := f.segmentsReadOnly(ctx, after.blob)
	if e != nil || current.ID != old.ID || newSym.ID != sym.ID || len(oldSegments) != len(newSegments) || !bytes.Equal(data, payload) {
		t.Fatal("identity/payload changed", e)
	}
	for i := range oldSegments {
		if oldSegments[i].id != newSegments[i].id {
			t.Fatal("payload object ID churn", i)
		}
	}
	link, e := f.Readlink(ctx, newSym.ID)
	if e != nil || string(link) != "new-target" {
		t.Fatal(string(link), e)
	}
}
