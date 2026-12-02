// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

type generatedSource struct {
	size, position int64
	maxRead        int
}

func (s *generatedSource) Read(p []byte) (int, error) {
	if s.position >= s.size {
		return 0, io.EOF
	}
	n := min(len(p), int(s.size-s.position))
	s.maxRead = max(s.maxRead, n)
	for i := 0; i < n; i++ {
		p[i] = byte((s.position + int64(i)) * 17)
	}
	s.position += int64(n)
	return n, nil
}
func (s *generatedSource) Seek(off int64, whence int) (int64, error) {
	p := off
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		p += s.position
	case io.SeekEnd:
		p += s.size
	default:
		return 0, ErrRange
	}
	if p < 0 {
		return 0, ErrRange
	}
	s.position = p
	return p, nil
}

// Unlike the small fixture's Get-based implementation, range reads here do
// not clone the full native object. This lets the test detect oversized range
// requests and exercise large multipart with bounded source reads.
type directRangeS3Store struct {
	*fencedS3Store
	maxRange   uint64
	afterRange func()
}

func (s *directRangeS3Store) GetRangeToMatching(ctx context.Context, id ObjectID, off, n uint64, c ReadCondition, w io.Writer) (ObjectInfo, error) {
	s.mu.Lock()
	b, ok := s.data[id]
	if !ok {
		s.mu.Unlock()
		return ObjectInfo{}, ErrNotFound
	}
	info := ObjectInfo{Length: uint64(len(b))}
	if c.Length != nil && *c.Length != info.Length || c.Offset > info.Length || uint64(len(c.Bytes)) > info.Length-c.Offset || !bytes.Equal(b[c.Offset:c.Offset+uint64(len(c.Bytes))], c.Bytes) {
		s.mu.Unlock()
		return info, ErrPrecondition
	}
	if off > info.Length || n > info.Length-off {
		s.mu.Unlock()
		return info, ErrRange
	}
	s.maxRange = max(s.maxRange, n)
	_, e := w.Write(b[off : off+n])
	hook := s.afterRange
	s.afterRange = nil
	s.mu.Unlock()
	if hook != nil {
		hook()
	}
	return info, e
}
func TestS3LargeSeekableAndMultipartUseNoTemporaryFiles(t *testing.T) {
	bad := filepath.Join(t.TempDir(), "not-a-directory")
	if e := os.WriteFile(bad, nil, 0600); e != nil {
		t.Fatal(e)
	}
	t.Setenv("TMPDIR", bad)
	store := &directRangeS3Store{fencedS3Store: newFencedS3Store()}
	s := NewS3(store)
	ctx := context.Background()
	size := int64(maxBufferedObject + transferChunk)
	src := &generatedSource{size: size}
	obj, e := s.Put(ctx, "large", src, uint64(size), S3PutOptions{})
	if e != nil {
		t.Fatal(e)
	}
	if obj.Size != uint64(size) || src.maxRead > transferChunk {
		t.Fatalf("unbounded source read: size%d/read%d", obj.Size, src.maxRead)
	}
	upload, e := s.CreateMultipart(ctx, "parts", "user", "", "", S3PutOptions{})
	if e != nil {
		t.Fatal(e)
	}
	first, e := s.UploadPart(ctx, upload.ID, 1, &generatedSource{size: size}, uint64(size), S3PutOptions{})
	if e != nil {
		t.Fatal(e)
	}
	last, e := s.UploadPart(ctx, upload.ID, 2, bytes.NewReader([]byte("tail")), 4, S3PutOptions{})
	if e != nil {
		t.Fatal(e)
	}
	completed, e := s.CompleteMultipart(ctx, upload.ID, []S3CompletedPart{{Number: 1, ETag: first.ETag}, {Number: 2, ETag: last.ETag}}, S3PutOptions{})
	if e != nil {
		t.Fatal(e)
	}
	if completed.Size != uint64(size)+4 || store.maxRange > transferChunk {
		t.Fatalf("wrong multipart size/range: %d/%d", completed.Size, store.maxRange)
	}
	if store.fences == 0 {
		t.Fatal("S3 did not confirm durability")
	}
}
func TestS3ConditionalMultipartSourceRejectsChangedUpload(t *testing.T) {
	store := &directRangeS3Store{fencedS3Store: newFencedS3Store()}
	s := NewS3(store)
	ctx := context.Background()
	u, e := s.CreateMultipart(ctx, "parts", "user", "", "", S3PutOptions{})
	if e != nil {
		t.Fatal(e)
	}
	_, e = s.UploadPart(ctx, u.ID, 1, bytes.NewReader(bytes.Repeat([]byte("x"), 2*transferChunk)), 2*transferChunk, S3PutOptions{})
	if e != nil {
		t.Fatal(e)
	}
	u, e = s.Multipart(ctx, u.ID)
	if e != nil {
		t.Fatal(e)
	}
	snapshot, e := s.uploadSnapshot(ctx, u)
	if e != nil {
		t.Fatal(e)
	}
	id, _ := s3UploadID(u.ID)
	store.afterRange = func() { store.mu.Lock(); store.data[id][8] ^= 1; store.mu.Unlock() }
	n, e := snapshot.ReadAt(make([]byte, 2*transferChunk), 0)
	if n != transferChunk || !errors.Is(e, ErrPrecondition) {
		t.Fatalf("mixed changed upload accepted: %d %v", n, e)
	}
}
