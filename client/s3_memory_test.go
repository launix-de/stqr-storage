// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/internal/memorybudget"
)

type s3MemoryTracker struct {
	mu   sync.Mutex
	pool *memorybudget.Pool
	peak uint64
}

func s3MemoryContext(limit uint64) (context.Context, *s3MemoryTracker) {
	tracker := &s3MemoryTracker{pool: memorybudget.New(limit)}
	ctx := WithMetadataMemory(context.Background(), func(ctx context.Context, n uint64) (func(), error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		credit, ok := tracker.pool.TryReserve(nil, n)
		if !ok {
			return nil, ErrWouldBlock
		}
		used, _ := tracker.pool.Usage()
		tracker.mu.Lock()
		tracker.peak = max(tracker.peak, used)
		tracker.mu.Unlock()
		return credit.Release, nil
	})
	return ctx, tracker
}
func s3MemoryObject(t *testing.T, key string) []byte {
	t.Helper()
	object := S3Object{Schema: 2, Key: key, Payload: S3MetadataID(key), ETag: strings.Repeat("0", 32), Modified: time.Unix(1, 0), Headers: map[string]string{"Content-Type": "text/plain"}, Metadata: map[string]string{"source": "test"}}
	raw, err := encodeS3Object(object)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
func TestS3MemoryReturnedHeaderLifetimeAndPressure(t *testing.T) {
	ctx, tracker := s3MemoryContext(64 << 10)
	store := &multipartPageStore{data: map[ObjectID][]byte{S3MetadataID("small"): s3MemoryObject(t, "small")}}
	api := NewS3(store)
	object, err := api.Head(ctx, "small")
	if err != nil {
		t.Fatal(err)
	}
	used, _ := tracker.pool.Usage()
	if used == 0 || len(object.header) == 0 || object.Metadata["source"] != "test" {
		t.Fatal("returned decoded header was not retained", used)
	}
	if tracker.peak >= 16<<10 {
		t.Fatal("tiny metadata reserved a blanket maximum", tracker.peak)
	}
	tracker.pool.SetLimit(used + 128)
	if other, err := api.Head(ctx, "small"); !errors.Is(err, ErrWouldBlock) {
		other.ReleaseMetadata()
		t.Fatal("independent allocations escaped cumulative cap", err)
	}
	after, _ := tracker.pool.Usage()
	if after != used {
		t.Fatal("failed load leaked credits", used, after)
	}
	object.ReleaseMetadata()
	object.ReleaseMetadata()
	if used, _ := tracker.pool.Usage(); used != 0 {
		t.Fatal("returned metadata release leaked", used)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := api.Head(cancelled, "small"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if used, _ := tracker.pool.Usage(); used != 0 {
		t.Fatal("cancelled load changed credits", used)
	}
}
func TestS3MemoryMalformedUploadCountsBeforeDecode(t *testing.T) {
	u := S3Upload{ID: strings.Repeat("1", 32), Key: "upload", Owner: "owner", Created: time.Unix(1, 0), Updated: time.Unix(1, 0)}
	raw, err := encodeS3Upload(u)
	if err != nil {
		t.Fatal(err)
	}
	d := Decoder{B: raw[s3UploadHeader:]}
	for i := 0; i < 3; i++ {
		d.Blob()
	}
	for i := 0; i < 2; i++ {
		d.Count(4096)
	}
	d.Blob()
	d.Blob()
	d.Count(10000)
	offset := len(raw) - len(d.B)
	bad := append([]byte(nil), raw[:offset]...)
	bad = append(bad, 0x90, 0x4e)
	bad = append(bad, raw[offset+1:]...)
	binary.LittleEndian.PutUint32(bad[12:16], uint32(len(bad)-s3UploadHeader))
	if _, err := s3UploadMetadataCost(bad); !errors.Is(err, ErrS3Format) {
		t.Fatal("unchecked selected count", err)
	}
	ctx, tracker := s3MemoryContext(64 << 10)
	oid, _ := s3UploadID(u.ID)
	api := NewS3(&multipartPageStore{data: map[ObjectID][]byte{oid: bad}})
	if _, err := api.Multipart(ctx, u.ID); !errors.Is(err, ErrS3Format) {
		t.Fatal(err)
	}
	if used, _ := tracker.pool.Usage(); used != 0 {
		t.Fatal("malformed upload leaked returned/scratch credits", used)
	}
}
func TestS3MemoryNestedScopesReleaseActualConsumer(t *testing.T) {
	ctx, tracker := s3MemoryContext(16384)
	child, finish := MetadataMemoryScope(ctx)
	release, err := ReserveMetadataMemory(child, 4096)
	if err != nil {
		t.Fatal(err)
	}
	used, _ := tracker.pool.Usage()
	if used < 4096 {
		t.Fatal("child escaped parent pool")
	}
	finish()
	finish()
	release()
	if used, _ := tracker.pool.Usage(); used != 0 {
		t.Fatal("consumer cleanup leaked", used)
	}
	if release, err := ReserveMetadataMemory(child, 1); !errors.Is(err, ErrWouldBlock) {
		if release != nil {
			release()
		}
		t.Fatal("closed consumer accepted metadata", err)
	}
	if used, _ := tracker.pool.Usage(); used != 0 {
		t.Fatal("post-close reservation leaked", used)
	}
}

func TestS3MemoryExtractedFieldsStayOwnedUntilConsumerScopeEnds(t *testing.T) {
	parent, tracker := s3MemoryContext(64 << 10)
	ctx, finish := MetadataMemoryScope(parent)
	api := NewS3(&multipartPageStore{data: map[ObjectID][]byte{S3MetadataID("alias"): s3MemoryObject(t, "alias")}})
	object, err := api.Head(ctx, "alias")
	if err != nil {
		t.Fatal(err)
	}
	header, metadata := object.header, object.Metadata
	object = S3Object{}
	before, _ := tracker.pool.Usage()
	runtime.GC()
	runtime.GC()
	if used, _ := tracker.pool.Usage(); used != before || used == 0 {
		t.Fatal("GC refunded aliased metadata before its consumer ended", before, used)
	}
	if len(header) == 0 || metadata["source"] != "test" {
		t.Fatal("extracted metadata changed")
	}
	finish()
	if used, _ := tracker.pool.Usage(); used != 0 {
		t.Fatal("consumer scope did not release extracted metadata", used)
	}
	runtime.KeepAlive(header)
	runtime.KeepAlive(metadata)
}

func TestS3MemoryLegalLargeWriteDoesNotReserveBodyAsMetadata(t *testing.T) {
	ctx, tracker := s3MemoryContext(64 << 10)
	store := newFencedS3Store()
	body := bytes.NewReader(make([]byte, 7<<20))
	object, err := NewS3(store).Put(ctx, "large", body, 7<<20, S3PutOptions{Metadata: map[string]string{"small": "value"}})
	if err != nil {
		t.Fatal("legal body was charged as a metadata maximum", err)
	}
	if tracker.peak >= 64<<10 {
		t.Fatal("metadata budget scaled with body bytes", tracker.peak)
	}
	object.ReleaseMetadata()
	if used, _ := tracker.pool.Usage(); used != 0 {
		t.Fatal("write metadata did not follow returned consumer", used)
	}
}

func TestS3MemoryDescriptorOverflowRejected(t *testing.T) {
	ctx, tracker := s3MemoryContext(16384)
	child, finish := MetadataMemoryScope(ctx)
	defer finish()
	if release, err := ReserveMetadataMemory(child, ^uint64(0)); !errors.Is(err, ErrWouldBlock) {
		if release != nil {
			release()
		}
		t.Fatal("descriptor charge overflow admitted", err)
	}
	if used, _ := tracker.pool.Usage(); used != 0 {
		t.Fatal("overflow changed credits", used)
	}
}

func TestS3MemoryFailedDurablePublicationReleasesReturnedLease(t *testing.T) {
	ctx, tracker := s3MemoryContext(64 << 10)
	store := newFencedS3Store()
	store.syncErr = errors.New("explicit test fence failure")
	object, err := NewS3(store).Put(ctx, "failed", strings.NewReader("x"), 1, S3PutOptions{})
	if err == nil {
		object.ReleaseMetadata()
		t.Fatal("durability failure acknowledged")
	}
	if object.Key != "" {
		t.Fatal("error exposed metadata after ending its ownership")
	}
	if used, _ := tracker.pool.Usage(); used != 0 {
		t.Fatal("failed Sync left unreturnable metadata credit", used)
	}
}

func TestS3MemoryScopeConcurrentCompletionAndRelease(t *testing.T) {
	parent, tracker := s3MemoryContext(64 << 10)
	ctx, finish := MetadataMemoryScope(parent)
	var workers sync.WaitGroup
	ready := make(chan struct{}, 8)
	releaseTogether := make(chan struct{})
	for i := 0; i < 8; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			release, err := ReserveMetadataMemory(ctx, 512)
			if err != nil {
				t.Error(err)
				ready <- struct{}{}
				return
			}
			ready <- struct{}{}
			<-releaseTogether
			release()
			release()
			if again, err := ReserveMetadataMemory(ctx, 1); err == nil {
				again()
			}
		}()
	}
	for i := 0; i < 8; i++ {
		<-ready
	}
	close(releaseTogether)
	finish()
	finish()
	workers.Wait()
	if used, _ := tracker.pool.Usage(); used != 0 {
		t.Fatal("concurrent consumer completion leaked bookkeeping or credits", used)
	}
}
