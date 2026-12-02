// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"
)

type s3CreditedPageStore struct {
	multipartPageStore
	bytes uint64
}

func (s *s3CreditedPageStore) GetRange(ctx context.Context, id ObjectID, off, n uint64) ([]byte, ObjectInfo, error) {
	raw := s.data[id]
	if off > uint64(len(raw)) {
		return nil, ObjectInfo{}, ErrRange
	}
	count := min(n, uint64(len(raw))-off)
	if _, err := ReserveMetadataMemory(ctx, count+64); err != nil {
		return nil, ObjectInfo{}, err
	}
	s.bytes += count
	return bytes.Clone(raw[off : off+count]), ObjectInfo{Length: uint64(len(raw))}, nil
}
func (s *s3CreditedPageStore) ScanObjects(ctx context.Context, after *ObjectID, limit uint32) ([]ObjectEntry, *ObjectID, error) {
	if _, err := ReserveMetadataMemory(ctx, uint64(limit)*64); err != nil {
		return nil, nil, err
	}
	return s.multipartPageStore.ScanObjects(ctx, after, limit)
}
func s3PageStore(data map[ObjectID][]byte) *s3CreditedPageStore {
	store := &s3CreditedPageStore{multipartPageStore: multipartPageStore{data: data}}
	for id, raw := range data {
		store.records = append(store.records, ObjectEntry{ID: id, Info: ObjectInfo{Length: uint64(len(raw))}})
	}
	sort.Slice(store.records, func(i, j int) bool { return bytes.Compare(store.records[i].ID[:], store.records[j].ID[:]) < 0 })
	return store
}
func TestS3ListPageTopKAcrossHashPagesHasBoundedRawAndDecodedLifetime(t *testing.T) {
	data := map[ObjectID][]byte{}
	for i := 0; i < 600; i++ {
		key := fmt.Sprintf("object-%04d", i)
		data[S3MetadataID(key)] = s3MemoryObject(t, key)
	}
	store := s3PageStore(data)
	ctx, tracker := s3MemoryContext(64 << 10)
	page, err := NewS3(store).ListPage(ctx, S3ListPageOptions{Limit: 3})
	if err != nil {
		t.Fatal(err)
	}
	if !page.Truncated || len(page.Entries) != 3 {
		t.Fatal("missing page", page)
	}
	for i, entry := range page.Entries {
		if entry.Key != fmt.Sprintf("object-%04d", i) {
			t.Fatal("selected native hash order instead of key order", entry.Key)
		}
	}
	if store.bytes <= 64<<10 || store.scans < 2 {
		t.Fatal("test did not exceed cumulative request capacity", store.bytes, store.scans)
	}
	if tracker.peak > 48<<10 {
		t.Fatal("enumeration retained discarded raw/decoded metadata", tracker.peak)
	}
	page.Release()
	page.Release()
	if used, _ := tracker.pool.Usage(); used != 0 {
		t.Fatal("page leaked metadata", used)
	}
}
func TestS3ListPageDelimiterMarkerAndLimit(t *testing.T) {
	data := map[ObjectID][]byte{}
	for _, key := range []string{"a/one", "a/two", "b/three", "c", "d", "a"} {
		data[S3MetadataID(key)] = s3MemoryObject(t, key)
	}
	api := NewS3(s3PageStore(data))
	ctx, tracker := s3MemoryContext(64 << 10)
	marker := ""
	for i, want := range [][]string{{"a", "a/"}, {"b/", "c"}, {"d"}} {
		page, err := api.ListPage(ctx, S3ListPageOptions{Limit: 2, Delimiter: "/", Marker: marker})
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Entries) != len(want) || page.Truncated != (i < 2) {
			page.Release()
			t.Fatal("pagination bounds", i)
		}
		for j, key := range want {
			if page.Entries[j].Key != key {
				page.Release()
				t.Fatal(page.Entries[j].Key, key)
			}
		}
		marker = page.Entries[len(page.Entries)-1].Key
		page.Release()
	}
	if _, err := api.ListPage(ctx, S3ListPageOptions{Limit: 1001}); err != ErrRange {
		t.Fatal("unbounded top-K accepted", err)
	}
	if used, _ := tracker.pool.Usage(); used != 0 {
		t.Fatal("page sequence leaked", used)
	}
}
func TestS3ListPageUploadsKeepNoPartArrays(t *testing.T) {
	data := map[ObjectID][]byte{}
	for i := 0; i < 200; i++ {
		u := S3Upload{ID: fmt.Sprintf("%032x", i+1), Key: fmt.Sprintf("upload-%04d", i), Owner: "mine", Created: time.Unix(1, 0), Updated: time.Unix(1, 0)}
		for part := 1; part <= 150; part++ {
			u.Parts = append(u.Parts, S3Part{Number: uint32(part), ETag: strings.Repeat("0", 32)})
		}
		raw, err := encodeS3Upload(u)
		if err != nil {
			t.Fatal(err)
		}
		id, _ := s3UploadID(u.ID)
		data[id] = raw
	}
	store := s3PageStore(data)
	ctx, tracker := s3MemoryContext(64 << 10)
	page, err := NewS3(store).UploadsListPage(ctx, S3UploadPageOptions{Owner: "mine", Limit: 4})
	if err != nil {
		t.Fatal(err)
	}
	if !page.Truncated || len(page.Entries) != 4 {
		t.Fatal("missing uploads page")
	}
	for i, entry := range page.Entries {
		if entry.Key != fmt.Sprintf("upload-%04d", i) || len(entry.Upload.Parts) != 0 {
			t.Fatal("listing decoded or retained Parts", entry.Key)
		}
	}
	if store.bytes <= 64<<10 {
		t.Fatal("fixture did not exceed aggregate cap")
	}
	page.Release()
	if used, _ := tracker.pool.Usage(); used != 0 {
		t.Fatal("upload enumeration leaked", used)
	}
}

func TestS3ListPageUploadsOwnerDelimiterAndIDMarker(t *testing.T) {
	data := map[ObjectID][]byte{}
	fixtures := []struct {
		key, owner string
		state      uint32
	}{{"same", "mine", S3UploadOpen}, {"same", "mine", S3UploadOpen}, {"same", "other", S3UploadOpen}, {"a/one", "mine", S3UploadOpen}, {"a/two", "mine", S3UploadOpen}, {"z", "mine", S3UploadOpen}, {"receipt", "mine", S3UploadDone}}
	for i, f := range fixtures {
		u := S3Upload{ID: fmt.Sprintf("%032x", i+1), Key: f.key, Owner: f.owner, State: f.state}
		raw, err := encodeS3Upload(u)
		if err != nil {
			t.Fatal(err)
		}
		id, _ := s3UploadID(u.ID)
		data[id] = raw
	}
	store := s3PageStore(data)
	api := NewS3(store)
	ctx, tracker := s3MemoryContext(64 << 10)
	page, err := api.UploadsListPage(ctx, S3UploadPageOptions{Owner: "mine", Delimiter: "/", Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if !page.Truncated || len(page.Entries) != 2 || page.Entries[0].Key != "a/" || !page.Entries[0].Prefix || page.Entries[1].Key != "same" || page.Entries[1].Upload.ID != fmt.Sprintf("%032x", 1) {
		page.Release()
		t.Fatal("wrong owner/delimiter/ID ordering")
	}
	page.Release()
	page, err = api.UploadsListPage(ctx, S3UploadPageOptions{Owner: "mine", Delimiter: "/", KeyMarker: "same", IDMarker: fmt.Sprintf("%032x", 1), Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if page.Truncated || len(page.Entries) != 2 || page.Entries[0].Upload.ID != fmt.Sprintf("%032x", 2) || page.Entries[1].Key != "z" {
		page.Release()
		t.Fatal("lost same-key upload marker ordering")
	}
	page.Release()
	scans := store.scans
	page, err = api.UploadsListPage(ctx, S3UploadPageOptions{Owner: "mine", Limit: 0})
	if err != nil {
		t.Fatal(err)
	}
	page.Release()
	if store.scans != scans {
		t.Fatal("zero-result query scanned inventory")
	}
	if _, err := api.UploadsListPage(ctx, S3UploadPageOptions{Limit: 1001}); err != ErrRange {
		t.Fatal("unbounded upload selection", err)
	}
	if used, _ := tracker.pool.Usage(); used != 0 {
		t.Fatal("upload marker pagination leaked metadata", used)
	}
}

func TestS3ListPageArchiveKeysUsesOneInventoryPass(t *testing.T) {
	data := map[ObjectID][]byte{}
	for i := 0; i < 1200; i++ {
		key := fmt.Sprintf("archive-%04d", i)
		data[S3MetadataID(key)] = s3MemoryObject(t, key)
	}
	store := s3PageStore(data)
	parent, tracker := s3MemoryContext(2 << 20)
	ctx, finish := MetadataMemoryScope(parent)
	keys, err := NewS3(store).Keys(ctx, "archive-")
	if err != nil {
		finish()
		t.Fatal(err)
	}
	if len(keys) != 1200 || keys[0] != "archive-0000" || keys[1199] != "archive-1199" {
		finish()
		t.Fatal("archive keys lost sorting/content")
	}
	if store.scans != 10 {
		finish()
		t.Fatal("archive rescanned full inventory per name page", store.scans)
	}
	if used, _ := tracker.pool.Usage(); used == 0 {
		finish()
		t.Fatal("returned archive array/string lifetime was not owned")
	}
	finish()
	if used, _ := tracker.pool.Usage(); used != 0 {
		t.Fatal("archive consumer cleanup leaked", used)
	}
}
