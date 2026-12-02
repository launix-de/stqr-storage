// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"encoding/binary"
	"errors"
	"sort"
	"strings"
	"time"
)

// Pages retain only the lexicographically smallest limit+1 selected entries,
// independently of native hash order. Enumeration is explicit, bounded by one
// inventory page plus the selected page, never an all-key/all-upload archive.
type S3ListPageOptions struct {
	Prefix, Delimiter, Marker string
	Limit                     int
}
type S3ListEntry struct {
	Key    string
	Prefix bool
	Object S3Object
}
type S3ObjectPage struct {
	Entries   []S3ListEntry
	Truncated bool
	memory    *s3MetadataLease
}

func (p *S3ObjectPage) Release() {
	if p != nil {
		for i := range p.Entries {
			p.Entries[i].Object.ReleaseMetadata()
		}
		p.memory.Release()
	}
}
func listKey(key, prefix, delimiter string) (string, bool) {
	if delimiter != "" {
		if i := strings.Index(strings.TrimPrefix(key, prefix), delimiter); i >= 0 {
			return key[:len(prefix)+i+len(delimiter)], true
		}
	}
	return key, false
}
func (s *S3) ListPage(ctx context.Context, opt S3ListPageOptions) (_ *S3ObjectPage, err error) {
	if opt.Limit < 0 || opt.Limit > 1000 {
		return nil, ErrRange
	}
	memory, err := reserveS3Metadata(ctx, uint64(opt.Limit+1)*256+256)
	if err != nil {
		return nil, err
	}
	page := &S3ObjectPage{Entries: make([]S3ListEntry, 0, opt.Limit+1), memory: memory}
	defer func() {
		if err != nil {
			page.Release()
		}
	}()
	if opt.Limit == 0 {
		return page, nil
	}
	var after *ObjectID
	for {
		scoped, release := MetadataMemoryScope(ctx)
		records, next, e := s.store.ScanObjects(scoped, after, 128)
		if e != nil {
			release()
			return nil, e
		}
		for _, record := range records {
			var object S3Object
			var retry bool
			for attempt := 0; attempt < 128; attempt++ {
				object, _, retry, e = s.loadS3MetadataID(ctx, record.ID, "")
				if !retry {
					break
				}
			}
			if retry {
				e = ErrPrecondition
			}
			if errors.Is(e, ErrNotFound) {
				continue
			}
			if e != nil {
				release()
				return nil, e
			}
			if object.Deleted || !strings.HasPrefix(object.Key, opt.Prefix) {
				object.ReleaseMetadata()
				continue
			}
			key, prefix := listKey(object.Key, opt.Prefix, opt.Delimiter)
			if key <= opt.Marker {
				object.ReleaseMetadata()
				continue
			}
			index := sort.Search(len(page.Entries), func(i int) bool { return page.Entries[i].Key >= key })
			if index < len(page.Entries) && page.Entries[index].Key == key || index >= opt.Limit+1 {
				object.ReleaseMetadata()
				continue
			}
			if prefix {
				credit, e := reserveS3Metadata(ctx, uint64(len(key))+256)
				if e != nil {
					object.ReleaseMetadata()
					release()
					return nil, e
				}
				key = strings.Clone(key)
				object.ReleaseMetadata()
				object = S3Object{memory: credit}
			}
			if len(page.Entries) == opt.Limit+1 {
				page.Entries[len(page.Entries)-1].Object.ReleaseMetadata()
				page.Entries = page.Entries[:len(page.Entries)-1]
			}
			page.Entries = append(page.Entries, S3ListEntry{})
			copy(page.Entries[index+1:], page.Entries[index:])
			page.Entries[index] = S3ListEntry{Key: key, Prefix: prefix, Object: object}
		}
		release()
		if next == nil {
			break
		}
		after = next
	}
	if len(page.Entries) > opt.Limit {
		page.Truncated = true
		page.Entries[len(page.Entries)-1].Object.ReleaseMetadata()
		page.Entries = page.Entries[:opt.Limit]
	}
	return page, nil
}

type S3UploadPageOptions struct {
	Prefix, Delimiter, KeyMarker, IDMarker, Owner string
	Admin                                         bool
	Limit                                         int
}
type S3UploadListEntry struct {
	Key    string
	Prefix bool
	Upload S3Upload
}
type S3UploadPage struct {
	Entries   []S3UploadListEntry
	Truncated bool
	memory    *s3MetadataLease
}

func (p *S3UploadPage) Release() {
	if p != nil {
		for i := range p.Entries {
			p.Entries[i].Upload.ReleaseMetadata()
		}
		p.memory.Release()
	}
}

// Listing needs only upload identity/owner/time, never its Parts maps. Read a
// progressively bounded prefix and stop before the variable maps/part array.
func (s *S3) listUploadMetadata(ctx context.Context, oid ObjectID) (S3Upload, error) {
	for n := uint64(2048); ; n = min(n*2, uint64(s3UploadMetadataLimit)) {
		raw, info, source, err := s3MetadataGet(ctx, s.store, oid, 0, n)
		if err != nil {
			return S3Upload{}, err
		}
		if len(raw) < s3UploadHeader || string(raw[:4]) != "STMU" {
			source.Release()
			return S3Upload{}, ErrNotFound
		}
		meta := uint64(s3UploadHeader) + uint64(binary.LittleEndian.Uint32(raw[12:16]))
		if meta > uint64(s3UploadMetadataLimit) || meta > info.Length {
			source.Release()
			return S3Upload{}, ErrS3Format
		}
		data := raw[s3UploadHeader:min(uint64(len(raw)), meta)]
		d := Decoder{B: data}
		id, key, owner := d.Blob(), d.Blob(), d.Blob()
		if d.Err != nil {
			source.Release()
			if n >= meta || n >= s3UploadMetadataLimit {
				return S3Upload{}, ErrS3Format
			}
			continue
		}
		credit, err := reserveS3Metadata(ctx, uint64(len(id)+len(key)+len(owner))+512)
		if err != nil {
			source.Release()
			return S3Upload{}, err
		}
		u := S3Upload{ID: string(id), Key: string(key), Owner: string(owner), State: binary.LittleEndian.Uint32(raw[8:12]), Created: time.Unix(0, int64(binary.LittleEndian.Uint64(raw[24:32]))).UTC(), memory: credit}
		source.Release()
		candidate, e := s3UploadID(u.ID)
		if e != nil || candidate != oid || !validS3Key(u.Key) || u.State > S3UploadFailed {
			u.ReleaseMetadata()
			return S3Upload{}, ErrS3Format
		}
		return u, nil
	}
}
func (s *S3) UploadsListPage(ctx context.Context, opt S3UploadPageOptions) (_ *S3UploadPage, err error) {
	if opt.Limit < 0 || opt.Limit > 1000 {
		return nil, ErrRange
	}
	credit, err := reserveS3Metadata(ctx, uint64(opt.Limit+1)*512+256)
	if err != nil {
		return nil, err
	}
	page := &S3UploadPage{Entries: make([]S3UploadListEntry, 0, opt.Limit+1), memory: credit}
	defer func() {
		if err != nil {
			page.Release()
		}
	}()
	if opt.Limit == 0 {
		return page, nil
	}
	var after *ObjectID
	for {
		scoped, release := MetadataMemoryScope(ctx)
		records, next, e := s.store.ScanObjects(scoped, after, 128)
		if e != nil {
			release()
			return nil, e
		}
		for _, record := range records {
			u, e := s.listUploadMetadata(ctx, record.ID)
			if errors.Is(e, ErrNotFound) {
				continue
			}
			if e != nil {
				release()
				return nil, e
			}
			if u.State != S3UploadOpen && u.State != S3UploadPublishing || !opt.Admin && u.Owner != opt.Owner || !strings.HasPrefix(u.Key, opt.Prefix) || u.Key < opt.KeyMarker || u.Key == opt.KeyMarker && (opt.IDMarker == "" || u.ID <= opt.IDMarker) {
				u.ReleaseMetadata()
				continue
			}
			key, prefix := listKey(u.Key, opt.Prefix, opt.Delimiter)
			if prefix && key <= opt.KeyMarker {
				u.ReleaseMetadata()
				continue
			}
			index := sort.Search(len(page.Entries), func(i int) bool {
				entry := page.Entries[i]
				return entry.Key > key || entry.Key == key && (prefix || entry.Upload.ID >= u.ID)
			})
			if index < len(page.Entries) && page.Entries[index].Key == key && prefix || index >= opt.Limit+1 {
				u.ReleaseMetadata()
				continue
			}
			if prefix {
				retained, e := reserveS3Metadata(ctx, uint64(len(key))+256)
				if e != nil {
					u.ReleaseMetadata()
					release()
					return nil, e
				}
				key = strings.Clone(key)
				u.ReleaseMetadata()
				u = S3Upload{memory: retained}
			}
			if len(page.Entries) == opt.Limit+1 {
				page.Entries[len(page.Entries)-1].Upload.ReleaseMetadata()
				page.Entries = page.Entries[:len(page.Entries)-1]
			}
			page.Entries = append(page.Entries, S3UploadListEntry{})
			copy(page.Entries[index+1:], page.Entries[index:])
			page.Entries[index] = S3UploadListEntry{Key: key, Prefix: prefix, Upload: u}
		}
		release()
		if next == nil {
			break
		}
		after = next
	}
	if len(page.Entries) > opt.Limit {
		page.Truncated = true
		page.Entries[len(page.Entries)-1].Upload.ReleaseMetadata()
		page.Entries = page.Entries[:opt.Limit]
	}
	return page, nil
}
