// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"hash"
	"io"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

// S3Store is bucket-bound. Metadata and payload share one atomic native object.
// Native replacement/deletion owns reclamation; there is no second object graph.
type S3Store interface {
	FilesystemStore
	GetRange(context.Context, ObjectID, uint64, uint64) ([]byte, ObjectInfo, error)
	PutFrom(context.Context, ObjectID, io.Reader, uint64, PutOptions) (ObjectInfo, error)
	GetRangeToMatching(context.Context, ObjectID, uint64, uint64, ReadCondition, io.Writer) (ObjectInfo, error)
	Delete(context.Context, ObjectID, DeleteOptions) error
	ScanObjects(context.Context, *ObjectID, uint32) ([]ObjectEntry, *ObjectID, error)
}

// ErrNativePayloadUnavailable requests bounded materialization through the
// ordinary object store when a private immutable native body cannot be adopted
// at its current location. The same request ID and predicates must be retained.
var ErrNativePayloadUnavailable = errors.New("native payload adoption unavailable at current location")

// NativePrefixPublisher is an optional opaque object reservation supplied by
// an embedding store. The format client creates prefix bytes; the publisher
// adopts those bytes and the received body through ordinary object admission.
// Publication is accepted/visible only; S3's outer store.Sync confirms durability.
// A failed precondition must leave the body reusable until Close.
type NativePrefixPublisher interface {
	PublishPrefix(context.Context, ObjectID, []byte, PutOptions) (ObjectInfo, error)
}
type S3 struct{ store S3Store }

func NewS3(store S3Store) *S3 {
	if fs, ok := store.(*filesystemNativeStore); ok {
		store = fs.Client
	}
	// Custom stores without Sync retain their historical durable-operation
	// contract. Actual native Clients and daemon adapters implement Sync and
	// must use accepted writes plus the explicit S3 publication fence.
	if fence, ok := store.(s3SyncStore); ok {
		store = &s3AcceptedStore{S3Store: store, fence: fence}
	}
	return &S3{store: store}
}

type S3Object struct {
	memory        *s3MetadataLease
	PublicRead    bool
	Schema        int
	Key           string
	Payload       ObjectID
	Size          uint64
	ETag          string
	Modified      time.Time
	Headers       map[string]string
	Metadata      map[string]string
	header        []byte
	PayloadOffset uint64
	Deleted       bool
}
type S3PutOptions struct {
	PublicRead         bool
	Headers, Metadata  map[string]string
	Checksums          map[string]string // algorithm (CRC32/CRC32C/SHA1/SHA256) -> base64
	SHA256, ContentMD5 string            // lowercase hex; empty means no supplied checksum
	IfMatch            string
	IfNoneMatch        bool
	// Used by durable multipart completion: all fields and native preconditions
	// remain identical across recovery, including after a later overwrite.
	Publication *PutOptions
	Modified    time.Time
	ETag        string
}

var ErrS3Format = errors.New("client: corrupt S3 metadata")
var ErrS3Checksum = errors.New("client: S3 payload checksum mismatch")

func S3MetadataID(key string) ObjectID { return sha256.Sum256([]byte("stqr:s3:meta:v1:\x00" + key)) }
func validS3Key(key string) bool       { return len(key) > 0 && len(key) <= 1024 && utf8.ValidString(key) }
func (s *S3) load(ctx context.Context, key string) (S3Object, ObjectInfo, error) {
	if !validS3Key(key) {
		return S3Object{}, ObjectInfo{}, ErrRange
	}
	for attempt := 0; attempt < 128; attempt++ {
		object, info, retry, err := s.loadS3Metadata(ctx, key)
		if !retry {
			return object, info, err
		}
	}
	return S3Object{}, ObjectInfo{}, ErrPrecondition
}
func (s *S3) loadS3Metadata(ctx context.Context, key string) (S3Object, ObjectInfo, bool, error) {
	return s.loadS3MetadataID(ctx, S3MetadataID(key), key)
}
func (s *S3) loadS3MetadataID(ctx context.Context, id ObjectID, key string) (S3Object, ObjectInfo, bool, error) {
	fixed, info, probe, err := s3MetadataGet(ctx, s.store, id, 0, 512)
	if err != nil {
		return S3Object{}, info, false, err
	}
	defer probe.Release()
	scratch, err := reserveS3Metadata(ctx, 1024)
	if err != nil {
		return S3Object{}, info, false, err
	}
	defer scratch.Release()
	if key == "" && (len(fixed) < 4 || string(fixed[:4]) != "STS3") {
		return S3Object{}, info, false, ErrNotFound
	}
	header, err := decodeS3Header(fixed)
	if err != nil {
		return S3Object{}, info, false, err
	}
	raw, next := fixed, info
	var source *s3MetadataLease
	if header.PayloadOffset > uint64(len(fixed)) {
		raw, next, source, err = s3MetadataGet(ctx, s.store, id, 0, header.PayloadOffset)
		if err != nil {
			return S3Object{}, next, false, err
		}
		defer source.Release()
		if next.Length != info.Length || len(raw) < S3HeaderSize || !bytes.Equal(raw[:S3HeaderSize], fixed[:S3HeaderSize]) {
			return S3Object{}, next, true, nil
		}
	}
	if uint64(len(raw)) < header.PayloadOffset {
		return S3Object{}, next, false, ErrS3Format
	}
	raw = raw[:header.PayloadOffset]

	cost, err := s3ObjectMetadataCost(raw)
	if err != nil {
		return S3Object{}, next, false, err
	}
	retained, err := reserveS3Metadata(ctx, cost)
	if err != nil {
		return S3Object{}, next, false, err
	}
	object, err := decodeS3Object(raw)
	if err != nil || key != "" && object.Key != key || S3MetadataID(object.Key) != id || object.Payload != id || object.PayloadOffset+object.Size != next.Length {
		retained.Release()
		return S3Object{}, next, false, ErrS3Format
	}
	object.header = append([]byte(nil), raw[:object.PayloadOffset]...)
	object.memory = retained
	return object, next, false, nil
}

func (s *S3) Head(ctx context.Context, key string) (S3Object, error) {
	o, _, err := s.load(ctx, key)
	if err == nil && o.Deleted {
		o.ReleaseMetadata()
		return S3Object{}, ErrNotFound
	}
	return o, err
}

// Stat reads only the fixed binary header, for listing and metadata-only
// control paths. It does not decode the variable key/header maps.
func (s *S3) Stat(ctx context.Context, key string) (S3Object, error) {
	if !validS3Key(key) {
		return S3Object{}, ErrRange
	}
	raw, info, source, err := s3MetadataGet(ctx, s.store, S3MetadataID(key), 0, S3HeaderSize)
	if err != nil {
		return S3Object{}, err
	}
	defer source.Release()
	retained, err := reserveS3Metadata(ctx, 512+uint64(len(key)+len(raw)))
	if err != nil {
		return S3Object{}, err
	}
	object, err := decodeS3Header(raw)
	if err == nil && (object.Payload != S3MetadataID(key) || object.PayloadOffset+object.Size != info.Length) {
		err = ErrS3Format
	}
	if err == nil && object.Deleted {
		err = ErrNotFound
	}
	if err != nil {
		retained.Release()
		return S3Object{}, err
	}
	object.Key = key
	object.header = append([]byte(nil), raw...)
	object.memory = retained
	return object, nil
}

// Put validates checksums before publishing the stable native object. Sources
// above16MiB must be immutable io.ReadSeekers; smaller one-shot input uses the
// bounded shared compatibility pool. Large rewindable bodies are not buffered.
func (s *S3) Put(ctx context.Context, key string, src io.Reader, size uint64, opt S3PutOptions) (published S3Object, resultErr error) {
	ctx, finish := s.beginWrite(ctx)
	defer func() {
		finish(&resultErr)
		if resultErr != nil {
			published.ReleaseMetadata()
			published = S3Object{}
		}
	}()
	parent := ctx
	ctx, finishMemory := MetadataMemoryScope(ctx)
	defer finishMemory()
	defer func() {
		if resultErr == nil {
			published, resultErr = retainS3Object(parent, published)
		}
	}()
	if !validS3Key(key) {
		return S3Object{}, ErrRange
	}
	cost, err := s3PutMetadataCost(key, opt)
	if err != nil {
		return S3Object{}, err
	}
	retained, err := reserveS3Metadata(ctx, cost)
	if err != nil {
		return S3Object{}, err
	}
	defer func() {
		if resultErr != nil {
			retained.Release()
		}
	}()
	native, _ := src.(NativePrefixPublisher)
	opt.Headers = copyS3Map(opt.Headers)
	opt.Metadata = copyS3Map(opt.Metadata)
	opt.Checksums = copyS3Map(opt.Checksums)
	// Validate before atomic publication; seekable sources use constant memory,
	// one-shot sources have the explicit compatibility memory bound.
	staged, err := newReplaySource(ctx, src, size)
	if err != nil {
		return S3Object{}, err
	}
	defer staged.Close()
	md := md5.New()
	writers := []io.Writer{md}
	checks := map[string]hash.Hash{}
	for algorithm := range opt.Checksums {
		h, e := S3Checksum(algorithm)
		if e != nil {
			return S3Object{}, e
		}
		checks[algorithm] = h
		writers = append(writers, h)
	}
	sha := checks["SHA256"]
	if opt.SHA256 != "" && sha == nil {
		sha = sha256.New()
		writers = append(writers, sha)
	}
	if size > uint64(^uint64(0)>>1) {
		return S3Object{}, ErrRange
	}
	n, err := io.CopyN(io.MultiWriter(writers...), contextReader{ctx, staged}, int64(size))
	if err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return S3Object{}, err
	}
	if uint64(n) != size {
		return S3Object{}, io.ErrUnexpectedEOF
	}
	for algorithm, h := range checks {
		expected, e := base64.StdEncoding.DecodeString(opt.Checksums[algorithm])
		if opt.Checksums[algorithm] != "" && (e != nil || !hmac.Equal(expected, h.Sum(nil))) {
			return S3Object{}, ErrS3Checksum
		}
		if opt.Headers == nil {
			opt.Headers = map[string]string{}
		}
		opt.Headers["X-Amz-Checksum-"+strings.ToLower(algorithm)] = base64.StdEncoding.EncodeToString(h.Sum(nil))
	}
	etag := hex.EncodeToString(md.Sum(nil))

	if opt.ContentMD5 != "" && !strings.EqualFold(opt.ContentMD5, etag) || opt.SHA256 != "" && !strings.EqualFold(opt.SHA256, hex.EncodeToString(sha.Sum(nil))) {
		return S3Object{}, ErrS3Checksum
	}
	o := S3Object{memory: retained, Schema: 2, PublicRead: opt.PublicRead, Key: key, Payload: S3MetadataID(key), Size: size, ETag: etag, Modified: time.Now().UTC(), Headers: opt.Headers, Metadata: opt.Metadata}
	if opt.ETag != "" {
		o.ETag = opt.ETag
	}
	if !opt.Modified.IsZero() {
		o.Modified = opt.Modified
	}
	raw, err := encodeS3Object(o)
	if err != nil {
		return o, err
	}
	if opt.Publication != nil {
		if opt.Publication.RequestID == (ID{}) || opt.Modified.IsZero() {
			return o, ErrRange
		}
		if _, err = staged.Seek(0, io.SeekStart); err != nil {
			return o, err
		}
		var e error
		if native != nil {
			_, e = native.PublishPrefix(ctx, o.Payload, raw, durableS3Publication(*opt.Publication))
		}
		if native == nil || errors.Is(e, ErrNativePayloadUnavailable) {
			combined, err := s3HeaderSource(raw, staged, size, ctx)
			if err != nil {
				return o, err
			}
			_, e = s.store.PutFrom(ctx, o.Payload, combined, uint64(len(raw))+size, durableS3Publication(*opt.Publication))
			_ = combined.Close()
		}
		o.header = append([]byte(nil), raw...)
		o.PayloadOffset = uint64(len(raw))
		return o, e
	}
	for attempt := 0; attempt < 128; attempt++ {
		old, info, err := s.load(ctx, key)
		absent := errors.Is(err, ErrNotFound)
		if err != nil && !absent {
			return o, err
		}
		if opt.IfNoneMatch && !absent && !old.Deleted || opt.IfMatch != "" && (absent || old.Deleted || opt.IfMatch != "*" && strings.Trim(opt.IfMatch, "\"") != old.ETag) {
			old.ReleaseMetadata()
			return o, ErrPrecondition
		}
		co := PutOptions{RequestID: NewRequestID(), Absent: absent}
		if !absent {
			co.ExpectedLength = &info.Length
			co.Compare = old.header
		}
		if _, err = staged.Seek(0, io.SeekStart); err != nil {
			return o, err
		}
		if native != nil {
			_, err = native.PublishPrefix(ctx, S3MetadataID(key), raw, co)
		}
		if native == nil || errors.Is(err, ErrNativePayloadUnavailable) {
			combined, e := s3HeaderSource(raw, staged, size, ctx)
			if e != nil {
				return o, e
			}
			_, err = s.store.PutFrom(ctx, S3MetadataID(key), combined, uint64(len(raw))+size, co)
			_ = combined.Close()
		}
		old.ReleaseMetadata()
		o.header = append([]byte(nil), raw...)
		o.PayloadOffset = uint64(len(raw))
		if errors.Is(err, ErrPrecondition) {
			continue
		}
		return o, err
	}
	return o, ErrPrecondition
}
func (s *S3) Delete(ctx context.Context, key string) (resultErr error) {
	ctx, finish := s.beginWrite(ctx)
	defer finish(&resultErr)
	for attempt := 0; attempt < 128; attempt++ {
		o, err := s.Stat(ctx, key)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		err = s.store.Delete(ctx, S3MetadataID(key), DeleteOptions{RequestID: NewRequestID(), ExpectedLength: uint64Pointer(o.PayloadOffset + o.Size), Compare: o.header})
		o.ReleaseMetadata()
		if errors.Is(err, ErrPrecondition) {
			continue
		}
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		return err
	}
	return ErrPrecondition
}

// ReadTo checks the native version before emitting any bytes. Callers can retry
// Head on ErrPrecondition; a snapshot already being copied cannot mix versions.
func (s *S3) ReadTo(ctx context.Context, o S3Object, off, length uint64, dst io.Writer) error {
	if off > o.Size || length > o.Size-off {
		return ErrRange
	}
	_, err := s.store.GetRangeToMatching(ctx, o.Payload, o.PayloadOffset+off, length, ReadCondition{Bytes: o.header, Length: uint64Pointer(o.PayloadOffset + o.Size)}, dst)
	return err
}

// Keys enumerates native live objects. No separately persisted name index can
// retain deleted names or lose discoverability around a crashed publication.
// Keys is the full archive API. Bound the returned array/string lifetime with
// MetadataMemoryScope and close that scope only after the archive consumer ends.
func (s *S3) Keys(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	var capacity *s3MetadataLease
	var keyCredits []*s3MetadataLease
	complete := false
	defer func() {
		if !complete {
			capacity.Release()
			for _, credit := range keyCredits {
				credit.Release()
			}
		}
	}()
	appendKey := func(key string) error {
		if len(keys) == cap(keys) {
			size := max(16, cap(keys)*2)
			credit, err := reserveS3Metadata(ctx, uint64(size)*16)
			if err != nil {
				return err
			}
			next := make([]string, len(keys), size)
			copy(next, keys)
			capacity.Release()
			capacity = credit
			keys = next
		}
		credit, err := reserveS3Metadata(ctx, uint64(len(key))+96)
		if err != nil {
			return err
		}
		keyCredits = append(keyCredits, credit)
		keys = append(keys, strings.Clone(key))
		return nil
	}
	var after *ObjectID
	for {
		scanContext, finishScan := MetadataMemoryScope(ctx)
		records, next, err := s.store.ScanObjects(scanContext, after, 128)
		if err != nil {
			finishScan()
			return nil, err
		}
		for _, record := range records {
			var object S3Object
			var retry bool
			for attempt := 0; attempt < 128; attempt++ {
				object, _, retry, err = s.loadS3MetadataID(ctx, record.ID, "")
				if !retry {
					break
				}
			}
			if retry {
				err = ErrPrecondition
			}
			if errors.Is(err, ErrNotFound) {
				continue
			}
			if err != nil {
				finishScan()
				return nil, err
			}
			if !object.Deleted && strings.HasPrefix(object.Key, prefix) {
				err = appendKey(object.Key)
			}
			object.ReleaseMetadata()
			if err != nil {
				finishScan()
				return nil, err
			}
		}
		finishScan()
		if next == nil {
			break
		}
		after = next
	}
	sort.Strings(keys)
	complete = true
	return keys, nil
}

func (s *S3) List(ctx context.Context, prefix string) ([]S3Object, error) {
	keysContext, finishKeys := MetadataMemoryScope(ctx)
	defer finishKeys()
	keys, err := s.Keys(keysContext, prefix)
	if err != nil {
		return nil, err
	}
	descriptor, err := reserveS3Metadata(ctx, uint64(len(keys))*256+128)
	if err != nil {
		return nil, err
	}
	out := make([]S3Object, 0, len(keys))
	complete := false
	defer func() {
		if !complete {
			descriptor.Release()
			for i := range out {
				out[i].ReleaseMetadata()
			}
		}
	}()
	for _, key := range keys {
		o, err := s.Head(ctx, key)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	complete = true
	return out, nil
}

func uint64Pointer(n uint64) *uint64 { return &n }

func durableS3Publication(opt PutOptions) PutOptions { opt.Accepted = false; return opt }
