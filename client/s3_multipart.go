// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"syscall"
	"time"
)

const (
	S3UploadOpen uint32 = iota
	S3UploadPublishing
	S3UploadDone
	S3UploadFailed
)
const s3UploadHeader = 32
const s3UploadMetadataLimit = 4 << 20

var ErrS3Upload = errors.New("client: no such multipart upload")
var ErrS3Part = errors.New("client: invalid multipart part")
var ErrS3PartOrder = errors.New("client: invalid multipart part order")
var ErrS3PartSmall = errors.New("client: multipart part smaller than 5 MiB")
var ErrS3UploadBusy = errors.New("client: multipart completion in progress")

type S3Part struct {
	memory    *s3MetadataLease
	Number    uint32
	Size      uint64
	ETag      string
	Modified  time.Time
	Checksums map[string]string
}
type S3CompletedPart struct {
	Number    uint32
	ETag      string
	Checksums map[string]string
}
type S3Upload struct {
	memory                     *s3MetadataLease
	PublicRead                 bool
	ID, Key, Owner             string
	State                      uint32
	Created, Updated           time.Time
	Headers, Metadata          map[string]string
	Algorithm, ChecksumType    string
	Parts                      []S3Part
	Selected                   []uint32
	Recipe                     [32]byte
	Publication                PutOptions
	PublishTime                time.Time
	FinalChecksums             map[string]string
	ResultETag                 string
	ResultSize                 uint64
	ResultHeaders              map[string]string
	PayloadOffset, PayloadSize uint64
	header                     []byte
	storedLength               uint64
}

// S3UploadObjectID identifies the opaque native object holding a multipart upload.
// Storage routing may use it without decoding upload metadata.
func S3UploadObjectID(id string) (ObjectID, error) { return s3UploadID(id) }
func s3UploadID(id string) (ObjectID, error) {
	b, e := hex.DecodeString(id)
	if e != nil || len(b) != 16 || id != strings.ToLower(id) {
		return ObjectID{}, ErrS3Upload
	}
	return sha256.Sum256([]byte("stqr:s3:upload:v1:\x00" + id)), nil
}
func s3WriteMap(e *Encoder, m map[string]string) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	e.V(uint64(len(keys)))
	for _, k := range keys {
		e.Text(k)
		e.Text(m[k])
	}
}
func s3ReadMap(d *Decoder) map[string]string {
	n := d.Count(4096)
	if d.Err != nil || n > len(d.B)/3 {
		d.Err = ErrS3Format
		return nil
	}
	m := make(map[string]string, n)
	previous := ""
	for ; n > 0; n-- {
		k, v := d.Text(), d.Text()
		if k == "" || previous != "" && k <= previous {
			d.Err = ErrS3Format
		}
		m[k] = v
		previous = k
	}
	return m
}
func encodeS3Upload(u S3Upload) ([]byte, error) {
	e := Encoder{B: []byte("STMU")}
	e.U16(2)
	if u.PublicRead {
		e.U16(1)
	} else {
		e.U16(0)
	}
	e.U32(u.State)
	e.U32(0)
	e.U64(uint64(u.Updated.UnixNano()))
	e.U64(uint64(u.Created.UnixNano()))
	e.Text(u.ID)
	e.Text(u.Key)
	e.Text(u.Owner)
	s3WriteMap(&e, u.Headers)
	s3WriteMap(&e, u.Metadata)
	e.Text(u.Algorithm)
	e.Text(u.ChecksumType)
	e.V(uint64(len(u.Parts)))
	for _, p := range u.Parts {
		e.U32(p.Number)
		e.U64(p.Size)
		e.Text(p.ETag)
		e.U64(uint64(p.Modified.UnixNano()))
		s3WriteMap(&e, p.Checksums)
	}
	e.V(uint64(len(u.Selected)))
	for _, n := range u.Selected {
		e.U32(n)
	}
	e.B = append(e.B, u.Recipe[:]...)
	e.ID(u.Publication.RequestID)
	e.Bool(u.Publication.Absent)
	e.Bool(u.Publication.ExpectedLength != nil)
	if u.Publication.ExpectedLength != nil {
		e.U64(*u.Publication.ExpectedLength)
	}
	e.Bool(u.Publication.Compare != nil)
	if u.Publication.Compare != nil {
		e.U64(u.Publication.CompareOffset)
		e.Blob(u.Publication.Compare)
	}
	e.U64(uint64(u.PublishTime.UnixNano()))
	s3WriteMap(&e, u.FinalChecksums)
	e.Text(u.ResultETag)
	e.U64(u.ResultSize)
	s3WriteMap(&e, u.ResultHeaders)
	if len(e.B) > s3UploadMetadataLimit {
		return nil, ErrRange
	}
	putU32(e.B[12:16], uint32(len(e.B)-s3UploadHeader))
	return e.B, nil
}
func putU32(b []byte, n uint32) {
	for i := 0; i < 4; i++ {
		b[i] = byte(n >> (8 * i))
	}
}
func decodeS3Upload(raw []byte, info ObjectInfo) (S3Upload, error) {
	var u S3Upload
	d := Decoder{B: raw}
	if string(d.Take(4)) != "STMU" || d.U16() != 2 {
		return u, ErrS3Format
	}
	flags := d.U16()
	if flags&^uint16(1) != 0 {
		return u, ErrS3Format
	}
	u.PublicRead = flags&1 != 0
	u.State = d.U32()
	size := d.U32()
	u.Updated = time.Unix(0, int64(d.U64())).UTC()
	u.Created = time.Unix(0, int64(d.U64())).UTC()
	if size > s3UploadMetadataLimit-s3UploadHeader || uint64(s3UploadHeader)+uint64(size) > uint64(len(raw)) {
		return u, ErrS3Format
	}
	d.B = d.B[:size]
	u.PayloadOffset = uint64(s3UploadHeader) + uint64(size)
	u.ID = d.Text()
	u.Key = d.Text()
	u.Owner = d.Text()
	u.Headers = s3ReadMap(&d)
	u.Metadata = s3ReadMap(&d)
	u.Algorithm = d.Text()
	u.ChecksumType = d.Text()
	parts := d.Count(10000)
	if d.Err != nil || parts > len(d.B)/54 {
		return u, ErrS3Format
	}
	u.Parts = make([]S3Part, 0, parts)
	for n := parts; n > 0; n-- {
		p := S3Part{Number: d.U32(), Size: d.U64(), ETag: d.Text(), Modified: time.Unix(0, int64(d.U64())).UTC(), Checksums: s3ReadMap(&d)}
		if p.Number == 0 || p.Number > 10000 || len(u.Parts) > 0 && u.Parts[len(u.Parts)-1].Number >= p.Number || p.Size > 5<<30 || len(p.ETag) != 32 {
			return u, ErrS3Format
		}
		u.PayloadSize += p.Size
		u.Parts = append(u.Parts, p)
	}
	selected := d.Count(10000)
	if d.Err != nil || selected > len(d.B)/4 {
		return u, ErrS3Format
	}
	u.Selected = make([]uint32, selected)
	for i := range u.Selected {
		u.Selected[i] = d.U32()
	}
	copy(u.Recipe[:], d.Take(32))
	u.Publication.RequestID = d.ID()
	u.Publication.Absent = d.Bool()
	if d.Bool() {
		v := d.U64()
		u.Publication.ExpectedLength = &v
	}
	if d.Bool() {
		u.Publication.CompareOffset = d.U64()
		u.Publication.Compare = append([]byte{}, d.Blob()...)
	}
	u.PublishTime = time.Unix(0, int64(d.U64())).UTC()
	u.FinalChecksums = s3ReadMap(&d)
	u.ResultETag = d.Text()
	u.ResultSize = d.U64()
	u.ResultHeaders = s3ReadMap(&d)
	u.header = append([]byte(nil), raw[:u.PayloadOffset]...)
	u.storedLength = info.Length
	if d.Done() != nil || !validS3Key(u.Key) || u.State > S3UploadFailed || u.PayloadSize+u.PayloadOffset != info.Length {
		return u, ErrS3Format
	}
	if _, e := s3UploadID(u.ID); e != nil {
		return u, ErrS3Format
	}
	return u, nil
}
func (s *S3) readUpload(ctx context.Context, oid ObjectID) (S3Upload, error) {
	for attempt := 0; attempt < 128; attempt++ {
		u, retry, err := s.readUploadAttempt(ctx, oid)
		if !retry {
			return u, err
		}
	}
	return S3Upload{}, ErrPrecondition
}
func (s *S3) readUploadAttempt(ctx context.Context, oid ObjectID) (S3Upload, bool, error) {
	header, info, probe, err := s3MetadataGet(ctx, s.store, oid, 0, 512)
	if errors.Is(err, ErrNotFound) {
		err = ErrS3Upload
	}
	if err != nil {
		return S3Upload{}, false, err
	}
	defer probe.Release()
	if len(header) < s3UploadHeader || string(header[:4]) != "STMU" {
		return S3Upload{}, false, ErrS3Format
	}
	size := binary.LittleEndian.Uint32(header[12:16])
	if size > s3UploadMetadataLimit-s3UploadHeader {
		return S3Upload{}, false, ErrS3Format
	}
	length := s3UploadHeader + uint64(size)
	raw, next := header, info
	var source *s3MetadataLease
	if length > uint64(len(header)) {
		raw, next, source, err = s3MetadataGet(ctx, s.store, oid, 0, length)
		if errors.Is(err, ErrNotFound) {
			err = ErrS3Upload
		}
		if err != nil {
			return S3Upload{}, false, err
		}
		defer source.Release()
		if next.Length != info.Length || len(raw) < s3UploadHeader || !bytes.Equal(header[:s3UploadHeader], raw[:s3UploadHeader]) {
			return S3Upload{}, true, nil
		}
	}
	if uint64(len(raw)) < length {
		return S3Upload{}, false, ErrS3Format
	}
	raw = raw[:length]

	cost, err := s3UploadMetadataCost(raw)
	if err != nil {
		return S3Upload{}, false, err
	}
	retained, err := reserveS3Metadata(ctx, cost)
	if err != nil {
		return S3Upload{}, false, err
	}
	u, err := decodeS3Upload(raw, next)
	if err != nil {
		retained.Release()
		return S3Upload{}, false, err
	}
	u.memory = retained
	return u, false, nil
}

func (s *S3) Multipart(ctx context.Context, id string) (S3Upload, error) {
	oid, e := s3UploadID(id)
	if e != nil {
		return S3Upload{}, e
	}
	u, e := s.readUpload(ctx, oid)
	if e == nil && u.ID != id {
		u.ReleaseMetadata()
		return S3Upload{}, ErrS3Format
	}
	return u, e
}

// NativeComposeRange addresses either the unpublished received body or a
// conditional range of the previous serialized object with the same ID. The
// format supplies opaque byte ranges; native storage need not parse S3 data.
type NativeComposeRange struct {
	Body           bool
	Offset, Length uint64
}

// NativeComposePublisher retains same-key native ranges rather than rewriting
// every earlier multipart body. The previous object is guarded by PutOptions.
// Publication remains accepted-only; the outer S3 write boundary fences it.
type NativeComposePublisher interface {
	PublishComposition(context.Context, ObjectID, []byte, []NativeComposeRange, PutOptions) (ObjectInfo, error)
}

func (s *S3) saveUpload(ctx context.Context, u S3Upload, body io.Reader, absent bool) (S3Upload, error) {
	return s.saveUploadComposition(ctx, u, body, absent, nil, nil)
}
func (s *S3) saveUploadComposition(ctx context.Context, u S3Upload, body io.Reader, absent bool, native NativeComposePublisher, ranges []NativeComposeRange) (S3Upload, error) {
	cost, e := s3UploadEncodeCost(u)
	if e != nil {
		return u, e
	}
	retained, e := reserveS3Metadata(ctx, cost)
	if e != nil {
		return u, e
	}
	success := false
	defer func() {
		if !success {
			retained.Release()
		}
	}()
	raw, e := encodeS3Upload(u)
	if e != nil {
		return u, e
	}
	oid, _ := s3UploadID(u.ID)
	opt := PutOptions{RequestID: NewRequestID(), Absent: absent}
	if !absent {
		opt.ExpectedLength = uint64Pointer(u.storedLength)
		opt.Compare = u.header
	}
	if native != nil {
		_, e = native.PublishComposition(ctx, oid, raw, ranges, opt)
	}
	if native == nil || errors.Is(e, ErrNativePayloadUnavailable) {
		combined, err := s3HeaderSource(raw, body, u.PayloadSize, ctx)
		if err != nil {
			return u, err
		}
		defer combined.Close()
		_, e = s.store.PutFrom(ctx, oid, combined, uint64(len(raw))+u.PayloadSize, opt)
	}
	if e != nil {
		return u, e
	}
	u.storedLength = uint64(len(raw)) + u.PayloadSize
	u.header = append([]byte(nil), raw...)
	u.PayloadOffset = uint64(len(raw))
	u.memory = retained
	success = true
	return u, e
}
func (s *S3) CreateMultipart(ctx context.Context, key, owner, algorithm, checksumType string, opt S3PutOptions) (published S3Upload, resultErr error) {
	ctx, finish := s.beginWrite(ctx)
	defer func() {
		finish(&resultErr)
		if resultErr != nil {
			published.ReleaseMetadata()
			published = S3Upload{}
		}
	}()
	if !validS3Key(key) {
		return S3Upload{}, ErrRange
	}
	if algorithm != "" {
		if _, e := S3Checksum(algorithm); e != nil {
			return S3Upload{}, e
		}
		if checksumType == "" {
			checksumType = "COMPOSITE"
			if algorithm == "CRC64NVME" {
				checksumType = "FULL_OBJECT"
			}
		}
		if checksumType != "COMPOSITE" && checksumType != "FULL_OBJECT" || algorithm == "CRC64NVME" && checksumType != "FULL_OBJECT" || checksumType == "FULL_OBJECT" && algorithm != "CRC64NVME" && algorithm != "CRC32" && algorithm != "CRC32C" {
			return S3Upload{}, ErrRange
		}
	} else if checksumType != "" {
		return S3Upload{}, ErrRange
	}
	now := time.Now().UTC()
	u := S3Upload{PublicRead: opt.PublicRead, ID: NewRequestID().String(), Key: key, Owner: owner, Created: now, Updated: now, Headers: opt.Headers, Metadata: opt.Metadata, Algorithm: algorithm, ChecksumType: checksumType}
	return s.saveUpload(ctx, u, strings.NewReader(""), true)
}

// MultipartPrefixBound returns a bounded native prefix reservation hint. It
// includes space for one new part and checksum metadata. Concurrent additions
// may outgrow the hint; publication must then fail without changing the upload
// so the caller can retry with a fresh hint rather than copy received bodies.
func (s *S3) MultipartPrefixBound(ctx context.Context, id string) (uint64, error) {
	u, err := s.Multipart(ctx, id)
	if err != nil {
		return 0, err
	}
	defer u.ReleaseMetadata()
	if u.State != S3UploadOpen {
		return 0, ErrS3UploadBusy
	}
	return min(uint64(s3UploadMetadataLimit), max(uint64(64<<10), uint64(len(u.header))+4096)), nil
}

func (s *S3) uploadSnapshot(ctx context.Context, u S3Upload) (*conditionalS3Source, error) {
	oid, err := s3UploadID(u.ID)
	if err != nil {
		return nil, err
	}
	return &conditionalS3Source{ctx: ctx, store: s.store, id: oid, condition: ReadCondition{Bytes: append([]byte(nil), u.header...), Length: uint64Pointer(u.PayloadOffset + u.PayloadSize)}, offset: u.PayloadOffset, length: u.PayloadSize}, nil
}
func copyS3Map(m map[string]string) map[string]string {
	n := map[string]string{}
	for k, v := range m {
		n[k] = v
	}
	return n
}
func (s *S3) UploadPart(ctx context.Context, id string, number uint32, src io.Reader, size uint64, opt S3PutOptions) (published S3Part, resultErr error) {
	ctx, finish := s.beginWrite(ctx)
	defer func() {
		finish(&resultErr)
		if resultErr != nil {
			published.ReleaseMetadata()
			published = S3Part{}
		}
	}()
	parent := ctx
	ctx, finishMemory := MetadataMemoryScope(ctx)
	defer finishMemory()
	defer func() {
		if resultErr == nil {
			published, resultErr = retainS3Part(parent, published)
		}
	}()
	optionCost, err := s3PutMetadataCost("", opt)
	if err != nil {
		return S3Part{}, err
	}
	if _, err := reserveS3Metadata(ctx, optionCost); err != nil {
		return S3Part{}, err
	}
	if number == 0 || number > 10000 || size > 5<<30 {
		return S3Part{}, ErrRange
	}
	native, _ := src.(NativeComposePublisher)
	f, e := newReplaySource(ctx, src, size)
	if e != nil {
		return S3Part{}, e
	}
	defer f.Close()
	md := md5.New()
	hashes := map[string]string{}
	writers := []io.Writer{md}
	u, e := s.Multipart(ctx, id)
	if e != nil {
		return S3Part{}, e
	}
	if u.State != S3UploadOpen {
		return S3Part{}, ErrS3UploadBusy
	}
	algorithms := copyS3Map(opt.Checksums)
	if u.Algorithm != "" {
		if _, ok := algorithms[u.Algorithm]; !ok {
			algorithms[u.Algorithm] = ""
		}
	}
	sums := map[string]interface{ Sum([]byte) []byte }{}
	for algo := range algorithms {
		h, e := S3Checksum(algo)
		if e != nil {
			return S3Part{}, e
		}
		writers = append(writers, h)
		sums[algo] = h
	}
	sha := sums["SHA256"]
	if opt.SHA256 != "" && sha == nil {
		h := sha256.New()
		sha = h
		writers = append(writers, h)
	}
	if _, e = io.CopyN(io.MultiWriter(writers...), contextReader{ctx, f}, int64(size)); e != nil {
		return S3Part{}, e
	}
	for algo, h := range sums {
		value := base64.StdEncoding.EncodeToString(h.Sum(nil))
		if algorithms[algo] != "" && algorithms[algo] != value {
			return S3Part{}, ErrS3Checksum
		}
		hashes[algo] = value
	}
	etag := hex.EncodeToString(md.Sum(nil))
	if opt.SHA256 != "" && opt.SHA256 != hex.EncodeToString(sha.Sum(nil)) || opt.ContentMD5 != "" && opt.ContentMD5 != etag {
		return S3Part{}, ErrS3Checksum
	}
	part := S3Part{Number: number, Size: size, ETag: etag, Modified: time.Now().UTC(), Checksums: hashes}
	for attempt := 0; attempt < 128; attempt++ {
		u, e = s.Multipart(ctx, id)
		if e != nil {
			return part, e
		}
		if u.State != S3UploadOpen {
			return part, ErrS3UploadBusy
		}
		snapshot, e := s.uploadSnapshot(ctx, u)
		if errors.Is(e, ErrPrecondition) {
			continue
		}
		if e != nil {
			return part, e
		}
		readers := []*io.SectionReader{}
		ranges := []NativeComposeRange{}
		parts := []S3Part{}
		var offset int64
		inserted := false
		for _, old := range u.Parts {
			if !inserted && old.Number >= number {
				readers = append(readers, io.NewSectionReader(f, 0, int64(size)))
				ranges = append(ranges, NativeComposeRange{Body: true, Length: size})
				parts = append(parts, part)
				inserted = true
			}
			if old.Number != number {
				readers = append(readers, io.NewSectionReader(snapshot, offset, int64(old.Size)))
				ranges = append(ranges, NativeComposeRange{Offset: u.PayloadOffset + uint64(offset), Length: old.Size})
				parts = append(parts, old)
			}
			offset += int64(old.Size)
		}
		if !inserted {
			readers = append(readers, io.NewSectionReader(f, 0, int64(size)))
			ranges = append(ranges, NativeComposeRange{Body: true, Length: size})
			parts = append(parts, part)
		}
		u.Parts = parts
		u.PayloadSize = 0
		for _, p := range parts {
			u.PayloadSize += p.Size
		}
		u.Updated = time.Now().UTC()
		_, e = s.saveUploadComposition(ctx, u, chainSources(readers...), false, native, ranges)
		snapshot.Close()
		if errors.Is(e, ErrPrecondition) {
			continue
		}
		return part, e
	}
	return part, ErrPrecondition
}
func completeRecipe(parts []S3CompletedPart, opt S3PutOptions) [32]byte {
	e := Encoder{}
	e.V(uint64(len(parts)))
	for _, p := range parts {
		e.U32(p.Number)
		e.Text(strings.Trim(p.ETag, "\""))
		s3WriteMap(&e, p.Checksums)
	}
	e.Text(opt.IfMatch)
	e.Bool(opt.IfNoneMatch)
	s3WriteMap(&e, opt.Checksums)
	return sha256.Sum256(e.B)
}
func (s *S3) CompleteMultipart(ctx context.Context, id string, parts []S3CompletedPart, opt S3PutOptions) (published S3Object, resultErr error) {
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
	if len(parts) == 0 || len(parts) > 10000 {
		return S3Object{}, ErrS3Part
	}
	recipeCost := uint64(len(parts))*512 + 4096
	for _, part := range parts {
		cost, err := s3MapEncodeCost(part.Checksums)
		if err != nil {
			return S3Object{}, err
		}
		recipeCost += cost + uint64(len(part.ETag))*4
	}
	if _, err := reserveS3Metadata(ctx, recipeCost); err != nil {
		return S3Object{}, err
	}
	recipe := completeRecipe(parts, opt)
	for attempt := 0; attempt < 128; attempt++ {
		u, e := s.Multipart(ctx, id)
		if e != nil {
			return S3Object{}, e
		}
		if u.State != S3UploadOpen {
			if u.Recipe != recipe {
				return S3Object{}, ErrS3Part
			}
			return s.FinishMultipart(ctx, u)
		}
		if len(parts) == 0 || len(parts) > 10000 {
			return S3Object{}, ErrS3Part
		}
		selected := []uint32{}
		for i, p := range parts {
			if p.Number == 0 || i > 0 && parts[i-1].Number >= p.Number {
				return S3Object{}, ErrS3PartOrder
			}
			j := sort.Search(len(u.Parts), func(j int) bool { return u.Parts[j].Number >= p.Number })
			if j == len(u.Parts) || u.Parts[j].Number != p.Number || u.Parts[j].ETag != strings.Trim(p.ETag, "\"") {
				return S3Object{}, ErrS3Part
			}
			stored := u.Parts[j]
			if i < len(parts)-1 && stored.Size < 5<<20 {
				return S3Object{}, ErrS3PartSmall
			}
			for algo, value := range p.Checksums {
				if stored.Checksums[algo] != value {
					return S3Object{}, ErrS3Checksum
				}
			}
			if u.Algorithm != "" && (p.Number != uint32(i+1) || stored.Checksums[u.Algorithm] == "") {
				return S3Object{}, ErrS3PartOrder
			}
			selected = append(selected, p.Number)
		}
		old, e := s.Stat(ctx, u.Key)
		absent := errors.Is(e, ErrNotFound)
		if e != nil && !absent {
			return S3Object{}, e
		}
		if opt.IfNoneMatch && !absent || opt.IfMatch != "" && (absent || opt.IfMatch != "*" && strings.Trim(opt.IfMatch, "\"") != old.ETag) {
			return S3Object{}, ErrPrecondition
		}
		snapshot, e := s.uploadSnapshot(ctx, u)
		if errors.Is(e, ErrPrecondition) {
			continue
		}
		if e != nil {
			return S3Object{}, e
		}
		u.State = S3UploadPublishing
		u.Selected = selected
		u.Recipe = recipe
		u.Publication = PutOptions{RequestID: NewRequestID(), Absent: absent}
		if !absent {
			u.Publication.ExpectedLength = uint64Pointer(old.PayloadOffset + old.Size)
			u.Publication.Compare = old.header
		}
		u.PublishTime = time.Now().UTC()
		u.Updated = u.PublishTime
		u.FinalChecksums = opt.Checksums
		u, e = s.saveUpload(ctx, u, io.NewSectionReader(snapshot, 0, int64(u.PayloadSize)), false)
		snapshot.Close()
		if errors.Is(e, ErrPrecondition) {
			continue
		}
		if e != nil {
			return S3Object{}, e
		}
		return s.FinishMultipart(ctx, u)
	}
	return S3Object{}, ErrPrecondition
}
func (s *S3) FinishMultipart(ctx context.Context, u S3Upload) (published S3Object, resultErr error) {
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
	scratchCost, err := s3UploadEncodeCost(u)
	if err != nil {
		return S3Object{}, err
	}
	if _, err := reserveS3Metadata(ctx, scratchCost); err != nil {
		return S3Object{}, err
	}
	result := S3Object{Key: u.Key, ETag: u.ResultETag, Size: u.ResultSize, Modified: u.PublishTime, Headers: u.ResultHeaders}
	if u.State == S3UploadDone {
		return result, nil
	}
	if u.State == S3UploadFailed {
		return result, ErrPrecondition
	}
	if u.State != S3UploadPublishing {
		return result, ErrS3UploadBusy
	}
	snapshot, e := s.uploadSnapshot(ctx, u)
	if e != nil {
		if errors.Is(e, ErrFull) || errors.Is(e, syscall.ENOSPC) || errors.Is(e, syscall.EDQUOT) || errors.Is(e, ErrTooLarge) {
			return result, s.restoreMultipartOpen(ctx, u, nil, e)
		}
		return result, e
	}
	defer snapshot.Close()
	readers := []*io.SectionReader{}
	md := md5.New()
	checks := map[string][]byte{}
	var offset int64
	var size uint64
	index := 0
	for _, p := range u.Parts {
		if index < len(u.Selected) && p.Number == u.Selected[index] {
			readers = append(readers, io.NewSectionReader(snapshot, offset, int64(p.Size)))
			digest, _ := hex.DecodeString(p.ETag)
			md.Write(digest)
			for algo, value := range p.Checksums {
				b, _ := base64.StdEncoding.DecodeString(value)
				checks[algo] = append(checks[algo], b...)
			}
			size += p.Size
			index++
		}
		offset += int64(p.Size)
	}
	if index != len(u.Selected) || index == 0 {
		return result, ErrS3Format
	}
	headers := copyS3Map(u.Headers)
	expected := copyS3Map(u.FinalChecksums)
	if u.Algorithm != "" {
		headers["X-Amz-Checksum-Type"] = u.ChecksumType
		if u.ChecksumType == "COMPOSITE" {
			h, _ := S3Checksum(u.Algorithm)
			h.Write(checks[u.Algorithm])
			value := base64.StdEncoding.EncodeToString(h.Sum(nil)) + fmt.Sprintf("-%d", index)
			if expected[u.Algorithm] != "" && expected[u.Algorithm] != value {
				return result, s.restoreMultipartOpen(ctx, u, snapshot, ErrS3Checksum)
			}
			delete(expected, u.Algorithm)
			headers["X-Amz-Checksum-"+strings.ToLower(u.Algorithm)] = value
		} else {
			if _, ok := expected[u.Algorithm]; !ok {
				expected[u.Algorithm] = ""
			}
		}
	}
	etag := hex.EncodeToString(md.Sum(nil)) + fmt.Sprintf("-%d", index)
	result, e = s.Put(ctx, u.Key, chainSources(readers...), size, S3PutOptions{PublicRead: u.PublicRead, Headers: headers, Metadata: u.Metadata, Checksums: expected, Publication: &u.Publication, Modified: u.PublishTime, ETag: etag})
	if errors.Is(e, ErrS3Checksum) || errors.Is(e, ErrRange) || errors.Is(e, ErrFull) || errors.Is(e, syscall.ENOSPC) || errors.Is(e, syscall.EDQUOT) {
		return result, s.restoreMultipartOpen(ctx, u, snapshot, e)
	}
	if e != nil && !errors.Is(e, ErrPrecondition) {
		return result, e
	}
	failed := errors.Is(e, ErrPrecondition)
	u.State = S3UploadDone
	if failed {
		u.State = S3UploadFailed
	}
	u.ResultETag = etag
	u.ResultSize = size
	u.ResultHeaders = copyS3Map(result.Headers)
	u.Parts = nil
	u.PayloadSize = 0
	u.Updated = time.Now().UTC()
	_, saveErr := s.saveUpload(ctx, u, strings.NewReader(""), false)
	if errors.Is(saveErr, ErrPrecondition) {
		current, err := s.Multipart(ctx, u.ID)
		if err != nil {
			return result, err
		}
		if current.State == S3UploadDone {
			return S3Object{Key: current.Key, ETag: current.ResultETag, Size: current.ResultSize, Modified: current.PublishTime, Headers: current.ResultHeaders}, nil
		}
		if current.State == S3UploadFailed {
			return result, ErrPrecondition
		}
	}
	if saveErr != nil {
		return result, saveErr
	}
	if failed {
		return result, ErrPrecondition
	}
	return result, nil
}
func (s *S3) AbortMultipart(ctx context.Context, id string) (resultErr error) {
	ctx, finishMemory := MetadataMemoryScope(ctx)
	defer finishMemory()
	ctx, finish := s.beginWrite(ctx)
	defer finish(&resultErr)
	for i := 0; i < 128; i++ {
		u, e := s.Multipart(ctx, id)
		if errors.Is(e, ErrS3Upload) {
			return nil
		}
		if e != nil {
			return e
		}
		if u.State == S3UploadPublishing {
			return ErrS3UploadBusy
		}
		oid, _ := s3UploadID(id)
		e = s.store.Delete(ctx, oid, DeleteOptions{RequestID: NewRequestID(), ExpectedLength: uint64Pointer(u.PayloadOffset + u.PayloadSize), Compare: u.header})
		if errors.Is(e, ErrPrecondition) {
			continue
		}
		return e
	}
	return ErrPrecondition
}

// MultipartUploadsPage inspects one bounded native inventory page. Results must
// remain inside MetadataMemoryScope or be released after their final consumer.
// MultipartUploadsPage inspects one bounded native inventory page. byteBudget
// estimates checksum-block reads (at most 1 MiB per object); zero removes that
// additional budget. At least one candidate is inspected to guarantee progress.
// The cursor advances only past inspected records, including non-S3 objects.
func (s *S3) MultipartUploadsPage(ctx context.Context, after *ObjectID, limit uint32, byteBudget uint64) ([]S3Upload, *ObjectID, error) {
	if limit == 0 || limit > 1000 {
		return nil, nil, ErrRange
	}
	scanContext, finishScan := MetadataMemoryScope(ctx)
	defer finishScan()
	records, next, e := s.store.ScanObjects(scanContext, after, limit)
	if e != nil {
		return nil, nil, e
	}
	descriptor, e := reserveS3Metadata(ctx, uint64(len(records))*512+128)
	if e != nil {
		return nil, nil, e
	}
	success := false
	out := make([]S3Upload, 0, len(records))
	defer func() {
		if !success {
			descriptor.Release()
			for i := range out {
				out[i].ReleaseMetadata()
			}
		}
	}()
	var spent uint64
	for i, r := range records {
		if r.Length < s3UploadHeader+33 {
			continue
		}
		// A short ranged read can verify an entire native checksum block.
		// Budget that work rather than counting just the returned prefix bytes.
		cost := min(r.Length, uint64(1<<20))
		if byteBudget != 0 && cost > byteBudget-min(spent, byteBudget) && i > 0 {
			cursor := records[i-1].ID
			next = &cursor
			break
		}
		spent += cost
		raw, _, probe, e := s3MetadataGet(ctx, s.store, r.ID, 0, s3UploadHeader+33)
		if errors.Is(e, ErrNotFound) {
			continue
		}
		if e != nil {
			return nil, nil, e
		}
		if len(raw) < s3UploadHeader+33 || string(raw[:4]) != "STMU" {
			probe.Release()
			continue
		}
		identity := Decoder{B: raw[s3UploadHeader:]}
		candidate, e := s3UploadID(identity.Text())
		probe.Release()
		if identity.Err != nil || e != nil || candidate != r.ID {
			continue
		}
		u, e := s.readUpload(ctx, r.ID)
		if errors.Is(e, ErrS3Upload) {
			continue
		}
		if e != nil {
			return nil, nil, e
		}
		id, _ := s3UploadID(u.ID)
		if id != r.ID {
			u.ReleaseMetadata()
			for i := range out {
				out[i].ReleaseMetadata()
			}
			return nil, nil, ErrS3Format
		}
		out = append(out, u)
	}
	success = true
	return out, next, nil
}

// MultipartUploads is the full archive API. Its returned arrays/maps/parts
// require an enclosing MetadataMemoryScope through the archive consumer.
func (s *S3) MultipartUploads(ctx context.Context) ([]S3Upload, error) {
	var out []S3Upload
	var capacity *s3MetadataLease
	complete := false
	defer func() {
		if !complete {
			capacity.Release()
			for i := range out {
				out[i].ReleaseMetadata()
			}
		}
	}()
	var after *ObjectID
	for {
		page, next, e := s.MultipartUploadsPage(ctx, after, 512, 0)
		if e != nil {
			return nil, e
		}
		if len(out)+len(page) > cap(out) {
			size := max(len(out)+len(page), max(16, cap(out)*2))
			credit, err := reserveS3Metadata(ctx, uint64(size)*512)
			if err != nil {
				for i := range page {
					page[i].ReleaseMetadata()
				}
				for i := range out {
					out[i].ReleaseMetadata()
				}
				return nil, err
			}
			next := make([]S3Upload, len(out), size)
			copy(next, out)
			if capacity != nil {
				capacity.Release()
			}
			capacity = credit
			out = next
		}
		out = append(out, page...)
		if next == nil {
			break
		}
		after = next
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Key == out[j].Key {
			return out[i].ID < out[j].ID
		}
		return out[i].Key < out[j].Key
	})
	complete = true
	return out, nil
}

// Recover requested completions; expire idle uploads and short-lived receipts.
// Byte/length predicates fence concurrent part updates before deletion.
func (s *S3) MaintainMultipart(ctx context.Context, now time.Time, idle, receipts time.Duration) error {
	return s.maintainMultipart(ctx, now, idle, receipts, true)
}

// ExpireMultipart only reclaims idle uploads and receipts. Pending publications
// require a separate authorized completion retry.
func (s *S3) ExpireMultipart(ctx context.Context, now time.Time, idle, receipts time.Duration) error {
	return s.maintainMultipart(ctx, now, idle, receipts, false)
}
func (s *S3) maintainMultipart(ctx context.Context, now time.Time, idle, receipts time.Duration, recover bool) error {
	ctx, finishMemory := MetadataMemoryScope(ctx)
	defer finishMemory()
	uploads, e := s.MultipartUploads(ctx)
	if e != nil {
		return e
	}
	var failures error
	for _, u := range uploads {
		if u.State == S3UploadPublishing && !recover {
			continue
		}
		if u.State == S3UploadPublishing {
			_, e = s.FinishMultipart(ctx, u)
			if e != nil && !errors.Is(e, ErrPrecondition) {
				failures = errors.Join(failures, e)
			}
			continue
		}
		if e = s.ExpireMultipartUpload(ctx, u, now, idle, receipts); e != nil {
			failures = errors.Join(failures, e)
		}
	}
	return failures
}

// ExpireMultipartUpload conditionally reclaims one previously discovered idle
// upload or completion receipt. Concurrent part updates are fenced by the exact
// same native preconditions as a full maintenance pass. Publishing is handled by
// the owner-authorized recovery path, never by this administrative expiry helper.
func (s *S3) ExpireMultipartUpload(ctx context.Context, u S3Upload, now time.Time, idle, receipts time.Duration) error {
	if u.State == S3UploadPublishing {
		return nil
	}
	age := idle
	if u.State == S3UploadDone || u.State == S3UploadFailed {
		age = receipts
	}
	if now.Sub(u.Updated) < age {
		return nil
	}
	oid, _ := s3UploadID(u.ID)
	e := s.store.Delete(ctx, oid, DeleteOptions{RequestID: NewRequestID(), ExpectedLength: uint64Pointer(u.PayloadOffset + u.PayloadSize), Compare: u.header})
	if errors.Is(e, ErrPrecondition) || errors.Is(e, ErrNotFound) {
		return nil
	}
	return e
}

func (s *S3) restoreMultipartOpen(ctx context.Context, u S3Upload, _ io.Closer, reason error) error {
	// Keep the parts intact and re-open the upload with a four-byte CAS. This
	// also works when there is insufficient disk/quota to rewrite its data.
	id, _ := s3UploadID(u.ID)
	before, next := make([]byte, 4), make([]byte, 4)
	putU32(before, S3UploadPublishing)
	putU32(next, S3UploadOpen)
	_, e := s.store.CAS(ctx, id, 8, before, next, CASOptions{Scope: CASRange, MutationOptions: MutationOptions{RequestID: NewRequestID(), ExpectedLength: uint64Pointer(u.PayloadOffset + u.PayloadSize), Compare: u.header}})
	if e != nil && !errors.Is(e, ErrPrecondition) {
		return e
	}
	return reason
}

// DiscardMultipart records a failed pending completion and frees its parts.
// Used by administrative maintenance after the owner's write grant is revoked.
func (s *S3) DiscardMultipart(ctx context.Context, u S3Upload) error {
	ctx, finishMemory := MetadataMemoryScope(ctx)
	defer finishMemory()
	if u.State != S3UploadPublishing {
		return ErrRange
	}
	u.State = S3UploadFailed
	u.Parts = nil
	u.PayloadSize = 0
	u.Updated = time.Now().UTC()
	_, e := s.saveUpload(ctx, u, strings.NewReader(""), false)
	if errors.Is(e, ErrPrecondition) {
		return nil
	}
	return e
}
