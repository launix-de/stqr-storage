// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/volume"
)

// s3ConditionalCopySource never snapshots an entire source into a file or
// memory. The format client checks its opaque S3 header predicate for every
// bounded range; replacement invalidates the copy attempt before publication.
// This also permits a source on another owner without server-side format RPCs.
type s3CopySourceChanged struct{ cause error }

func (e *s3CopySourceChanged) Error() string { return e.cause.Error() }
func (e *s3CopySourceChanged) Unwrap() error { return e.cause }

type s3ConditionalCopySource struct {
	ctx            context.Context
	source         *client.S3
	object         client.S3Object
	offset, length uint64
	position       int64
}
type s3FixedWriter struct {
	data []byte
	used int
}

func (w *s3FixedWriter) Write(p []byte) (int, error) {
	if len(p) > len(w.data)-w.used {
		return 0, client.ErrProtocol
	}
	n := copy(w.data[w.used:], p)
	w.used += n
	return n, nil
}
func (s *s3ConditionalCopySource) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, client.ErrRange
	}
	if len(p) == 0 {
		return 0, nil
	}
	if uint64(off) >= s.length {
		return 0, io.EOF
	}
	want := min(uint64(len(p)), s.length-uint64(off))
	n := 0
	for uint64(n) < want {
		count := min(uint64(1<<20), want-uint64(n))
		w := s3FixedWriter{data: p[n : n+int(count)]}
		err := s.source.ReadTo(s.ctx, s.object, s.offset+uint64(off)+uint64(n), count, &w)
		n += w.used
		if err != nil {
			if errors.Is(err, client.ErrPrecondition) {
				return n, &s3CopySourceChanged{cause: err}
			}
			return n, err
		}
		if w.used != int(count) {
			return n, io.ErrUnexpectedEOF
		}
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}
func (s *s3ConditionalCopySource) Read(p []byte) (int, error) {
	n, e := s.ReadAt(p, s.position)
	s.position += int64(n)
	return n, e
}
func (s *s3ConditionalCopySource) Seek(off int64, whence int) (int64, error) {
	position := off
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		position += s.position
	case io.SeekEnd:
		position += int64(s.length)
	default:
		return 0, client.ErrRange
	}
	if position < 0 {
		return 0, client.ErrRange
	}
	s.position = position
	return position, nil
}
func (s *s3ConditionalCopySource) Close() error { return nil } // request owns source client

// s3BodyStage is opaque storage, not a bucket format. Native factories write
// directly into final unpublished volume reservations; only bounded control/XML
// requests may use the RAM implementation below.
type s3BodyStage interface {
	io.ReadWriteSeeker
	io.ReaderAt
	io.Closer
}
type s3StageFactory func(length uint64) (s3BodyStage, error)

const s3ControlBodyLimit uint64 = 4 << 20

var s3ControlMemory = memorybudget.New(8 << 20)

type s3MemoryStage struct {
	ctx              context.Context
	data             []byte
	length, position int64
	class, node      *memorybudget.Credit
	closed           bool
	growLimit        uint64
	dynamic          bool
	release          func()
}

func newS3MemoryStage(ctx context.Context, node *memorybudget.Pool, capacity uint64) (*s3MemoryStage, error) {
	if capacity > s3ControlBodyLimit {
		return nil, fail(503, "native payload staging required for this request")
	}
	class, ok := s3ControlMemory.TryReserve(nil, capacity+1024)
	if !ok {
		return nil, fail(503, "S3 control body memory budget is busy")
	}
	var local *memorybudget.Credit
	var release func()
	if ctx.Value(httpMemoryKey{}) != nil {
		var err error
		release, err = reserveHTTPMetadata(ctx, capacity+1024)
		if err != nil {
			class.Release()
			return nil, err
		}
	} else if node != nil {
		local, ok = node.TryReserve(nil, capacity+1024)
		if !ok {
			class.Release()
			return nil, fail(503, "S3 control body node memory budget is busy")
		}
	}
	return &s3MemoryStage{ctx: ctx, data: make([]byte, int(capacity)), class: class, node: local, release: release}, nil
}

// Unknown-length bodies cannot reserve final native extents yet. Grow only
// after obtaining cumulative HTTP/node credit; no payload cap replaces quota or
// actual memory admission. Standalone library tests use the finite control pool.
func s3StageMemory(ctx context.Context, n uint64) (func(), error) {
	if ctx.Value(httpMemoryKey{}) != nil {
		return reserveHTTPMetadata(ctx, n)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c, ok := s3ControlMemory.TryReserve(nil, n)
	if !ok {
		return nil, fail(503, "S3 staging memory is busy; retry")
	}
	return c.Release, nil
}
func newS3GrowingMemoryStage(ctx context.Context, limit uint64) (*s3MemoryStage, error) {
	release, err := s3StageMemory(ctx, 1024)
	if err != nil {
		return nil, err
	}
	return &s3MemoryStage{ctx: ctx, dynamic: true, growLimit: limit, release: release}, nil
}
func (s *s3MemoryStage) Write(p []byte) (int, error) {
	if s.closed {
		return 0, client.ErrClosed
	}
	if e := s.ctx.Err(); e != nil {
		return 0, e
	}
	if s.dynamic && s.position >= 0 {
		need := uint64(s.position) + uint64(len(p))
		if need < uint64(s.position) || need > s.growLimit || need > uint64(^uint(0)>>1) {
			return 0, volume.ErrFull
		}
		if need > uint64(len(s.data)) {
			capacity := min(s.growLimit, max(need, max(uint64(4096), uint64(len(s.data))*2)))
			release, err := s3StageMemory(s.ctx, capacity+1024)
			if err != nil {
				return 0, err
			}
			next := make([]byte, int(capacity))
			copy(next, s.data)
			s.data = next
			s.release()
			s.release = release
		}
	}
	if s.position < 0 || s.position > int64(len(s.data)) || int64(len(p)) > int64(len(s.data))-s.position {
		return 0, client.ErrRange
	}
	n := copy(s.data[s.position:], p)
	s.position += int64(n)
	s.length = max(s.length, s.position)
	return n, nil
}
func (s *s3MemoryStage) ReadAt(p []byte, off int64) (int, error) {
	if s.closed {
		return 0, client.ErrClosed
	}
	if off < 0 {
		return 0, client.ErrRange
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= s.length {
		return 0, io.EOF
	}
	n := copy(p, s.data[off:s.length])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}
func (s *s3MemoryStage) Read(p []byte) (int, error) {
	n, e := s.ReadAt(p, s.position)
	s.position += int64(n)
	return n, e
}
func (s *s3MemoryStage) Seek(off int64, whence int) (int64, error) {
	if s.closed {
		return 0, client.ErrClosed
	}
	position := off
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		position += s.position
	case io.SeekEnd:
		position += s.length
	default:
		return 0, client.ErrRange
	}
	if position < 0 {
		return 0, client.ErrRange
	}
	s.position = position
	return position, nil
}
func (s *s3MemoryStage) Close() error {
	if !s.closed {
		s.closed = true
		s.data = nil
		s.class.Release()
		s.node.Release()
		if s.release != nil {
			s.release()
			s.release = nil
		}
	}
	return nil
}

// Forward only to the authenticated cluster directory's current primary,
// before consuming the upload. The original signed Host/path/query stay intact;
// the hop header is only a loop bound, never an authorization capability.
func (s *Server) forwardS3Owner(w http.ResponseWriter, r *http.Request, b *Bucket, id client.ObjectID) bool {
	placement := s.placement.Load()
	if placement == nil {
		return false
	}
	entry, ok := placement.lookup(client.ID(b.ID()), id)
	if !ok || len(entry.Locations) == 0 {
		return false
	}
	local := client.ID{}
	if s.control != nil {
		local = s.control.ledger.node
	} else {
		s.mu.RLock()
		parsed, e := parseID(s.cfg.Node.ID)
		s.mu.RUnlock()
		if e == nil {
			local = client.ID(parsed)
		}
	}
	owner := entry.Locations[0].Node
	if owner == local {
		return false
	}
	if r.Header.Get("X-Stqr-S3-Forwarded") != "" {
		s3Error(w, 503, "ServiceUnavailable", "Object placement changed during forwarding; retry")
		return true
	}
	var address string
	if directory := s.directory.Load(); directory != nil {
		for _, node := range directory.Nodes {
			if node.Node == owner && len(node.Addresses) > 0 {
				address = node.Addresses[0]
				break
			}
		}
	}
	target, e := url.Parse(address)
	if e != nil || target.Scheme != "http" || target.Host == "" || target.User != nil {
		s3Error(w, 503, "ServiceUnavailable", "Object owner has no available HTTP endpoint")
		return true
	}
	credit, ok := s.memoryBudgetPool().TryReserve(nil, 32<<10)
	if !ok {
		s3Failure(w, fail(503, "S3 forwarding memory budget is busy"))
		return true
	}
	defer credit.Release()
	transport := &http.Transport{Proxy: nil, DisableKeepAlives: true, DisableCompression: true, ResponseHeaderTimeout: 30 * time.Second, ExpectContinueTimeout: 30 * time.Second}
	defer transport.CloseIdleConnections()
	buffer := &s3ProxyBuffer{data: make([]byte, 32<<10)}
	forwardTransport := http.RoundTripper(transport)
	if r.Method == http.MethodPut && r.ContentLength > 0 && r.Header.Get("X-Amz-Copy-Source") == "" && r.Header.Get("Expect") == "" {
		forwardTransport = &s3UntouchedForwardTransport{base: transport, route: func(request *http.Request) bool {
			image := s.placement.Load()
			if image == nil {
				return false
			}
			entry, ok := image.lookup(client.ID(b.ID()), id)
			if !ok || len(entry.Locations) == 0 {
				return false
			}
			next := entry.Locations[0].Node
			address := ""
			if directory := s.directory.Load(); directory != nil {
				for _, node := range directory.Nodes {
					if node.Node == next && len(node.Addresses) > 0 {
						address = node.Addresses[0]
						break
					}
				}
			}
			if address == "" && next == local {
				s.mu.RLock()
				address = s.cfg.Node.Advertise
				s.mu.RUnlock()
			}
			endpoint, err := url.Parse(address)
			if err != nil || endpoint.Scheme != "http" || endpoint.Host == "" || endpoint.User != nil {
				return false
			}
			request.URL.Scheme = endpoint.Scheme
			request.URL.Host = endpoint.Host
			return true
		}}
	}
	proxy := httputil.ReverseProxy{Transport: forwardTransport, BufferPool: buffer, Director: func(request *http.Request) {
		request.URL.Scheme = target.Scheme
		request.URL.Host = target.Host
		request.Header.Set("X-Stqr-S3-Forwarded", local.String())
	}, ErrorHandler: func(out http.ResponseWriter, _ *http.Request, _ error) {
		s3Error(out, 503, "ServiceUnavailable", "Object owner is unavailable; retry")
	}}
	if _, internalContinue := forwardTransport.(*s3UntouchedForwardTransport); internalContinue {
		proxy.ServeHTTP(&s3InternalContinueWriter{ResponseWriter: w}, r)
	} else {
		proxy.ServeHTTP(w, r)
	}
	return true
}

// The proxy's private Expect handshake is between cluster nodes. The original
// HTTP caller did not request it and must receive only the final response.
type s3InternalContinueWriter struct{ http.ResponseWriter }

func (w *s3InternalContinueWriter) WriteHeader(code int) {
	if code != http.StatusContinue {
		w.ResponseWriter.WriteHeader(code)
	}
}
func (w *s3InternalContinueWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

type s3ProxyBuffer struct{ data []byte }

func (b *s3ProxyBuffer) Get() []byte { return b.data }
func (b *s3ProxyBuffer) Put([]byte)  {}

// s3HybridStore keeps the ordinary frontend's routed node dependencies while
// also fencing direct final-native publications performed by prefix adoption.
// Client S3 invokes this only at its outer successful write boundary.
type s3HybridStore struct {
	client.S3Store
	native s3Store
}

func (s s3HybridStore) Sync(ctx context.Context) error {
	if err := s.native.Sync(ctx); err != nil {
		return err
	}
	if remote, ok := s.S3Store.(interface{ Sync(context.Context) error }); ok {
		return remote.Sync(ctx)
	}
	return nil
}

// s3BeforeBodyRetry is produced only by the factory before the first HTTP
// payload byte is read. It must never escape a body writer or publication path:
// only this proof allows internal retry/owner forwarding without write replay.
type s3BeforeBodyRetry struct{ cause error }

func (e *s3BeforeBodyRetry) Error() string { return e.cause.Error() }
func (e *s3BeforeBodyRetry) Unwrap() error { return e.cause }

func (s *Server) s3PayloadAdmissionError(ctx context.Context, b *Bucket, id client.ObjectID, length uint64, store *volume.Volume, err error) error {
	full := errors.Is(err, volume.ErrFull) && !errors.Is(err, volume.ErrRecovery)
	// The factory has not consumed input. A native reservation can fail after
	// the earlier owner check, while a handoff has already changed node or
	// volume. Capacity on that obsolete store is not this object's capacity.
	if full && store != nil {
		if changed := s.s3NativeOwner(b, id, store); changed != nil {
			return &s3BeforeBodyRetry{cause: changed}
		}
	}
	err = b.payloadCapacityError(ctx, volume.Key{Bucket: b.ID(), Object: volume.ObjectID(id)}, length, store, err)
	// Placement assistance also runs without an ownership guard and may race
	// a completed handoff. Recheck before reporting a definitive full result.
	if full && store != nil && statusOf(err) == 507 {
		if changed := s.s3NativeOwner(b, id, store); changed != nil {
			return &s3BeforeBodyRetry{cause: changed}
		}
	}
	if full && statusOf(err) == 503 {
		return &s3BeforeBodyRetry{cause: err}
	}
	return err
}

const s3NativePrefixRoom uint64 = 64 << 10

// s3NativeBody owns final volume addresses from the first HTTP byte. It exposes
// only body-relative reads to the format client, even after prefix binding.
type s3NativeBody struct {
	ctx        context.Context
	b          *Bucket
	p          principal
	id         client.ObjectID
	payload    *volume.PayloadReservation
	options    volume.Options
	length     uint64
	prefixRoom uint64
	position   int64
	closed     bool
	priors     []*volume.PinnedRead
}

func (s *Server) newS3NativeBody(ctx context.Context, b *Bucket, p principal, id client.ObjectID, length uint64) (s3BodyStage, error) {
	return s.newS3NativeBodyWithPrefix(ctx, b, p, id, length, s3NativePrefixRoom)
}
func (s *Server) newS3NativeBodyWithPrefix(ctx context.Context, b *Bucket, p principal, id client.ObjectID, length, maxPrefix uint64) (s3BodyStage, error) {
	description, err := b.authorize(p, BucketWrite)
	if err != nil {
		return nil, err
	}
	key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID(id)}
	store, _, _, err := b.selectVolume(description, key, volume.ID{}, true)
	if err != nil {
		var moved *objectRedirect
		if errors.As(err, &moved) {
			return nil, &s3BeforeBodyRetry{cause: fail(503, "S3 owner changed before receiving payload")}
		}
		return nil, s.s3PayloadAdmissionError(ctx, b, id, addCapacity(length, maxPrefix), store, err)
	}
	if err = s.s3NativeOwner(b, id, store); err != nil {
		return nil, &s3BeforeBodyRetry{cause: err}
	}
	codec := bucketCodec(description.Policy)
	device := client.ID(store.Identity().VolumeID)
	options := volume.Options{Accepted: true, Compression: &codec, PayloadAllowance: func(current []volume.BucketStorage) uint64 {
		return subtractCapacity(s.bucketVolumeGuarantee(client.ID(b.ID()), device, current), s.importReserved(client.ID(b.ID()), device))
	}}
	payload, err := store.BeginBody(key, length, maxPrefix, options, nil)
	if err != nil {
		busy := errors.Is(err, volume.ErrBusy) && !errors.Is(err, volume.ErrRecovery)
		err = s.s3PayloadAdmissionError(ctx, b, id, addCapacity(length, maxPrefix), store, err)
		if busy {
			err = &s3BeforeBodyRetry{cause: fail(503, "native S3 body reservation is busy")}
		}
		return nil, err
	}
	return &s3NativeBody{ctx: ctx, b: b, p: p, id: id, payload: payload, options: options, length: length, prefixRoom: maxPrefix}, nil
}
func (s *Server) s3NativeOwner(b *Bucket, id client.ObjectID, store *volume.Volume) error {
	if image := s.placement.Load(); image != nil {
		if entry, ok := image.lookup(client.ID(b.ID()), id); ok && len(entry.Locations) > 0 {
			owner := entry.Locations[0]
			local := client.ID{}
			if s.control != nil {
				local = s.control.ledger.node
			} else {
				s.mu.RLock()
				parsed, e := parseID(s.cfg.Node.ID)
				s.mu.RUnlock()
				if e == nil {
					local = client.ID(parsed)
				}
			}
			if owner.Node != local || owner.Volume != (client.ID{}) && owner.Volume != client.ID(store.Identity().VolumeID) {
				return fail(503, "S3 object placement changed; retry on its current owner")
			}
		}
	}
	return nil
}
func (s *s3NativeBody) Write(p []byte) (int, error) {
	if s.closed {
		return 0, client.ErrClosed
	}
	if err := s.ctx.Err(); err != nil {
		return 0, err
	}
	n, e := s.payload.WriteAt(p, s.position)
	s.position += int64(n)
	return n, e
}
func (s *s3NativeBody) ReadAt(p []byte, off int64) (int, error) {
	if s.closed {
		return 0, client.ErrClosed
	}
	return s.payload.ReadBodyAt(p, off)
}
func (s *s3NativeBody) Read(p []byte) (int, error) {
	n, e := s.ReadAt(p, s.position)
	s.position += int64(n)
	return n, e
}
func (s *s3NativeBody) Seek(off int64, whence int) (int64, error) {
	if s.closed {
		return 0, client.ErrClosed
	}
	position := off
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		position += s.position
	case io.SeekEnd:
		position += int64(s.length)
	default:
		return 0, client.ErrRange
	}
	if position < 0 {
		return 0, client.ErrRange
	}
	s.position = position
	return position, nil
}
func (s *s3NativeBody) Close() error {
	if !s.closed {
		s.closed = true
		err := s.payload.Abort()
		for _, pin := range s.priors {
			err = errors.Join(err, pin.Close())
		}
		s.priors = nil
		return err
	}
	return nil
}
func (s *s3NativeBody) PublishPrefix(ctx context.Context, target client.ObjectID, prefix []byte, opts client.PutOptions) (client.ObjectInfo, error) {
	if uint64(len(prefix)) > s.prefixRoom {
		return client.ObjectInfo{}, fail(503, "S3 metadata grew beyond reserved prefix; retry")
	}
	return s.publish(ctx, target, opts, func(options volume.Options) error { return s.payload.SetPrefix(prefix, options) })
}
func (s *s3NativeBody) PublishComposition(ctx context.Context, target client.ObjectID, prefix []byte, ranges []client.NativeComposeRange, opts client.PutOptions) (client.ObjectInfo, error) {
	if uint64(len(prefix)) > s.prefixRoom {
		return client.ObjectInfo{}, fail(503, "S3 metadata grew beyond reserved prefix; retry")
	}
	credit, ok := s.b.server.memoryBudgetPool().TryReserve(nil, uint64(len(ranges))*32+128)
	if !ok {
		return client.ObjectInfo{}, fail(503, "S3 composition metadata memory budget is busy")
	}
	defer credit.Release()
	return s.publish(ctx, target, opts, func(options volume.Options) error {
		prior, err := s.payload.Volume().PinReadChecked(volume.Key{Bucket: s.b.ID(), Object: volume.ObjectID(target)}, 0, ^uint64(0), options, nil)
		if errors.Is(err, volume.ErrNotFound) {
			return client.ErrNativePayloadUnavailable
		}
		if err != nil {
			return err
		}
		// The reservation may retain its immutable resolver even after a failed
		// bind; release these pins only after Abort has joined all reservation I/O.
		s.priors = append(s.priors, prior)
		parts := make([]volume.BodyRange, len(ranges))
		for i, r := range ranges {
			parts[i] = volume.BodyRange{Body: r.Body, Offset: r.Offset, Length: r.Length}
		}
		return s.payload.SetComposition(prefix, prior, parts, options)
	})
}
func (s *s3NativeBody) publish(ctx context.Context, target client.ObjectID, opts client.PutOptions, bind func(volume.Options) error) (client.ObjectInfo, error) {
	if s.closed {
		return client.ObjectInfo{}, client.ErrClosed
	}
	if target != s.id {
		return client.ObjectInfo{}, client.ErrProtocol
	}
	if err := ctx.Err(); err != nil {
		return client.ObjectInfo{}, err
	}
	if err := s.b.server.s3NativeOwner(s.b, s.id, s.payload.Volume()); err != nil {
		return client.ObjectInfo{}, client.ErrNativePayloadUnavailable
	}
	description, err := s.b.authorize(s.p, BucketWrite)
	if err != nil {
		return client.ObjectInfo{}, err
	}
	codec := bucketCodec(description.Policy)
	if codec != *s.options.Compression {
		return client.ObjectInfo{}, fail(503, "S3 compression policy changed during upload; retry")
	}
	options := s.options
	options.RequestID = volume.ID(opts.RequestID)
	options.ExpectedLength = opts.ExpectedLength
	options.CompareOffset = opts.CompareOffset
	options.Compare = opts.Compare
	options.CreateOnly = opts.Absent
	// Durability is the hybrid store's single explicit outer S3 fence.
	options.Accepted = true
	if err = bind(options); err != nil {
		return client.ObjectInfo{}, fmt.Errorf("S3 native prefix binding: %w", s3NativeError(err))
	}
	if err = s.payload.Seal(); err != nil {
		return client.ObjectInfo{}, fmt.Errorf("S3 native payload sealing: %w", s3NativeError(err))
	}
	length := s.payload.Length()
	source := &reservedObjectSource{SectionReader: io.NewSectionReader(s.payload, 0, int64(length))}
	info, err := s.b.PutReader(ctx, s.p, volume.ObjectID(target), source, length, options.WithPayloadReservation(s.payload))
	var redirect *objectRedirect
	if errors.As(err, &redirect) {
		err = client.ErrNativePayloadUnavailable
	}
	if err != nil {
		return s3Info(info), fmt.Errorf("S3 native publication: %w", s3NativeError(err))
	}
	return s3Info(info), nil
}

// COPY part reads the conditional source once into the final new-body extent;
// UploadPart then splices it with the unchanged native upload's prior extents.
func (s *Server) stageS3CopyPart(r *http.Request, api *client.S3, upload string, source io.Reader, n uint64, p principal) (s3BodyStage, error) {
	if n > 5<<30 {
		return nil, client.ErrRange
	}
	name, _, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/s3/"), "/")
	b, err := s.BucketByName(name)
	if err != nil {
		return nil, err
	}
	prefix, err := api.MultipartPrefixBound(r.Context(), upload)
	if err != nil {
		return nil, err
	}
	id, err := client.S3UploadObjectID(upload)
	if err != nil {
		return nil, err
	}
	stage, err := s.newS3NativeBodyWithPrefix(r.Context(), b, p, id, n, prefix)
	if err != nil {
		return nil, err
	}
	credit, ok := s.memoryBudgetPool().TryReserve(nil, 32<<10)
	if !ok {
		stage.Close()
		return nil, fail(503, "S3 copy memory budget is busy")
	}
	defer credit.Release()
	copied, err := io.CopyBuffer(stage, io.LimitReader(source, int64(n)), make([]byte, 32<<10))
	if err == nil && uint64(copied) != n {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		stage.Close()
		return nil, err
	}
	if _, err = stage.Seek(0, io.SeekStart); err != nil {
		stage.Close()
		return nil, err
	}
	return stage, nil
}

// A positive-length ordinary S3 PUT cannot publish before its complete body is
// validated. Expect/continue exposes an owner's early admission503 without
// consuming input. No bytes are replayed: any Read ends this retry privilege.
// Zero-body and COPY requests deliberately never use this transport.
type s3UntouchedForwardTransport struct {
	base  *http.Transport
	route func(*http.Request) bool
}
type s3ForwardBody struct {
	source   io.ReadCloser
	state    atomic.Uint32
	closeErr error
	once     sync.Once
	closed   chan struct{}
}

func (b *s3ForwardBody) Read(p []byte) (int, error) {
	for {
		state := b.state.Load()
		if state&2 != 0 {
			return 0, client.ErrClosed
		}
		if state&1 != 0 || b.state.CompareAndSwap(0, 1) {
			return b.source.Read(p)
		}
	}
}

// Untouched Close leaves the incoming body intact for a proven pre-body retry.
// Once any Read entered, retain normal transport cancellation/Close behavior.
func (b *s3ForwardBody) Close() error {
	b.once.Do(func() {
		for {
			state := b.state.Load()
			if b.state.CompareAndSwap(state, state|2) {
				if state&1 != 0 {
					b.closeErr = b.source.Close()
				}
				close(b.closed)
				return
			}
		}
	})
	return b.closeErr
}
func (t *s3UntouchedForwardTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	for {
		body := &s3ForwardBody{source: req.Body, closed: make(chan struct{})}
		outgoing := req.Clone(req.Context())
		outgoing.Body = body
		outgoing.Header.Set("Expect", "100-continue")
		response, err := t.base.RoundTrip(outgoing)
		if err == nil && response.StatusCode != 503 {
			return response, nil
		}
		// Freeze the read-entry state before considering retry. A consumed or
		// blocked source is closed to preserve normal transport cancellation;
		// an untouched source remains open and no late writer may enter it.
		_ = body.Close()
		select {
		case <-body.closed:
		case <-req.Context().Done():
			if response != nil {
				response.Body.Close()
			}
			return nil, req.Context().Err()
		}
		if body.state.Load()&1 != 0 || !t.route(req) {
			return response, err
		}
		if response != nil {
			response.Body.Close()
		}
		timer := time.NewTimer(20 * time.Millisecond)
		select {
		case <-req.Context().Done():
			timer.Stop()
			return nil, req.Context().Err()
		case <-timer.C:
		}
	}
}
