// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/volume"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestS3NativeStageControlMemoryBoundedAndReleased(t *testing.T) {
	bad := filepath.Join(t.TempDir(), "not-a-directory")
	if e := os.WriteFile(bad, nil, 0600); e != nil {
		t.Fatal(e)
	}
	t.Setenv("TMPDIR", bad)
	node := memorybudget.New(4096)
	stage, e := newS3MemoryStage(context.Background(), node, 1024)
	if e != nil {
		t.Fatal(e)
	}
	used, _ := node.Usage()
	if used != 2048 {
		t.Fatalf("uncharged control body: %d", used)
	}
	if _, e = stage.Write([]byte("body")); e != nil {
		t.Fatal(e)
	}
	stage.Seek(0, io.SeekStart)
	data, e := io.ReadAll(stage)
	if e != nil || string(data) != "body" {
		t.Fatal(string(data), e)
	}
	stage.Close()
	stage.Close()
	used, _ = node.Usage()
	if used != 0 {
		t.Fatal("control stage retained node charge")
	}
	held, e := node.Reserve(context.Background(), nil, 4096)
	if e != nil {
		t.Fatal(e)
	}
	defer held.Release()
	if _, e = newS3MemoryStage(context.Background(), node, 1); objectStatus(e) != 503 {
		t.Fatalf("memory pressure not retryable: %v", e)
	}
	if _, e = newS3MemoryStage(context.Background(), nil, s3ControlBodyLimit+1); objectStatus(e) != 503 {
		t.Fatal("large payload fell back to RAM", e)
	}
}

type s3MeasuredRangeStore struct {
	s3Store
	largest uint64
	calls   int
	after   func()
}

func (s *s3MeasuredRangeStore) GetRangeToMatching(ctx context.Context, id client.ObjectID, off, n uint64, c client.ReadCondition, w io.Writer) (client.ObjectInfo, error) {
	s.largest = max(s.largest, n)
	s.calls++
	info, e := s.s3Store.GetRangeToMatching(ctx, id, off, n, c, w)
	after := s.after
	s.after = nil
	if after != nil {
		after()
	}
	return info, e
}
func TestS3NativeStageCopyUsesConditionalBoundedRanges(t *testing.T) {
	s, b, _ := s3TestSetup(t)
	store := &s3MeasuredRangeStore{s3Store: s3Store{b: b, p: userPrincipal(t, s)}}
	api := client.NewS3(store)
	ctx := context.Background()
	old := bytes.Repeat([]byte("o"), 3<<20)
	obj, e := api.Put(ctx, "source", bytes.NewReader(old), uint64(len(old)), client.S3PutOptions{})
	if e != nil {
		t.Fatal(e)
	}
	source := &s3ConditionalCopySource{ctx: ctx, source: api, object: obj, length: obj.Size}
	var out bytes.Buffer
	if _, e = io.Copy(&out, source); e != nil {
		t.Fatal(e)
	}
	if !bytes.Equal(out.Bytes(), old) || store.largest > 1<<20 {
		t.Fatalf("wrong or unbounded copy: %d", store.largest)
	}
	source.Seek(0, io.SeekStart)
	store.after = func() {
		if _, err := api.Put(ctx, "source", bytes.NewReader(bytes.Repeat([]byte("n"), len(old))), uint64(len(old)), client.S3PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	buf := make([]byte, 2<<20)
	n, e := source.ReadAt(buf, 0)
	var changed *s3CopySourceChanged
	if n != 1<<20 || !errors.As(e, &changed) || !errors.Is(e, client.ErrPrecondition) {
		t.Fatalf("mixed concurrent source accepted: %d %v", n, e)
	}
}

func TestS3NativeStageLargePrefixAdoptionDoesNotRecopyBody(t *testing.T) {
	s, b, _ := s3TestSetup(t)
	p := userPrincipal(t, s)
	p.frontendPermission = BucketWrite
	ctx := context.Background()
	name := "native-large"
	bad := filepath.Join(t.TempDir(), "not-a-directory")
	if e := os.WriteFile(bad, nil, 0600); e != nil {
		t.Fatal(e)
	}
	t.Setenv("TMPDIR", bad)
	size := uint64(17 << 20)
	body, e := s.newS3NativeBody(ctx, b, p, client.S3MetadataID(name), size)
	if e != nil {
		t.Fatal(e)
	}
	defer body.Close()
	block := bytes.Repeat([]byte("body"), 16<<10)
	for remaining := size; remaining > 0; {
		count := min(remaining, uint64(len(block)))
		if _, e = body.Write(block[:count]); e != nil {
			t.Fatal(e)
		}
		remaining -= count
	}
	native := body.(*s3NativeBody)
	before := native.payload.Volume().IOStats()
	body.Seek(0, io.SeekStart)
	api := client.NewS3(s3Store{b: b, p: p})
	object, e := api.Put(ctx, name, body, size, client.S3PutOptions{})
	if e != nil {
		t.Fatal(e)
	}
	after := native.payload.Volume().IOStats()
	if delta := after.WriteBytes - before.WriteBytes; delta > size/4 {
		t.Fatalf("publication rewrote payload: %d bytes for body%d", delta, size)
	}
	if after.SyncOps <= before.SyncOps {
		t.Fatal("durable S3 ACK had no explicit final fence")
	}
	var got bytes.Buffer
	if e = api.ReadTo(ctx, object, 0, object.Size, &got); e != nil {
		t.Fatal(e)
	}
	if uint64(got.Len()) != size || !bytes.Equal(got.Bytes()[:len(block)], block) || !bytes.Equal(got.Bytes()[got.Len()-len(block):], block) {
		t.Fatal("prefix-adopted payload was corrupted")
	}
}

func TestS3NativeStageHTTPBodyAndRejectedChecksum(t *testing.T) {
	s, b, _ := s3TestSetup(t)
	bad := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(bad, nil, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", bad)
	payload := bytes.Repeat([]byte("native-http-body"), 1<<20)
	path := "/s3/fop-files/large-http?x-id=PutObject"
	requireS3Status(t, s3TestRequest(t, s, "PUT", path, payload, nil), 200)
	get := s3TestRequest(t, s, "GET", path, nil, nil)
	requireS3Status(t, get, 200)
	if !bytes.Equal(get.Body.Bytes(), payload) {
		t.Fatal("native HTTP payload changed")
	}
	rejected := "/s3/fop-files/rejected-http"
	requireS3Status(t, s3TestRequest(t, s, "PUT", rejected, payload, map[string]string{"Content-MD5": "AAAAAAAAAAAAAAAAAAAAAA=="}), 400)
	if _, _, err := b.Get(context.Background(), userPrincipal(t, s), volume.ObjectID(client.S3MetadataID("rejected-http"))); !errors.Is(err, volume.ErrNotFound) {
		t.Fatal("bad checksum published reservation", err)
	}
}

func TestS3NativeStageOwnerForwardPreservesSignedRequest(t *testing.T) {
	s, b, _ := s3TestSetup(t)
	body := []byte("forward only after selecting native owner")
	var gotHost, gotURI, gotAuth, gotHop string
	var gotBody []byte
	owner := client.ID{252}
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost, gotURI, gotAuth, gotHop = r.Host, r.RequestURI, r.Header.Get("Authorization"), r.Header.Get("X-Stqr-S3-Forwarded")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(201)
	}))
	defer target.Close()
	image, err := buildPlacement([]client.MapPatch{{Membership: 1, Generation: 1, Revision: 1, Bucket: client.ID(b.ID()), ToEnd: true, Addresses: []client.NodeAddress{{Node: owner, Addresses: []string{target.URL}}}, Entries: []client.RangeEntry{{OwnerEpoch: 1, PolicyVersion: 1, Locations: []client.Location{{Node: owner}}}}}})
	if err != nil {
		t.Fatal(err)
	}
	s.placement.Store(image)
	s.directory.Store(&peerDirectoryImage{Nodes: []client.NodeAddress{{Node: owner, Addresses: []string{target.URL}}}})
	req := httptest.NewRequest("PUT", "http://signed-original.example/s3/fop-files/a%20b?x-id=PutObject", bytes.NewReader(body))
	req.RemoteAddr = "127.0.0.1:1234"
	signS3Test(req, body, testS3Secret)
	authorization := req.Header.Get("Authorization")
	response := httptest.NewRecorder()
	s.Handler().ServeHTTP(response, req)
	if response.Code != 201 || gotHost != "signed-original.example" || gotURI != "/s3/fop-files/a%20b?x-id=PutObject" || gotAuth != authorization || gotHop == "" || !bytes.Equal(gotBody, body) {
		t.Fatalf("signed request changed: status%d host%q URI%q hop%q body%q", response.Code, gotHost, gotURI, gotHop, gotBody)
	}
	req = httptest.NewRequest("PUT", "http://signed-original.example/s3/fop-files/a%20b", bytes.NewReader(body))
	req.RemoteAddr = "127.0.0.1:1234"
	req.Header.Set("X-Stqr-S3-Forwarded", "prior")
	signS3Test(req, body, testS3Secret)
	response = httptest.NewRecorder()
	s.Handler().ServeHTTP(response, req)
	requireS3Status(t, response, 503)
}

func TestS3NativeStageFailedPredicateCanRebindPrefix(t *testing.T) {
	s, b, _ := s3TestSetup(t)
	p := userPrincipal(t, s)
	p.frontendPermission = BucketWrite
	ctx := context.Background()
	api := client.NewS3(s3Store{b: b, p: p})
	if _, err := api.Put(ctx, "prefix-retry", bytes.NewReader([]byte("old")), 3, client.S3PutOptions{}); err != nil {
		t.Fatal(err)
	}
	id := client.S3MetadataID("prefix-retry")
	stage, err := s.newS3NativeBody(ctx, b, p, id, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer stage.Close()
	if _, err = stage.Write([]byte("new")); err != nil {
		t.Fatal(err)
	}
	wrong := uint64(1)
	_, err = stage.(*s3NativeBody).PublishPrefix(ctx, id, []byte("unpublished wrong header"), client.PutOptions{RequestID: client.NewRequestID(), ExpectedLength: &wrong})
	if !errors.Is(err, client.ErrPrecondition) {
		t.Fatalf("predicate unexpectedly succeeded: %v", err)
	}
	current, err := api.Head(ctx, "prefix-retry")
	if err != nil || current.Size != 3 {
		t.Fatal("failed prefix changed prior object", err)
	}
	if _, err = stage.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	obj, err := api.Put(ctx, "prefix-retry", stage, 3, client.S3PutOptions{})
	if err != nil {
		t.Fatal("reusable native body rejected", err)
	}
	var out bytes.Buffer
	if err = api.ReadTo(ctx, obj, 0, 3, &out); err != nil || out.String() != "new" {
		t.Fatal(out.String(), err)
	}
}

func TestS3NativeStageMultipartRetainsEarlierPayload(t *testing.T) {
	s, b, _ := s3TestSetup(t)
	bad := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(bad, nil, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", bad)
	id := startS3Multipart(t, s, "native-parts", nil)
	first := bytes.Repeat([]byte("a"), 17<<20)
	one := s3TestRequest(t, s, "PUT", "/s3/fop-files/native-parts?uploadId="+id+"&partNumber=1", first, nil)
	requireS3Status(t, one, 200)
	store := b.allVolumes()[0]
	before := store.IOStats()
	second := bytes.Repeat([]byte("b"), 1<<20)
	two := s3TestRequest(t, s, "PUT", "/s3/fop-files/native-parts?uploadId="+id+"&partNumber=2", second, nil)
	requireS3Status(t, two, 200)
	after := store.IOStats()
	if writes := after.WriteBytes - before.WriteBytes; writes > uint64(len(second))*2+(512<<10) {
		t.Fatalf("earlier multipart body rewritten: new body%d, native writes%d", len(second), writes)
	}
	requireS3Status(t, s3TestRequest(t, s, "PUT", "/s3/fop-files/part-source", second, nil), 200)
	before = store.IOStats()
	copied := s3TestRequest(t, s, "PUT", "/s3/fop-files/native-parts?uploadId="+id+"&partNumber=2", nil, map[string]string{"X-Amz-Copy-Source": "/fop-files/part-source"})
	requireS3Status(t, copied, 200)
	after = store.IOStats()
	if writes := after.WriteBytes - before.WriteBytes; writes > uint64(len(second))*2+(512<<10) {
		t.Fatalf("COPY part rewrote prior payload: new body%d, native writes%d", len(second), writes)
	}
	// The format's checked view sees both retained and new ranges in order.
	api := client.NewS3(s3Store{b: b, p: userPrincipal(t, s)})
	upload, err := api.Multipart(context.Background(), id)
	if err != nil || len(upload.Parts) != 2 || upload.PayloadSize != uint64(len(first)+len(second)) {
		t.Fatal("wrong composed upload", upload, err)
	}
	var out bytes.Buffer
	_, err = (s3Store{b: b, p: userPrincipal(t, s)}).GetRangeTo(context.Background(), mustS3UploadObjectID(t, id), upload.PayloadOffset, upload.PayloadSize, &out)
	raw := out.Bytes()
	if err != nil || len(raw) != len(first)+len(second) || !bytes.Equal(raw[:len(first)], first) || !bytes.Equal(raw[len(first):], second) {
		t.Fatal("composed ranges changed", err)
	}
}
func mustS3UploadObjectID(t *testing.T, id string) client.ObjectID {
	t.Helper()
	oid, err := client.S3UploadObjectID(id)
	if err != nil {
		t.Fatal(err)
	}
	return oid
}

func TestS3NativeStageForwardRetriesOnlyUntouchedInput(t *testing.T) {
	for _, rejectAfterRead := range []bool{false, true} {
		t.Run(fmt.Sprint(rejectAfterRead), func(t *testing.T) {
			var attempts atomic.Int32
			payload := bytes.Repeat([]byte("p"), 1<<20)
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempt := attempts.Add(1)
				if !rejectAfterRead && attempt == 1 {
					w.WriteHeader(503)
					return
				}
				got, err := io.ReadAll(r.Body)
				if err != nil || !bytes.Equal(got, payload) {
					t.Errorf("forward changed body: %d %v", len(got), err)
				}
				if rejectAfterRead {
					w.WriteHeader(503)
				} else {
					w.WriteHeader(200)
				}
			}))
			defer target.Close()
			base := &http.Transport{ExpectContinueTimeout: time.Second, DisableKeepAlives: true}
			defer base.CloseIdleConnections()
			transport := &s3UntouchedForwardTransport{base: base, route: func(*http.Request) bool { return true }}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, "PUT", target.URL, bytes.NewReader(payload))
			if err != nil {
				t.Fatal(err)
			}
			response, err := transport.RoundTrip(req)
			if err != nil {
				t.Fatal(err)
			}
			response.Body.Close()
			wantAttempts, wantStatus := int32(2), 200
			if rejectAfterRead {
				wantAttempts, wantStatus = 1, 503
			}
			if attempts.Load() != wantAttempts || response.StatusCode != wantStatus {
				t.Fatalf("unsafe retry count%d status%d", attempts.Load(), response.StatusCode)
			}
		})
	}
}

type s3BlockedForwardInput struct {
	entered   chan struct{}
	release   chan struct{}
	once      sync.Once
	closeOnce sync.Once
}

func (b *s3BlockedForwardInput) Read([]byte) (int, error) {
	b.once.Do(func() { close(b.entered) })
	<-b.release
	return 0, io.ErrClosedPipe
}
func (b *s3BlockedForwardInput) Close() error {
	b.closeOnce.Do(func() { close(b.release) })
	return nil
}
func TestS3NativeStageForwardReadEntryForbidsReplay(t *testing.T) {
	input := &s3BlockedForwardInput{entered: make(chan struct{}), release: make(chan struct{})}
	var attempts atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.WriteHeader(100)
		<-input.entered
		w.WriteHeader(503)
		w.(http.Flusher).Flush()
	}))
	defer target.Close()
	base := &http.Transport{ExpectContinueTimeout: time.Second, DisableKeepAlives: true}
	defer base.CloseIdleConnections()
	transport := &s3UntouchedForwardTransport{base: base, route: func(*http.Request) bool { return true }}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "PUT", target.URL, input)
	if err != nil {
		t.Fatal(err)
	}
	req.ContentLength = 1 << 20
	response, _ := transport.RoundTrip(req)
	if response != nil {
		response.Body.Close()
	}
	if attempts.Load() != 1 {
		t.Fatal("blocked Read with zero returned bytes replayed", attempts.Load())
	}
	select {
	case <-input.release:
	default:
		t.Fatal("canceled writer input not closed")
	}
}

type s3RelocatedNativeSource struct {
	*bytes.Reader
	options client.PutOptions
}

func (s *s3RelocatedNativeSource) PublishPrefix(_ context.Context, _ client.ObjectID, _ []byte, options client.PutOptions) (client.ObjectInfo, error) {
	s.options = options
	return client.ObjectInfo{}, client.ErrNativePayloadUnavailable
}

type s3PublicationRecordingStore struct {
	s3Store
	options client.PutOptions
}

func (s *s3PublicationRecordingStore) PutFrom(ctx context.Context, id client.ObjectID, src io.Reader, n uint64, options client.PutOptions) (client.ObjectInfo, error) {
	s.options = options
	return s.s3Store.PutFrom(ctx, id, src, n, options)
}
func TestS3NativeStageRelocationFallbackPreservesRequestIdentity(t *testing.T) {
	s, b, _ := s3TestSetup(t)
	store := &s3PublicationRecordingStore{s3Store: s3Store{b: b, p: userPrincipal(t, s)}}
	api := client.NewS3(store)
	ctx := context.Background()
	if _, err := api.Put(ctx, "relocated", bytes.NewReader([]byte("old")), 3, client.S3PutOptions{}); err != nil {
		t.Fatal(err)
	}
	source := &s3RelocatedNativeSource{Reader: bytes.NewReader([]byte("new"))}
	object, err := api.Put(ctx, "relocated", source, 3, client.S3PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if source.options.RequestID == (client.ID{}) || source.options.RequestID != store.options.RequestID || source.options.ExpectedLength == nil || store.options.ExpectedLength == nil || *source.options.ExpectedLength != *store.options.ExpectedLength || !bytes.Equal(source.options.Compare, store.options.Compare) {
		t.Fatal("relocation fallback changed request identity or predicates")
	}
	var out bytes.Buffer
	if err = api.ReadTo(ctx, object, 0, 3, &out); err != nil || out.String() != "new" {
		t.Fatal("fallback changed body", out.String(), err)
	}
}

func TestS3NativeStageUnknownPayloadLengthRoundTrips(t *testing.T) {
	s, b, _ := s3TestSetup(t)
	payload := []byte("unframed object payload")
	req := httptest.NewRequest("PUT", "http://localhost/s3/fop-files/unknown-length", io.NopCloser(bytes.NewReader(payload)))
	req.ContentLength = -1
	req.RemoteAddr = "127.0.0.1:1234"
	signS3Test(req, payload, testS3Secret)
	response := httptest.NewRecorder()
	s.Handler().ServeHTTP(response, req)
	requireS3Status(t, response, 200)
	get := s3TestRequest(t, s, "GET", "/s3/fop-files/unknown-length", nil, nil)
	requireS3Status(t, get, 200)
	if !bytes.Equal(get.Body.Bytes(), payload) {
		t.Fatal("unknown-length body changed", get.Body.String())
	}
	if _, _, err := b.Get(context.Background(), userPrincipal(t, s), volume.ObjectID(client.S3MetadataID("unknown-length"))); err != nil {
		t.Fatal("unknown-length object was not published", err)
	}
}
