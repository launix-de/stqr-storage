// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/launix-de/stqr-storage/client"
)

func TestS3AdmissionReviewUnknownBodyUsesCumulativeMemory(t *testing.T) {
	s := transportMemorySession(t, 64<<20, 25).server
	ctx, finish, err := s.withHTTPMemory(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer finish()
	before, _ := s.memoryBudgetPool().Usage()
	stage, err := newS3GrowingMemoryStage(ctx, ^uint64(0)>>1)
	if err != nil {
		t.Fatal(err)
	}
	defer stage.Close()
	// Exceeds the former fixed 4 MiB control limit, but fits actual node/scope
	// memory. The caller owns input; only stage's retained copy is charged here.
	data := bytes.Repeat([]byte("x"), 5<<20)
	if n, err := stage.Write(data); err != nil || n != len(data) {
		t.Fatal("artificial payload limit", n, err)
	}
	held, _ := s.memoryBudgetPool().Usage()
	if held < before+uint64(len(data)) {
		t.Fatal("body not charged before allocation", held, before)
	}
	if _, err := stage.Write(data[:2<<20]); objectStatus(err) != 503 {
		t.Fatal("actual memory pressure must be retryable", err)
	}
	if stage.length != int64(len(data)) {
		t.Fatal("failed growth changed body length")
	}
	var head [8]byte
	if n, err := stage.ReadAt(head[:], 0); err != nil || n != len(head) || string(head[:]) != "xxxxxxxx" {
		t.Fatal("failed growth corrupted staged data", n, err)
	}
	stage.Close()
	stage.Close()
	if used, _ := s.memoryBudgetPool().Usage(); used != before {
		t.Fatal("stage lifetime leaked memory", used, before)
	}
}

func TestS3AdmissionReviewUnknownBodyPressurePreservesPublishedObject(t *testing.T) {
	s, _, _ := s3TestSetup(t)
	old := []byte("previous committed object")
	requireS3Status(t, s3TestRequest(t, s, "PUT", "/s3/fop-files/pressure", old, nil), 200)
	ctx, finish, err := s.withConsumerMemory(context.Background(), 128<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer finish()
	before, _ := s.memoryBudgetPool().Usage()
	data := bytes.Repeat([]byte("new body"), 1<<17)
	req := httptest.NewRequest("PUT", "http://localhost/s3/fop-files/pressure", io.NopCloser(bytes.NewReader(data)))
	req = req.WithContext(ctx)
	req.ContentLength = -1
	req.RemoteAddr = "127.0.0.1:1234"
	signS3Test(req, data, testS3Secret)
	response := httptest.NewRecorder()
	s.Handler().ServeHTTP(response, req)
	requireS3Status(t, response, 503)
	if held, _ := s.memoryBudgetPool().Usage(); held != before {
		t.Fatal("failed unknown upload retained working memory", held, before)
	}
	get := s3TestRequest(t, s, "GET", "/s3/fop-files/pressure", nil, nil)
	requireS3Status(t, get, 200)
	if !bytes.Equal(get.Body.Bytes(), old) {
		t.Fatal("memory refusal replaced published object", get.Body.String())
	}
}

func TestS3AdmissionReviewConcurrentNativePublication(t *testing.T) {
	s, b, _ := s3TestSetup(t)
	p := userPrincipal(t, s)
	type upload struct {
		ctx  context.Context
		body s3BodyStage
	}
	var uploads [8]upload
	// Reserve all bodies before publishing. This isolates publication/read/
	// durability contention from the separate pre-body HTTP retry mechanism.
	for i := range uploads {
		ctx, finish, err := s.withHTTPMemory(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		ctx = client.WithMemoryBudget(ctx, s.memoryBudgetPool())
		ctx = client.WithMetadataMemory(ctx, reserveHTTPMetadata)
		body, err := s.newS3NativeBody(ctx, b, p, client.S3MetadataID("direct-race"), 128<<10)
		if err != nil {
			finish()
			t.Fatal("pre-body", err)
		}
		t.Cleanup(func() { body.Close(); finish() })
		if _, err = body.Write(bytes.Repeat([]byte{byte('a' + i)}, 128<<10)); err != nil {
			t.Fatal(err)
		}
		if _, err = body.Seek(0, 0); err != nil {
			t.Fatal(err)
		}
		uploads[i] = upload{ctx, body}
	}
	var wg sync.WaitGroup
	for _, u := range uploads {
		wg.Add(1)
		go func(u upload) {
			defer wg.Done()
			obj, err := client.NewS3(s3ReviewDiagnosticStore{s3Store{b: b, p: p}}).Put(u.ctx, "direct-race", u.body, 128<<10, client.S3PutOptions{})
			obj.ReleaseMetadata()
			if err != nil {
				t.Errorf("publish: %T %v", err, err)
			}
		}(u)
	}
	wg.Wait()
}

type s3ReviewDiagnosticStore struct{ s3Store }

func (s s3ReviewDiagnosticStore) Sync(ctx context.Context) error {
	if err := s.s3Store.Sync(ctx); err != nil {
		return fmt.Errorf("S3 explicit sync: %w", err)
	}
	return nil
}
func (s s3ReviewDiagnosticStore) GetRange(ctx context.Context, id client.ObjectID, off, n uint64) ([]byte, client.ObjectInfo, error) {
	b, i, err := s.s3Store.GetRange(ctx, id, off, n)
	if err != nil {
		return b, i, fmt.Errorf("S3 metadata read: %w", err)
	}
	return b, i, nil
}
