// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// The designated recovery client finishes only after the foreground has read
// the first payload chunk. Its next conditional read still names the old large
// upload, but recovery has replaced it with the small Done receipt.
type multipartCompletionReadRace struct {
	client.S3Store
	worker             *client.S3
	workerContext      context.Context
	fence              interface{ Sync(context.Context) error }
	syncs              int
	upload             string
	object             client.ObjectID
	mu                 sync.Mutex
	triggered          bool
	stale              error
	offset, doneLength uint64
}

// Keep the real outer S3 durability boundary through this test adapter.
func (s *multipartCompletionReadRace) Sync(ctx context.Context) error {
	s.mu.Lock()
	s.syncs++
	s.mu.Unlock()
	return s.fence.Sync(ctx)
}

func (s *multipartCompletionReadRace) GetRangeToMatching(ctx context.Context, id client.ObjectID, off, n uint64, condition client.ReadCondition, dst io.Writer) (client.ObjectInfo, error) {
	triggeredNow := false
	if id == s.object && off >= 1<<20 {
		current, err := s.worker.Multipart(s.workerContext, s.upload)
		if err != nil {
			return client.ObjectInfo{}, err
		}
		if current.State == client.S3UploadPublishing {
			s.mu.Lock()
			if !s.triggered {
				s.triggered = true
				triggeredNow = true
			}
			s.mu.Unlock()
			if triggeredNow {
				result, err := s.worker.FinishMultipart(s.workerContext, current)
				result.ReleaseMetadata()
				if err != nil {
					current.ReleaseMetadata()
					return client.ObjectInfo{}, fmt.Errorf("controlled recovery: %w", err)
				}
				done, err := s.worker.Multipart(s.workerContext, s.upload)
				if err != nil {
					current.ReleaseMetadata()
					return client.ObjectInfo{}, err
				}
				s.mu.Lock()
				s.offset, s.doneLength = off, done.PayloadOffset+done.PayloadSize
				s.mu.Unlock()
				state := done.State
				done.ReleaseMetadata()
				if state != client.S3UploadDone {
					current.ReleaseMetadata()
					return client.ObjectInfo{}, errors.New("controlled recovery did not publish Done")
				}
			}
		}
		current.ReleaseMetadata()
	}
	info, err := s.S3Store.GetRangeToMatching(ctx, id, off, n, condition, dst)
	if triggeredNow {
		s.mu.Lock()
		s.stale = err
		s.mu.Unlock()
	}
	return info, err
}

func TestS3MultipartCompletionRecoversConditionalShrinkAfterMigration(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	addTestVolume(t, source.node, "completion-source", "hdd", 16<<20)
	bucket, _ := createProtocolBucket(t, source.node, "controlled-completion")
	remote := addTestVolume(t, target.node, "completion-target", "hdd", 16<<20)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	p := userPrincipal(t, source.node)
	p.frontendPermission = BucketWrite
	// The existing private generic-object frontend leaves this disposable bucket
	// untyped: automatic S3 sweepers cannot steal the controlled recovery step.
	// Encoding/completion still use the real S3 client over real node WebSockets.
	// The ordinary HTTP/S3-format migration case is separately in this gate.
	foreground, err := source.node.openFrontend(ctx, bucket.ID(), p)
	if err != nil {
		t.Fatal(err)
	}
	defer foreground.Close()
	recovery, err := source.node.openFrontend(ctx, bucket.ID(), p)
	if err != nil {
		t.Fatal(err)
	}
	defer recovery.Close()
	if bucket.Describe().Format != "" {
		t.Fatal("controlled fixture unexpectedly enabled automatic sweepers")
	}
	worker := client.NewS3(recovery)
	initial := client.NewS3(foreground)
	upload, err := initial.CreateMultipart(ctx, "finished-concurrently", p.User.ID, "", "", client.S3PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer upload.ReleaseMetadata()
	payload := bytes.Repeat([]byte{0x65}, 2<<20)
	part, err := initial.UploadPart(ctx, upload.ID, 1, bytes.NewReader(payload), uint64(len(payload)), client.S3PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer part.ReleaseMetadata()
	before, ok := source.node.routingPatch(bucket.ID(), volume.ObjectID{})
	if !ok {
		t.Fatal("missing upload placement")
	}
	vid, _ := parseID(remote.VolumeID)
	plan, err := planRangeMove(before, before.Entries[0], target.node.control.ledger.node, vid, uint8(volume.HDD), 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	plan = publishDaemonMove(t, ctx, source.node, plan)
	if err = source.node.scopes.move(ctx, plan); err != nil {
		t.Fatal(err)
	}
	object, err := client.S3UploadObjectID(upload.ID)
	if err != nil {
		t.Fatal(err)
	}
	hook := &multipartCompletionReadRace{S3Store: foreground, worker: worker, workerContext: ctx, fence: foreground, upload: upload.ID, object: object}
	api := client.NewS3(hook)
	result, err := api.CompleteMultipart(ctx, upload.ID, []client.S3CompletedPart{{Number: 1, ETag: part.ETag}}, client.S3PutOptions{})
	if err != nil {
		t.Fatal("foreground did not recover completed upload", err)
	}
	defer result.ReleaseMetadata()
	hook.mu.Lock()
	triggered, stale, offset, doneLength, syncs := hook.triggered, hook.stale, hook.offset, hook.doneLength, hook.syncs
	hook.mu.Unlock()
	if !triggered || offset <= doneLength || !errors.Is(stale, client.ErrPrecondition) {
		t.Fatalf("controlled shrink not observed: triggered=%v offset=%d done=%d err=%v", triggered, offset, doneLength, stale)
	}
	if syncs != 1 {
		t.Fatal("completion did not retain one explicit foreground S3 fence", syncs)
	}
	// A recovered completion receipt is a write result, not a loaded payload
	// descriptor; Stat obtains the ordinary guarded read descriptor.
	stored, err := api.Stat(ctx, result.Key)
	if err != nil {
		t.Fatal(err)
	}
	defer stored.ReleaseMetadata()
	if stored.Size != result.Size || stored.ETag != result.ETag {
		t.Fatal("recovered completion disagrees with stored object")
	}
	var output bytes.Buffer
	if err := api.ReadTo(ctx, stored, 0, stored.Size, &output); err != nil || !bytes.Equal(output.Bytes(), payload) {
		t.Fatal("completed payload changed", output.Len(), err)
	}
	current, err := worker.Multipart(ctx, upload.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer current.ReleaseMetadata()
	if current.State != client.S3UploadDone || current.PayloadSize != 0 || result.Size != uint64(len(payload)) {
		t.Fatal("completion receipt/payload state", current.State, current.PayloadSize, result.Size)
	}
}
