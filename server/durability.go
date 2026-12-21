// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"sync"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

type durabilityVolume struct {
	v          *volume.Volume
	generation uint64
}
type bucketDurability struct {
	peers             map[replicaDisk]uint64
	sequence, durable uint64
	volumes           map[*volume.Volume]uint64
}
type durabilityState struct {
	mu      sync.Mutex
	buckets map[volume.ID]*bucketDurability
}

// acceptedCheckpoint is returned before consuming an incoming payload or
// changing an object. The caller drops node admission locks, waits, then reruns
// all authorization/placement/quota checks. It is not a transaction or a client
// retry: the same storage request and payload remain local to this operation.
type acceptedCheckpoint struct {
	volume     *volume.Volume
	generation uint64
}

func (*acceptedCheckpoint) Error() string { return "waiting for local write fence" }

// metadataAdmissionWait leaves node admission before waiting for a contended
// Volume metadata lock. A buffered writer must not wait for an unrelated
// physical checkpoint simply because TryOpenBuffered lost the lock race.
type metadataAdmissionWait struct{ volume *volume.Volume }

func (*metadataAdmissionWait) Error() string { return "waiting for volume metadata admission" }

// A completed logical mutation waiting only for its durability ACK. Its payload
// must never be consumed again, nor its APPEND/CAS applied a second time.
type publishedCheckpoint struct {
	volume     *volume.Volume
	generation uint64
}

func (*publishedCheckpoint) Error() string {
	return "published mutation awaiting durable acknowledgement"
}

func (s *Server) recordAccepted(bucket volume.ID, v *volume.Volume, generation uint64) {
	d := &s.durability
	d.mu.Lock()
	defer d.mu.Unlock()
	b := d.bucket(bucket)
	b.sequence++
	b.volumes[v] = max(b.volumes[v], generation)
}
func (d *durabilityState) bucket(bucket volume.ID) *bucketDurability {
	if d.buckets == nil {
		d.buckets = map[volume.ID]*bucketDurability{}
	}
	b := d.buckets[bucket]
	if b == nil {
		b = &bucketDurability{volumes: map[*volume.Volume]uint64{}}
		d.buckets[bucket] = b
	}
	return b
}
func (s *Server) acceptedMark(bucket volume.ID) (client.CommitMark, bool) {
	d := &s.durability
	d.mu.Lock()
	defer d.mu.Unlock()
	b := d.buckets[bucket]
	if b == nil || b.sequence <= b.durable {
		return client.CommitMark{}, false
	}
	return client.CommitMark{Boot: s.writeMarkEpoch(), Sequence: b.sequence}, true
}

// Optional confirmation accompanies existing accepted marks. Unknown response
// headers are ignored by older clients; only a positively checked local prefix
// is confirmed, without issuing storage I/O or starting a checkpoint.
// Confirmation is optional: a busy volume must never delay unrelated replies.
const durabilityConfirmedHeader uint64 = 49

func (s *Server) durabilityResponse(status int, result []byte, bucket volume.ID) []byte {
	d := &s.durability
	d.mu.Lock()
	b := d.buckets[bucket]
	if b == nil || b.sequence == 0 {
		d.mu.Unlock()
		return client.ResponseBody(status, result, "")
	}
	mark := client.CommitMark{Boot: s.writeMarkEpoch(), Sequence: b.sequence}
	pending := b.sequence > b.durable
	refs := make([]durabilityVolume, 0, len(b.volumes))
	for v, g := range b.volumes {
		refs = append(refs, durabilityVolume{v, g})
	}
	confirmed := len(b.peers) == 0
	d.mu.Unlock()
	for _, ref := range refs {
		if !ref.v.TryIsDurableThrough(ref.generation) {
			confirmed = false
			break
		}
	}
	e := client.Encoder{}
	e.V(uint64(status))
	h := client.Encoder{}
	count := uint64(0)
	if pending {
		count++
	}
	if confirmed {
		count++
	}
	h.V(count)
	if pending {
		h.V(client.DurabilityHeader)
		h.Blob(mark.MarshalBinary())
	}
	if confirmed {
		h.V(durabilityConfirmedHeader)
		h.Blob(mark.MarshalBinary())
	}
	e.Blob(h.B)
	e.B = append(e.B, result...)
	return e.B
}
func (s *Server) executeSync(ctx context.Context, m client.Message, ws *wsSession, p principal) ([]byte, int, error) {
	d := client.Decoder{B: m.Body}
	bucket := volume.ID(d.ID())
	boot, seq := d.ID(), d.U64()
	if d.Done() != nil || seq == 0 || boot == (client.ID{}) {
		return nil, 0, fail(400, "invalid durability mark")
	}
	if boot != s.writeMarkEpoch() {
		return nil, 410, fail(410, "durability mark belongs to another server incarnation")
	}
	b, err := s.Bucket(bucket)
	if err != nil {
		return nil, 0, err
	}
	if ws != nil && (ws.authorization == nil || ws.authorization.bucket != b) {
		return nil, 0, ErrBucketForbidden
	}
	permission := BucketRead
	if ws != nil && ws.authorization != nil {
		for _, candidate := range []BucketPermissions{BucketRead, BucketWrite, BucketAppend, BucketDelete} {
			if ws.authorization.permissions&candidate != 0 {
				permission = candidate
				break
			}
		}
	}
	if _, err = b.authorize(p, permission); err != nil {
		return nil, 0, err
	}
	// The durability ledger owns both the sequence and the volume cut.
	// An unrelated control round may be awaiting a peer for minutes.
	s.durability.mu.Lock()
	state := s.durability.buckets[bucket]
	if state == nil || seq > state.sequence {
		s.durability.mu.Unlock()
		return nil, 0, fail(412, "unknown durability mark")
	}
	cut := state.sequence
	volumes := make([]durabilityVolume, 0, len(state.volumes))
	for v, g := range state.volumes {
		volumes = append(volumes, durabilityVolume{v, g})
	}
	s.durability.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if err := s.syncReplicas(ctx, bucket); err != nil {
		return nil, 0, err
	}
	// Independent local volumes share a logical cut, not an IO dependency.
	// Start their explicit checkpoints together, as ConnectionSync already
	// does. Each volume still coalesces its own captured generation and retains
	// the unchanged WAL publication ordering. No peer broadcast is involved.
	var wait sync.WaitGroup
	failures := make(chan error, len(volumes))
	for _, ref := range volumes {
		wait.Add(1)
		go func(ref durabilityVolume) {
			defer wait.Done()
			if err := ctx.Err(); err != nil {
				failures <- err
				return
			}
			if err := ref.v.CheckpointThrough(ref.generation); err != nil {
				failures <- err
			}
		}(ref)
	}
	wait.Wait()
	close(failures)
	for err := range failures {
		return nil, 0, err
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	s.durability.mu.Lock()
	for _, ref := range volumes {
		if state.volumes[ref.v] == ref.generation {
			delete(state.volumes, ref.v)
		}
	}
	if state.durable < cut {
		state.durable = cut
	}
	s.durability.mu.Unlock()
	return (client.CommitMark{Boot: s.writeMarkEpoch(), Sequence: cut}).MarshalBinary(), 200, nil
}

// pruneDurability only forgets generations already persisted by an explicit
// fence, a durable mutation, or necessary storage-engine checkpoint. It must
// never start disk I/O: accepted writes have no periodic durability deadline.
func (s *Server) pruneDurability() {
	type cleanup struct {
		state *bucketDurability
		cut   uint64
		refs  []durabilityVolume
	}
	d := &s.durability
	d.mu.Lock()
	work := make([]cleanup, 0, len(d.buckets))
	for _, state := range d.buckets {
		if len(state.peers) != 0 || len(state.volumes) == 0 {
			continue
		}
		item := cleanup{state: state, cut: state.sequence}
		for v, g := range state.volumes {
			item.refs = append(item.refs, durabilityVolume{v, g})
		}
		work = append(work, item)
	}
	d.mu.Unlock()
	for _, item := range work {
		confirmed := item.refs[:0]
		allConfirmed := true
		for _, ref := range item.refs {
			if ref.v.TryIsDurableThrough(ref.generation) {
				confirmed = append(confirmed, ref)
			} else {
				allConfirmed = false
			}
		}
		if len(confirmed) == 0 {
			continue
		}
		d.mu.Lock()
		// One still-pending volume must not retain closed/replaced peers.
		// Newer publications on a confirmed volume remain for the next fence.
		for _, ref := range confirmed {
			if item.state.volumes[ref.v] == ref.generation {
				delete(item.state.volumes, ref.v)
			}
		}
		// Removing individual confirmed references does not certify a bucket
		// prefix until every generation in this captured cut is persisted.
		if allConfirmed && item.state.durable < item.cut {
			item.state.durable = item.cut
		}
		d.mu.Unlock()
	}
}

func (s *Server) startDurabilityCleanup() {
	s.workers.Add(1)
	go func() {
		defer s.workers.Done()
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-s.ctx.Done():
				return
			case <-tick.C:
				s.pruneDurability()
			}
		}
	}()
}
