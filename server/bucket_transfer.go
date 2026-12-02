// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Transfer is explicit administration, not a placement/statistics scan. It uses
// existing exclusive object leases to keep a coherent source and an unpublished
// (empty, disconnected) target. No filesystem or blockdevice format is decoded.
// Job/worker state and destination credentials live only in RAM. A coordinator
// restart aborts the job, never declares success; lease recovery releases orphan
// leases. A failed destination remains partial and must be inspected/cleared.
// Progress means accepted bytes, not durable bytes. Only successful final Sync
// on EVERY worker makes the job fulfilled. Socket close never implies Sync.
type transferRegistry struct {
	mu      sync.Mutex
	jobs    map[client.ID]*transferJob
	workers map[client.ID]*transferWorker
}
type transferStatus struct {
	ID            string `json:"id"`
	Source        string `json:"source"`
	Destination   string `json:"destination,omitempty"`
	Endpoint      string `json:"endpoint,omitempty"`
	DestinationID string `json:"destination_id,omitempty"`
	State         string `json:"state"`
	Objects       uint64 `json:"objects"`
	Bytes         uint64 `json:"bytes"`
	Error         string `json:"error,omitempty"`
}
type transferJob struct {
	mu     sync.Mutex
	status transferStatus
	digest [32]byte
	actor  string
	cancel context.CancelFunc
}
type transferRequest struct {
	source                               volume.ID
	endpoint, username, password, bucket string
	create                               bool
}

func decodeTransferRequest(body []byte) (transferRequest, error) {
	d := client.Decoder{B: body}
	r := transferRequest{}
	if d.U16() != 1 {
		return r, client.ErrProtocol
	}
	r.source = volume.ID(d.ID())
	r.endpoint = d.Text()
	r.username = d.Text()
	r.password = d.Text()
	r.bucket = d.Text()
	r.create = d.Bool()
	u, err := url.Parse(r.endpoint)
	if d.Done() != nil || r.source == (volume.ID{}) || r.source == systemBucket || err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Scheme != "http" && u.Scheme != "ws" || u.Path != "" && u.Path != "/" && u.Path != "/api/ws" || r.username == "" || strings.Contains(r.username, ":") || r.password == "" || r.bucket == "" || len(r.bucket) > 260 || len(r.endpoint) > 2048 || len(r.username) > 128 || len(r.password) > 4096 {
		return r, fail(400, "invalid transfer endpoint, credentials or bucket")
	}
	return r, nil
}
func (j *transferJob) snapshot() transferStatus { j.mu.Lock(); defer j.mu.Unlock(); return j.status }
func (j *transferJob) add(objects, bytes uint64) {
	j.mu.Lock()
	j.status.Objects += objects
	j.status.Bytes += bytes
	j.mu.Unlock()
}
func (s *Server) executeTransfer(m client.Message, p principal) ([]byte, int, error) {
	if err := s.requireAdmin(p); err != nil {
		return nil, 0, err
	}
	if m.Kind != client.Request || m.ID == (client.ID{}) {
		return nil, 0, fail(400, "transfer requires a request ID")
	}
	if m.Opcode != client.BucketTransferStart {
		d := client.Decoder{B: m.Body}
		id := d.ID()
		if d.Done() != nil {
			return nil, 0, client.ErrProtocol
		}
		s.transfers.mu.Lock()
		j := s.transfers.jobs[id]
		if j == nil {
			var err error
			j, err = s.loadTransferReceipt(id)
			if err != nil {
				s.transfers.mu.Unlock()
				return nil, 0, err
			}
			if j != nil {
				if s.transfers.jobs == nil {
					s.transfers.jobs = map[client.ID]*transferJob{}
				}
				s.transfers.jobs[id] = j
			}
		}
		s.transfers.mu.Unlock()
		if j == nil {
			return nil, 0, fail(404, "transfer job not found on this node")
		}
		if m.Opcode == client.BucketTransferCancel {
			j.cancel()
		}
		return s.metadataResult(adminRequestContext(s, p), j.snapshot(), 200)
	}
	r, err := decodeTransferRequest(m.Body)
	if err != nil {
		return nil, 0, err
	}
	if s.shortStopping.Load() || s.clusterPaused() || s.forceFrozen() {
		return nil, 0, fail(503, "node is stopping")
	}
	if _, err = s.Bucket(r.source); err != nil {
		return nil, 0, err
	}
	// A keyed digest prevents the RAM retry table becoming a password oracle.
	s.mu.RLock()
	key := s.cfg.Auth.ClusterToken
	s.mu.RUnlock()
	mac := hmac.New(sha256.New, []byte(key))
	mac.Write([]byte(p.User.ID))
	mac.Write(m.Body)
	var digest [32]byte
	copy(digest[:], mac.Sum(nil))
	s.transfers.mu.Lock()
	old := s.transfers.jobs[m.ID]
	if old == nil {
		old, err = s.loadTransferReceipt(m.ID)
		if err != nil {
			s.transfers.mu.Unlock()
			return nil, 0, err
		}
	}
	if old != nil {
		s.transfers.mu.Unlock()
		if old.digest != digest || old.actor != p.User.ID {
			return nil, 0, fail(409, "transfer ID reused with different input")
		}
		return s.metadataResult(adminRequestContext(s, p), old.snapshot(), 202)
	}
	if s.transfers.jobs == nil {
		s.transfers.jobs = map[client.ID]*transferJob{}
	}
	// Completed records are informational only. Keep a bounded retry window; no
	// secret is retained in a completed job and no accepted write is replayed.
	if len(s.transfers.jobs) >= 256 {
		for id, j := range s.transfers.jobs {
			if state := j.snapshot().State; state != "running" {
				delete(s.transfers.jobs, id)
			}
		}
	}
	if len(s.transfers.jobs) >= 256 {
		s.transfers.mu.Unlock()
		return nil, 0, fail(429, "too many active transfers")
	}
	ctx, cancel := context.WithCancel(s.ctx)
	j := &transferJob{status: transferStatus{ID: m.ID.String(), Source: r.source.String(), Destination: r.bucket, Endpoint: r.endpoint, State: "running"}, digest: digest, actor: p.User.ID, cancel: cancel}
	if err = s.saveTransferReceipt(j); err != nil {
		s.transfers.mu.Unlock()
		cancel()
		return nil, 0, err
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.transfers.mu.Unlock()
		cancel()
		return nil, 0, fail(503, "server is stopping")
	}
	s.workers.Add(1)
	s.mu.Unlock()
	s.transfers.jobs[m.ID] = j
	s.transfers.mu.Unlock()
	go func() {
		defer s.workers.Done()
		defer cancel()
		err := s.runTransfer(ctx, m.ID, r, p, j)
		final := j.snapshot()
		if err != nil {
			final.State = "failed"
			if errors.Is(err, context.Canceled) {
				final.Error = "transfer cancelled; destination may contain accepted objects"
			} else {
				final.Error = safeTransferError(err, r)
			}
		} else {
			final.State = "fulfilled"
		}
		if err = s.saveTransferReceiptStatus(j, final); err != nil {
			final.State = "failed"
			final.Error = "could not persist transfer result; inspect the destination"
		}
		j.mu.Lock()
		j.status = final
		j.mu.Unlock()
	}()
	return s.metadataResult(adminRequestContext(s, p), j.snapshot(), 202)
}
func safeTransferError(err error, _ transferRequest) string {
	// Even apiError may wrap a remote peer's untrusted response body. Never
	// reflect arbitrary error text, encoded credentials, or lease capabilities.
	return fmt.Sprintf("transfer failed (status %d); destination may contain accepted objects", objectStatus(err))
}

func (s *Server) runTransfer(ctx context.Context, id client.ID, r transferRequest, p principal, j *transferJob) (err error) {
	if err = s.requireTransferCompatibility(ctx); err != nil {
		return err
	}
	// Keep a source admission fence until all destination durability ACKs arrive.
	// An unbound admin socket is not a bucket capability. Revalidate the admin
	// above, then mint the existing scoped server-side frontend credential. Keep
	// the original principal for revocation checks during the asynchronous job.
	actor, err := s.transferActor(p)
	if err != nil {
		return err
	}
	source, err := s.openFrontend(ctx, r.source, actor)
	if err != nil {
		return err
	}
	defer source.Close()
	if err = source.BeginObjectLease(ctx, true); err != nil {
		return fmt.Errorf("source must be idle: %w", err)
	}
	defer func() { err = errors.Join(err, endTransferLease(ctx, source.Client)) }()
	sourceToken, err := source.ObjectLeaseToken()
	if err != nil {
		return err
	}
	selector := r.bucket
	if r.create {
		var created client.BucketID
		created, err = client.CreatePrefixBucket(ctx, r.endpoint, r.username, r.password, strings.TrimPrefix(r.bucket, "name:"))
		if created != (client.ID{}) {
			j.mu.Lock()
			j.status.DestinationID = created.String()
			j.mu.Unlock()
		}
		if err != nil {
			return fmt.Errorf("create destination: %w", err)
		}
		selector = created.String() // A freshly created literal name may look like a hexadecimal ID.
	}
	b, err := s.Bucket(r.source)
	if err != nil {
		return err
	}
	format := b.Describe().Format
	if format == "" {
		format = internalObjectFormat
	}
	target, err := client.DialBucket(ctx, r.endpoint, r.username, r.password, selector, format)
	if err != nil {
		return fmt.Errorf("open destination: %w", err)
	}
	defer target.Close()
	j.mu.Lock()
	j.status.DestinationID = target.BucketID().String()
	j.mu.Unlock()
	if err = target.BeginObjectLease(ctx, false); err != nil {
		return fmt.Errorf("destination must be idle: %w", err)
	}
	defer func() { err = errors.Join(err, endTransferLease(ctx, target)) }()
	targetToken, err := target.ObjectLeaseToken()
	if err != nil {
		return err
	}
	if err = transferRequireEmpty(ctx, target); err != nil {
		return err
	}

	topology, err := s.cowTopology()
	if err != nil {
		return err
	}
	proof, err := topology.proof(r.source)
	if err != nil {
		return err
	}
	placement := s.placement.Load()
	members := s.cowMembers()
	if len(members) == 0 {
		return fail(503, "source membership unavailable")
	}
	// The source COW component can inherit records from differently scoped PGs;
	// inventory every admitted node, not only nodes owning the source's own PG.
	var opened []client.ID
	defer func() {
		clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		for _, node := range opened {
			e := client.Encoder{}
			e.ID(id)
			_, closeErr := s.transferCall(clean, node, peerTransferClose, e.B)
			err = errors.Join(err, closeErr)
		}
	}()
	for _, node := range members {
		e := client.Encoder{}
		e.U16(1)
		e.ID(id)
		e.ID(client.ID(r.source))
		e.ID(sourceToken)
		e.Text(r.endpoint)
		e.Text(r.username)
		e.Text(r.password)
		e.ID(target.BucketID())
		e.Text(format)
		e.ID(targetToken)
		opened = append(opened, node) // Include an executed OPEN whose reply is lost.
		if _, err = s.transferCall(ctx, node, peerTransferOpen, e.B); err != nil {
			return err
		}
	}
	var after *volume.ObjectID
	for {
		if err = ctx.Err(); err != nil {
			return err
		}
		if err = source.CheckObjectLease(ctx); err != nil {
			return err
		}
		if err = s.requireAdmin(p); err != nil {
			return err
		}
		if err = s.transferFence(r.source, proof, placement); err != nil {
			return err
		}
		ids, more, e := s.transferInventory(ctx, id, members, after, 128)
		if e != nil {
			return e
		}
		type work struct {
			node   client.ID
			object volume.ObjectID
		}
		tasks := make(chan work, 8)
		var wg sync.WaitGroup
		workCtx, cancel := context.WithCancel(ctx)
		var first error
		var errMu sync.Mutex
		recordError := func(e error) {
			errMu.Lock()
			if first == nil {
				first = e
				cancel()
			}
			errMu.Unlock()
		}
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for task := range tasks {
					enc := client.Encoder{}
					enc.ID(id)
					enc.B = append(enc.B, task.object[:]...)
					body, e := s.transferCall(workCtx, task.node, peerTransferCopy, enc.B)
					if e != nil {
						recordError(e)
						continue
					}
					d := client.Decoder{B: body}
					n := d.U64()
					if d.Done() != nil {
						recordError(client.ErrProtocol)
					} else {
						j.add(1, n)
					}
				}
			}()
		}
		for _, object := range ids {
			if workCtx.Err() != nil {
				break
			}
			if object == volume.ObjectID(client.ObjectReferenceRootID()) {
				continue
			}
			snap, e := s.cowLogicalSnapshot(workCtx, r.source, object, true)
			if e != nil {
				recordError(e)
				break
			}
			if snap == nil || snap.Info.Deleted {
				snap.close()
				continue
			}
			node := snap.node
			snap.close()
			select {
			case tasks <- work{node, object}:
			case <-workCtx.Done():
			}
		}
		close(tasks)
		wg.Wait()
		cancel()
		if first != nil {
			return first
		}
		if err = source.CheckObjectLease(ctx); err != nil {
			return err
		}
		if !more {
			break
		}
		if len(ids) == 0 {
			return fail(500, "transfer inventory cursor made no progress")
		}
		next := ids[len(ids)-1]
		after = &next
	}
	if err = s.requireAdmin(p); err != nil {
		return err
	}
	if err = s.transferFence(r.source, proof, placement); err != nil {
		return err
	}
	// Exactly one explicit durability fence per worker, after all object requests.
	// A failure on any target owner is failure of the whole transfer.
	var wg sync.WaitGroup
	errs := make(chan error, len(opened))
	for _, node := range opened {
		wg.Add(1)
		go func(node client.ID) {
			defer wg.Done()
			e := client.Encoder{}
			e.ID(id)
			_, e2 := s.transferCall(ctx, node, peerTransferSync, e.B)
			if e2 != nil {
				errs <- e2
			}
		}(node)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		err = errors.Join(err, e)
	}
	err = errors.Join(err, source.CheckObjectLease(ctx))
	return err
}
func (s *Server) transferFence(bucket volume.ID, proof [32]byte, placement *placementImage) error {
	g, err := s.cowTopology()
	if err != nil {
		return err
	}
	now, err := g.proof(bucket)
	if err != nil {
		return err
	}
	changed := now != proof
	current := s.placement.Load()
	if !changed && current != placement {
		for _, id := range g.graph.component(bucket) {
			if inventoryStamp(current.bucketEntries(client.ID(id)), client.ID{}) != inventoryStamp(placement.bucketEntries(client.ID(id)), client.ID{}) {
				changed = true
				break
			}
		}
	}
	if changed {
		return fail(409, "source topology or placement changed; retry transfer with an empty destination")
	}
	return nil
}
func (s *Server) transferCall(ctx context.Context, node client.ID, op uint16, body []byte) ([]byte, error) {
	if s.cowLocal(node) {
		return s.transferPeer(ctx, client.Message{Kind: client.Request, Opcode: op, Body: body})
	}
	if s.control == nil {
		return nil, fail(503, "transfer peer transport unavailable")
	}
	return (peerControlParticipants{runtime: s.control}).call(ctx, node, op, body)
}
func (s *Server) transferInventory(ctx context.Context, id client.ID, members []client.ID, after *volume.ObjectID, limit uint32) ([]volume.ObjectID, bool, error) {
	type page struct {
		ids  []volume.ObjectID
		more bool
		err  error
	}
	results := make(chan page, len(members))
	for _, node := range members {
		go func(node client.ID) {
			e := client.Encoder{}
			e.ID(id)
			e.Bool(after != nil)
			if after != nil {
				e.B = append(e.B, after[:]...)
			}
			e.U32(limit)
			body, err := s.transferCall(ctx, node, peerTransferInventory, e.B)
			if err != nil {
				results <- page{err: err}
				return
			}
			d := client.Decoder{B: body}
			more := d.Bool()
			ids := make([]volume.ObjectID, 0, limit)
			for n := d.Count(uint64(limit)); n > 0; n-- {
				var oid volume.ObjectID
				copy(oid[:], d.Take(32))
				if after != nil && strings.Compare(string(oid[:]), string(after[:])) <= 0 {
					d.Err = client.ErrProtocol
				}
				ids = append(ids, oid)
			}
			results <- page{ids, more, d.Done()}
		}(node)
	}
	seen := map[volume.ObjectID]bool{}
	more := false
	var resultErr error
	for range members {
		p := <-results
		if p.err != nil {
			resultErr = errors.Join(resultErr, p.err)
		}
		more = more || p.more
		for _, oid := range p.ids {
			seen[oid] = true
		}
	}
	if resultErr != nil {
		return nil, false, resultErr
	}
	ids := make([]volume.ObjectID, 0, len(seen))
	for oid := range seen {
		ids = append(ids, oid)
	}
	sort.Slice(ids, func(i, j int) bool { return string(ids[i][:]) < string(ids[j][:]) })
	if len(ids) > int(limit) {
		ids = ids[:limit]
		more = true
	}
	return ids, more, nil
}

func (s *Server) requireTransferCompatibility(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	local := s.protocolVersion()
	if s.controller == nil {
		return nil
	}
	view := s.currentSystem.Load()
	if view == nil {
		return fail(503, "transfer membership unavailable")
	}
	for _, member := range view.manifest.Membership.Members {
		if member.ID.String() == s.running.Node.ID {
			continue
		}
		for op := peerTransferOpen; op <= peerTransferClose; op++ {
			if err := checkPeerOperation(local, s.issuerProfile(member.ID), op); err != nil {
				return fail(426, "all source nodes must support distributed transfer")
			}
		}
	}
	if s.currentSystem.Load() != view {
		return fail(503, "transfer membership changed")
	}
	return ctx.Err()
}

func endTransferLease(ctx context.Context, c *client.Client) error {
	clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	return c.EndObjectLease(clean)
}

// The WebSocket upgrade intentionally erased the password hash. Rehydrate an
// internal frontend principal only after checking the cached account revision
// under admission; never copy a wire-supplied role or resurrect a revoked user.
func (s *Server) transferActor(p principal) (principal, error) {
	s.opMu.RLock()
	defer s.opMu.RUnlock()
	u, err := s.findAccountID(p.User.ID)
	if err != nil || u.Role != "ADMIN" || u.Disabled {
		return principal{}, ErrBucketForbidden
	}
	if p.connection != nil {
		if p.connection.invalid.Load() || !p.connection.admin || p.connection.accountID != u.ID || p.connection.accountRevision != frontendAccountRevision(u) {
			return principal{}, ErrBucketForbidden
		}
	} else if !constantEqual(u.PasswordHash, p.User.PasswordHash) {
		return principal{}, ErrBucketForbidden
	}
	return principal{User: u, frontendPermission: BucketRead}, nil
}

func transferRequireEmpty(ctx context.Context, target *client.Client) error {
	var after *client.ObjectID
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		records, next, err := target.ScanObjects(ctx, after, 128)
		if err != nil {
			return err
		}
		if len(records) != 0 {
			return fail(409, "destination must contain no objects")
		}
		if next == nil {
			return nil
		}
		after = next // Empty tombstone pages still advance the logical inventory.
	}
}
