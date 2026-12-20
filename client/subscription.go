// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"crypto/sha256"
	"errors"
	"runtime"
	"sync"
	"weak"

	"github.com/launix-de/stqr-storage/internal/transfer"
)

var ErrSubscriptionResync = errors.New("client: subscription requires a fresh snapshot")
var ErrSubscriptionInvalidated = errors.New("client: subscribed snapshot was invalidated")

// Subscription owns a versioned snapshot and its ordered update stream. The
// transport retains only a weak reference. Close releases it deterministically;
// AddCleanup releases abandoned subscriptions without keeping them alive.
// Snapshots become invalid as soon as transport loss, a cursor gap, backpressure
// or owner movement is observed. Cached snapshots are not linearizable reads
// across independent connections: an update may still be in flight.
type Subscription struct {
	preimage             [32]byte
	retention            *subscriptionRetention
	cacheContext         context.Context
	mu                   sync.RWMutex
	client               *Client
	encryptionKey        [32]byte
	encrypted            bool
	objectID             ObjectID
	id                   ID
	source               *objectTransport
	options              SubscribeOptions
	share, exclusive     bool
	grant                uint64
	data                 []byte
	info                 ObjectInfo
	cursor               uint64
	ready, valid, closed bool
	err                  error
	pending              []ObjectUpdate
	pendingBytes         int
	changed              chan struct{}
	observer             func()
	cleanup              runtime.Cleanup
}
type subscriptionCleanup struct {
	retention *subscriptionRetention
	client    *Client
	id        ID
	target    weak.Pointer[Subscription]
}

func (c *Client) Subscribe(ctx context.Context, id ObjectID, opt SubscribeOptions) (*Subscription, error) {
	return c.subscribe(ctx, id, opt, ObjectSubscribe, false)
}

// Invalidate returns the same initial whole-object or ranged snapshot as
// Subscribe. Its first later publication sends only a terminal invalidation.
func (c *Client) Invalidate(ctx context.Context, id ObjectID, opt InvalidateOptions) (*Subscription, error) {
	return c.subscribe(ctx, id, opt, ObjectInvalidate, false)
}

func (c *Client) subscribe(ctx context.Context, id ObjectID, opt SubscribeOptions, opcode uint16, write bool) (*Subscription, error) {
	key, encrypted := c.encryptedKey()
	ctx = c.memoryContext(ctx)
	if err := c.ready(ctx); err != nil {
		return nil, err
	}
	if opt.Length > ^uint64(0)-opt.Offset || opt.Resume != nil && *opt.Resume == ^uint64(0) {
		return nil, ErrRange
	}
	if opt.ID == (ID{}) {
		opt.ID = NewRequestID()
	}
	cacheContext := context.Background()
	if pool := contextMemory(ctx); pool != nil {
		cacheContext = WithMemoryBudget(cacheContext, pool)
	}
	sub := &Subscription{share: opcode == ObjectShare, exclusive: write, retention: &subscriptionRetention{}, cacheContext: cacheContext, client: c, encryptionKey: key, encrypted: encrypted, objectID: id, id: opt.ID, options: opt, changed: make(chan struct{}, 1)}
	c.subMu.Lock()
	if c.subscriptions == nil {
		c.subscriptions = map[ID]weak.Pointer[Subscription]{}
	}
	if _, exists := c.subscriptions[opt.ID]; exists {
		c.subMu.Unlock()
		return nil, ErrPrecondition
	}
	target := weak.Make(sub)
	c.subscriptions[opt.ID] = target
	c.subMu.Unlock()
	sub.cleanup = runtime.AddCleanup(sub, func(arg subscriptionCleanup) {
		arg.retention.release()
		arg.client.abandonSubscriptionMatching(arg.id, arg.target)
	}, subscriptionCleanup{retention: sub.retention, client: c, id: opt.ID, target: target})
	e := Encoder{}
	c.objectRef(&e, id)
	e.ID(opt.ID)
	e.Bool(opt.Ranged && !encrypted)
	if encrypted {
		e.U64(0)
		e.U64(0)
	} else {
		e.U64(opt.Offset)
		e.U64(opt.Length)
	}
	e.Bool(opt.Resume != nil)
	if opt.Resume != nil {
		e.U64(*opt.Resume)
	}
	if sub.share {
		e.Bool(sub.exclusive)
	}
	r, err := c.do(ctx, opcode, e.B, ID{}, false, nil)
	if err != nil {
		sub.cleanup.Stop()
		sub.retention.release()
		c.abandonSubscription(opt.ID)
		return nil, err
	}
	defer r.close()
	d := Decoder{B: r.result}
	var dataCredit *sdkCredit
	defer func() { dataCredit.Release() }()
	returned, cursor := d.ID(), d.U64()
	info := readObjectInfo(&d)
	mode, total, digest, data := decodeTransfer(&d)
	expected := info.Length
	if opt.Ranged && !encrypted {
		expected = min(opt.Length, info.Length-min(opt.Offset, info.Length))
	}
	if d.Done() != nil || returned != opt.ID || cursor == 0 || total != expected || total > 16<<20 {
		err = ErrProtocol
		if total > 16<<20 {
			err = ErrRange
		}
	}
	if err == nil {
		if mode == 0 {
			if r.transfer != nil || uint64(len(data)) != total || transfer.Sum(data, r.source != nil && r.source.capabilities&CapabilityRawTransfer != 0) != digest {
				err = ErrProtocol
			} else {
				dataCredit, err = reserveSDKMemory(cacheContext, subscriptionMemory, total+128, false)
				if err == nil {
					data = append([]byte(nil), data...)
				}
			}
		} else if (mode == 1 || mode == 2 && r.source != nil && r.source.capabilities&CapabilityDigestTrailer != 0) && r.transfer != nil && r.transfer.length == total && (mode == 2 || r.transfer.digest == digest) {
			if r.transfer.memory == nil {
				err = ErrProtocol
			} else {
				data = r.transfer.memory.Bytes()
				dataCredit = r.transfer.credit
				r.transfer.credit = nil
				r.transfer.memory = nil
			}
		} else {
			err = ErrProtocol
		}
	}
	if err == nil {
		err = c.acceptObjectInfo(info)
	}
	if err == nil && sub.exclusive {
		sub.preimage = sha256.Sum256(data)
	}
	if err == nil && encrypted {
		var cleartext []byte
		cleartext, err = decryptObjectBytes(key, id, data)
		if err == nil {
			info = encryptedInfo(info, cleartext)
			if opt.Ranged {
				start := min(opt.Offset, uint64(len(cleartext)))
				end := min(uint64(len(cleartext)), opt.Offset+opt.Length)
				cleartext = cleartext[start:end]
			}
			data = cleartext
		}
	}
	if err != nil {
		sub.cleanup.Stop()
		sub.retention.release()
		c.abandonSubscription(opt.ID)
		return nil, err
	}
	sub.mu.Lock()
	sub.source = r.source
	sub.data = data
	sub.retention.set(dataCredit)
	dataCredit = nil
	sub.info = info
	sub.cursor = cursor
	sub.grant = cursor
	sub.ready = true
	sub.valid = sub.err == nil
	if !sub.valid {
		sub.data = nil
		sub.retention.set(nil)
	}
	pending := sub.pending
	sub.pending = nil
	sub.pendingBytes = 0
	for _, u := range pending {
		sub.applyLocked(u)
	}
	sub.retention.clearPending()
	ackPending := sub.cursor > cursor
	sub.mu.Unlock()
	c.subMu.Lock()
	if c.subscriptionSources == nil {
		c.subscriptionSources = map[ID]*objectTransport{}
	}
	// A terminal push may overtake the initial snapshot reply. A present nil
	// binding records server-confirmed retirement; never resurrect its cleanup.
	if prior, known := c.subscriptionSources[opt.ID]; !known || prior != nil {
		c.subscriptionSources[opt.ID] = r.source
	}
	c.subMu.Unlock()
	// The initial snapshot has no retained journal entry. A redundant ACK
	// for each cold load can flood the bounded request queue while other
	// readers already admit their next SUBSCRIBE. Only buffered updates need
	// acknowledgment here; later pushes acknowledge themselves in receive.
	if ackPending {
		sub.ack()
	}
	if len(pending) > 0 {
		sub.notify()
	}
	runtime.KeepAlive(sub)
	return sub, nil
}
func (s *Subscription) ID() ID { return s.id }

// Snapshot returns an independent copy; callers cannot corrupt later readers.
func (s *Subscription) Snapshot() ([]byte, ObjectInfo, uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.source != nil {
		select {
		case <-s.source.done:
			return nil, s.info, s.cursor, ErrSubscriptionResync
		default:
		}
	}
	if s.closed {
		return nil, s.info, s.cursor, ErrClosed
	}
	if s.err != nil {
		return nil, s.info, s.cursor, s.err
	}
	if !s.valid {
		return nil, s.info, s.cursor, ErrSubscriptionResync
	}
	info := s.info
	info.Proof = SnapshotProof{Subscription: s.id, Cursor: s.cursor}
	return append([]byte(nil), s.data...), info, s.cursor, nil
}
func (s *Subscription) Changes() <-chan struct{} { return s.changed }

// SetObserver installs a nonblocking invalidation callback. It runs on the
// transport reader and must never issue RPCs or block on a filesystem request.
func (s *Subscription) SetObserver(fn func()) { s.mu.Lock(); s.observer = fn; s.mu.Unlock() }
func (s *Subscription) notify() {
	select {
	case s.changed <- struct{}{}:
	default:
	}
	s.mu.RLock()
	fn := s.observer
	s.mu.RUnlock()
	if fn != nil {
		fn()
	}
}
func (s *Subscription) applyLocked(u ObjectUpdate) {
	defer func() {
		if !s.valid {
			s.data = nil
		}
		if s.data == nil {
			s.retention.set(nil)
		}
	}()
	if s.closed || u.Cursor <= s.cursor {
		return
	}
	if u.Change == UpdateInvalidated && u.Part == 0 && u.Parts == 1 && u.Cursor == s.cursor+1 && len(u.Data) == 0 {
		s.cursor = u.Cursor
		s.valid = false
		s.err = ErrSubscriptionInvalidated
		s.data = nil
		return
	}
	if s.share && u.Change == UpdateResyncRequired && u.Cursor == s.cursor+1 {
		s.cursor = u.Cursor
	}
	if u.Change == UpdateResyncRequired || u.Part != 0 || u.Parts != 1 || u.Cursor != s.cursor+1 {
		s.valid = false
		s.err = ErrSubscriptionResync
		s.data = nil
		return
	}
	if !s.valid {
		return
	}
	if s.encrypted && u.Change == UpdateReplace {
		cleartext, err := decryptObjectBytes(s.encryptionKey, s.objectID, u.Data)
		if err != nil {
			s.valid = false
			s.err = ErrSubscriptionResync
			return
		}
		u.NewLength = uint64(len(cleartext))
		u.Offset = 0
		if s.options.Ranged {
			start := min(s.options.Offset, uint64(len(cleartext)))
			end := min(uint64(len(cleartext)), s.options.Offset+s.options.Length)
			u.Offset = s.options.Offset
			cleartext = cleartext[start:end]
		}
		u.Data = cleartext
	}
	switch u.Change {
	case UpdateReplace:
		length := u.NewLength
		off := uint64(0)
		if s.options.Ranged {
			off = s.options.Offset
			length = min(s.options.Length, u.NewLength-min(off, u.NewLength))
		}
		if u.Offset != off || uint64(len(u.Data)) != length {
			s.valid = false
			s.err = ErrSubscriptionResync
			return
		}
		var credit *sdkCredit
		if s.retention != nil {
			var err error
			credit, err = reserveSDKMemory(s.cacheContext, subscriptionMemory, uint64(len(u.Data))+128, false)
			if err != nil {
				s.valid = false
				s.err = ErrSubscriptionResync
				s.data = nil
				return
			}
		}
		s.data = append([]byte(nil), u.Data...)
		s.retention.set(credit)
		s.err = nil
	case UpdateDelete:
		s.data = nil
		s.err = ErrNotFound
	default:
		s.valid = false
		s.err = ErrSubscriptionResync
		return
	}
	s.info.Length = u.NewLength
	s.cursor = u.Cursor
}
func (s *Subscription) receive(t *objectTransport, u ObjectUpdate) {
	s.mu.Lock()
	if s.source != nil && s.source != t {
		s.mu.Unlock()
		return
	}
	s.source = t
	if !s.ready {
		if len(s.pending) >= 32 || s.pendingBytes+len(u.Data) > 2<<20 {
			s.valid = false
			s.err = ErrSubscriptionResync
		} else {
			var credit *sdkCredit
			var err error
			if s.retention != nil {
				credit, err = reserveSDKMemory(s.cacheContext, subscriptionMemory, uint64(len(u.Data))+128, false)
			}
			if err != nil {
				s.valid = false
				s.err = ErrSubscriptionResync
			} else {
				if s.retention != nil {
					s.retention.add(credit)
				}
				s.pending = append(s.pending, u)
				s.pendingBytes += len(u.Data)
			}
		}
		s.mu.Unlock()
		return
	}
	s.applyLocked(u)
	s.mu.Unlock()
	s.notify()
	s.ack()
}
func (s *Subscription) ack() {
	s.mu.RLock()
	t, cursor, valid := s.source, s.cursor, s.valid || (s.share && !s.exclusive && s.cursor > s.grant)
	s.mu.RUnlock()
	if t == nil || !valid {
		return
	}
	e := Encoder{}
	e.ID(s.id)
	e.U64(cursor)
	if err := t.enqueue(context.Background(), outboundObject{message: Message{Kind: FireAndForget, Opcode: SubscriptionAck, ID: NewRequestID(), Body: e.B}}, false); err != nil {
		t.fail(err)
	}
}
func (s *Subscription) invalidate() {
	s.mu.Lock()
	s.valid = false
	s.data = nil
	s.err = ErrSubscriptionResync
	s.pending = nil
	s.pendingBytes = 0
	s.retention.release()
	s.mu.Unlock()
	s.notify()
}
func (s *Subscription) Close(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.valid = false
	s.data = nil
	s.pending = nil
	s.pendingBytes = 0
	s.retention.release()
	t := s.source
	s.mu.Unlock()
	s.cleanup.Stop()
	s.client.subMu.Lock()
	delete(s.client.subscriptions, s.id)
	bound, known := s.client.subscriptionSources[s.id]
	remoteRetired := known && bound == nil
	delete(s.client.subscriptionSources, s.id)
	s.client.subMu.Unlock()
	s.notify()
	if t == nil || remoteRetired {
		return nil
	}
	e := Encoder{}
	e.ID(s.id)
	r, err := t.roundTrip(ctx, Message{Kind: Request, Opcode: ObjectUnsubscribe, ID: NewRequestID(), Body: e.B}, false, nil)
	r.close()
	if err != nil {
		if enqueueErr := t.enqueue(context.Background(), outboundObject{message: Message{Kind: FireAndForget, Opcode: ObjectUnsubscribe, ID: NewRequestID(), Body: e.B}}, false); enqueueErr != nil {
			t.fail(enqueueErr)
		}
	}
	return err
}
func (c *Client) abandonSubscription(id ID) {
	c.abandonSubscriptionMatching(id, weak.Pointer[Subscription]{})
}

// A queued cleanup belongs to one weak incarnation. Stop does not wait for an
// already running cleanup, so it must never remove a later reuse of the ID.
func (c *Client) abandonSubscriptionMatching(id ID, target weak.Pointer[Subscription]) {
	c.subMu.Lock()
	ptr, ok := c.subscriptions[id]
	if !ok || target != (weak.Pointer[Subscription]{}) && target != ptr {
		c.subMu.Unlock()
		return
	}
	delete(c.subscriptions, id)
	// Remove the weak entry and its binding in one critical section: a new
	// incarnation must not lose its binding to an already queued cleanup.
	t, bound := c.subscriptionSources[id]
	delete(c.subscriptionSources, id)
	c.subMu.Unlock()
	if sub := ptr.Value(); sub != nil {
		sub.mu.RLock()
		if t == nil && !bound {
			t = sub.source
		}
		sub.mu.RUnlock()
	}
	if t != nil {
		e := Encoder{}
		e.ID(id)
		if err := t.enqueue(context.Background(), outboundObject{message: Message{Kind: FireAndForget, Opcode: ObjectUnsubscribe, ID: NewRequestID(), Body: e.B}}, false); err != nil {
			t.fail(err)
		}
	}
}
func (c *Client) receiveSubscription(t *objectTransport, m Message) error {
	if m.Opcode == SubscriptionMoved {
		d := Decoder{B: m.Body}
		id, cursor := d.ID(), d.U64()
		patch, err := DecodeMapPatch(d.B)
		if d.Err != nil || id == (ID{}) || cursor == 0 || err != nil || patch.Bucket != c.bucket {
			return ErrProtocol
		}
		if _, err = c.routes.Apply(patch); err != nil {
			return err
		}
		c.rememberRouters(patch)
		c.subMu.Lock()
		ptr, registered := c.subscriptions[id]
		sub := ptr.Value()
		if bound, known := c.subscriptionSources[id]; known && bound != t {
			sub = nil // a stale transport cannot retire a different incarnation
		} else if registered {
			if c.subscriptionSources == nil {
				c.subscriptionSources = map[ID]*objectTransport{}
			}
			c.subscriptionSources[id] = nil
		}
		c.subMu.Unlock()
		if sub != nil {
			sub.invalidate()
		}
		return nil
	}
	u, err := decodeObjectUpdate(m.Body, t != nil && t.capabilities&CapabilityRawTransfer != 0)
	if err != nil {
		return err
	}
	c.subMu.Lock()
	ptr, registered := c.subscriptions[u.Subscription]
	sub := ptr.Value()
	if c.subscriptionSources == nil {
		c.subscriptionSources = map[ID]*objectTransport{}
	}
	if bound, known := c.subscriptionSources[u.Subscription]; known && bound != t {
		sub = nil // includes a present nil terminal binding
	} else if registered {
		if (u.Change == UpdateResyncRequired || u.Change == UpdateInvalidated) && (sub == nil || !sub.share) {
			// The server has already removed this listener. Keep a nil marker
			// until Close/GC removes the weak entry, so optional cleanup cannot
			// flood a live connection with redundant UNSUBSCRIBE messages.
			c.subscriptionSources[u.Subscription] = nil
		} else {
			c.subscriptionSources[u.Subscription] = t
		}
	}
	c.subMu.Unlock()
	if sub != nil {
		sub.receive(t, u)
	}
	return nil
}
func (c *Client) failSubscriptions(t *objectTransport) {
	c.subMu.Lock()
	var subs []*Subscription
	for id, p := range c.subscriptions {
		if c.subscriptionSources[id] == t {
			if sub := p.Value(); sub != nil {
				subs = append(subs, sub)
			}
			delete(c.subscriptionSources, id)
		}
	}
	c.subMu.Unlock()
	for _, sub := range subs {
		sub.invalidate()
	}
}

func (c *Client) bindSubscriptionTransport(id ID, t *objectTransport) error {
	c.subMu.Lock()
	sub := c.subscriptions[id].Value()
	if bound, known := c.subscriptionSources[id]; known && bound == nil {
		// A failed initial reply may trigger do's automatic transport retry.
		// The previous listener has retired: sending another SUBSCRIBE would
		// create a listener whose cleanup the terminal marker would suppress.
		c.subMu.Unlock()
		return ErrSubscriptionResync
	}
	if sub != nil {
		if c.subscriptionSources == nil {
			c.subscriptionSources = map[ID]*objectTransport{}
		}
		c.subscriptionSources[id] = t
	}
	c.subMu.Unlock()
	if sub != nil {
		sub.mu.Lock()
		if !sub.ready {
			sub.source = t
		}
		sub.mu.Unlock()
	}
	return nil
}
