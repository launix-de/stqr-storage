// SPDX-License-Identifier: GPL-3.0-only
package udpwire

import (
	"context"
	"crypto/rand"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
)

type message struct {
	id                 [16]byte
	parts              [][]byte
	total, offset      uint32
	finish             func(error)
	outstanding, users int
}

type event struct {
	from        *net.UDPAddr
	data        []byte
	first, last uint32
	copied      bool
}
type Sender struct {
	out                          sendState
	conn                         *net.UDPConn
	raw                          syscall.RawConn
	ip                           net.IP
	k                            key
	ready                        atomic.Bool
	jobs                         chan *message
	pulse                        chan struct{}
	stop, done                   chan struct{}
	once                         sync.Once
	submitted, copied, completed atomic.Uint64
}

func (s *Sender) Ready() bool { return s != nil && s.ready.Load() }
func (s *Sender) Stats() (submitted, completed, copied uint64) {
	return s.submitted.Load(), s.completed.Load(), s.copied.Load()
}

// Existing connection traffic is also an opportunity to expose a lost tail.
func (s *Sender) Pulse() {
	if s.Ready() {
		select {
		case s.pulse <- struct{}{}:
		default:
		}
	}
}
func (s *Sender) Close() {
	s.once.Do(func() { close(s.stop) })
}

// Send borrows parts until BOTH the receiver has acknowledged every fragment
// and the kernel has released every submission, including retransmissions.
func (s *Sender) Send(ctx context.Context, id [16]byte, parts [][]byte) error {
	done := make(chan error, 1)
	if err := s.Submit(ctx, id, parts, func(err error) { done <- err }); err != nil {
		return err
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		s.Close()
		return <-done
	}
}

// Submit transfers immutable slices until finish runs. The callback runs on
// the sender event loop and must never wait for another network operation.
func (s *Sender) Submit(ctx context.Context, id [16]byte, parts [][]byte, finish func(error)) error {
	m := &message{id: id, parts: parts, finish: finish}
	for _, part := range parts {
		if len(part) > MaxReply-int(m.total) {
			return ErrWindow
		}
		m.total += uint32(len(part))
	}
	if m.total == 0 {
		return ErrWindow
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return ErrClosed
	case s.jobs <- m:
		return nil
	}
}

type packet struct {
	owner  *message
	header [prefix]byte
	inline [2][]byte
	parts  [][]byte
}

func (m *message) fragment(k *key, seq uint64, payload uint32) *packet {
	p := &packet{owner: m}
	p.parts = p.inline[:0]
	h := p.header[:]
	order.PutUint64(h[tag:], seq)
	copy(h[24:], m.id[:])
	order.PutUint32(h[40:], m.offset)
	order.PutUint32(h[44:], m.total)
	skip := int(m.offset)
	n := int(min(payload, m.total-m.offset))
	m.offset += uint32(n)
	m.outstanding++
	for _, b := range m.parts {
		if skip >= len(b) {
			skip -= len(b)
			continue
		}
		chunk := b[skip : skip+min(n, len(b)-skip)]
		p.parts = append(p.parts, chunk)
		n -= len(chunk)
		if n == 0 {
			break
		}
		skip = 0
	}
	k.sign(h, p.parts...)
	return p
}

// One event owner per session. The kernel netpoller wakes the receiver on
// data, error-queue completions and shutdown. No periodic loss scan.
func (s *Sender) run() {
	defer close(s.done)
	defer s.conn.Close()
	events := make(chan event, 32)
	go s.receive(events)
	var peer *net.UDPAddr
	var candidate int
	payload := uint32(Payload)
	var challenge [tag + 17]byte
	challenge[tag] = 1
	rand.Read(challenge[tag+1:])
	s.k.sign(challenge[:])
	var ring [Slots]*packet
	active := make(map[*message]bool)
	var jobsBuffer [32]*message
	queue := jobsBuffer[:0]
	var base, next, report, round, lastRepair, announced uint64
	var mark [tag + 16]byte
	var serial uint32
	pending := make(map[uint32]*submission)
	window, flight := 32, 0
	var failed error
	finish := func(m *message) {
		if m.outstanding == 0 && m.users == 0 && m.offset == m.total && active[m] {
			delete(active, m)
			m.finish(nil)
		}
	}
	transmit := func(batch []*packet) error {
		if len(pending) >= Slots {
			return ErrWindow
		}
		job, err := s.submit(peer, batch)
		if err != nil {
			return err
		}
		pending[serial] = job
		serial++
		s.submitted.Add(1)
		job.owner.users++
		if job.short {
			return ErrClosed
		}
		return nil
	}
	release := func(e event) {
		for id := e.first; ; id++ {
			if job := pending[id]; job != nil {
				job.release()
				delete(pending, id)
				if e.copied {
					s.copied.Add(1)
				}
				s.completed.Add(1)
				job.owner.users--
				finish(job.owner)
			}
			if id == e.last {
				break
			}
		}
	}
	progress := func() {
		if flight == 0 {
			return
		}
		announced = next
		round++
		order.PutUint64(mark[24:], round)
		order.PutUint64(mark[tag:], next)
		s.k.sign(mark[:])
		_, failed = s.conn.WriteToUDP(mark[:], peer)
	}
	for failed == nil {
		var jobs chan *message
		if len(active) < 32 {
			jobs = s.jobs
		}
		select {
		case <-s.stop:
			failed = ErrClosed
			continue
		case <-s.pulse:
			progress()
			continue
		case m := <-jobs:
			active[m] = true
			queue = append(queue, m)
			if flight >= window || next-base == Slots {
				progress()
			}
		case e, ok := <-events:
			if !ok {
				failed = ErrClosed
				continue
			}
			if e.from == nil {
				release(e)
				continue
			}
			p := e.data
			if !s.ip.Equal(e.from.IP) || !s.k.valid(p) {
				continue
			}
			if peer == nil {
				if (len(p) == tag+1 || len(p) == tag+3) && p[tag] == 0 && candidate == 0 {
					if len(p) == tag+3 {
						payload = uint32(order.Uint16(p[tag+1:]))
						if payload < Payload || payload > maxPayload {
							payload = Payload
							continue
						}
					}
					candidate = e.from.Port
					_, _ = s.conn.WriteToUDP(challenge[:], e.from)
				}
				if e.from.Port == candidate && len(p) == len(challenge) && p[tag] == 2 && string(p[tag+1:]) == string(challenge[tag+1:]) {
					peer = e.from
					s.ready.Store(true)
				}
				continue
			}
			if e.from.Port != peer.Port || len(p) != reportSize {
				continue
			}
			tick, lo, hi := order.Uint64(p[tag:]), order.Uint64(p[24:]), order.Uint64(p[32:])
			if tick <= report || lo > hi || hi > next || hi < base {
				continue
			}
			report = tick
			// Each report contains the global cursor plus the sparse receipt ring.
			// Retire complete messages even when the cursor is held by an older gap.
			var gaps []*packet
			for seq := base; seq < hi; seq++ {
				pkt := ring[seq%Slots]
				if pkt == nil {
					continue
				}
				if seq >= lo && order.Uint64(p[40+8*(seq%Slots/64):])&(1<<(seq%64)) == 0 {
					gaps = append(gaps, pkt)
					continue
				}
				ring[seq%Slots] = nil
				flight--
				pkt.owner.outstanding--
				finish(pkt.owner)
			}
			for base < next && ring[base%Slots] == nil {
				base++
			}
			// Repair only once per echoed watermark, even with repeated sparse reports.
			marker := order.Uint64(p[reportSize-8:])
			if len(gaps) > 0 && marker > lastRepair && marker <= round {
				window = max(8, window/2)
				lastRepair = round
				for _, pkt := range gaps[:min(len(gaps), 8)] {
					if failed = transmit([]*packet{pkt}); failed != nil {
						break
					}
				}
				if failed == nil {
					progress()
				}
			} else if len(gaps) == 0 {
				window = min(128, window+1)
			}
		}
		for failed == nil && len(queue) > 0 && flight < window && next-base < Slots {
			m := queue[0]
			copy(queue, queue[1:])
			queue[len(queue)-1] = nil
			queue = queue[:len(queue)-1]
			var temp [5]*packet
			batch := temp[:0]
			for len(batch) < 5 && flight < window && next-base < Slots && m.offset < m.total {
				pkt := m.fragment(&s.k, next, payload)
				ring[next%Slots] = pkt
				next++
				flight++
				batch = append(batch, pkt)
				if payload > 2048 {
					break
				}
			}
			if m.offset < m.total {
				queue = append(queue, m)
			}
			failed = transmit(batch)
			// Full windows also produce regular bitmap reports. Avoid echoing
			// every report with an extra watermark while packets keep flowing.
			if failed == nil && (len(queue) == 0 || next-base == Slots || (flight >= window && next-announced >= uint64(window/2))) {
				progress()
			}
		}
	}
	s.ready.Store(false)
	// Cancellation retires application ownership, never kernel ownership.
	for len(pending) > 0 {
		e := <-events
		if e.from == nil {
			release(e)
		}
	}
	for m := range active {
		m.finish(failed)
	}
}
