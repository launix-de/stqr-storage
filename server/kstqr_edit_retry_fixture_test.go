// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package server

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"github.com/launix-de/stqr-storage/client"
	"sync"
	"time"
)

// Inject short outages before or after one independent payload edit. The guest
// must retry that same REDO request, without starting its append again.
type kernelEditRetryFault struct {
	mu                                        sync.Mutex
	mode                                      string
	armed, faulted, dropped                   bool
	id                                        client.ID
	raw                                       []byte
	retries                                   int
	mismatch, proof, retryHeld, retryReleased bool
	fatalHeld, fatalReleased, fatalTimeout    bool
	fatalRelease                              chan struct{}
}

func (f *kernelEditRetryFault) begin(mode string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mode = mode
	f.armed = true
	f.faulted = false
	f.dropped = false
	f.retries = 0
	f.mismatch = false
	f.proof, f.retryHeld, f.retryReleased = false, false, false
	f.raw = nil
	f.fatalHeld, f.fatalReleased, f.fatalTimeout = false, false, false
	if mode == "fatal-caller" {
		f.fatalRelease = make(chan struct{})
	}
}

// A successful lost CAS can return 412 on exact retry. The subsequent
// durability proof must compare and replace the same original desired bytes.
func editProof(raw []byte, m client.Message) bool {
	old, err := client.DecodeMessage(raw)
	if err != nil || old.Opcode != client.ObjectAccepted || m.Opcode != old.Opcode || len(old.Body) < 82 || len(m.Body) < 82 || !bytes.Equal(old.Body[:82], m.Body[:82]) {
		return false
	}
	image := func(body []byte) ([]byte, []byte, bool) {
		d := client.Decoder{B: body[82:]}
		if d.U8() != 1 || d.U64() != 0 {
			return nil, nil, false
		}
		opt := decodeObjectOptions(&d, m.ID)
		before, after := d.Blob(), d.Blob()
		return before, after, d.Done() == nil && !opt.CreateOnly && opt.Compare == nil && opt.ExpectedLength != nil && *opt.ExpectedLength == uint64(len(after))
	}
	_, want, _ := image(old.Body)
	before, after, ok := image(m.Body)
	return ok && len(want) > 0 && bytes.Equal(before, want) && bytes.Equal(after, want)
}
func (f *kernelEditRetryFault) request(raw []byte) (reject, disconnect bool) {
	m, err := client.DecodeMessage(raw)
	if err != nil || m.Kind != client.Request {
		return
	}
	op := m.Opcode
	if op == client.ObjectAccepted && len(m.Body) >= 82 {
		op = binary.LittleEndian.Uint16(m.Body[80:82])
	}
	// Guarded REDO now uses whole-object CAS. Select the payload image
	// written by edit_retry.c, never an intent or inode publication CAS.
	if op == 0x108 {
		if !bytes.HasSuffix(m.Body, bytes.Repeat([]byte{'B'}, 211)) {
			return
		}
	} else if op != 0x102 && op != 0x103 {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.faulted && m.ID == f.id {
		if !bytes.Equal(raw, f.raw) {
			if f.mode == "disconnect-after" && f.dropped && f.retries > 0 && editProof(f.raw, m) {
				f.proof = true
			} else {
				f.mismatch = true
			}
			return
		}
		f.retries++
		if (f.mode == "disconnect-before" || f.mode == "disconnect-after") && !f.retryReleased {
			f.retryHeld = true
			return true, false
		}
		return
	}
	if !f.armed {
		return
	}
	f.armed = false
	f.faulted = true
	f.id = m.ID
	f.raw = append([]byte(nil), raw...)
	return f.mode == "503", f.mode == "disconnect-before"
}
func (f *kernelEditRetryFault) response(raw []byte) bool {
	m, err := client.DecodeMessage(raw)
	if err != nil || m.Kind != client.Response {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.mode == "disconnect-after" && f.faulted && !f.dropped && m.ID == f.id {
		f.dropped = true
		return true
	}
	return false
}

// Hold a real accepted payload reply while the guest kills its submitting
// task. The server-side write has completed, but the filesystem must still
// finish its marked descriptor and release its exclusive claim safely.
func (f *kernelEditRetryFault) holdFatalReply(raw []byte) {
	m, err := client.DecodeMessage(raw)
	if err != nil || m.Kind != client.Response {
		return
	}
	f.mu.Lock()
	if f.mode != "fatal-caller" || !f.faulted || f.fatalHeld || m.ID != f.id {
		f.mu.Unlock()
		return
	}
	f.fatalHeld = true
	release := f.fatalRelease
	f.mu.Unlock()
	select {
	case <-release:
	case <-time.After(8 * time.Second):
		f.mu.Lock()
		f.fatalTimeout = true
		f.mu.Unlock()
	}
}
func (f *kernelEditRetryFault) held() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.retryHeld || f.mode == "fatal-caller" && f.fatalHeld
}
func (f *kernelEditRetryFault) release() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.retryHeld && !f.retryReleased {
		f.retryReleased = true
		return nil
	}
	if f.mode != "fatal-caller" || !f.fatalHeld || f.fatalReleased {
		return fmt.Errorf("fatal caller reply is not held")
	}
	f.fatalReleased = true
	close(f.fatalRelease)
	return nil
}
func (f *kernelEditRetryFault) verify(mode string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if mode == "fatal-caller" {
		if f.mode != mode || !f.fatalHeld || !f.fatalReleased || f.fatalTimeout {
			return fmt.Errorf("fatal caller completion not observed: held=%v released=%v timeout=%v", f.fatalHeld, f.fatalReleased, f.fatalTimeout)
		}
		return nil
	}
	if f.mode != mode || !f.faulted || f.retries < 1 || f.mismatch || mode == "disconnect-after" && (!f.dropped || !f.proof) {
		return fmt.Errorf("edit outage not recovered: mode=%s fault=%v retries=%d changed=%v dropped=%v", f.mode, f.faulted, f.retries, f.mismatch, f.dropped)
	}
	return nil
}
