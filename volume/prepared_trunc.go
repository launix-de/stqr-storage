// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"

	"github.com/launix-de/stqr-storage/internal/stripelock"
)

// Truncation clips physical references without reading the retained payload.
func (v *Volume) prepareTrunc(k Key, length uint64, opts Options, guard *stripelock.Guard) (*preparedPatch, error) {
	pin, err := v.PinRead(k, 0, ^uint64(0), guard)
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer pin.Close()
	if pin.object.Inline {
		return nil, nil
	}
	scope := v.newMetadataLease()
	defer scope.close()
	pin.shadow.metadataLease = scope
	spans, err := pin.shadow.retainSpans(pin.object, length, 0, 0)
	if err != nil {
		return nil, err
	}
	token := v.readPins.add(nil)
	p := &preparedPatch{pins: v.readPins, token: token, valid: v.readPins.bind(token, k)}
	success := false
	defer func() {
		if !success {
			p.close()
		}
	}()
	p.credit, err = v.reserveControl(uint64(len(spans))*480 + 1024)
	if err != nil {
		return nil, err
	}
	if length >= pin.info.Length {
		// Growing creates only a logical zero gap; existing physical aliases and
		// append arenas require no payload reads or copying.
		p.object = cloneObject(pin.object)
		p.hash = fingerprintCurrent(opTrunc, k, 0, length, opts, nil)
		if !pin.Valid() {
			return nil, ErrBusy
		}
		success = true
		return p, nil
	}
	// References of one RAW allocation can be split by earlier ranged writes.
	// Compute its retained physical prefix once, preserving shared references.
	ends := make(map[uint64]uint64)
	for _, s := range spans {
		if !s.validPayload(pin.shadow.limit) {
			return nil, ErrCorrupt
		}
		ends[s.Location] = max(ends[s.Location], s.Skip+s.Length)
	}
	for i := range spans {
		s := &spans[i]
		s.Direct, s.Checksums = false, 0
		s.Stored = ends[s.Location]
		s.Capacity = s.Stored
	}
	p.object = cloneObject(pin.object)
	p.object.Spans = spans
	p.object.Segmented = len(spans) > 1
	p.object.ListBlocks = nil
	p.object.ListHead = 0
	p.object.ListTail = 0
	p.hash = fingerprintCurrent(opTrunc, k, 0, length, opts, nil)
	if !pin.Valid() {
		return nil, ErrBusy
	}
	success = true
	return p, nil
}
