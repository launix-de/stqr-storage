// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"crypto/sha256"
	"errors"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func legacyReferenceRootID() client.ObjectID {
	return sha256.Sum256([]byte("STQR object references v1"))
}

// Test-only reader for historical ORF1 bytes. Production treats this ID and
// these bytes as an ordinary bucket object; no reference operation uses them.
type objectReferenceEntry struct {
	object     volume.ObjectID
	proof      [32]byte
	account    volume.ID
	claim      bool
	dependency bool
}

const historicalReferenceRootLimit = 8192

func decodeObjectReferences(raw []byte, bucket volume.ID) ([]objectReferenceEntry, error) {
	if len(raw) < 24 || string(raw[:4]) != "ORF1" {
		return nil, errors.New("invalid legacy ORF1 fixture")
	}
	d := client.Decoder{B: raw[4:]}
	owner := volume.ID(d.ID())
	n := d.U32()
	if uint64(n)*81 != uint64(len(raw)-24) {
		return nil, errors.New("invalid legacy ORF1 length")
	}
	entries := make([]objectReferenceEntry, 0, n)
	for i := uint32(0); i < n; i++ {
		var entry objectReferenceEntry
		copy(entry.object[:], d.Take(32))
		copy(entry.proof[:], d.Take(32))
		entry.account = volume.ID(d.ID())
		flags := d.U8()
		if flags > 2 {
			return nil, errors.New("invalid legacy ORF1 flags")
		}
		entry.claim = flags == 1
		entry.dependency = flags == 2
		entries = append(entries, entry)
	}
	if err := d.Done(); err != nil {
		return nil, err
	}
	if owner != bucket {
		return nil, nil
	}
	return entries, nil
}

func encodeObjectReferences(entries []objectReferenceEntry, bucket volume.ID) []byte {
	e := client.Encoder{B: []byte("ORF1")}
	e.ID(client.ID(bucket))
	e.U32(uint32(len(entries)))
	for _, entry := range entries {
		e.B = append(e.B, entry.object[:]...)
		e.B = append(e.B, entry.proof[:]...)
		e.ID(client.ID(entry.account))
		flags := uint8(0)
		if entry.claim {
			flags = 1
		}
		if entry.dependency {
			flags = 2
		}
		e.U8(flags)
	}
	return e.B
}
