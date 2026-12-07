// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"encoding/binary"
	"os"
)

// fsCheckVisits is an on-disk open-addressed set for overlay traversal. The
// number of reachable lower inodes must not determine fsck's RAM use.
type fsCheckVisits struct {
	file  *os.File
	slots uint64
	used  uint64
}

const fsCheckVisitBytes = 40

func newFSCheckVisits() (*fsCheckVisits, error) {
	dir, err := fsckScratchDir()
	if err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(dir, "stqr-fsck-visits-*")
	if err != nil {
		return nil, err
	}
	v := &fsCheckVisits{file: f, slots: 1024}
	if err = f.Truncate(int64(v.slots * fsCheckVisitBytes)); err != nil {
		v.Close()
		return nil, err
	}
	return v, nil
}

func (v *fsCheckVisits) Close() error {
	if v == nil || v.file == nil {
		return nil
	}
	name := v.file.Name()
	err := v.file.Close()
	if removeErr := os.Remove(name); err == nil {
		err = removeErr
	}
	v.file = nil
	return err
}

func fsVisitHash(id ObjectID) uint64 {
	// IDs are distributed hashes in the filesystem format. Mix the first and
	// last words so a malformed or hand-written ID still probes reasonably.
	x := binary.LittleEndian.Uint64(id[:8]) ^ binary.LittleEndian.Uint64(id[24:])
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	return x ^ (x >> 33)
}

func (v *fsCheckVisits) probe(id ObjectID, add uint8) (uint8, error) {
	var entry [fsCheckVisitBytes]byte
	for at := fsVisitHash(id) & (v.slots - 1); ; at = (at + 1) & (v.slots - 1) {
		pos := int64(at * fsCheckVisitBytes)
		if _, err := v.file.ReadAt(entry[:], pos); err != nil {
			return 0, err
		}
		if entry[32] == 0 {
			if add == 0 {
				return 0, nil
			}
			copy(entry[:32], id[:])
			entry[32] = add
			if _, err := v.file.WriteAt(entry[:], pos); err != nil {
				return 0, err
			}
			v.used++
			return 0, nil
		}
		if string(entry[:32]) == string(id[:]) {
			old := entry[32]
			if add != 0 && old|add != old {
				entry[32] |= add
				if _, err := v.file.WriteAt(entry[:], pos); err != nil {
					return 0, err
				}
			}
			return old, nil
		}
	}
}

func (v *fsCheckVisits) grow() error {
	next, err := newFSCheckVisits()
	if err != nil {
		return err
	}
	defer next.Close()
	if err = next.file.Truncate(int64(v.slots * 2 * fsCheckVisitBytes)); err != nil {
		return err
	}
	next.slots = v.slots * 2
	var entry [fsCheckVisitBytes]byte
	for at := uint64(0); at < v.slots; at++ {
		if _, err = v.file.ReadAt(entry[:], int64(at*fsCheckVisitBytes)); err != nil {
			return err
		}
		if entry[32] == 0 {
			continue
		}
		var id ObjectID
		copy(id[:], entry[:32])
		if _, err = next.probe(id, entry[32]); err != nil {
			return err
		}
	}
	old := v.file
	v.file, next.file = next.file, old
	v.slots, v.used = next.slots, next.used
	return nil
}

func (v *fsCheckVisits) add(id ObjectID, flags uint8) (uint8, error) {
	if (v.used+1)*2 >= v.slots {
		if err := v.grow(); err != nil {
			return 0, err
		}
	}
	return v.probe(id, flags)
}

func (v *fsCheckVisits) has(id ObjectID, flags uint8) (bool, error) {
	old, err := v.probe(id, 0)
	return old&flags == flags, err
}
