// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"reflect"

	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

func sameCOWTopology(a, b BucketDescription) bool {
	return a.DeletionComplete == b.DeletionComplete && a.CloneDetach == b.CloneDetach && reflect.DeepEqual(a.ClonePeers, b.ClonePeers)
}

// Payload requests hold one component representative, not every bucket in a
// clone family. A topology edit must fence representatives from BOTH cuts:
// merging components retires two old representatives, splitting creates several
// new ones. Include edge endpoints so those components cannot be missed.
//
// The union is intentionally undirected and tolerates a half-written reciprocal
// edge. Standalone catalog administration publishes the two descriptions in
// separate steps; strict graph validation still applies to payload admission.
func addCOWPublicationIdentities(mask *stripelock.Set, before, after []BucketDescription) error {
	old := make(map[string]BucketDescription, len(before))
	for _, d := range before {
		old[d.ID] = d
	}
	affected := make(map[string]bool)
	mark := func(d BucketDescription) {
		affected[d.ID] = true
		for _, peer := range d.ClonePeers {
			affected[peer.Bucket] = true
		}
	}
	for _, d := range after {
		prior, exists := old[d.ID]
		if !exists || prior.DeletionComplete != d.DeletionComplete || prior.CloneDetach != d.CloneDetach || !reflect.DeepEqual(prior.ClonePeers, d.ClonePeers) {
			mark(d)
			if exists {
				mark(prior)
			}
		}
		delete(old, d.ID)
	}
	for _, d := range old {
		mark(d)
	}
	if len(affected) == 0 {
		return nil
	}
	for _, descriptions := range [][]BucketDescription{before, after} {
		representatives, err := cowComponentRepresentatives(descriptions)
		if err != nil {
			return err
		}
		for raw := range affected {
			id, err := bucketID(raw)
			if err != nil {
				return err
			}
			mask.Add(stripelock.Identity(id[:]), true)
			if representative, ok := representatives[id]; ok {
				mask.Add(stripelock.Identity(representative[:]), true)
			}
		}
	}
	return nil
}

// Metadata-only union/find runs on configuration edits, never on object I/O.
// Iterative path compression avoids stack depth proportional to clone depth.
func cowComponentRepresentatives(descriptions []BucketDescription) (map[volume.ID]volume.ID, error) {
	parent := make(map[volume.ID]volume.ID, len(descriptions))
	find := func(id volume.ID) volume.ID {
		if _, ok := parent[id]; !ok {
			parent[id] = id
		}
		root := id
		for parent[root] != root {
			root = parent[root]
		}
		for parent[id] != id {
			next := parent[id]
			parent[id] = root
			id = next
		}
		return root
	}
	for _, d := range descriptions {
		if d.DeletionComplete {
			continue
		}
		id, err := bucketID(d.ID)
		if err != nil {
			return nil, err
		}
		find(id)
		for _, edge := range d.ClonePeers {
			peer, err := bucketID(edge.Bucket)
			if err != nil {
				return nil, err
			}
			a, b := find(id), find(peer)
			if bytes.Compare(a[:], b[:]) < 0 {
				parent[b] = a
			} else {
				parent[a] = b
			}
		}
	}
	for id := range parent {
		find(id)
	}
	return parent, nil
}
