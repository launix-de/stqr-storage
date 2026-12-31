// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"sort"
	"strings"
	"syscall"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// This is optional proof-cache metadata, not recovery authority. Missing or
// invalid metadata rotates the mark domain; canonical volume availability never
// depends on it. There is exactly one reusable descriptor, consumed before any
// admission. Native optional redo alone controls whether accepted bytes survive.
const maxWritebackEpochBytes = 16 << 20

var writebackEpochMagic = []byte("STQRNEP1\n")

type writebackEpochVolume struct {
	ID         volume.ID
	Generation uint64
}
type writebackEpochBucket struct {
	Cuts              map[string]progress `json:",omitempty"`
	ID                volume.ID
	Sequence, Durable uint64
	Volumes           []writebackEpochVolume
}
type writebackEpochCut struct {
	RecheckReplicas                     bool `json:",omitempty"`
	Node, Cluster, OSBoot, Epoch, Nonce client.ID
	Volumes                             []writebackEpochVolume
	Buckets                             []writebackEpochBucket
}
type writebackEpochProof struct {
	Cut   writebackEpochCut
	Token volume.ID
	Facts []volume.WritebackFact
}

func (s *Server) writeMarkEpoch() client.ID {
	if s.writeEpoch != (client.ID{}) {
		return s.writeEpoch
	}
	return s.boot // manually constructed servers and unavailable optional proof
}
func trustedWritebackOSBoot() client.ID {
	raw, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return client.ID{}
	}
	rawID := strings.ReplaceAll(strings.TrimSpace(string(raw)), "-", "")
	var id client.ID
	decoded, err := hex.DecodeString(rawID)
	if err != nil || len(decoded) != len(id) {
		return client.ID{}
	}
	copy(id[:], decoded)
	return id
}
func writebackCutToken(cut writebackEpochCut) volume.ID {
	raw, err := json.Marshal(cut)
	if err != nil {
		return volume.ID{}
	}
	digest := sha256.Sum256(raw)
	var token volume.ID
	copy(token[:], digest[:len(token)])
	return token
}
func encodeWritebackEpoch(proof *writebackEpochProof) ([]byte, error) {
	raw, err := json.Marshal(proof)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(raw)
	out := append([]byte(nil), writebackEpochMagic...)
	out = append(out, digest[:]...)
	return append(out, raw...), nil
}
func decodeWritebackEpoch(raw []byte) *writebackEpochProof {
	prefix := len(writebackEpochMagic) + sha256.Size
	if len(raw) <= prefix || len(raw) > maxWritebackEpochBytes || !bytes.Equal(raw[:len(writebackEpochMagic)], writebackEpochMagic) {
		return nil
	}
	body := raw[prefix:]
	digest := sha256.Sum256(body)
	if !bytes.Equal(raw[len(writebackEpochMagic):prefix], digest[:]) {
		return nil
	}
	var proof writebackEpochProof
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&proof) != nil || decoder.Decode(new(any)) != io.EOF {
		return nil
	}
	if proof.Cut.Node == (client.ID{}) || proof.Cut.Cluster == (client.ID{}) || proof.Cut.OSBoot == (client.ID{}) || proof.Cut.Epoch == (client.ID{}) || proof.Cut.Nonce == (client.ID{}) || proof.Token == (volume.ID{}) || proof.Token != writebackCutToken(proof.Cut) {
		return nil
	}
	return &proof
}

// consumeWritebackEpoch runs while the node's existing configuration flock is
// held. Atomic rename consumes the only reusable descriptor before reading it.
// A failed next process cannot fall back to an old highwater and reuse numbers.
// OS boot binding additionally prevents a power loss rolling consumption back.
func consumeWritebackEpoch(path string) *writebackEpochProof {
	claimed := path + ".consumed"
	if os.Rename(path, claimed) != nil {
		return nil
	}
	defer os.Remove(claimed)
	f, err := os.Open(claimed)
	if err != nil {
		return nil
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil || !stat.Mode().IsRegular() || stat.Mode().Perm()&0077 != 0 || stat.Size() > maxWritebackEpochBytes {
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxWritebackEpochBytes+1))
	if err != nil {
		return nil
	}
	return decodeWritebackEpoch(raw)
}
func publishWritebackEpoch(path string, proof *writebackEpochProof) {
	raw, err := encodeWritebackEpoch(proof)
	if err != nil || len(raw) > maxWritebackEpochBytes {
		return
	}
	// Config ownership serializes publication. A fixed scratch name also
	// bounds crash leftovers to one optional file; it is never read as proof.
	name := path + ".publishing"
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_TRUNC|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return
	}
	defer os.Remove(name)
	stat, err := f.Stat()
	if err != nil || !stat.Mode().IsRegular() || f.Chmod(0600) != nil {
		f.Close()
		return
	}
	if _, err = f.Write(raw); err != nil {
		f.Close()
		return
	}
	if f.Close() != nil {
		return
	}
	// No Sync: this is a reusable same-OS proof cache, never a durability ACK.
	_ = os.Rename(name, path)
}

func (s *Server) captureWritebackEpoch() *writebackEpochProof {
	if s.replicas != nil {
		blocked := false
		s.replicas.blocked.Range(func(_, _ any) bool { blocked = true; return false })
		if blocked {
			return nil
		}
	}
	if !s.writeEpochReady || s.writeEpochOSBoot == (client.ID{}) {
		return nil
	}
	nonce, err := volume.NewID()
	if err != nil {
		return nil
	}
	proof := &writebackEpochProof{Cut: writebackEpochCut{Node: client.ID(newVolumeID(s.cfg.Node.ID)), Cluster: client.ID(newVolumeID(s.cfg.ClusterID)), OSBoot: s.writeEpochOSBoot, Epoch: s.writeMarkEpoch(), Nonce: client.ID(nonce)}}
	// A peer restart invalidates proofs about that peer only. It cannot
	// invalidate our own clean epoch. Restored follower buckets separately
	// revalidate their owner in admitRestartedCopy.
	proof.Cut.RecheckReplicas = s.recheckReplicas
	managed := make(map[*volume.Volume]uint64, len(s.volumes))
	for _, m := range s.volumes {
		identity := m.store.Identity()
		if identity.Class == volume.RAM || identity.Class == volume.RAMCache {
			return nil
		}
		generation := m.store.Stats().Generation
		managed[m.store] = generation
		proof.Cut.Volumes = append(proof.Cut.Volumes, writebackEpochVolume{identity.VolumeID, generation})
	}
	sort.Slice(proof.Cut.Volumes, func(i, j int) bool { return proof.Cut.Volumes[i].ID.String() < proof.Cut.Volumes[j].ID.String() })
	s.durability.mu.Lock()
	defer s.durability.mu.Unlock()
	for id, state := range s.durability.buckets {
		if len(state.peers) != 0 || len(state.deliveries) != 0 {
			return nil
		}
		row := writebackEpochBucket{Cuts: make(map[string]progress), ID: id, Sequence: state.sequence, Durable: state.durable}
		if row.Sequence == 0 || row.Durable > row.Sequence {
			return nil
		}
		for v, g := range state.volumes {
			maximum, ok := managed[v]
			if !ok || g > maximum {
				return nil
			}
			row.Cuts[v.Identity().VolumeID.String()] = append(progress(nil), state.localCuts[v]...)
			row.Volumes = append(row.Volumes, writebackEpochVolume{v.Identity().VolumeID, g})
		}
		sort.Slice(row.Volumes, func(i, j int) bool { return row.Volumes[i].ID.String() < row.Volumes[j].ID.String() })
		proof.Cut.Buckets = append(proof.Cut.Buckets, row)
	}
	sort.Slice(proof.Cut.Buckets, func(i, j int) bool { return proof.Cut.Buckets[i].ID.String() < proof.Cut.Buckets[j].ID.String() })
	proof.Token = writebackCutToken(proof.Cut)
	if proof.Token == (volume.ID{}) {
		return nil
	}
	return proof
}
func writebackFactsMatch(proof *writebackEpochProof, facts map[volume.ID]volume.WritebackFact) bool {
	if proof == nil || len(proof.Facts) == 0 || len(proof.Facts) != len(proof.Cut.Volumes) || len(facts) != len(proof.Facts) {
		return false
	}
	requirements := make(map[volume.ID]uint64, len(proof.Cut.Volumes))
	for _, v := range proof.Cut.Volumes {
		if v.ID == (volume.ID{}) || v.Generation == 0 {
			return false
		}
		if _, duplicate := requirements[v.ID]; duplicate {
			return false
		}
		requirements[v.ID] = v.Generation
	}
	seen := make(map[volume.ID]bool, len(proof.Facts))
	for _, expected := range proof.Facts {
		current, ok := facts[expected.VolumeID]
		generation, required := requirements[expected.VolumeID]
		if !ok || !required || seen[expected.VolumeID] || !current.Complete || current.CutToken != proof.Token || current.AcceptedGeneration != generation || current != expected {
			return false
		}
		seen[expected.VolumeID] = true
	}
	return true
}
func (s *Server) restoreWritebackEpoch(proof *writebackEpochProof) {
	if proof == nil || proof.Cut.Node != client.ID(newVolumeID(s.cfg.Node.ID)) || proof.Cut.Cluster != client.ID(newVolumeID(s.cfg.ClusterID)) || proof.Cut.OSBoot != s.writeEpochOSBoot || proof.Token != writebackCutToken(proof.Cut) {
		return
	}
	facts := make(map[volume.ID]volume.WritebackFact, len(s.volumes))
	stores := make(map[volume.ID]*volume.Volume, len(s.volumes))
	for _, m := range s.volumes {
		fact, ok := m.store.RestoredWritebackFact()
		if !ok {
			return
		}
		facts[fact.VolumeID] = fact
		stores[fact.VolumeID] = m.store
	}
	if !writebackFactsMatch(proof, facts) {
		return
	}
	states := make(map[volume.ID]*bucketDurability, len(proof.Cut.Buckets))
	for _, row := range proof.Cut.Buckets {
		if row.ID == (volume.ID{}) || row.Sequence == 0 || row.Durable > row.Sequence {
			return
		}
		if _, duplicate := states[row.ID]; duplicate {
			return
		}
		state := &bucketDurability{localCuts: make(map[*volume.Volume]progress), peerCuts: make(map[replicaDisk]progress), sequence: row.Sequence, durable: row.Durable, volumes: make(map[*volume.Volume]uint64, len(row.Volumes))}
		for _, dependency := range row.Volumes {
			v, ok := stores[dependency.ID]
			if !ok || dependency.Generation == 0 || dependency.Generation > facts[dependency.ID].AcceptedGeneration {
				return
			}
			if _, duplicate := state.volumes[v]; duplicate {
				return
			}
			runs := row.Cuts[dependency.ID.String()]
			if len(runs) == 0 || runs.through(row.Sequence) != dependency.Generation {
				return
			}
			var seq, g uint64
			for _, r := range runs {
				if r.First <= seq || r.Last < r.First || r.Last > row.Sequence || r.Generation <= g || r.Generation-g <= r.Last-r.First {
					return
				}
				seq, g = r.Last, r.Generation
			}
			state.localCuts[v] = runs
			state.volumes[v] = dependency.Generation
		}
		// An unconfirmed prefix must have actual native through-dependencies.
		if row.Sequence > row.Durable && len(state.volumes) == 0 {
			return
		}
		states[row.ID] = state
	}
	s.durability.buckets = states
	s.writeEpoch = proof.Cut.Epoch
	s.recheckReplicas = proof.Cut.RecheckReplicas
	// Restored buffered writes attest only to our local bytes. A remote
	// owner may have rolled back while this node was offline.
	if len(states) != 0 {
		s.recheckFollowers = make(map[volume.ID]bool, len(states))
		for id := range states {
			s.recheckFollowers[id] = true
		}
	}
	s.writeEpochRestored = true
}
