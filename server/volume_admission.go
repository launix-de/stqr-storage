// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"sort"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Keep the exclusive claim from inspection through format, mount or staging.
// No recognisable header does not prove that a disk is empty.
func (s *Server) openAddedVolume(path string, class volume.Class, r AddVolumeRequest, cfg Config, operation string, actor *principal) (*volume.Volume, volume.ID, error) {
	var zero volume.ID
	if r.Source == 2 {
		v, err := volume.New(path, r.SizeBytes, class)
		return v, zero, err
	}
	for _, existing := range cfg.RecoveryVolumes {
		if existing.Path == path || existing.Name == r.Name {
			return nil, zero, fail(409, "volume already staged for recovery")
		}
	}
	dev, err := volume.OpenFile(path)
	create := errors.Is(err, os.ErrNotExist) && r.Source == 0 && r.FormatIf == "" && r.SizeBytes >= volume.MinVolumeSize
	if create {
		dev, err = volume.CreateFile(path, (r.SizeBytes+volume.PageSize-1)&^int64(volume.PageSize-1))
	}
	if err != nil {
		return nil, zero, err
	}
	defer func() {
		if dev != nil {
			dev.Close()
		}
	}()
	var v *volume.Volume
	if !create {
		header, readErr := volume.ReadHeader(dev)
		id := header.Identity
		// Only trusted in-process callers may import an unbound native file.
		unboundImport := actor == nil && id.ClusterID == (volume.ID{}) && id.NodeID == (volume.ID{})
		unknown := readErr != nil || (!unboundImport && id.ClusterID.String() != cfg.ClusterID)
		if unknown {
			if err := authorizeFormat(dev, cfg.Node.ID, path, r.FormatIf, readErr); err != nil {
				return nil, zero, err
			}
			create = true
		} else {
			if r.FormatIf != "" || s.volumes[id.VolumeID.String()] != nil || s.recoveryVolumes[id.VolumeID] != nil {
				return nil, zero, fail(409, "volume changed or already attached")
			}
			if id.NodeID != (volume.ID{}) && id.NodeID.String() != cfg.Node.ID {
				if actor == nil {
					return nil, zero, ErrBucketForbidden
				}
				view := s.currentSystem.Load()
				if view == nil || !hasControlNode(view.manifest.Membership.Excluded, client.ID(id.NodeID)) {
					return nil, zero, fail(409, "begin fenced recovery for node "+id.NodeID.String()+" before attaching its disks")
				}
				if len(r.PlacementGroups) != 0 {
					return nil, zero, fail(409, "recover with the original placement groups")
				}
				raw, err := volume.InspectLocalMetadata(dev, header)
				if err != nil {
					return nil, zero, err
				}
				record, err := parseVolumeAuthority(raw, id)
				if err != nil || record.Node != client.ID(id.NodeID) || len(missingCohorts(view, record)) == 0 {
					return nil, zero, fail(409, "no matching missing range with a safe ownership record")
				}
				held := dev
				dev = nil
				staged, err := s.stageOpenedVolumeLocked(r.Name, path, operation, cfg, held)
				return nil, staged, err
			}
			v, err = volume.Open(dev, volume.OpenOptions{})
		}
	}
	if create {
		v, err = volume.Format(dev, volume.FormatOptions{Class: class})
	}
	if err == nil {
		dev = nil
	}
	return v, zero, err
}

// A stale confirmation cannot authorize formatting a replacement disk, even
// if it appears under the same device name.
func authorizeFormat(dev *volume.FileIO, node, path, approval string, readErr error) error {
	if readErr != nil && !errors.Is(readErr, volume.ErrUnformatted) && !errors.Is(readErr, volume.ErrCorrupt) && !errors.Is(readErr, volume.ErrVersion) {
		return readErr
	}
	identity, blank, err := dev.AdmissionIdentity()
	if err != nil {
		return err
	}
	if !blank || !errors.Is(readErr, volume.ErrUnformatted) || approval != "" {
		var headers [2 * volume.PageSize]byte
		if _, err := dev.ReadAt(headers[:], 0); err != nil {
			return err
		}
		token := fmt.Sprintf("%x", sha256.Sum256(append([]byte(node+"\x00"+path+"\x00"+identity), headers[:]...)))
		if approval != token {
			return fail(409, "unrecognized, damaged or foreign volume; released unchanged; format-if="+token)
		}
	}
	return nil
}

// Match only ranges that are still missing under the exact saved ownership.
// Commit independently verifies every member's provenance and current policy.
func missingCohorts(view *systemView, record volumeAuthorityRecord) [][]client.ID {
	byBucket := make(map[client.ID][]volumeAuthorityEntry)
	for _, claim := range record.Entries {
		if hasControlNode(claim.Cohort, record.Volume) {
			byBucket[claim.Bucket] = append(byBucket[claim.Bucket], claim)
		}
	}
	var found [][]client.ID
	for _, o := range view.manifest.VolumeRecoveries {
		if o.Complete || o.After.State != 4 || len(o.Before.Entries) != 1 {
			continue
		}
		for _, claim := range byBucket[o.Before.Bucket] {
			if sameRangeAuthority(claim.Entry, o.Before.Entries[0]) && o.acceptsVolumeClaim(claim) {
				found = append(found, claim.Cohort)
			}
		}
	}
	return found
}

// A staged disk stays unavailable until every member of its cohort is present.
// Each new add retries the existing controller's takeover for complete cohorts.
func (s *Server) restoreAddedVolume(op Operation, p principal) (Operation, error) {
	id, err := parseID(op.VolumeID)
	if err != nil {
		return op, err
	}
	s.opMu.Lock()
	disk := s.recoveryVolumes[id]
	if disk == nil {
		s.opMu.Unlock()
		return op, nil
	}
	view := s.currentSystem.Load()
	if view == nil {
		s.opMu.Unlock()
		return op, fail(503, "cluster membership is not available")
	}
	record, err := readVolumeAuthority(disk.store)
	if err != nil {
		s.opMu.Unlock()
		return op, err
	}
	var selected []client.ID
next:
	for _, cohort := range missingCohorts(view, record) {
		for _, member := range cohort {
			if s.recoveryStore(volume.ID(member)) == nil {
				continue next
			}
		}
		for _, member := range cohort {
			if !hasControlNode(selected, member) {
				selected = append(selected, member)
			}
		}
	}
	s.opMu.Unlock()
	if len(selected) == 0 {
		op.State, op.Status, op.Detail = "running", 202, "awaiting remaining recovery disks"
		return op, nil
	}
	sort.Slice(selected, func(i, j int) bool { return selected[i].String() < selected[j].String() })
	request := volumeRecoveryRequest{Membership: view.manifest.Membership.Epoch, Volumes: selected}
	_, status, err := s.commitVolumeRecovery(client.NewRequestID(), request, p)
	if status == 202 {
		op.State, op.Status = "running", 202
	}
	return op, err
}
