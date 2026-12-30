// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"encoding/json"
	"errors"

	"github.com/launix-de/stqr-storage/volume"
)

// recoverOperations reconciles the local configuration commit point with its
// system-object operation records. It does not infer distributed ownership.
// Unpublished new files remain discoverable, never silently removed/formatted.
func (s *Server) recoverOperations() error {
	s.mu.RLock()
	cfg := copyConfig(s.cfg)
	stores := make(map[string]*managedVolume, len(s.volumes))
	for id, m := range s.volumes {
		stores[id] = m
	}
	s.mu.RUnlock()
	ids, err := s.pendingOperations()
	if err != nil {
		return err
	}
	for id := range ids {
		if err := s.ctx.Err(); err != nil {
			return err
		}
		var op Operation
		e := s.readBlob("admin-op/"+id, &op)
		if errors.Is(e, volume.ErrNotFound) || e == nil && !op.pending() {
			// A crash between publishing the index and the operation, or after
			// terminal publication, leaves a harmless extra index entry.
			if e = s.updateOperation(id, nil); e != nil {
				return e
			}
			continue
		}
		if e != nil {
			return e
		}
		if op.ID != id || len(op.Digest) != 64 || op.Kind == "" {
			return volume.ErrCorrupt
		}
		switch op.Kind {
		case "recovery-stage":
			op.State, op.Status = "failed", 503
			for _, v := range append(append([]VolumeConfig(nil), cfg.RecoveryVolumes...), cfg.Volumes...) {
				if v.OperationID == op.ID {
					op.State, op.Status, op.VolumeID = "fulfilled", 201, v.ID
				}
			}
		case "recovery-release":
			op.State, op.Status = "failed", 503
			if op.VolumeID != "" {
				found := false
				for _, v := range cfg.RecoveryVolumes {
					found = found || v.ID == op.VolumeID
				}
				if !found {
					op.State, op.Status = "fulfilled", 200
				}
			}
		case "force-disconnect", "node-recovery", "volume-recovery":
			id, _ := parseID(op.ID)
			if s.completedExclusion([16]byte(id)) != nil {
				op.State, op.Status = "fulfilled", 200
				op.Detail = "Ausschluss beim Wiederanlauf rekonstruiert"
			} else {
				pending := s.controller.coordinator.requestSnapshot()
				if pending != nil && pending.Claim.Exclusion != nil && pending.Claim.Exclusion.Operation.String() == op.ID {
					op.State, op.Status = "running", 202
				} else {
					op.State, op.Status = "failed", 503
					op.Detail = "Ausschlussauftrag vor Bindung unterbrochen"
				}
			}
		case "cluster-shutdown":
			switch {
			case cfg.Node.ClusterStopID == op.ID:
				op.State, op.Status = "fulfilled", 200
				op.Detail = "Wiederanlauf nach Cluster-Shutdown"
			case cfg.Node.ClusterShutdownRequest == op.ID:
				op.State, op.Status = "running", 202
			default:
				op.State, op.Status = "failed", 503
				op.Detail = "Shutdown-Auftrag vor Speicherung unterbrochen"
			}
		case "node-short":
			if cfg.Node.ShortOperation == op.ID {
				op.State = "fulfilled"
				op.Status = 200
				op.Detail = "Wiederanlauf nach Wartungs-Shutdown"
			} else {
				op.State = "failed"
				op.Status = 503
				op.Detail = "Wartungsauftrag vor Speicherung unterbrochen"
			}
		case "node-drain":
			if cfg.Node.Draining {
				op.State = "running"
				op.Status = 202
			} else {
				op.State = "failed"
				op.Status = 503
			}
		case "add":
			found := false
			for _, v := range append(append([]VolumeConfig(nil), cfg.Volumes...), cfg.RecoveryVolumes...) {
				if v.OperationID == op.ID {
					op.Recovery = v.RecoveryOnly
					op.VolumeID = v.ID
					op.State = "fulfilled"
					op.Status = 201
					op.Detail = "Volume-Aktivierung beim Wiederanlauf rekonstruiert"
					found = true
					break
				}
			}
			if !found {
				op.State = "failed"
				op.Status = 503
				op.Detail = "Neuanlage vor Veröffentlichung unterbrochen. Eine vorhandene Datei bleibt unverändert und kann ausdrücklich erneut hinzugefügt werden."
			}
		case "remove":
			var configured *VolumeConfig
			for i := range cfg.Volumes {
				if cfg.Volumes[i].ID == op.VolumeID {
					configured = &cfg.Volumes[i]
					break
				}
			}
			if configured == nil && op.VolumeID != "" {
				op.State = "fulfilled"
				op.Status = 200
				op.Detail = "Freigabe beim Wiederanlauf rekonstruiert"
			} else if configured != nil && configured.State == "draining" && configured.OperationID == op.ID {
				op.State = "running"
				op.Status = 202
				op.Detail = "Kooperatives Aushängen wird fortgesetzt"
			} else {
				op.State = "failed"
				op.Status = 503
				op.Detail = "Entfernen wurde vor dem Draining-Commit unterbrochen; Volume bleibt eingebunden"
			}
		case "grow":
			m := stores[op.VolumeID]
			if m != nil && op.SizeBytes > 0 && m.store.Size() >= uint64(op.SizeBytes) {
				op.State = "fulfilled"
				op.Status = 200
				op.Detail = "Vergrößerung beim Wiederanlauf rekonstruiert"
			} else {
				op.State = "failed"
				op.Status = 503
				op.Detail = "Vergrößerung unterbrochen; aktuelle Kapazität prüfen und erneut anfordern"
			}
		case "rescan":
			m := stores[op.VolumeID]
			if m == nil {
				op.State = "failed"
				op.Status = 404
				op.Detail = "Volume nicht mehr eingebunden"
			} else {
				n, e := m.store.Rescan()
				if e != nil {
					op.State = "failed"
					op.Status = statusOf(e)
					op.Detail = e.Error()
				} else {
					s.mu.Lock()
					m.config.SizeBytes = int64(n)
					for i := range s.cfg.Volumes {
						if s.cfg.Volumes[i].ID == op.VolumeID {
							s.cfg.Volumes[i].SizeBytes = int64(n)
						}
					}
					err := saveConfig(s.configPath, s.cfg)
					s.mu.Unlock()
					if err != nil {
						return err
					}
					op.State = "fulfilled"
					op.Status = 200
					op.Detail = "Rescan beim Wiederanlauf abgeschlossen"
				}
			}
		default:
			return errors.New("unknown pending local operation kind")
		}
		if e = s.saveOperation(op); e != nil {
			return e
		}
	}
	return nil
}

var pendingKey = systemKey("admin-pending-v1")

type operationIDs map[string]bool

func (op Operation) pending() bool { return op.State == "requested" || op.State == "running" }

func readPending(h *volume.Handle) (operationIDs, error) {
	ids := operationIDs{}
	err := withMetadataBytes(h, pendingKey, func(data []byte) error { return json.Unmarshal(data, &ids) })
	if ids == nil {
		return nil, volume.ErrCorrupt
	}
	return ids, err
}

func (ids operationIDs) save(h *volume.Handle) error {
	data, err := json.Marshal(ids)
	if err != nil {
		return err
	}
	_, err = h.Put(pendingKey, data, volume.Options{})
	return err
}

// Only the first opening of an unindexed metadata volume needs to discover
// legacy records. A crash before publication repeats this bootstrap safely.
func (s *Server) pendingOperations() (operationIDs, error) {
	var ids operationIDs
	err := s.metadataWrite(func(h *volume.Handle) error {
		var err error
		ids, err = readPending(h)
		if !errors.Is(err, volume.ErrNotFound) {
			return err
		}
		var after *volume.ObjectID
		for {
			rows, err := h.ScanBucketObjectsContext(s.ctx, systemBucket, after, 128)
			if err != nil {
				return err
			}
			for _, r := range rows {
				if r.Info.Deleted || r.Info.Length > 1<<20 {
					continue
				}
				var op Operation
				if err = withMetadataBytes(h, r.Key, func(data []byte) error {
					if json.Unmarshal(data, &op) == nil && op.pending() && op.ID != "" && len(op.Digest) == 64 && op.Kind != "" && r.Key == systemKey("admin-op/"+op.ID) {
						ids[op.ID] = true
					}
					return nil
				}); err != nil {
					return err
				}
			}
			if len(rows) < 128 {
				return ids.save(h)
			}
			after = &rows[len(rows)-1].Key.Object
		}
	})
	return ids, err
}

func (s *Server) saveOperation(op Operation) error { return s.updateOperation(op.ID, &op) }

// An interrupted update must never hide an unfinished operation. Add the
// index entry first, remove it only after the terminal record is durable.
func (s *Server) updateOperation(id string, op *Operation) error {
	return s.metadataWrite(func(h *volume.Handle) error {
		ids, err := readPending(h)
		if err != nil && !errors.Is(err, volume.ErrNotFound) {
			return err
		}
		indexed := err == nil
		active := op != nil && op.pending()
		if indexed && active && !ids[id] {
			ids[id] = true
			if err = ids.save(h); err != nil {
				return err
			}
		}
		if op != nil {
			data, err := json.Marshal(op)
			if err != nil {
				return err
			}
			if _, err = h.Put(systemKey("admin-op/"+id), data, volume.Options{}); err != nil {
				return err
			}
		}
		if !active && ids[id] {
			delete(ids, id)
			return ids.save(h)
		}
		return nil
	})
}
