// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"errors"
	"time"

	"github.com/launix-de/stqr-storage/volume"
)

func (s *Server) startBucketCleanup(id volume.ID) {
	if s.metadataPreview || s.controller != nil {
		return
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	if s.bucketJobs == nil {
		s.bucketJobs = map[volume.ID]bool{}
	}
	if s.bucketJobs[id] {
		s.mu.Unlock()
		return
	}
	s.bucketJobs[id] = true
	s.workers.Add(1)
	s.mu.Unlock()
	go func() {
		defer s.workers.Done()
		ownsSlot := true
		defer func() {
			if ownsSlot {
				s.mu.Lock()
				delete(s.bucketJobs, id)
				s.mu.Unlock()
			}
		}()
		for {
			if s.ctx.Err() != nil {
				return
			}
			s.opMu.Lock()
			err := s.bucketLifecycleOnce(id)
			if err == nil {
				s.mu.Lock()
				delete(s.bucketJobs, id)
				s.mu.Unlock()
				ownsSlot = false
			}
			s.opMu.Unlock()
			if err == nil {
				return
			}
			select {
			case <-s.ctx.Done():
				return
			case <-time.After(3 * time.Second):
			}
		}
	}()
}
func (s *Server) bucketLifecycleOnce(id volume.ID) error {
	if s.metadataPreview {
		return fail(503, "metadata preview cannot run data cleanup")
	}
	b, err := s.Bucket(id)
	if errors.Is(err, ErrBucketNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	d := b.Describe()
	if len(d.ClonePeers) > 0 && (d.CloneDetach || d.State == BucketDeleting || d.DesiredPolicy != nil) {
		return s.enqueuePolicyRebuild(id)
	}
	if d.State == BucketDeleting {
		volumes := s.quotaVolumes()
		for _, v := range volumes {
			var after *volume.Key
			for {
				h, err := v.Open(false)
				if err != nil {
					return err
				}
				records, err := h.ScanObjects(after, 128)
				h.Close()
				if err != nil {
					return err
				}
				if len(records) == 0 {
					break
				}
				for _, r := range records {
					if r.Key.Bucket == id {
						h, err := v.Open(true)
						if err != nil {
							return err
						}
						s.noteBucketUsagePublication(r.Key.Bucket)
						err = h.Purge(r.Key)
						h.Close()
						if err != nil {
							return err
						}
					}
				}
				last := records[len(records)-1].Key
				after = &last
				if s.ctx.Err() != nil {
					return s.ctx.Err()
				}
			}
		}
		if d.ConfidentialDelete {
			for _, v := range volumes {
				if err := v.ScrubFreeSpace(s.ctx); err != nil {
					return err
				}
			}
		}
		d.DeletionComplete = true
	} else if d.DesiredPolicy != nil {
		return s.enqueuePolicyRebuild(id)
	} else {
		return nil
	}
	for i := range d.Receipts {
		if d.Receipts[i].Running {
			d.Receipts[i].Running = false
			d.Receipts[i].Status = 200
			if d.State == BucketDeleting && d.Receipts[i].Opcode != 0x2008 {
				d.Receipts[i].Status = 409
			}
		}
	}
	_, err = s.buckets.Save(d, d.Revision)
	if err == nil {
		s.updateAdminCapacity()
	}
	return err
}

func (s *Server) enqueuePolicyRebuild(id volume.ID) error {
	if s.scopes == nil {
		return fail(503, "placement coordinator unavailable")
	}
	s.scopes.requestRebuild()
	return nil
}
