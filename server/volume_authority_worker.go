// SPDX-License-Identifier: GPL-3.0-only
package server

import "time"

// A follower can observe a placement change without participating in its data
// transfer. Its ordinary requests only inspect RAM authority proofs, so control
// work must prepare the new proof independently. One coalescing worker handles
// dirty topology revisions; idle nodes neither poll storage nor start Sync.
// Header checkpoints are the existing control-authority durability protocol,
// never a periodic user-data writeback policy.
func (s *Server) startAuthorityWorker() {
	a := s.authority
	if s.controller == nil || a == nil || a.wake == nil {
		return
	}
	s.workers.Add(1) // Open has not exposed the node to its owner yet.
	go func() {
		defer s.workers.Done()
		for {
			select {
			case <-s.ctx.Done():
				return
			case <-a.wake:
			}
			for {
				if s.ctx.Err() != nil {
					return
				}
				// Planning/staging runs outside object/range/inventory guards.
				s.continueAuthorityProgress()
				s.opMu.Lock()
				batch := a.batch
				dirty := a.dirty.Load()
				s.opMu.Unlock()
				if batch != nil {
					select {
					case <-s.ctx.Done():
						return
					case <-batch.done:
					}
					continue
				}
				if !dirty {
					break
				}
				// An actual failed stage may become possible after memory or
				// native admission frees. Retry only while topology is dirty;
				// the cached wanted image avoids rebuilding unchanged ranges.
				timer := time.NewTimer(100 * time.Millisecond)
				select {
				case <-s.ctx.Done():
					timer.Stop()
					return
				case <-a.wake:
					timer.Stop()
				case <-timer.C:
				}
			}
		}
	}()
	select {
	case a.wake <- struct{}{}:
	default:
	}
}
