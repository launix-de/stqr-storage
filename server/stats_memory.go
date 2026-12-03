// SPDX-License-Identifier: GPL-3.0-only
package server

import "github.com/launix-de/stqr-storage/client"

// The callback borrows the immutable latest image. It must not retain slices
// or pointers past return, perform network I/O, or replace the latest image.
// Encoding into independently paid outgoing bytes and scalar projection are
// allowed. Existing direct test snapshots have no associated memory release.
func (s *Server) withLatestStats(consume func(*client.StatsSnapshot)) {
	s.statsMemoryMu.RLock()
	defer s.statsMemoryMu.RUnlock()
	consume(s.latest.Load())
}

// Publish only an already prepared, charged image. A prior owner is retired
// after its last borrowing callback, never by a GC/liveness assumption.
func (s *Server) replaceLatestStats(snapshot *client.StatsSnapshot, release func()) {
	s.statsMemoryMu.Lock()
	prior := s.latestStatsRelease
	s.latest.Store(snapshot)
	s.latestStatsRelease = release
	s.statsMemoryMu.Unlock()
	if prior != nil {
		prior()
	}
}
