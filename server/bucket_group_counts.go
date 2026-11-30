// SPDX-License-Identifier: GPL-3.0-only
package server

type bucketGroupCount struct{ Buckets, Pending uint64 }

// Called under bucketMu as catalog publications replace descriptions. Queries
// read the prepared counters; they never enumerate the bucket catalog.
func (s *Server) changeBucketGroupCounts(d BucketDescription, add bool) {
	if d.DeletionComplete {
		return
	}
	if s.bucketGroupCounts == nil {
		s.bucketGroupCounts = make(map[string]bucketGroupCount)
	}
	groups := []string{d.Policy.PlacementGroup}
	if d.DesiredPolicy != nil && d.DesiredPolicy.PlacementGroup != d.Policy.PlacementGroup {
		groups = append(groups, d.DesiredPolicy.PlacementGroup)
	}
	for _, group := range groups {
		n := s.bucketGroupCounts[group]
		if add {
			n.Buckets++
			if d.DesiredPolicy != nil {
				n.Pending++
			}
		} else {
			n.Buckets--
			if d.DesiredPolicy != nil {
				n.Pending--
			}
		}
		if n.Buckets == 0 {
			delete(s.bucketGroupCounts, group)
		} else {
			s.bucketGroupCounts[group] = n
		}
	}
	if d.DesiredPolicy != nil {
		if add {
			s.pendingBucketPolicies++
		} else {
			s.pendingBucketPolicies--
		}
	}
	if d.State == BucketDeleting {
		if add {
			s.pendingBucketDeletions++
		} else {
			s.pendingBucketDeletions--
		}
	}
}

func (s *Server) cachedBucketGroupCount(group string) bucketGroupCount {
	s.bucketMu.RLock()
	defer s.bucketMu.RUnlock()
	return s.bucketGroupCounts[group]
}
