// SPDX-License-Identifier: GPL-3.0-only
package server

func (s *Server) validateBucketReplicaRequest(p BucketPolicy, copies uint16) error {
	if copies == 0 {
		return nil
	}
	mask, ok := s.placementGroups.Load().mask(p.PlacementGroup, p.PlacementMaskVersion)
	if !ok || mask.Storage == nil {
		return fail(409, "placement group storage policy is unavailable")
	}
	if mask.Storage.PlacementMode != "count" {
		return fail(409, "fixed bucket copy counts require count placement")
	}
	if copies < mask.Storage.Redundancy.Replicas {
		return fail(409, "bucket copies must not be below the placement group minimum")
	}
	if p.StorageStrategy == "ram" && copies > 1 {
		return fail(501, "RAM replication is not implemented")
	}
	if copies > 1 && s.controller == nil && !s.metadataPreview {
		return fail(501, "bucket replication requires the cluster controller")
	}
	return nil
}
