// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"reflect"
	"slices"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Recovery restricts the solver to proven copies. HOLD and LOST need a
// custodian, never a claim that the original bytes survived.
func (c *clusterController) solveRecoveryPlacement(ctx context.Context, patches []client.MapPatch, ds []BucketDescription, claim controlClaim, origins []volumeRecoveryOrigin, recovered []forceRecoveredRange) error {
	s, x := c.server, claim.Exclusion
	if !validExclusionClaim(claim) || claim.Round.Initiator != s.control.ledger.node {
		return errControlConflict
	}
	desc := map[client.ID]BucketDescription{}
	for _, d := range ds {
		desc[client.ID(newVolumeID(d.ID))] = d
	}
	type scope struct {
		bucket client.ID
		start  client.ObjectID
	}
	pending := map[scope]*volumeRecoveryOrigin{}
	for i := range origins {
		o := &origins[i]
		if !o.Complete && (x.RecoverOnly || x.Restore != nil && slices.Contains(x.Restore.Origins, o.ID)) {
			pending[scope{o.Before.Bucket, o.Before.Begin}] = o
		}
	}
	if x.Restore != nil && len(pending) != len(x.Restore.Origins) {
		return errControlConflict
	}
	for _, patch := range patches {
		for j, row := range patch.Entries {
			key := scope{patch.Bucket, row.Start}
			origin := pending[key]
			var candidates []client.Location
			copies := 1
			state := row.State
			if x.Restore != nil {
				if origin == nil {
					continue
				}
				if row.State != 4 || !sameRangeAuthority(row, origin.After) {
					return errControlConflict
				}
				cohort, err := s.validateRecoveryCohort(*origin, x.Restore.Volumes)
				if err != nil {
					return err
				}
				origin.Target, origin.Volumes, origin.Complete = x.Restore.Target, cohort, true
				prior := origin.Before.Entries[0]
				state = prior.State
				loc := prior.Locations[0]
				loc.Node = x.Restore.Target
				for _, id := range cohort {
					store := s.recoveryStore(volume.ID(id))
					if store == nil {
						return errControlConflict
					}
					loc.Volume = id
					loc.Class = uint8(store.Identity().Class)
					candidates = append(candidates, loc)
				}
			} else {
				if !slices.ContainsFunc(row.Locations, func(l client.Location) bool { return hasControlNode(x.Nodes, l.Node) }) {
					continue
				}
				before, ok := s.routingPatch(volume.ID(patch.Bucket), volume.ObjectID(row.Start))
				if !ok || !reflect.DeepEqual(row, before.Entries[0]) && !slices.ContainsFunc(recovered, func(rr forceRecoveredRange) bool {
					return rr.Plan.Before.Bucket == patch.Bucket && reflect.DeepEqual(rr.Plan.Before.Entries[0], before.Entries[0]) && slices.ContainsFunc(rr.Plan.After.Entries, func(e client.RangeEntry) bool { return reflect.DeepEqual(e, row) })
				}) {
					return errControlConflict
				}
				candidates = survivingCopies(row, x)
				if len(candidates) > 0 {
					if err := c.checkReplicaSurvivors(ctx, claim, before, candidates); err != nil {
						return err
					}
					copies = len(candidates)
				} else if x.RecoverOnly {
					if origin == nil {
						return errControlConflict
					}
					state = 4
					for _, node := range claim.Required {
						candidates = append(candidates, client.Location{Node: node})
					}
				} else {
					state = 5
					destinations, _ := s.scopes.eligibleDestinations(desc[patch.Bucket], s.placementGroups.Load(), true)
					for _, dst := range destinations {
						if hasControlNode(claim.Required, dst.node) {
							candidates = append(candidates, client.Location{Node: dst.node, Volume: dst.volume.ID, Class: dst.volume.Class})
						}
					}
				}
			}
			next, err := solveRecoveryRow(patch.Bucket, row, state, candidates, copies, s.placement.Load().primaries)
			if err != nil {
				return err
			}
			if x.Restore != nil && origin.Before.Entries[0].Locations[0].Volume == (client.ID{}) {
				// Preserve the full legacy read scope. The allocation decision is part
				// of the same committed recovery origin, never a choice on the data path.
				pin := next.Locations[0].Volume
				origin.WriteVolume = &pin
				next.Locations[0].Volume = client.ID{}
				next.Locations[0].Class = origin.Before.Entries[0].Locations[0].Class
			}
			patch.Entries[j] = next
			if origin != nil {
				origin.After = next
				delete(pending, key)
			}
		}
	}
	if x.Restore != nil && len(pending) != 0 {
		return errControlConflict
	}
	return nil
}
