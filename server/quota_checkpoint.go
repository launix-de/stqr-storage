// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

const (
	peerQuotaCheckpoint uint16 = 0x1060 + iota
	peerQuotaRequest
	peerQuotaGrant
	peerQuotaAck
)

func quotaPolicy(d BucketDescription) BucketPolicy {
	if d.DesiredPolicy != nil {
		return *d.DesiredPolicy
	}
	return d.Policy
}

func setBundleQuotas(bundle *systemBundle, allocations []quotaAllocation) error {
	var manifest systemManifest
	if err := decodeControlRecord(bundle.Objects[bundle.Root], &manifest); err != nil {
		return err
	}
	manifest.Quotas = allocations
	raw, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	bundle.Root = bundle.add(raw)
	_, err = decodeSystemView(bundle.Root, func(id volume.ObjectID) ([]byte, error) {
		data, ok := bundle.Objects[id]
		if !ok {
			return nil, volume.ErrNotFound
		}
		return data, nil
	})
	return err
}

func validateQuotaAllocations(view *systemView) error {
	accounts, err := viewAccounts(view)
	if err != nil {
		return err
	}
	seen := map[client.ID]bool{}
	for _, a := range view.manifest.Quotas {
		if a.Bucket == (client.ID{}) || a.Epoch == (client.ID{}) || seen[a.Bucket] || len(a.Nodes) != len(view.manifest.Membership.Members) {
			return volume.ErrCorrupt
		}
		seen[a.Bucket] = true
		found := false
		if a.Accounting == userQuotaAccounting {
			u, ok := userQuotaAccount(accounts, a.Bucket)
			found = ok && u.PrefixQuota >= 0 && uint64(u.PrefixQuota) == a.Limit
			for _, d := range view.descriptions {
				if d.ID == a.Bucket.String() {
					return volume.ErrCorrupt
				}
			}
		}
		for _, description := range view.descriptions {
			if description.ID == a.Bucket.String() && !description.DeletionComplete {
				p := quotaPolicy(description)
				found = !p.Limits.Unlimited && (p.Limits.Accounting == "logical" && (a.Accounting == "" || a.Accounting == "logical") || p.Limits.Accounting == "physical" && a.Accounting == "physical") && p.Limits.Absolute == a.Limit
				break
			}
		}
		if !found {
			return volume.ErrCorrupt
		}
		var total uint64
		for i, n := range a.Nodes {
			if n.Node != view.manifest.Membership.Members[i].ID || n.Grants == 0 || n.Bytes > math.MaxUint64-total {
				return volume.ErrCorrupt
			}
			total += n.Bytes
		}
		if total != a.Limit {
			return volume.ErrCorrupt
		}
	}
	return nil
}

// A limit change needs a cut of the affected domains only. Unchanged domains
// retain both watermarks, including credits debited while an ACK is in flight.
type quotaCutRequest struct {
	Claim     controlClaim
	Domains   []quotaAllocation
	Inherited map[string]client.ID `json:",omitempty"`
}

func (s *Server) quotaCut(body []byte, actor client.ID, view *systemView) ([]byte, error) {
	var q quotaCutRequest
	if json.Unmarshal(body, &q) != nil || q.Claim.Round.Initiator != actor {
		return nil, client.ErrProtocol
	}
	l := s.control.ledger
	l.mu.Lock()
	valid := l.slot != nil && equalControlClaim(l.slot.Claim, q.Claim)
	l.mu.Unlock()
	if !valid {
		return nil, errControlConflict
	}
	grants := s.quotas.ledger
	grants.mu.Lock()
	defer grants.mu.Unlock()
	var ranges uint64
	if img := s.quotaRanges.Load(); img != nil {
		ranges = img.sequence
	}
	nodes := make([]quotaNodeAllocation, len(q.Domains))
	for i, a := range q.Domains {
		n := quotaNodeAllocation{Node: l.node, Grants: grants.sequence, Ranges: ranges}
		var err error
		if old := findQuota(view, a.Bucket); old != nil {
			for _, g := range grants.outgoing {
				if g.grant.Bucket == a.Bucket && g.grant.Epoch == old.Epoch && !g.settled && (q.Claim.Exclusion == nil || !hasControlNode(q.Claim.Exclusion.Nodes, g.grant.Target)) {
					return nil, fail(503, "quota grant awaiting acknowledgement")
				}
			}
		}
		if a.Accounting == userQuotaAccounting {
			if u, ok := s.quotaDomainAccount(a.Bucket); ok {
				n.Bytes, err = s.userQuotaCommittedAndPending(u.ID)
			}
		} else if b, e := s.Bucket(volume.ID(a.Bucket)); e == nil {
			if a.Accounting == "physical" {
				n.Bytes, err = b.observedPhysicalUsage()
			} else {
				n.Bytes, err = b.observedLogicalUsage()
			}
		} else if !errors.Is(e, ErrBucketNotFound) {
			return nil, e
		}
		if err != nil {
			return nil, err
		}
		if id, ok := q.Inherited[a.Bucket.String()]; ok {
			parent, e := s.Bucket(volume.ID(id))
			if e != nil {
				return nil, e
			}
			inherited, e := parent.observedLogicalUsage()
			if e != nil {
				return nil, e
			}
			n.Bytes, e = checkedUserQuotaSum(n.Bytes, inherited)
			if e != nil {
				return nil, e
			}
		}
		nodes[i] = n
	}
	return json.Marshal(nodes)
}

func (c *clusterController) plannedQuotaAllocations(ctx context.Context, claim controlClaim, bundle *systemBundle) ([]quotaAllocation, error) {
	view, err := decodeSystemView(bundle.Root, func(id volume.ObjectID) ([]byte, error) {
		data, ok := bundle.Objects[id]
		if !ok {
			return nil, volume.ErrNotFound
		}
		return data, nil
	})
	if err != nil {
		return nil, err
	}
	previous := c.server.currentSystem.Load()
	accounts, err := viewAccounts(view)
	if err != nil {
		return nil, err
	}
	var out []quotaAllocation
	q := quotaCutRequest{Claim: claim, Inherited: make(map[string]client.ID)}
	// An existing empty destination also acquires a logical namespace, even
	// when the quota limit itself did not change.
	for _, d := range view.descriptions {
		if src := c.server.freshCloneSource(d); src != nil {
			if quotaPolicy(d).Limits.Accounting != "physical" {
				q.Inherited[d.ID] = client.ID(src.ID())
			}
			if d.PrefixOwnerID != "" {
				q.Inherited[userQuotaDomain(d.PrefixOwnerID).String()] = client.ID(src.ID())
			}
		}
	}
	// A HOLD contributes no live bytes. Include only the newly proven
	// ranges in the target's cut, even if the quota itself is unchanged.
	restored := map[client.ID]volume.BucketStorage{}
	if x := claim.Exclusion; x != nil && x.Restore != nil {
		for _, o := range view.manifest.VolumeRecoveries {
			if !slices.Contains(x.Restore.Origins, o.ID) {
				continue
			}
			id := o.Before.Bucket
			if findQuota(previous, id) == nil {
				continue
			}
			totals := restored[id]
			for _, vid := range o.Volumes {
				store := c.server.recoveryStore(volume.ID(vid))
				if store == nil {
					return nil, errControlConflict
				}
				usage, known, e := store.QueryAccountingRangeUsage(volume.AccountingRange{Bucket: volume.ID(id), Start: volume.ObjectID(o.After.Start), PrefixBits: o.After.PrefixBits}, false)
				if e != nil {
					return nil, e
				}
				if !known {
					return nil, volume.ErrAccountingNotReady
				}
				if totals.Logical, e = costAdd(totals.Logical, usage.Logical); e != nil {
					return nil, e
				}
				if totals.Physical, e = costAdd(totals.Physical, usage.Physical); e != nil {
					return nil, e
				}
			}
			restored[id] = totals
		}
	}
	add := func(id client.ID, limit uint64, kind string) {
		_, clone := q.Inherited[id.String()]
		_, restore := restored[id]
		if old := findQuota(previous, id); !restore && !clone && old != nil && old.Limit == limit && old.Accounting == kind && equalControlMembership(previous.manifest.Membership, view.manifest.Membership) {
			out = append(out, *old)
			return
		}
		q.Domains = append(q.Domains, quotaAllocation{Bucket: id, Epoch: client.NewRequestID(), Limit: limit, Accounting: kind})
	}
	for _, d := range view.descriptions {
		p := quotaPolicy(d)
		if !d.DeletionComplete && d.ID != systemBucket.String() && !p.Limits.Unlimited {
			add(client.ID(newVolumeID(d.ID)), p.Limits.Absolute, p.Limits.Accounting)
		}
	}
	for _, u := range accounts.Users {
		if u.PrefixQuota > 0 || u.PrefixQuota == 0 && len(userQuotaMembers(view.descriptions, u.ID)) != 0 {
			add(userQuotaDomain(u.ID), uint64(u.PrefixQuota), userQuotaAccounting)
		}
	}
	if len(q.Domains) == 0 {
		return out, nil
	}
	body, err := json.Marshal(q)
	if err != nil {
		return nil, err
	}
	for _, member := range view.manifest.Membership.Members {
		raw, err := (peerControlParticipants{runtime: c.server.control}).call(ctx, member.ID, peerQuotaCheckpoint, body)
		if err != nil {
			return nil, err
		}
		var cuts []quotaNodeAllocation
		if json.Unmarshal(raw, &cuts) != nil || len(cuts) != len(q.Domains) {
			return nil, client.ErrProtocol
		}
		for i, n := range cuts {
			if n.Node != member.ID || n.Grants == 0 {
				return nil, client.ErrProtocol
			}
			if usage, ok := restored[q.Domains[i].Bucket]; ok && member.ID == claim.Exclusion.Restore.Target {
				delta := usage.Logical
				if q.Domains[i].Accounting == "physical" {
					delta = usage.Physical
				}
				n.Bytes, err = costAdd(n.Bytes, delta)
				if err != nil {
					return nil, err
				}
			}
			q.Domains[i].Nodes = append(q.Domains[i].Nodes, n)
		}
	}
	for _, a := range q.Domains {
		remaining := a.Limit
		for _, n := range a.Nodes {
			if n.Bytes > remaining {
				return nil, volume.ErrFull
			}
			remaining -= n.Bytes
		}
		if _, clone := q.Inherited[a.Bucket.String()]; clone && a.Accounting != "physical" && a.Accounting != userQuotaAccounting {
			used := a.Limit - remaining
			a.CloneBytes = &used
		}
		for i := range a.Nodes {
			share := remaining / uint64(len(a.Nodes)-i)
			a.Nodes[i].Bytes += share
			remaining -= share
		}
		out = append(out, a)
	}
	return out, nil
}
