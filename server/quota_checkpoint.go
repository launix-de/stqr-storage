// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"encoding/json"
	"math"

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
