// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"encoding/binary"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Immutable telemetry avoids taking the range lock under CollectStats' node
// lock. It describes durable participant state, not a speculative election.
type rangeActivity struct {
	keys        map[volume.ID][]keyRoute
	Accounting  []volume.AccountingRange
	Active      uint64
	Coordinator client.ID
	Round       client.RoundID
}

func (r *rangeManager) publishActivityLocked() {
	status := &rangeActivity{}
	if learned := r.learnedScopes.Load(); learned != nil {
		status.Accounting = append(status.Accounting, (*learned)...)
	}
	for _, id := range r.order {
		txn := r.txns[id]
		// A sealed promotion is retired as a normal migration before its
		// replacement membership/placement is installed. Its imported cut
		// remains required accounting coverage throughout that interval.
		if r.pendingForcePromotionAccounting(txn) {
			status.Accounting = append(status.Accounting, volume.AccountingRange{Bucket: volume.ID(txn.plan.Before.Bucket), Start: volume.ObjectID(txn.plan.Moving.Start), PrefixBits: txn.plan.Moving.PrefixBits})
		}
		if !r.active(txn) {
			continue
		}
		status.Accounting = append(status.Accounting, volume.AccountingRange{Bucket: volume.ID(txn.plan.Before.Bucket), Start: volume.ObjectID(txn.plan.Moving.Start), PrefixBits: txn.plan.Moving.PrefixBits})
		if txn.cut != nil && txn.decision == nil {
			if status.keys == nil {
				status.keys = make(map[volume.ID][]keyRoute)
			}
			b := volume.ID(txn.plan.Before.Bucket)
			status.keys[b] = append(status.keys[b], keyRoute{&txn.plan, txn.cut})
		}
		status.Active++
		if status.Active != 1 {
			continue
		}
		attempt := binary.LittleEndian.Uint64(txn.plan.Attempt[:8])
		if attempt == 0 {
			attempt = binary.LittleEndian.Uint64(id[:8])
		}
		status.Coordinator = txn.plan.Source
		status.Round = client.RoundID{Membership: txn.plan.Before.Membership, Generation: txn.plan.Before.Generation, Initiator: txn.plan.Source, Attempt: max(1, attempt)}
	}
	r.activity.Store(status)
	r.server.notifyStats()
}
