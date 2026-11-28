// SPDX-License-Identifier: GPL-3.0-only
package volume

// AccountingRange is a canonical numeric hash prefix, independent of location,
// object contents and placement epochs. Start must have zero bits after its
// PrefixBits (0..256). Counters describe records physically present locally.
type AccountingRange struct {
	Bucket     ID
	Start      ObjectID
	PrefixBits uint16
}

// AccountingTotals excludes shared tree/free-list pages, which are apportioned
// from the current superblock using the same record denominator as bucket quota.
type AccountingTotals struct {
	Logical, Payload, Metadata, Records, Objects, ReplicaRecords uint64
}

// Imported and ordinary records must remain separate: a placement change can
// change their authority differently even within the same numeric range.
type AccountingRangeTotals struct {
	Ordinary, Imported AccountingTotals
}

// AccountingRecord is transient information for a record already enumerated by
// transfer/recovery, never a per-object statistics directory retained in RAM.
type AccountingRecord struct {
	Key      Key
	Totals   AccountingTotals
	Imported bool
}

// AccountingOwnershipChange proves the predicate is constant on Range before
// and after the transition. Changes must be disjoint and describe the COMPLETE
// difference; unchanged ranges are omitted. This contract grants no data access.
type AccountingOwnershipChange struct {
	Range                                                        AccountingRange
	BeforeOrdinary, BeforeImported, AfterOrdinary, AfterImported bool
}

type OwnershipRangeDelta interface {
	ChangedOwnershipRanges(previous any) ([]AccountingOwnershipChange, bool)
}

// AccountingRanges includes current placement ranges (including non-local
// owners) and any active transfer scopes that must survive cache/pruning.
type OwnershipRangePartition interface {
	AccountingRanges() []AccountingRange
}

// OwnershipForRange is known only when both predicates are uniform throughout
// this prefix. Unknown does not mean empty or unowned.
type OwnershipRangeTotals interface {
	OwnershipForRange(AccountingRange) (ordinary, imported, known bool)
}

// An observation pins a prefix until ReleaseAccountingRange. Sequence belongs
// to this range's published record mutations, not a user-visible object version.
// Only a successful frozen enumeration with no intervening range mutation can
// seed its exact baseline. Unrelated-volume/range writes do not invalidate it.
type AccountingRangeToken struct {
	Range           AccountingRange
	scope, sequence uint64
}

// AccountingRangeView is an advisory view of one stored exact basis scope.
// Totals and portable Usage refer to Scope, which can be wider than the query.
// Callers must retain that distinction; this cannot authorize narrower quotas.
type AccountingRangeView struct {
	Scope  AccountingRange
	Totals AccountingRangeTotals
	Usage  BucketStorage
}
