// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"crypto/sha256"
	"sync"
	"unsafe"
)

// Stats snapshots can span up to 64 one-MiB messages. Counts are also checked
// against the remaining wire bytes before allocating decoded slices.
const MaxStatsBytes = 64 << 20

func decodeIO(d *Decoder) IOStats {
	var s IOStats
	for i := range s.Ops {
		s.Ops[i] = d.U64()
	}
	for _, p := range []*uint64{&s.LogicalReadBytes, &s.LogicalWriteBytes, &s.PhysicalReadBytes, &s.PhysicalWriteBytes, &s.Errors, &s.InFlight, &s.Queued, &s.Flushes, &s.FlushNS} {
		*p = d.U64()
	}
	for i := range s.LatencyNS {
		for j := range s.LatencyNS[i] {
			s.LatencyNS[i][j] = d.U64()
		}
	}
	for i := range s.LatencySamples {
		s.LatencySamples[i] = d.U64()
	}
	return s
}

func statsCount(d *Decoder, minimumBytes int) int {
	n := d.Count(65536)
	if n > len(d.B)/minimumBytes {
		d.Err = ErrProtocol
		return 0
	}
	return n
}

// DecodeStats is shared by peer telemetry and generation snapshot collection.
// It decodes the exact §7.1 field order used by EncodeStats and the dashboard.
func DecodeStats(b []byte) (StatsSnapshot, error) {
	if len(b) > MaxStatsBytes {
		return StatsSnapshot{}, ErrProtocol
	}
	d := Decoder{B: b}
	s := StatsSnapshot{Schema: d.U16(), Node: d.ID(), BootID: d.ID()}
	for _, p := range []*uint64{&s.Sequence, &s.CapturedUnixNS, &s.WindowNS, &s.MembershipEpoch, &s.Generation, &s.MapRevision} {
		*p = d.U64()
	}
	s.NodeState = d.U8()
	s.NeedRebuild = d.Bool()
	s.ReasonBits = d.U64()
	s.Coordinator = d.ID()
	s.Round = readRound(&d)
	for _, p := range []*uint64{&s.CPUTimeNS, &s.ResidentBytes, &s.NetReadBytes, &s.NetWriteBytes} {
		*p = d.U64()
	}
	s.IO = decodeIO(&d)
	s.Volumes = make([]VolumeStats, statsCount(&d, 412))
	for i := range s.Volumes {
		v := &s.Volumes[i]
		v.ID, v.Path, v.Class, v.State = d.ID(), d.Text(), d.U8(), d.U8()
		for _, p := range []*uint64{&v.CapacityPhysical, &v.AllocatedPhysical, &v.ReclaimablePhysical, &v.PayloadPhysical, &v.MetadataPhysical, &v.ArenaUnusedPhysical, &v.GuaranteedRemainingPhysical, &v.InFlightReservedPhysical, &v.OperatingReservePhysical, &v.AdmissionFreePhysical} {
			*p = d.U64()
		}
		v.Health, v.IO = d.U8(), decodeIO(&d)
		if v.ID == (ID{}) || v.Class > 3 || v.State > 4 || v.Health > 2 {
			d.Err = ErrProtocol
		}
	}
	s.Buckets = make([]BucketStats, statsCount(&d, 387))
	for i := range s.Buckets {
		v := &s.Buckets[i]
		v.ID, v.Accounting, v.Strategy = d.ID(), d.U8(), d.U8()
		for _, p := range []*uint64{&v.LogicalBytes, &v.AttributedPhysical, &v.ObjectCount, &v.Guaranteed, &v.Absolute} {
			*p = d.U64()
		}
		v.AbsoluteUnlimited = d.Bool()
		v.GuaranteedReservedPhysical, v.CacheBytes = d.U64(), d.U64()
		v.IO = decodeIO(&d)
		if v.ID == (ID{}) || v.Accounting > 1 || v.Strategy > 3 {
			d.Err = ErrProtocol
		}
	}
	s.Ranges = make([]RangeStats, statsCount(&d, 501))
	for i := range s.Ranges {
		v := &s.Ranges[i]
		v.Bucket = d.ID()
		copy(v.Start[:], d.Take(32))
		v.PrefixBits, v.Volume = d.U16(), d.ID()
		v.Role, v.State, v.ActualClass, v.RuntimeID = d.U8(), d.U8(), d.U8(), d.ID()
		for _, p := range []*uint64{&v.OwnerEpoch, &v.ObjectCount, &v.LogicalLiveBytes, &v.AllocatedPhysical, &v.MetadataPhysical, &v.ArenaUnusedPhysical, &v.TombstonePhysical, &v.MigrationPinnedPhysical, &v.CacheBytes, &v.CacheHits, &v.CacheMisses, &v.SubscriptionCount, &v.HandoffPending} {
			*p = d.U64()
		}
		v.IO = decodeIO(&d)
		if v.Bucket == (ID{}) || v.Volume == (ID{}) || v.PrefixBits > 256 || v.Role > 4 || v.State > 5 || v.ActualClass > 3 {
			d.Err = ErrProtocol
		}
	}
	if d.Done() != nil || s.Schema != 1 || s.Node == (ID{}) || s.BootID == (ID{}) || s.Sequence == 0 || s.NodeState > 5 {
		return StatsSnapshot{}, ErrProtocol
	}
	return s, nil
}

// StatsMemoryReservation charges before allocating. A non-nil hook must
// return one idempotent lifetime release and reject pressure before allocation.
type StatsMemoryReservation func(uint64) (func(), error)

// OwnedStatsSnapshot owns decoded vectors and strings, independently of its
// assembler. Close only after the last consumer (including extracted aliases).
// There is deliberately no GC cleanup or implicit lifetime on supersession.
type OwnedStatsSnapshot struct {
	Snapshot StatsSnapshot
	release  func()
	once     sync.Once
}

func (s *OwnedStatsSnapshot) Close() {
	if s != nil {
		s.once.Do(func() {
			if s.release != nil {
				s.release()
			}
		})
	}
}
func reserveStats(reserve StatsMemoryReservation, n uint64) (func(), error) {
	if reserve == nil {
		return func() {}, nil
	}
	if n > ^uint64(0)-128 {
		return nil, ErrWouldBlock
	}
	return reserve(n + 128)
}

// Scan counts/lengths without creating decoded slices or strings. Fixed wire
// sizes mirror §7.1, including the312-byte IO vector; DecodeStats validates all
// semantic fields after its complete allocation bound has been admitted.
func statsDecodedMemory(b []byte) (uint64, error) {
	if len(b) > MaxStatsBytes {
		return 0, ErrProtocol
	}
	d := Decoder{B: b}
	d.Take(492)
	cost := uint64(unsafe.Sizeof(OwnedStatsSnapshot{}))
	volumes := statsCount(&d, 412)
	cost += uint64(volumes) * uint64(unsafe.Sizeof(VolumeStats{}))
	for i := 0; i < volumes; i++ {
		d.Take(16)
		path := d.Blob()
		cost += uint64(len(path))
		d.Take(395)
		if d.Err != nil {
			return 0, ErrProtocol
		}
	}
	buckets := statsCount(&d, 387)
	cost += uint64(buckets) * uint64(unsafe.Sizeof(BucketStats{}))
	d.Take(buckets * 387)
	ranges := statsCount(&d, 501)
	cost += uint64(ranges) * uint64(unsafe.Sizeof(RangeStats{}))
	d.Take(ranges * 501)
	if d.Done() != nil {
		return 0, ErrProtocol
	}
	return cost, nil
}
func DecodeStatsOwned(b []byte, reserve StatsMemoryReservation) (*OwnedStatsSnapshot, error) {
	cost, err := statsDecodedMemory(b)
	if err != nil {
		return nil, err
	}
	release, err := reserveStats(reserve, cost)
	if err != nil {
		return nil, err
	}
	snapshot, err := DecodeStats(b)
	if err != nil {
		release()
		return nil, err
	}
	return &OwnedStatsSnapshot{Snapshot: snapshot, release: release}, nil
}

// StatsAssembler is connection-local and not safe for concurrent use. Legacy
// Add/DecodeStats return ordinary caller-owned Go values. Node-bound receivers
// use NewOwnedStatsAssembler/AddOwned and explicitly retain/close each result.
// Closing or forgetting assembly never frees a completed caller-owned image.
type StatsAssembler struct {
	maxSources    int
	used          int
	sources       map[ID]*statsAssembly
	reserve       StatsMemoryReservation
	resultReserve StatsMemoryReservation
	owned, closed bool
}
type statsAssembly struct {
	boot                  ID
	sequence              uint64
	digest                [32]byte
	count                 uint32
	parts                 [][]byte
	credits               []func()
	release, partsRelease func()
	received, bytes       int
	complete, failed      bool
}

func NewStatsAssembler(maxSources int) *StatsAssembler {
	return &StatsAssembler{maxSources: maxSources}
}

// An optional separate result hook gives the completed snapshot an independent
// owner; connection/assembly cleanup must never refund a retained cache image.
func NewOwnedStatsAssembler(maxSources int, reserve StatsMemoryReservation, result ...StatsMemoryReservation) *StatsAssembler {
	decoded := reserve
	if len(result) > 0 && result[0] != nil {
		decoded = result[0]
	}
	return &StatsAssembler{maxSources: maxSources, reserve: reserve, resultReserve: decoded, owned: true}
}
func (a *StatsAssembler) releaseParts(s *statsAssembly) {
	a.used -= s.bytes
	s.bytes = 0
	for _, release := range s.credits {
		if release != nil {
			release()
		}
	}
	s.parts = nil
	s.credits = nil
	s.received = 0
	if s.partsRelease != nil {
		s.partsRelease()
		s.partsRelease = nil
	}
}

// Retain only the small failed source/sequence binding until Forget/Close.
// This preserves the legacy source limit and boot fence without retaining data.
func (a *StatsAssembler) failed(source ID) {
	if s := a.sources[source]; s != nil {
		a.releaseParts(s)
		s.failed = true
	}
}
func (a *StatsAssembler) Add(p StatsPart) (*StatsSnapshot, error) {
	if a.owned {
		return nil, ErrProtocol
	} // Cannot silently detach a paid result.
	owned, err := a.add(p)
	if owned == nil || err != nil {
		return nil, err
	}
	return &owned.Snapshot, nil
}
func (a *StatsAssembler) AddOwned(p StatsPart) (*OwnedStatsSnapshot, error) { return a.add(p) }
func (a *StatsAssembler) add(p StatsPart) (*OwnedStatsSnapshot, error) {
	if a.closed {
		return nil, ErrProtocol
	}
	invalid := func() (*OwnedStatsSnapshot, error) { a.failed(p.Source); return nil, ErrProtocol }
	if p.Source == (ID{}) || p.Boot == (ID{}) || p.Sequence == 0 || p.Count == 0 || p.Count > 64 || p.Index >= p.Count || len(p.Data) == 0 || len(p.Data) > 1<<20 {
		return invalid()
	}
	s := a.sources[p.Source]
	if s != nil && s.boot != p.Boot {
		return invalid()
	}
	if s != nil && p.Sequence < s.sequence {
		return nil, nil
	}
	if s == nil || p.Sequence > s.sequence {
		if s == nil && (a.maxSources < 1 || len(a.sources) >= a.maxSources) {
			return nil, ErrProtocol
		}
		if s != nil {
			a.Forget(p.Source)
		}
		release, err := reserveStats(a.reserve, uint64(unsafe.Sizeof(statsAssembly{}))+128)
		if err != nil {
			return nil, err
		}
		partsRelease, err := reserveStats(a.reserve, uint64(p.Count)*32)
		if err != nil {
			release()
			return nil, err
		}
		s = &statsAssembly{boot: p.Boot, sequence: p.Sequence, digest: p.Digest, count: p.Count, parts: make([][]byte, p.Count), credits: make([]func(), p.Count), release: release, partsRelease: partsRelease}
		if a.sources == nil {
			a.sources = make(map[ID]*statsAssembly)
		}
		a.sources[p.Source] = s
	}
	if s.digest != p.Digest || s.count != p.Count || s.failed {
		return invalid()
	}
	if s.complete {
		return nil, nil
	}
	if prior := s.parts[p.Index]; prior != nil {
		if !bytes.Equal(prior, p.Data) {
			return invalid()
		}
		return nil, nil
	}
	if a.used > MaxStatsBytes-len(p.Data) {
		return invalid()
	}
	credit, err := reserveStats(a.reserve, uint64(len(p.Data)))
	if err != nil {
		a.failed(p.Source)
		return nil, err
	}
	s.parts[p.Index] = make([]byte, len(p.Data))
	copy(s.parts[p.Index], p.Data)
	s.credits[p.Index] = credit
	s.received++
	s.bytes += len(p.Data)
	a.used += len(p.Data)
	if s.received != len(s.parts) {
		return nil, nil
	}
	releaseJoin, err := reserveStats(a.reserve, uint64(s.bytes))
	if err != nil {
		a.failed(p.Source)
		return nil, err
	}
	joined := make([]byte, s.bytes)
	offset := 0
	for _, part := range s.parts {
		offset += copy(joined[offset:], part)
	}
	a.releaseParts(s)
	defer releaseJoin()
	if sha256.Sum256(joined) != s.digest {
		s.failed = true
		return nil, ErrProtocol
	}
	snapshot, err := DecodeStatsOwned(joined, a.resultReserve)
	if err != nil {
		s.failed = true
		return nil, err
	}
	if snapshot.Snapshot.Node != p.Source || snapshot.Snapshot.BootID != p.Boot || snapshot.Snapshot.Sequence != p.Sequence {
		snapshot.Close()
		s.failed = true
		return nil, ErrProtocol
	}
	s.complete = true
	return snapshot, nil
}
func (a *StatsAssembler) Forget(source ID) {
	if s := a.sources[source]; s != nil {
		a.releaseParts(s)
		s.release()
		delete(a.sources, source)
	}
}
func (a *StatsAssembler) Close() {
	if a != nil && !a.closed {
		a.closed = true
		for source := range a.sources {
			a.Forget(source)
		}
		a.sources = nil
	}
}

// DecodeStatsPush unwraps a STATS_SNAPSHOT payload without trusting its source.
func DecodeStatsPush(body []byte) (ID, StatsPart, error) {
	d := Decoder{B: body}
	sub := d.ID()
	p := StatsPart{Source: d.ID(), Boot: d.ID(), Sequence: d.U64(), Index: d.U32(), Count: d.U32()}
	copy(p.Digest[:], d.Take(32))
	p.Data = d.Blob()
	if d.Done() != nil || sub == (ID{}) {
		return ID{}, StatsPart{}, ErrProtocol
	}
	return sub, p, nil
}
