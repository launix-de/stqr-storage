// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Metadata persistence does not allocate placement, enforce quotas, or implement
// distributed CONTROL_CHANGE/ALL commits. Those remain integration work.

var (
	ErrBucketNotFound       = errors.New("bucket: not found")
	ErrBucketConflict       = errors.New("bucket: metadata conflict")
	ErrBucketInvalid        = errors.New("bucket: invalid description")
	ErrBucketForbidden      = errors.New("bucket: access denied")
	ErrBucketCatalogMissing = errors.New("bucket: catalog missing; explicit initialization required")
	ErrBucketCatalogCorrupt = errors.New("bucket: corrupt or unsupported catalog")
)

type BucketPermissions uint32

const (
	BucketRead BucketPermissions = 1 << iota
	BucketWrite
	BucketAppend
	BucketDelete
	BucketAllPermissions = BucketRead | BucketWrite | BucketAppend | BucketDelete
)

// effective applies the access model to stored grant bits: WRITE always
// implies READ. APPEND and DELETE stay independent, so append-only (e.g. log
// writers) and delete-only grants keep working. Stored bits are unchanged, so
// existing grants need no migration.
func (p BucketPermissions) effective() BucketPermissions {
	if p&BucketWrite != 0 {
		p |= BucketRead
	}
	return p
}

type BucketState string

const (
	BucketActive   BucketState = "active"
	BucketLocked   BucketState = "locked"
	BucketDeleting BucketState = "deleting"
)

type BucketRedundancy struct {
	Mode     string `json:"mode"` // single | replication | erasure (reserved)
	Replicas uint16 `json:"replicas"`
	ACK      string `json:"ack"` // v1: all
	ECK      uint16 `json:"ec_k,omitempty"`
	ECM      uint16 `json:"ec_m,omitempty"`
}

// BucketReadAcceleration describes optional disposable RAM read copies.
type BucketReadAcceleration struct {
	Enabled     bool   `json:"enabled"`
	MaxCopies   uint16 `json:"max_copies_per_hot_range"`
	BytesBudget uint64 `json:"cache_bytes_budget"`
}
type BucketLimits struct {
	Accounting         string `json:"quota_accounting"` // logical | physical
	MetadataReservePPM uint32 `json:"metadata_reserve_ppm"`
	Guaranteed         uint64 `json:"guaranteed_quota_bytes"`
	Absolute           uint64 `json:"absolute_quota_bytes"`
	Unlimited          bool   `json:"absolute_unlimited"`
}
type BucketPolicy struct {
	ReplicaOverride uint16 `json:"replica_override,omitempty"` // zero inherits the PG minimum

	Version               uint64                 `json:"version"`
	StorageStrategy       string                 `json:"storage_strategy"`      // hdd | ssd | ram; cache reserved
	DeprecatedCompression string                 `json:"compression,omitempty"` // historical raw catalog field
	PlacementMode         string                 `json:"placement_mode"`        // count | everywhere
	Redundancy            BucketRedundancy       `json:"redundancy"`
	ReadAcceleration      BucketReadAcceleration `json:"read_acceleration"`
	Limits                BucketLimits           `json:"limits"`
	PlacementGroup        string                 `json:"placement_group,omitempty"`
	PlacementMaskVersion  uint64                 `json:"placement_mask_version,omitempty"`
}
type BucketClonePeer struct {
	Generation uint64 `json:"generation,omitempty"`
	Bucket     string `json:"bucket"`
	Link       string `json:"link"`
	// Empty retains legacy symmetric COW. Parent is read-through only; child
	// receives preimages before this namespace changes. Schema 3 is required.
	Direction string `json:"direction,omitempty"`
}

type BucketGrant struct {
	UserID      string            `json:"user_id"` // canonical 128-bit hex ID, not a username
	Permissions BucketPermissions `json:"permissions"`
	PackedKey   string            `json:"packed_key,omitempty"`
}

// BucketDescription is the complete versioned self-description persisted as an
// ordinary object in the system bucket. Revision tracks catalog edits; Policy's
// Version tracks policy revisions. DesiredPolicy never silently replaces Policy.
// No credential, local volume pointer, or mutable runtime counter belongs here.
type BucketDescription struct {
	Schema             uint16        `json:"schema"`
	ID                 string        `json:"id"`
	Name               string        `json:"name"`
	Format             string        `json:"format,omitempty"`
	Encrypted          bool          `json:"encrypted,omitempty"`
	ConfidentialDelete bool          `json:"confidential_delete,omitempty"`
	PrefixOwnerID      string        `json:"prefix_owner_id,omitempty"`
	State              BucketState   `json:"state"`
	Revision           uint64        `json:"revision"`
	Policy             BucketPolicy  `json:"policy"`
	DesiredPolicy      *BucketPolicy `json:"desired_policy,omitempty"`
	// Grants is the bucket-local user sub-array. It stores stable account IDs
	// and per-user permissions; account/password records stay in the user list.
	Grants []BucketGrant `json:"grants"`
	// ReferenceLineageComplete is server-issued creation provenance. It is set
	// only for a fresh namespace under the clone receipt contract, retained in
	// tombstones, and never inferred for preexisting/legacy descriptions.
	ReferenceLineageComplete bool              `json:"reference_lineage_complete,omitempty"`
	Receipts                 []BucketReceipt   `json:"receipts,omitempty"`
	DeletionComplete         bool              `json:"deletion_complete,omitempty"`
	COWGeneration            uint64            `json:"cow_generation,omitempty"`
	ClonePeers               []BucketClonePeer `json:"clone_peers,omitempty"`
	CloneDetach              bool              `json:"clone_detach,omitempty"`
	// LocalVolumes is the committed single-node placement until range maps own it.
	LocalVolumes []string `json:"local_volumes,omitempty"`
}

// Bucket is the server's stable RAM instance for one namespace. Catalog writes
// atomically publish a new description into this instance; Describe returns a
// detached snapshot. Object methods enforce this bucket's current permissions,
// policy and placement. Standalone catalog snapshots have no attached server.
type Bucket struct {
	io          bucketIO
	mu          sync.RWMutex
	usage       bucketUsage
	description BucketDescription
	grants      map[string]BucketPermissions
	server      *Server
}

func (b *Bucket) ID() volume.ID {
	b.mu.RLock()
	defer b.mu.RUnlock()
	id, _ := bucketID(b.description.ID)
	return id
}
func (b *Bucket) Describe() BucketDescription {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return cloneBucketDescription(effectiveSystemFormat(b.description))
}

// Internal snapshots reference immutable slices: publication replaces the
// complete description. Data operations never copy/scan account grant arrays.
func (b *Bucket) storageDescription() BucketDescription {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return effectiveSystemFormat(b.description)
}
func cloneBucketDescription(d BucketDescription) BucketDescription {
	d.Grants = append([]BucketGrant(nil), d.Grants...)
	d.ClonePeers = append([]BucketClonePeer(nil), d.ClonePeers...)
	d.Receipts = append([]BucketReceipt(nil), d.Receipts...)
	d.LocalVolumes = append([]string(nil), d.LocalVolumes...)
	if d.DesiredPolicy != nil {
		p := *d.DesiredPolicy
		d.DesiredPolicy = &p
	}
	return d
}
func DefaultBucketPolicy() BucketPolicy {
	overhead, _ := volume.EstimatePutOverheadPPM(1 << 20)
	return BucketPolicy{Version: 1, PlacementGroup: defaultPlacementGroup.String(), PlacementMaskVersion: 1, StorageStrategy: "hdd", PlacementMode: "count", Redundancy: BucketRedundancy{Mode: "single", Replicas: 1, ACK: "all"}, Limits: BucketLimits{Accounting: "logical", MetadataReservePPM: overhead, Unlimited: true}}
}
func NewBucket(id volume.ID, name string) (*Bucket, error) {
	d := BucketDescription{Schema: 1, ID: id.String(), Name: name, State: BucketActive, Revision: 1, Policy: DefaultBucketPolicy()}
	if id == systemBucket {
		d.Schema, d.Format = 2, systemAdminFormat
		d.Policy.PlacementMode = "everywhere"
		d.Policy.Redundancy = BucketRedundancy{Mode: "replication", ACK: "all"}
		d.Policy.PlacementGroup = systemPlacementGroup.String()
		d.Policy.PlacementMaskVersion = 0
	}
	d, err := normalizeBucketDescription(d)
	if err != nil {
		return nil, err
	}
	return bucketSnapshot(d), nil
}
func bucketID(s string) (volume.ID, error) {
	var id volume.ID
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != 16 || s != strings.ToLower(s) {
		return id, ErrBucketInvalid
	}
	copy(id[:], b)
	if id == (volume.ID{}) {
		return id, ErrBucketInvalid
	}
	return id, nil
}
func validPackedBucketKey(raw string) bool {
	if len(raw) != 2*(1+32+12+32+16) || raw != strings.ToLower(raw) || !strings.HasPrefix(raw, "01") {
		return false
	}
	_, err := hex.DecodeString(raw)
	return err == nil
}
func bucketEnum(value string, values ...string) (uint8, bool) {
	for i, s := range values {
		if s == value {
			return uint8(i), true
		}
	}
	return 0, false
}
func validateBucketPolicy(p BucketPolicy) error {
	if _, ok := bucketEnum(p.DeprecatedCompression, "", "raw"); !ok {
		return ErrBucketInvalid
	}
	if p.ReplicaOverride != 0 && (p.PlacementMode != "count" || p.Redundancy.Replicas < p.ReplicaOverride) {
		return ErrBucketInvalid
	}

	if p.PlacementGroup == "" && p.PlacementMaskVersion != 0 {
		return ErrBucketInvalid
	}
	if p.Version == 0 {
		return ErrBucketInvalid
	}
	if p.PlacementGroup != "" {
		if _, err := bucketID(p.PlacementGroup); err != nil {
			return ErrBucketInvalid
		}
	}
	if _, ok := bucketEnum(p.StorageStrategy, "hdd", "ssd", "ram"); !ok {
		return ErrBucketInvalid
	}
	if _, ok := bucketEnum(p.PlacementMode, "count", "everywhere"); !ok {
		return ErrBucketInvalid
	}
	if p.Redundancy.ACK != "all" || p.Redundancy.ECK != 0 || p.Redundancy.ECM != 0 {
		return ErrBucketInvalid
	}
	switch p.Redundancy.Mode {
	case "single":
		if p.Redundancy.Replicas != 1 || p.PlacementMode != "count" {
			return ErrBucketInvalid
		}
	case "replication":
		if p.PlacementMode == "count" && p.Redundancy.Replicas < 1 {
			return ErrBucketInvalid
		}
		if p.PlacementMode == "everywhere" && p.Redundancy.Replicas != 0 {
			return ErrBucketInvalid
		}
	default:
		return ErrBucketInvalid
	}
	if _, ok := bucketEnum(p.Limits.Accounting, "logical", "physical"); !ok {
		return ErrBucketInvalid
	}
	if !p.Limits.Unlimited && p.Limits.Guaranteed > p.Limits.Absolute {
		return ErrBucketInvalid
	}
	if p.ReadAcceleration.Enabled && (p.ReadAcceleration.MaxCopies == 0 || p.ReadAcceleration.BytesBudget == 0) {
		return ErrBucketInvalid
	}
	return nil
}
func normalizeBucketDescription(d BucketDescription) (BucketDescription, error) {
	d = cloneBucketDescription(d)
	id, err := bucketID(d.ID)
	if err != nil || (d.Schema != 1 && d.Schema != 2 && d.Schema != 3 && d.Schema != 4 && d.Schema != 5) || d.Revision == 0 || len(d.Name) == 0 || len(d.Name) > 255 || !utf8.ValidString(d.Name) || strings.ContainsRune(d.Name, 0) {
		return d, ErrBucketInvalid
	}
	if d.ConfidentialDelete && (d.Schema < 5 || d.State != BucketDeleting) {
		return d, ErrBucketInvalid
	}
	if d.PrefixOwnerID != "" {
		if _, e := bucketID(d.PrefixOwnerID); e != nil {
			return d, ErrBucketInvalid
		}
	}
	if !validBucketFormat(d.Format, true) || d.Format != "" && d.Schema < 2 || d.Schema == 2 && d.Format == "" {
		return d, ErrBucketInvalid
	}
	if d.Format == systemAdminFormat && id != systemBucket || id == systemBucket && d.Format != "" && d.Format != systemAdminFormat {
		return d, ErrBucketInvalid
	}
	if d.Encrypted && (d.Schema < 4 || id == systemBucket) {
		return d, ErrBucketInvalid
	}
	if _, ok := bucketEnum(string(d.State), "active", "locked", "deleting"); !ok {
		return d, ErrBucketInvalid
	}
	if err = validateBucketPolicy(d.Policy); err != nil {
		return d, err
	}
	if d.Policy.PlacementGroup != "" {
		group, _ := bucketID(d.Policy.PlacementGroup)
		d.Policy.PlacementGroup = group.String()
	}
	if d.DeletionComplete && (d.State != BucketDeleting || id == systemBucket) {
		return d, ErrBucketInvalid
	}
	sort.Slice(d.ClonePeers, func(i, j int) bool { return d.ClonePeers[i].Bucket < d.ClonePeers[j].Bucket })
	if len(d.ClonePeers) > 4096 || id == systemBucket && len(d.ClonePeers) > 0 {
		return d, ErrBucketInvalid
	}
	parents := 0
	for i, peer := range d.ClonePeers {
		if peer.Generation > d.COWGeneration || peer.Generation != 0 && peer.Direction == "" {
			return d, ErrBucketInvalid
		}
		if peer.Direction == "parent" {
			parents++
			if parents > 1 {
				return d, ErrBucketInvalid
			}
		}
		p, e := bucketID(peer.Bucket)
		_, linkErr := bucketID(peer.Link)
		if peer.Direction != "" && (d.Schema < 3 || peer.Direction != "parent" && peer.Direction != "child") {
			return d, ErrBucketInvalid
		}
		if e != nil || linkErr != nil || p == id || p == systemBucket || i > 0 && d.ClonePeers[i-1].Bucket == peer.Bucket {
			return d, ErrBucketInvalid
		}
	}
	for _, v := range d.LocalVolumes {
		if _, e := bucketID(v); e != nil {
			return d, ErrBucketInvalid
		}
	}
	for _, r := range d.Receipts {
		if _, e := bucketID(r.ID); e != nil {
			return d, ErrBucketInvalid
		}
		if len(r.Digest) != 64 || r.Actor == "" {
			return d, ErrBucketInvalid
		}
	}
	if d.DesiredPolicy != nil {
		if err = validateBucketPolicy(*d.DesiredPolicy); err != nil || d.DesiredPolicy.Version <= d.Policy.Version {
			return d, ErrBucketInvalid
		}
		if d.DesiredPolicy.PlacementGroup != "" {
			group, _ := bucketID(d.DesiredPolicy.PlacementGroup)
			d.DesiredPolicy.PlacementGroup = group.String()
		}
	}
	sort.Slice(d.Grants, func(i, j int) bool { return d.Grants[i].UserID < d.Grants[j].UserID })
	for i, g := range d.Grants {
		if _, err = bucketID(g.UserID); err != nil || g.Permissions == 0 || g.Permissions & ^BucketAllPermissions != 0 || (i > 0 && d.Grants[i-1].UserID == g.UserID) || d.Encrypted && (!validPackedBucketKey(g.PackedKey) || g.Permissions&BucketAppend != 0 && g.Permissions&BucketRead == 0) || !d.Encrypted && g.PackedKey != "" {
			return d, ErrBucketInvalid
		}
	}
	if id == systemBucket {
		validSystem := func(p BucketPolicy) bool {
			return p.StorageStrategy == "hdd" && p.PlacementMode == "everywhere" && p.Redundancy.Mode == "replication" && !p.ReadAcceleration.Enabled && p.Limits.Unlimited && p.Limits.Guaranteed == 0 && (p.PlacementGroup == "" || p.PlacementGroup == systemPlacementGroup.String())
		}
		if d.Name != "system" || d.State != BucketActive || len(d.Grants) != 0 || !validSystem(d.Policy) || (d.DesiredPolicy != nil && !validSystem(*d.DesiredPolicy)) {
			return d, ErrBucketInvalid
		}
	} else if d.Name == "system" {
		return d, ErrBucketInvalid
	}
	return d, nil
}

// BucketInfo is the BUCKET_INFO result: a public policy and the caller's rights,
// never the ACL list. MarshalBinary encodes Policy + permissions:u32 from §13.5,
// without response envelope/status. The dispatcher looks up the name, obtains
// Info for its authenticated principal, and wraps these result bytes.
type BucketInfo struct {
	description      BucketDescription
	Permissions      BucketPermissions
	PackedKey        string
	PublicCredential string
}

func (b *Bucket) Info(user volume.ID, admin bool) (BucketInfo, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	description := b.description
	if description.DeletionComplete {
		return BucketInfo{}, ErrBucketNotFound
	}
	permissions := BucketAllPermissions
	if !admin {
		if description.ID == systemBucket.String() {
			return BucketInfo{}, ErrBucketForbidden
		}
		permissions = b.grants[user.String()]
		if permissions == 0 {
			return BucketInfo{}, ErrBucketForbidden
		}
	}
	if description.State != BucketActive {
		permissions &= BucketRead
	}
	return BucketInfo{description: description, Permissions: permissions}, nil
}

// Called while holding b.mu (or before publication). The description and ACL
// index are replaced together, so readers never combine different revisions.
func (b *Bucket) setDescription(d BucketDescription) {
	changed := b.description.ID != d.ID || (b.description.State == BucketDeleting) != (d.State == BucketDeleting) || b.description.DeletionComplete != d.DeletionComplete || !slices.Equal(b.description.ClonePeers, d.ClonePeers)
	b.description = cloneBucketDescription(d)
	b.grants = make(map[string]BucketPermissions, len(d.Grants))
	for _, grant := range d.Grants {
		b.grants[grant.UserID] = grant.Permissions.effective()
	}
	if changed && b.server != nil {
		b.server.cowTopologyCache.revision.Add(1)
	}
}

func bucketSnapshot(d BucketDescription) *Bucket {
	b := &Bucket{}
	b.setDescription(d)
	return b
}

func (i BucketInfo) Describe() BucketDescription {
	d := cloneBucketDescription(i.description)
	d.Grants = nil
	d.DesiredPolicy = nil
	d.Receipts = nil
	return d
}
func (i BucketInfo) MarshalBinary() ([]byte, error) {
	d, err := normalizeBucketDescription(i.description)
	if err != nil || i.Permissions & ^BucketAllPermissions != 0 {
		return nil, ErrBucketInvalid
	}
	id, _ := bucketID(d.ID)
	p := d.Policy
	e := client.Encoder{}
	e.ID(client.ID(id))
	e.U64(p.Version)
	e.Text(d.Name)
	state, _ := bucketEnum(string(d.State), "active", "locked", "deleting")
	e.U8(state)
	strategy, _ := bucketEnum(p.StorageStrategy, "hdd", "ssd", "ram")
	e.U8(strategy)
	placement, _ := bucketEnum(p.PlacementMode, "count", "everywhere")
	e.U8(placement)
	redundancy, _ := bucketEnum(p.Redundancy.Mode, "single", "replication")
	e.U8(redundancy)
	e.U16(p.Redundancy.Replicas)
	e.U16(p.Redundancy.ECK)
	e.U16(p.Redundancy.ECM)
	e.Bool(p.ReadAcceleration.Enabled)
	e.U16(p.ReadAcceleration.MaxCopies)
	e.U64(p.ReadAcceleration.BytesBudget)
	accounting, _ := bucketEnum(p.Limits.Accounting, "logical", "physical")
	e.U8(accounting)
	e.U64(p.Limits.Guaranteed)
	e.Bool(p.Limits.Unlimited)
	e.U64(p.Limits.Absolute)
	e.U32(p.Limits.MetadataReservePPM)
	e.U32(uint32(i.Permissions))
	e.Bool(d.Encrypted)
	e.Text(i.PackedKey)
	e.Text(i.PublicCredential)
	return e.B, nil
}

// BucketCatalog stores immutable, content-addressed configuration objects in the
// admin volume's system bucket. The fixed list object contains ONLY sorted raw
// 32-byte SHA-256 object hashes; its versioned key defines this list's format.
// An update first syncs the complete config, then CAS-publishes a replacement
// list. A crash leaves either the old catalog or the complete new one; orphaned
// unpublished configs are retained. Multiple catalog handles use the list CAS,
// never an in-memory lock as a substitute for a durable commit.
// Metadata objects currently use the volume's bounded convenience reads and
// must fit MaxBufferedRead. Payload object sizes are unrelated to this budget.
type BucketCatalog struct {
	admin     *volume.Volume
	onSave    func(BucketDescription)
	onRemove  func(BucketDescription)
	upgrading bool // startup-only enrichment of unchanged legacy storage contracts
}

func BucketCatalogKey() volume.Key {
	return volume.Key{Bucket: systemBucket, Object: volume.ObjectID(sha256.Sum256([]byte("STQR bucket catalog v1")))}
}
func NewBucketCatalog(admin *volume.Volume) (*BucketCatalog, error) {
	if admin == nil {
		return nil, ErrBucketInvalid
	}
	class := admin.Identity().Class
	if class != volume.HDD && class != volume.SSD {
		return nil, ErrBucketInvalid
	}
	return &BucketCatalog{admin: admin}, nil
}

// Initialize is an explicit bootstrap, never called implicitly by List/Lookup.
// The caller must authorize creation of a new catalog (including upgrade from a
// pre-catalog admin volume). A missing established catalog is a recovery error,
// not permission to call Initialize and discard the former bucket list.
func (c *BucketCatalog) Initialize() error {
	b, err := NewBucket(systemBucket, "system")
	if err != nil {
		return err
	}
	return c.initializeDescription(b.description)
}
func (c *BucketCatalog) initializeDescription(d BucketDescription) error {
	d, err := normalizeBucketDescription(d)
	if err != nil {
		return err
	}
	hash, err := c.persistDescription(d)
	if err != nil {
		return err
	}
	return c.write(func(h *volume.Handle) error {
		_, err := h.CAS(BucketCatalogKey(), 0, nil, hash[:], volume.Options{WholeObject: true, CreateOnly: true})
		if errors.Is(err, volume.ErrPrecondition) {
			return ErrBucketConflict
		}
		return err
	})
}
func strictBucketJSON(data []byte) (BucketDescription, error) {
	var d BucketDescription
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&d); err != nil {
		return d, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return d, ErrBucketCatalogCorrupt
	}
	normalized, err := normalizeBucketDescription(d)
	if err != nil {
		return d, err
	}
	canonical, err := json.Marshal(normalized)
	if err != nil || !bytes.Equal(canonical, data) {
		return d, ErrBucketCatalogCorrupt
	}
	return normalized, nil
}
func (c *BucketCatalog) load() ([]volume.ObjectID, []BucketDescription, []byte, error) {
	h, err := c.admin.Open(false)
	if err != nil {
		return nil, nil, nil, err
	}
	defer h.Close()
	data, _, err := h.Get(BucketCatalogKey())
	if errors.Is(err, volume.ErrNotFound) {
		return nil, nil, nil, ErrBucketCatalogMissing
	}
	if err != nil {
		return nil, nil, nil, err
	}
	if len(data) == 0 || len(data)%32 != 0 {
		return nil, nil, nil, ErrBucketCatalogCorrupt
	}
	hashes := make([]volume.ObjectID, len(data)/32)
	descriptions := make([]BucketDescription, 0, len(hashes))
	ids := map[string]bool{}
	names := map[string]bool{}
	hasSystem := false
	for i := range hashes {
		copy(hashes[i][:], data[i*32:(i+1)*32])
		if i > 0 && bytes.Compare(hashes[i-1][:], hashes[i][:]) >= 0 {
			return nil, nil, nil, ErrBucketCatalogCorrupt
		}
		var d BucketDescription
		err := withMetadataBytes(h, volume.Key{Bucket: systemBucket, Object: hashes[i]}, func(payload []byte) error {
			if sha256.Sum256(payload) != [32]byte(hashes[i]) {
				return ErrBucketCatalogCorrupt
			}
			var e error
			d, e = strictBucketJSON(payload)
			return e
		})
		if err != nil {
			return nil, nil, nil, fmt.Errorf("%w: description %x: %w", ErrBucketCatalogCorrupt, hashes[i], err)
		}
		if ids[d.ID] || (!d.DeletionComplete && names[d.Name]) {
			return nil, nil, nil, ErrBucketCatalogCorrupt
		}
		ids[d.ID] = true
		if !d.DeletionComplete {
			names[d.Name] = true
		}
		descriptions = append(descriptions, d)
		hasSystem = hasSystem || d.ID == systemBucket.String()
	}
	if !hasSystem {
		return nil, nil, nil, ErrBucketCatalogCorrupt
	}
	return hashes, descriptions, data, nil
}
func (c *BucketCatalog) List() ([]*Bucket, error) {
	_, descriptions, _, err := c.load()
	if err != nil {
		return nil, err
	}
	out := make([]*Bucket, 0, len(descriptions))
	for _, d := range descriptions {
		out = append(out, bucketSnapshot(d))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].description.Name < out[j].description.Name })
	return out, nil
}
func (c *BucketCatalog) Lookup(id volume.ID) (*Bucket, error) {
	list, err := c.List()
	if err != nil {
		return nil, err
	}
	for _, b := range list {
		if b.ID() == id {
			return b, nil
		}
	}
	return nil, ErrBucketNotFound
}
func (c *BucketCatalog) LookupName(name string) (*Bucket, error) {
	list, err := c.List()
	if err != nil {
		return nil, err
	}
	for _, b := range list {
		if b.description.Name == name {
			return b, nil
		}
	}
	return nil, ErrBucketNotFound
}

// Save creates (expectedRevision=0) or replaces a description. It never removes
// a catalog entry: deletion is first described by State=deleting. Payload cleanup
// and physical reservations are intentionally outside this metadata library.
func (c *BucketCatalog) Save(d BucketDescription, expectedRevision uint64) (*Bucket, error) {
	if expectedRevision == math.MaxUint64 {
		return nil, ErrBucketInvalid
	}
	d.Schema = bucketDescriptionSchema(d)
	d.Revision = expectedRevision + 1
	d, err := normalizeBucketDescription(d)
	if err != nil {
		return nil, err
	}
	for attempt := 0; attempt < 64; attempt++ {
		hashes, descriptions, before, err := c.load()
		if err != nil {
			return nil, err
		}
		index := -1
		var previous *BucketDescription
		candidate := cloneBucketDescription(d)
		for i, current := range descriptions {
			if current.ID == d.ID {
				copy := cloneBucketDescription(current)
				previous = &copy
				index = i
				// Cleanup relies on a committed deletion being irreversible even
				// when physical I/O runs outside node admission.
				if current.State == BucketDeleting && (candidate.State != BucketDeleting || candidate.Name != current.Name || current.DeletionComplete && !candidate.DeletionComplete) {
					return nil, ErrBucketConflict
				}
				if current.State != BucketDeleting && candidate.State == BucketDeleting {
					candidate.Name = unusedDeletedBucketName(current.Name, descriptions)
				}
				if err := validateBucketLineageEdit(current, candidate); err != nil {
					return nil, err
				}
				if current.Format != "" && current.Format != d.Format {
					return nil, ErrBucketInvalid
				}
				if current.Encrypted != candidate.Encrypted || current.Encrypted && len(current.Grants) > 0 && len(candidate.Grants) == 0 && candidate.State != BucketDeleting {
					return nil, ErrBucketInvalid
				}
				if current.Revision != expectedRevision {
					return nil, ErrBucketConflict
				}
				if !c.upgrading && (d.Policy.Version < current.Policy.Version || (d.Policy != current.Policy && d.Policy.Version == current.Policy.Version)) {
					return nil, ErrBucketInvalid
				}
			}
		}
		for _, current := range descriptions {
			if current.ID != candidate.ID && current.Name == candidate.Name && !current.DeletionComplete && !candidate.DeletionComplete {
				return nil, ErrBucketConflict
			}
		}
		if (index < 0 && expectedRevision != 0) || (index >= 0 && expectedRevision == 0) {
			return nil, ErrBucketConflict
		}
		hash, err := c.persistDescription(candidate)
		if err != nil {
			return nil, err
		}
		if index < 0 {
			hashes = append(hashes, hash)
		} else {
			hashes[index] = hash
		}
		sort.Slice(hashes, func(i, j int) bool { return bytes.Compare(hashes[i][:], hashes[j][:]) < 0 })
		var list []byte
		for _, id := range hashes {
			list = append(list, id[:]...)
		}
		if len(list) > volume.MaxBufferedRead {
			return nil, volume.ErrRange
		}
		err = c.publishCandidate(candidate, previous, descriptions, before, list)
		if errors.Is(err, volume.ErrPrecondition) {
			continue
		}
		if err != nil {
			return nil, err
		}

		return bucketSnapshot(candidate), nil
	}
	return nil, ErrBucketConflict
}

// Choose from the committed original name on every catalog CAS attempt. Keep
// completed deletions reserved too, so later cleanup never aliases their names.
func unusedDeletedBucketName(original string, descriptions []BucketDescription) string {
	occupied := make(map[string]bool, len(descriptions))
	for _, d := range descriptions {
		occupied[d.Name] = true
	}
	for n := uint64(0); ; n++ {
		suffix := fmt.Sprintf("-deleted%02d", n)
		prefix := original
		for len(prefix)+len(suffix) > 255 {
			_, size := utf8.DecodeLastRuneInString(prefix)
			prefix = prefix[:len(prefix)-size]
		}
		name := prefix + suffix
		if !occupied[name] {
			return name
		}
	}
}

func (c *BucketCatalog) persistDescription(d BucketDescription) (volume.ObjectID, error) {
	data, err := json.Marshal(d)
	if err != nil {
		return volume.ObjectID{}, err
	}
	if len(data) > volume.MaxBufferedRead {
		return volume.ObjectID{}, volume.ErrRange
	}
	hash := volume.ObjectID(sha256.Sum256(data))
	key := volume.Key{Bucket: systemBucket, Object: hash}
	err = c.write(func(h *volume.Handle) error {
		err := checkMetadataBytes(h, key, data, ErrBucketCatalogCorrupt)
		if !errors.Is(err, volume.ErrNotFound) {
			return err
		}
		_, err = h.CAS(key, 0, nil, data, volume.Options{WholeObject: true, CreateOnly: true})
		var publication *volume.PublicationError
		if errors.Is(err, volume.ErrPrecondition) && !errors.Is(err, volume.ErrRecovery) && !errors.As(err, &publication) {
			// Handles are idle capabilities, not locks spanning Get+CAS.
			// Concurrent catalog writers can prepare the identical immutable
			// description. A definite CreateOnly loser is idempotent only
			// after verifying the complete existing content; never mask an
			// ambiguous/durability failure or accept a hash/content mismatch.
			return checkMetadataBytes(h, key, data, ErrBucketCatalogCorrupt)
		}
		return err
	})
	return hash, err
}

// write releases every handle before growing a full regular admin file. It does
// not resize raw devices, clear a recovery fence, or update server config; later
// integration can publish the new capacity through its normal management path.
func (c *BucketCatalog) write(fn func(*volume.Handle) error) error {
	for {
		h, err := c.admin.Open(true)
		if err != nil {
			return err
		}
		err = fn(h)
		h.Close()
		if !errors.Is(err, volume.ErrFull) || errors.Is(err, volume.ErrRecovery) {
			return err
		}
		size := c.admin.Size()
		if size > math.MaxInt64/2 {
			return volume.ErrFull
		}
		if growErr := c.admin.Grow(int64(size * 2)); growErr != nil {
			return errors.Join(err, growErr)
		}
	}
}

// Direction must never be silently dropped by a later rename/ACL/format edit.
// Readers predating directed COW reject schema 3 before interpreting its edges.
func bucketDescriptionSchema(d BucketDescription) uint16 {
	if d.ConfidentialDelete {
		return 5
	}
	if d.Encrypted {
		return 4
	}
	for _, edge := range d.ClonePeers {
		if edge.Direction != "" {
			return 3
		}
	}
	if d.Format != "" {
		return 2
	}
	return 1
}
