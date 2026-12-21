// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

func identityTestID(n uint64) volume.ID {
	var id volume.ID
	binary.BigEndian.PutUint64(id[8:], n)
	return id
}
func identityTestView(t *testing.T, users []account, buckets []BucketDescription, patches []client.MapPatch) *systemView {
	t.Helper()
	raw, err := json.Marshal(accountsImage{Schema: 1, Users: users})
	if err != nil {
		t.Fatal(err)
	}
	return &systemView{accounts: raw, descriptions: buckets, patches: patches}
}
func identityTestUnusedID(mask stripelock.Set, start uint64) volume.ID {
	guard := stripelock.Acquire(mask)
	defer guard.Close()
	for n := start; ; n++ {
		id := identityTestID(n)
		if !guard.Covers(stripelock.Identity(id[:]), false) {
			return id
		}
	}
}
func TestSystemIdentityMaskDiffIncludesPlacementAndPreservesUnchanged(t *testing.T) {
	empty := identityTestView(t, nil, nil, nil)
	mirror, err := systemIdentityMask(nil, empty)
	if err != nil {
		t.Fatal(err)
	}
	changed := identityTestUnusedID(mirror, 64)
	stable := identityTestUnusedID(mirror, uint64(stripelock.Identity(changed[:]))+1)
	bucket := identityTestUnusedID(mirror, uint64(stripelock.Identity(stable[:]))+1)
	added := identityTestUnusedID(mirror, uint64(stripelock.Identity(bucket[:]))+1)
	users := []account{{ID: changed.String(), Name: "changed", Role: "USER"}, {ID: stable.String(), Name: "stable", Role: "USER"}}
	desc := BucketDescription{ID: bucket.String(), Name: "bucket"}
	patch := client.MapPatch{Bucket: client.ID(bucket), Generation: 1, Entries: []client.RangeEntry{{OwnerEpoch: 1}}}
	before := identityTestView(t, users, []BucketDescription{desc}, []client.MapPatch{patch})
	nextUsers := append([]account(nil), users...)
	nextUsers[0].Disabled = true
	nextUsers = append(nextUsers, account{ID: added.String(), Name: "new", Role: "USER"})
	afterPatch := patch
	afterPatch.Generation = 2
	afterPatch.Entries = []client.RangeEntry{{OwnerEpoch: 2}}
	after := identityTestView(t, nextUsers, []BucketDescription{desc}, []client.MapPatch{afterPatch})
	mask, err := systemIdentityMask(before, after)
	if err != nil {
		t.Fatal(err)
	}
	guard := stripelock.Acquire(mask)
	for _, id := range []volume.ID{changed, bucket, added} {
		if !guard.Covers(stripelock.Identity(id[:]), true) {
			t.Fatal("changed authority not exclusive", id)
		}
	}
	if guard.Covers(stripelock.Identity(stable[:]), false) {
		t.Fatal("unchanged account serialized")
	}
	for _, key := range []volume.Key{systemKey("accounts"), systemKey("placement-groups"), BucketCatalogKey()} {
		if !guard.Covers(stripelock.Object(key.Bucket, key.Object), true) {
			t.Fatal("mirror missing from initial mask")
		}
	}
	guard.Close()
	// Global map counters alone do not revoke or serialize unchanged buckets.
	unchanged := identityTestView(t, users, []BucketDescription{desc}, []client.MapPatch{patch})
	unchanged.patches[0].Generation = 9
	mask, err = systemIdentityMask(before, unchanged)
	if err != nil {
		t.Fatal(err)
	}
	guard = stripelock.Acquire(mask)
	defer guard.Close()
	if guard.Covers(stripelock.Identity(bucket[:]), false) {
		t.Fatal("global map revision locked unaffected bucket")
	}
}
func TestSystemIdentityMaskTracksRemovedAccountsAndCloneChanges(t *testing.T) {
	oldID, newID := identityTestID(91), identityTestID(92)
	bucket := identityTestID(93)
	before := identityTestView(t, []account{{ID: oldID.String(), Name: "same", Role: "USER"}}, []BucketDescription{{ID: bucket.String()}}, nil)
	after := identityTestView(t, []account{{ID: newID.String(), Name: "same", Role: "USER"}}, []BucketDescription{{ID: bucket.String(), ClonePeers: []BucketClonePeer{{Bucket: newID.String(), Direction: "parent"}}}}, nil)
	mask, err := systemIdentityMask(before, after)
	if err != nil {
		t.Fatal(err)
	}
	guard := stripelock.Acquire(mask)
	defer guard.Close()
	for _, id := range []volume.ID{oldID, newID, bucket} {
		if !guard.Covers(stripelock.Identity(id[:]), true) {
			t.Fatal("account absence/ABA or clone dependency missing", id)
		}
	}
}
func TestSystemIdentityReadMaskDeduplicatesActorsAndAllowsWriteDominance(t *testing.T) {
	key := systemKey("accounts")
	index := stripelock.Object(key.Bucket, key.Object)
	actor := identityTestID(uint64(index))
	mask := systemIdentityReadMask(actor, actor, actor, volume.ID{})
	mask.Add(index, true)
	guard := stripelock.Acquire(mask)
	defer guard.Close()
	if !guard.Covers(index, true) {
		t.Fatal("exclusive mirror collision lost")
	}
	empty := stripelock.Acquire(stripelock.Set{})
	defer empty.Close()
	if empty.TryExtend(systemIdentityReadMask(actor, volume.ID{})) {
		t.Fatal("identity read crossed active writer")
	}
	other := identityTestID(uint64(index) + 1)
	if !empty.TryExtend(systemIdentityReadMask(other, volume.ID{})) {
		t.Fatal("unrelated identity blocked")
	}
}
func TestSystemIdentityGuardedMirrorUnwindsSystemMutexContention(t *testing.T) {
	s := testServer(t)
	key := systemKey("identity-test")
	var mask stripelock.Set
	mask.Add(stripelock.Object(key.Bucket, key.Object), true)
	guard := stripelock.Acquire(mask)
	s.systemMu.Lock()
	called := false
	err := s.metadataWriteAndPublishGuarded(guard, func(*volume.Handle) error { called = true; return nil }, nil)
	s.systemMu.Unlock()
	guard.Close()
	var wait *systemMirrorWait
	if !errors.As(err, &wait) || called {
		t.Fatal("guarded mirror waited under stripes or executed without system admission", err)
	}
	wait.wait()
}
func TestSystemIdentityGuardedMirrorExpandsLateWriteMask(t *testing.T) {
	s := testServer(t)
	store, err := s.metadataStore()
	if err != nil {
		t.Fatal(err)
	}
	key := systemKey("identity-late-write")
	var mask stripelock.Set
	for i := 0; i < stripelock.Count; i++ {
		mask.Add(stripelock.Index(i), false)
	}
	mask.Add(stripelock.Object(key.Bucket, key.Object), true)
	before := store.IOStats()
	attempts, published := 0, 0
	for {
		attempts++
		guard := stripelock.Acquire(mask)
		err = s.metadataWriteAndPublishGuarded(guard, func(h *volume.Handle) error {
			_, err := h.Put(key, []byte("guarded"), volume.Options{Accepted: true})
			return err
		}, func() { published++ })
		guard.Close()
		var required *volume.StripeRequirementsError
		if !errors.As(err, &required) {
			break
		}
		if len(required.Writes) == 0 || attempts > stripelock.Count {
			t.Fatal("late mask made no progress", err)
		}
		for _, index := range required.Writes {
			mask.Add(index, true)
		}
	}
	if err != nil || published != 1 || attempts < 2 {
		t.Fatal("guarded publication did not unwind/promote/publish exactly once", attempts, published, err)
	}
	if store.IOStats().SyncOps != before.SyncOps {
		t.Fatal("guard adapter added implicit sync")
	}
	h, err := store.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	data, _, err := h.Get(key)
	if err != nil || string(data) != "guarded" {
		t.Fatal(string(data), err)
	}
}
func TestSystemIdentityAuthenticationRejectsStaleAuthority(t *testing.T) {
	s := testServer(t)
	p := userPrincipal(t, s)
	user, stamp, err := s.findAccountWithReferenceStamp(p.User.Name)
	if err != nil {
		t.Fatal(err)
	}
	stale := principal{User: user, referenceAuth: stamp}
	id, err := parseID(user.ID)
	if err != nil {
		t.Fatal(err)
	}
	write := stripelock.Lock(stripelock.Identity(id[:]))
	image := cloneAccountsImage(s.accounts.Load().image)
	for i := range image.Users {
		if image.Users[i].ID == user.ID {
			image.Users[i].Disabled = true
		}
	}
	index, err := newAccountsIndex(image)
	if err != nil {
		write.Close()
		t.Fatal(err)
	}
	s.publishAccountIndex(index)
	write.Close()
	read := stripelock.Acquire(systemIdentityReadMask(id, volume.ID{}))
	defer read.Close()
	if _, err = s.revalidateAuthenticationGuarded(stale, read); err == nil {
		t.Fatal("authenticated authority crossed committed revocation")
	}
	empty := stripelock.Acquire(stripelock.Set{})
	defer empty.Close()
	if _, err = s.revalidateAuthenticationGuarded(stale, empty); err == nil {
		t.Fatal("authentication accepted missing identity guard")
	}
}
func TestSystemIdentityConnectionRequiresBucketAndActorGuard(t *testing.T) {
	s := testServer(t)
	b, _ := createProtocolBucket(t, s, "identity-connect")
	p := userPrincipal(t, s)
	actor, _ := parseID(p.User.ID)
	for i := 0; ; i++ {
		bid := b.ID()
		if stripelock.Identity(bid[:]) != stripelock.Identity(actor[:]) {
			break
		}
		b, _ = createProtocolBucket(t, s, fmt.Sprintf("identity-connect-%d", i))
	}
	req := httptest.NewRequest("GET", "http://localhost/api/ws", nil)
	req.Header.Set(client.BucketHeader, b.ID().String())
	req.Header.Set(client.FormatHeader, "fs")
	id, _ := parseID(p.User.ID)
	read := stripelock.Acquire(systemIdentityReadMask(id, volume.ID{}))
	if _, _, err := s.authorizeConnectionGuarded(req, p, true, read); err == nil {
		read.Close()
		t.Fatal("connection accepted uncovered bucket")
	}
	read.Close()
	mask, err := s.connectionIdentityReadMask(req, p)
	if err != nil {
		t.Fatal(err)
	}
	read = stripelock.Acquire(mask)
	defer read.Close()
	if _, _, err = s.authorizeConnectionGuarded(req, p, true, read); err != nil {
		t.Fatal("complete connection identity cut rejected", err)
	}
}

func TestSystemIdentityPlacementGroupDependencyIsSpecific(t *testing.T) {
	empty := identityTestView(t, nil, nil, nil)
	mirror, err := systemIdentityMask(nil, empty)
	if err != nil {
		t.Fatal(err)
	}
	bucket := identityTestUnusedID(mirror, 70)
	desc := BucketDescription{ID: bucket.String(), Policy: BucketPolicy{PlacementGroup: defaultPlacementGroup.String()}}
	before := identityTestView(t, nil, []BucketDescription{desc}, nil)
	group := defaultPlacementGroup.String()
	before.groupImage = &placementGroupImage{effective: map[string]uint64{group: 1}, masks: map[string]map[uint64]PlacementMask{group: {1: {Version: 1}}}}
	after := identityTestView(t, nil, []BucketDescription{desc}, nil)
	after.groupImage = &placementGroupImage{effective: map[string]uint64{group: 2}, masks: map[string]map[uint64]PlacementMask{group: {2: {Version: 2}}}}
	mask, err := systemIdentityMask(before, after)
	if err != nil {
		t.Fatal(err)
	}
	guard := stripelock.Acquire(mask)
	if !guard.Covers(stripelock.Identity(bucket[:]), true) {
		guard.Close()
		t.Fatal("PG-only authority change missing")
	}
	guard.Close()
	after.groupImage = &placementGroupImage{effective: map[string]uint64{group: 1, "other": 3}, masks: map[string]map[uint64]PlacementMask{group: {1: {Version: 1}}, "other": {3: {Version: 3}}}}
	mask, err = systemIdentityMask(before, after)
	if err != nil {
		t.Fatal(err)
	}
	guard = stripelock.Acquire(mask)
	defer guard.Close()
	if guard.Covers(stripelock.Identity(bucket[:]), false) {
		t.Fatal("unrelated PG change serialized unchanged bucket")
	}
}

func TestSystemIdentityLocalAccountPublicationInvalidatesBeforeRelease(t *testing.T) {
	s := testServer(t)
	user, stamp, err := s.findAccountWithReferenceStamp(s.cfg.Auth.BootstrapAdmin.Username)
	if err != nil {
		t.Fatal(err)
	}
	ordinary := &wsSession{principal: principal{User: user}, authorization: &connectionAuthorization{accountID: user.ID}}
	frontend := &wsSession{principal: principal{User: user}, authorization: &connectionAuthorization{accountID: user.ID, frontendPermission: BucketWrite}}
	s.wsMu.Lock()
	s.sockets[ordinary] = struct{}{}
	s.sockets[frontend] = struct{}{}
	s.wsMu.Unlock()
	defer func() { s.wsMu.Lock(); delete(s.sockets, ordinary); delete(s.sockets, frontend); s.wsMu.Unlock() }()
	const token = "local-identity-session"
	s.authMu.Lock()
	s.sessions[token] = session{Username: user.Name, UserID: user.ID, CSRF: "csrf", Expires: time.Now().Add(time.Hour), referenceAuth: stamp}
	s.authMu.Unlock()
	image := cloneAccountsImage(s.accounts.Load().image)
	for i := range image.Users {
		if image.Users[i].ID == user.ID {
			image.Users[i].S3Keys = []s3AccessKey{{ID: "IDENTITYTESTKEY0001", Sealed: "opaque-sealed-fixture"}}
		}
	}
	if err = s.writeBlob("accounts", image); err != nil {
		t.Fatal(err)
	}
	if ordinary.authorization.invalid.Load() {
		t.Fatal("S3 key update revoked unrelated native session")
	}
	if !frontend.authorization.invalid.Load() {
		t.Fatal("S3 grant remained live across key revision")
	}
	s.authMu.Lock()
	_, exists := s.sessions[token]
	s.authMu.Unlock()
	if !exists {
		t.Fatal("S3 key update logged human session out")
	}
	image = cloneAccountsImage(s.accounts.Load().image)
	for i := range image.Users {
		if image.Users[i].ID == user.ID {
			image.Users[i].Disabled = true
		}
	}
	if err = s.writeBlob("accounts", image); err != nil {
		t.Fatal(err)
	}
	id, _ := parseID(user.ID)
	read := stripelock.Acquire(systemIdentityReadMask(id, volume.ID{}))
	defer read.Close()
	if !ordinary.authorization.invalid.Load() {
		t.Fatal("local account publication released cut before socket revocation")
	}
	s.authMu.Lock()
	_, exists = s.sessions[token]
	s.authMu.Unlock()
	if exists {
		t.Fatal("local account publication retained revoked cookie")
	}
}
func TestSystemIdentityMembershipAndFrontendIssuerCut(t *testing.T) {
	before := identityTestView(t, nil, nil, nil)
	mirror, err := systemIdentityMask(nil, before)
	if err != nil {
		t.Fatal(err)
	}
	removed := identityTestUnusedID(mirror, 80)
	stable := identityTestUnusedID(mirror, uint64(stripelock.Identity(removed[:]))+1)
	before.manifest.Membership = client.Membership{Epoch: 1, Members: []client.Member{{ID: client.ID(removed)}, {ID: client.ID(stable)}}}
	after := identityTestView(t, nil, nil, nil)
	after.manifest.Membership = client.Membership{Epoch: 2, Members: []client.Member{{ID: client.ID(stable)}}, Excluded: []client.ID{client.ID(removed)}}
	mask, err := systemIdentityMask(before, after)
	if err != nil {
		t.Fatal(err)
	}
	guard := stripelock.Acquire(mask)
	defer guard.Close()
	if !guard.Covers(stripelock.Identity(removed[:]), true) {
		t.Fatal("removed frontend issuer not fenced")
	}
	if guard.Covers(stripelock.Identity(stable[:]), false) {
		t.Fatal("unchanged member serialized by global epoch")
	}
}

func TestSystemIdentityInventoryWriteOnlyForActualRecoveryCandidate(t *testing.T) {
	node, device := identityTestID(111), identityTestID(112)
	view := identityTestView(t, nil, nil, nil)
	view.manifest.VolumeRecoveries = []volumeRecoveryOrigin{{Complete: true, Target: client.ID(node), Volumes: []client.ID{client.ID(device)}}}
	s := &Server{volumes: map[string]*managedVolume{}, recoveryVolumes: map[volume.ID]*stagedRecoveryVolume{}}
	if s.systemRecoveryNeedsInventory(view, node) {
		t.Fatal("historical missing volume serialized whole node")
	}
	s.recoveryVolumes[device] = &stagedRecoveryVolume{store: &volume.Volume{}}
	if !s.systemRecoveryNeedsInventory(view, node) {
		t.Fatal("pending local recovery lacks inventory fence")
	}
	s.volumes[device.String()] = &managedVolume{}
	if s.systemRecoveryNeedsInventory(view, node) {
		t.Fatal("already active recovery serialized whole node")
	}
}

func TestSystemIdentityRemovedBucketCatchupRevokesRetainedInstance(t *testing.T) {
	s := testServer(t)
	b, _ := createProtocolBucket(t, s, "identity-removed")
	prior := identityTestView(t, nil, []BucketDescription{b.Describe()}, nil)
	next := identityTestView(t, nil, nil, nil)
	id := b.ID()
	ws := &wsSession{principal: userPrincipal(t, s), authorization: &connectionAuthorization{bucket: b, permissions: BucketAllPermissions}}
	s.wsMu.Lock()
	s.sockets[ws] = struct{}{}
	s.wsMu.Unlock()
	defer func() { s.wsMu.Lock(); delete(s.sockets, ws); s.wsMu.Unlock() }()
	missing := stripelock.Acquire(stripelock.Set{})
	err := s.retireRemovedSystemBuckets(prior, next, missing)
	missing.Close()
	if err == nil || b.Describe().DeletionComplete || ws.authorization.invalid.Load() {
		t.Fatal("removed namespace changed without identity writer", err)
	}
	mask, err := systemIdentityMask(prior, next)
	if err != nil {
		t.Fatal(err)
	}
	guard := stripelock.Acquire(mask)
	defer guard.Close()
	if !guard.Covers(stripelock.Identity(id[:]), true) {
		t.Fatal("removed bucket missing writer")
	}
	if err = s.retireRemovedSystemBuckets(prior, next, guard); err != nil {
		t.Fatal(err)
	}
	if !b.Describe().DeletionComplete || b.Describe().State != BucketDeleting || !ws.authorization.invalid.Load() {
		t.Fatal("skipped tombstone retained live namespace capability")
	}
	if s.bucketsByID[id] != nil || b.ID() != id || ws.authorization.bucket != b {
		t.Fatal("retired handle must stay terminal and detached from the live catalog")
	}
}

func TestSystemIdentityNetworkAuthenticationRejectsEqualFieldsABA(t *testing.T) {
	s := testServer(t)
	before := s.accounts.Load()
	user, _, err := s.findAccountWithReferenceStamp(s.cfg.Auth.BootstrapAdmin.Username)
	if err != nil {
		t.Fatal(err)
	}
	id, _ := parseID(user.ID)
	writer := stripelock.Lock(stripelock.Identity(id[:]))
	absent, err := newAccountsIndex(accountsImage{Schema: 1})
	if err != nil {
		writer.Close()
		t.Fatal(err)
	}
	s.publishAccountIndex(absent)
	recreated, err := newAccountsIndex(cloneAccountsImage(before.image))
	if err != nil {
		writer.Close()
		t.Fatal(err)
	}
	s.publishAccountIndex(recreated)
	writer.Close()
	reader := stripelock.Acquire(systemIdentityReadMask(id, volume.ID{}))
	defer reader.Close()
	// A network authenticator looking up only AFTER its RPC can see a valid,
	// identical row. The original preflight stamp must nevertheless reject it.
	fresh, err := s.revalidateAuthenticationGuarded(principal{User: user}, reader)
	if err != nil {
		t.Fatal("same-field fresh row fixture invalid", err)
	}
	if networkAuthenticationUnchanged(before, fresh) {
		t.Fatal("issuer RPC rebound an old grant to recreated account")
	}
	if !networkAuthenticationUnchanged(s.accounts.Load(), fresh) {
		t.Fatal("unchanged account grant rejected")
	}
}
func TestSystemIdentityAdditionalAbsentActorFencesCreation(t *testing.T) {
	actor, bucket, absent := identityTestID(209), identityTestID(210), identityTestID(211)
	reader := stripelock.Acquire(systemIdentityReadMask(actor, bucket, absent))
	writer := stripelock.Acquire(stripelock.Set{})
	defer writer.Close()
	var creation stripelock.Set
	creation.Add(stripelock.Identity(absent[:]), true)
	if !reader.Covers(stripelock.Identity(absent[:]), false) || writer.TryExtend(creation) {
		reader.Close()
		t.Fatal("absent-account proof did not fence creation")
	}
	reader.Close()
	if !writer.TryExtend(creation) {
		t.Fatal("absence guard leaked creation stripe")
	}
}
func TestSystemIdentityFrontendRegistrationRechecksIssuerMembership(t *testing.T) {
	s := testServer(t)
	b, _ := createProtocolBucket(t, s, "identity-issuer")
	p := userPrincipal(t, s)
	p.frontendPermission = BucketWrite
	p.frontendIssuer = client.ID(identityTestID(333))
	req := httptest.NewRequest("GET", "http://localhost/api/ws", nil)
	req.Header.Set(client.BucketHeader, b.ID().String())
	req.Header.Set(client.FormatHeader, internalObjectFormat)
	mask, err := s.connectionIdentityReadMask(req, p)
	if err != nil {
		t.Fatal(err)
	}
	guard := stripelock.Acquire(mask)
	defer guard.Close()
	if !guard.Covers(stripelock.Identity(p.frontendIssuer[:]), false) {
		t.Fatal("frontend issuer absent from read mask")
	}
	if _, _, err = s.authorizeConnectionGuarded(req, p, true, guard); err == nil {
		t.Fatal("removed/nonmember issuer admitted stale frontend grant")
	}
}

type systemIdentityResponseWriter struct {
	*httptest.ResponseRecorder
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (w *systemIdentityResponseWriter) Write(data []byte) (int, error) {
	w.once.Do(func() { close(w.started) })
	<-w.release
	return w.ResponseRecorder.Write(data)
}
func TestSystemIdentitySessionResponseDoesNotHoldAdmission(t *testing.T) {
	s := testServer(t)
	p := userPrincipal(t, s)
	writer := &systemIdentityResponseWriter{ResponseRecorder: httptest.NewRecorder(), started: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	release := func() { once.Do(func() { close(writer.release) }) }
	defer release()
	done := make(chan struct{})
	go func() { s.createSession(writer, p); close(done) }()
	select {
	case <-writer.started:
	case <-time.After(3 * time.Second):
		t.Fatal("session response did not reach blocked network boundary")
	}
	if !s.opMu.TryLock() {
		release()
		<-done
		t.Fatal("session output held administrative planner")
	}
	s.opMu.Unlock()
	id, _ := parseID(p.User.ID)
	probe := stripelock.Acquire(stripelock.Set{})
	var mask stripelock.Set
	mask.Add(stripelock.Identity(id[:]), true)
	if !probe.TryExtend(mask) {
		probe.Close()
		release()
		<-done
		t.Fatal("session output held actor identity")
	}
	probe.Close()
	release()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("session response failed to finish")
	}
	if writer.Code != 200 {
		t.Fatal(writer.Code, writer.Body.String())
	}
}
