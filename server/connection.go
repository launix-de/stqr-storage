// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

// connectionAuthorization is established once, before WebSocket upgrade.
// Roles, bucket pointer and permissions are immutable; administrative changes
// revoke the capability instead of making data requests reread account/ACL data.
type connectionAuthorization struct {
	openedFormats              sync.Map    // bucket ID -> immutable format, for administrative object clients
	objectReferences           atomic.Bool // client participates in cooperative reference/intent lifetime
	lease                      atomic.Pointer[bucketLease]
	leaseOwner                 atomic.Bool
	admin, clusterPeer         bool
	objectLease, leaseReadOnly atomic.Bool
	offlineCopy                bool // private offline clear/clone owner; never accepted from wire
	accountID                  string
	accountRevision            [32]byte
	accountLeaseRevision       [32]byte
	bucket                     *Bucket
	bucketID                   volume.ID
	permissions                BucketPermissions
	frontendPermission         BucketPermissions // private node frontend retains the original HTTP grant
	frontendIssuer             client.ID
	invalid                    atomic.Bool
	peerProfile                protocolProfile // immutable authenticated upgrade offer; trusted after NODE_HELLO
	peerVerified               atomic.Bool
	userQuotaOperational       atomic.Bool
	peerBoot                   client.ID // fixed by NODE_HELLO before peerVerified publication
	expires                    time.Time
}

func (p principal) isAdmin() bool {
	if p.connection != nil {
		return p.connection.admin && !p.connection.invalid.Load()
	}
	return p.User.Role == "ADMIN" && !p.User.Disabled
}
func (p principal) isPeer() bool {
	if p.connection != nil {
		return p.connection.clusterPeer && !p.connection.invalid.Load()
	}
	return p.ClusterPeer
}

// requireAdmin is used by mutation handlers while holding opMu. HTTP requests
// still revalidate their principal; socket requests use the cached capability.
func (s *Server) requireAdmin(p principal) error {
	if p.connection != nil {
		if p.isAdmin() {
			return nil
		}
		return ErrBucketForbidden
	}
	current, err := s.findAccount(p.User.Name)
	if err != nil || current.ID != p.User.ID || current.Role != "ADMIN" || !constantEqual(current.PasswordHash, p.User.PasswordHash) {
		return ErrBucketForbidden
	}
	return nil
}

// Called with opMu held through registration: a grant/account change cannot
// slip between validation and insertion into the live socket registry.
// connectionIdentityReadMask resolves only a provisional namespace. Guarded
// authorization resolves it again; a name ABA cannot change the covered ID.
func (s *Server) connectionIdentityReadMask(r *http.Request, p principal) (stripelock.Set, error) {
	var actor, bucket volume.ID
	var err error
	if !p.ClusterPeer {
		actor, err = parseID(p.User.ID)
		if err != nil {
			return stripelock.Set{}, ErrBucketForbidden
		}
	}
	if raw := r.Header.Get(client.BucketHeader); raw != "" {
		bucket, err = s.connectionBucketID(raw)
		if err != nil {
			return stripelock.Set{}, err
		}
	}
	return systemIdentityReadMask(actor, bucket, volume.ID(p.frontendIssuer)), nil
}

// Compatibility wrapper protects the authorization cut only. The transport's
// final revalidation and wsMu insertion MUST retain the same explicit guard.
func (s *Server) authorizeConnection(r *http.Request, p principal, allowUnboundFormat bool) (*connectionAuthorization, principal, error) {
	mask, err := s.connectionIdentityReadMask(r, p)
	if err != nil {
		return nil, p, err
	}
	guard := stripelock.Acquire(mask)
	defer guard.Close()
	return s.authorizeConnectionGuarded(r, p, allowUnboundFormat, guard)
}
func (s *Server) authorizeConnectionGuarded(r *http.Request, p principal, allowUnboundFormat bool, guard *stripelock.Guard) (*connectionAuthorization, principal, error) {
	if guard == nil {
		return nil, p, volume.ErrPrecondition
	}
	if p.frontendIssuer != (client.ID{}) {
		if !guard.Covers(stripelock.Identity(p.frontendIssuer[:]), false) {
			return nil, p, volume.ErrPrecondition
		}
		if p.frontendPermission != 0 {
			view := s.currentSystem.Load()
			if view == nil || !hasControlNode(membershipIDs(view.manifest.Membership), p.frontendIssuer) {
				return nil, p, ErrBucketForbidden
			}
		}
	}
	if !p.ClusterPeer {
		var err error
		p, err = s.revalidateAuthenticationGuarded(p, guard)
		if err != nil {
			return nil, p, err
		}
	}
	auth := &connectionAuthorization{}
	if p.ClusterPeer {
		if !p.isPeer() {
			return nil, p, ErrBucketForbidden
		}
		auth.clusterPeer = true
	} else {
		current, err := s.findAccount(p.User.Name)
		if err != nil || current.ID != p.User.ID || !constantEqual(current.PasswordHash, p.User.PasswordHash) {
			return nil, p, ErrBucketForbidden
		}
		if current.Role != "ADMIN" && current.Role != "USER" {
			return nil, p, ErrBucketForbidden
		}
		if p.frontendPermission != 0 && frontendAccountRevision(current) != frontendAccountRevision(p.User) {
			return nil, p, ErrBucketForbidden
		}
		p.User = current
		auth.accountID = current.ID
		auth.accountRevision = frontendAccountRevision(current)
		auth.accountLeaseRevision = objectLeaseAuthority(current)
		auth.admin = current.Role == "ADMIN"
	}
	if p.Cookie {
		s.authMu.Lock()
		session, ok := s.sessions[p.SessionToken]
		s.authMu.Unlock()
		if !ok || session.UserID != p.User.ID || !time.Now().Before(session.Expires) {
			return nil, p, ErrBucketForbidden
		}
		auth.expires = session.Expires
	}
	if raw := r.Header.Get(client.BucketHeader); raw != "" {
		id, err := s.connectionBucketID(raw)
		if err != nil {
			return nil, p, err
		}
		if !guard.Covers(stripelock.Identity(id[:]), false) {
			return nil, p, fail(503, "bucket identity changed during connection admission; retry")
		}
		if auth.clusterPeer || id == systemBucket {
			return nil, p, ErrBucketForbidden
		}
		b, err := s.Bucket(id)
		if err != nil {
			return nil, p, err
		}
		if p.frontendPermission == 0 || r.Header.Get(client.FormatHeader) != internalObjectFormat || b.Describe().Format != "" {
			format, stored := r.Header.Get(client.FormatHeader), b.Describe().Format
			if !validBucketFormat(format, false) {
				return nil, p, fail(400, "a nonempty bucket format is required")
			}
			if format != stored && !(allowUnboundFormat && stored == "") {
				return nil, p, fail(409, fmt.Sprintf("bucket format mismatch on connection: expected %q, got %q", b.Describe().Format, format))
			}
		}
		user, err := bucketID(p.User.ID)
		if err != nil {
			return nil, p, ErrBucketForbidden
		}
		info, err := b.Info(user, auth.admin)
		if err != nil {
			return nil, p, err
		}
		if token := r.Header.Get(bucketLeaseHeader); token != "" {
			raw, e := hex.DecodeString(token)
			if e != nil || len(raw) != 16 {
				return nil, p, ErrBucketForbidden
			}
			l := s.leaseRecord(b)
			if l == nil || l.Released || !bytesEqualLeaseToken(raw, l.Token) || l.User != auth.accountID {
				return nil, p, ErrBucketForbidden
			}
			if l.Resumable && l.Authority != auth.accountLeaseRevision {
				return nil, p, ErrBucketForbidden
			}
			auth.lease.Store(l)
			auth.objectLease.Store(l.ObjectIO)
			auth.leaseReadOnly.Store(l.ReadOnly)
			if r.Header.Get("X-STQR-Lease-Owner") != "" {
				if r.Header.Get("X-STQR-Lease-Owner") != "resume" || !l.Resumable || !l.ObjectIO || s.control == nil || l.Owner != s.control.ledger.node {
					return nil, p, ErrBucketForbidden
				}
				auth.leaseOwner.Store(true)
			}
		}
		if info.Permissions == 0 || b.Describe().State == BucketDeleting {
			return nil, p, ErrBucketForbidden
		}
		if b.underMaintenance() && !b.leaseAllows(auth) {
			return nil, p, fail(503, "bucket is under exclusive maintenance")
		}
		auth.bucket = b
		auth.bucketID = id
		auth.permissions = info.Permissions
		if p.frontendPermission != 0 {
			if info.Permissions&p.frontendPermission == 0 {
				return nil, p, ErrBucketForbidden
			}
			auth.frontendPermission = p.frontendPermission
			auth.frontendIssuer = p.frontendIssuer
			auth.peerProfile = s.issuerProfile(p.frontendIssuer)
		}
	} else if !auth.admin && !auth.clusterPeer {
		return nil, p, fail(400, "a bucket name or ID is required for client connections")
	}
	if (s.shortStopping.Load() || s.drainClosing.Load()) && !auth.clusterPeer {
		return nil, p, fail(503, "node is shutting down")
	}
	p.connection = auth
	return auth, p, nil
}
func (s *Server) invalidateUserConnections(id string) {
	s.wsMu.Lock()
	defer s.wsMu.Unlock()
	for ws := range s.sockets {
		if ws.principal.User.ID == id && ws.authorization != nil && !ws.authorization.clusterPeer {
			ws.authorization.invalid.Store(true)
			s.endRevokedSubscriptions(ws)
		}
	}
}
func (s *Server) invalidateUserFrontendConnections(id string) {
	s.wsMu.Lock()
	defer s.wsMu.Unlock()
	for ws := range s.sockets {
		if ws.principal.User.ID == id && ws.authorization != nil && !ws.authorization.clusterPeer && ws.authorization.frontendPermission != 0 {
			ws.authorization.invalid.Store(true)
			s.endRevokedSubscriptions(ws)
		}
	}
}
func (s *Server) invalidateSessionConnections(token string) {
	s.wsMu.Lock()
	defer s.wsMu.Unlock()
	for ws := range s.sockets {
		if ws.principal.Cookie && ws.principal.SessionToken == token && ws.authorization != nil {
			ws.authorization.invalid.Store(true)
			s.endRevokedSubscriptions(ws)
		}
	}
}
func (s *Server) invalidateDisallowedConnections() {
	s.wsMu.Lock()
	defer s.wsMu.Unlock()
	for ws := range s.sockets {
		if !s.allowed(ws.request) && ws.authorization != nil {
			ws.authorization.invalid.Store(true)
			s.endRevokedSubscriptions(ws)
		}
	}
}

// Publication invalidates only connections whose effective capability changed.
// Codec, placement, rename and retry-receipt updates keep the bucket pointer live.
func (s *Server) invalidateBucketConnections(b *Bucket, d BucketDescription) {
	s.wsMu.Lock()
	defer s.wsMu.Unlock()
	for ws := range s.sockets {
		auth := ws.authorization
		if auth == nil || auth.bucket != b {
			continue
		}
		permissions := BucketPermissions(0)
		if auth.admin {
			permissions = BucketAllPermissions
		} else {
			for _, g := range d.Grants {
				if g.UserID == ws.principal.User.ID {
					permissions = g.Permissions.effective()
					break
				}
			}
		}
		if d.State != BucketActive {
			permissions &= BucketRead
		}
		if d.DeletionComplete || d.State == BucketDeleting || permissions != auth.permissions {
			auth.invalid.Store(true)
			s.endRevokedSubscriptions(ws)
		}
	}
}

// Names are resolved exactly once after HTTP authentication. IDs remain the
// sole authority on the object protocol and survive bucket renames. Explicit
// name: disambiguates a name consisting of 32 hexadecimal characters.
func (s *Server) connectionBucketID(selector string) (volume.ID, error) {
	if !strings.HasPrefix(selector, "name:") {
		if id, err := bucketID(selector); err == nil {
			return id, nil
		}
	}
	name := strings.TrimPrefix(selector, "name:")
	b, err := s.BucketByName(name)
	if err != nil {
		return volume.ID{}, err
	}
	return b.ID(), nil
}
