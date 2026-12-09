// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"errors"
	"github.com/launix-de/stqr-storage/client"
)

// A nonzero-sized process-local identity, never a persisted object version or
// tombstone. Only continuously present, unchanged native-auth identities share
// a stamp across immutable account publications. Deleted IDs retain no slot.
type referenceAccountStamp struct{ identity uint64 }

func sameReferenceAuth(a, b account) bool {
	return a.ID == b.ID && a.Name == b.Name && a.Role == b.Role && a.Disabled == b.Disabled && sameAccountCredential(a, b)
}
func sameAccountCredential(a, b account) bool {
	return constantEqual(a.PasswordHash, b.PasswordHash) && constantEqual(a.PublicKey, b.PublicKey)
}

// Caller owns the unpublished next index and normal administrative publication
// admission. Bootstrap/private drafts have no serving requests. Published maps,
// rows and stamp identities are immutable; old principals keep their old stamp.
func (s *Server) publishAccountIndex(next *accountsIndex) {
	prior := s.accounts.Load()
	if prior != nil && next != prior {
		for i, u := range next.image.Users {
			if j, ok := prior.byID[u.ID]; ok && j < len(prior.referenceAuth) && prior.referenceAuth[j] != nil && sameReferenceAuth(u, prior.image.Users[j]) {
				next.referenceAuth[i] = prior.referenceAuth[j]
			}
		}
	}
	s.accounts.Store(next)
}

func (s *Server) findAccountWithReferenceStamp(name string) (account, *referenceAccountStamp, error) {
	x, err := s.accountIndex()
	if err != nil {
		return account{}, nil, err
	}
	i, ok := x.byName[name]
	if !ok || x.image.Users[i].Disabled || i >= len(x.referenceAuth) || x.referenceAuth[i] == nil {
		return account{}, nil, errors.New("unknown account")
	}
	return cloneAccount(x.image.Users[i]), x.referenceAuth[i], nil
}

// Bind from the SAME immutable row as the authenticated identity. Never replace
// an original stamp with a newer one: delete/recreate is a new identity even if
// every account field is identical. Registered connection revocation also wins.
func (s *Server) referenceAccountSnapshot(p principal) (account, *referenceAccountStamp, error) {
	if !referencePrincipalSupported(p) {
		return account{}, nil, ErrBucketForbidden
	}
	if p.connection != nil && p.connection.invalid.Load() {
		return account{}, nil, ErrBucketForbidden
	}
	x, err := s.accountIndex()
	if err != nil {
		return account{}, nil, ErrBucketForbidden
	}
	i, ok := x.byID[p.User.ID]
	if !ok || i >= len(x.referenceAuth) || x.referenceAuth[i] == nil {
		return account{}, nil, ErrBucketForbidden
	}
	u := x.image.Users[i]
	identity := u.ID == p.User.ID && u.Name == p.User.Name && u.Role == p.User.Role && u.Disabled == p.User.Disabled
	if p.connection != nil && p.User.PasswordHash == "" {
		// Upgraded sockets deliberately erase the password hash. Their original
		// stamp was captured from that hash before erasure; never rebind it.
		identity = identity && p.referenceAuth != nil && p.referenceAuth == x.referenceAuth[i] && p.connection.accountID == u.ID
		if p.frontendPermission != 0 {
			identity = identity && p.connection.accountRevision == frontendAccountRevision(u)
		}
	} else {
		identity = identity && sameAccountCredential(u, p.User)
	}
	if u.Disabled || (u.Role != "ADMIN" && u.Role != "USER") || !identity || p.referenceAuth != nil && p.referenceAuth != x.referenceAuth[i] {
		return account{}, nil, ErrBucketForbidden
	}
	return cloneAccount(u), x.referenceAuth[i], nil
}
func referencePrincipalSupported(p principal) bool {
	return p.frontendIssuer == (client.ID{}) && (p.connection == nil || p.connection.frontendPermission == 0)
}
