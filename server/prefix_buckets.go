// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"strings"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func prefixBucketCreateOpcode(op uint16) bool {
	return op == client.BucketCreate || op == client.BucketCreateInGroup
}

// Ordinary accounts may create prefix buckets, clone readable data and retire private clones.
// Never elevate the principal or allow it to edit grants, users or policy.
// Caller holds node admission, so revocation and quota edits cannot race it.
func (s *Server) requireBucketAdminOperation(m client.Message, p principal) (account, error) {
	if err := s.requireAdmin(p); err == nil {
		return s.findAccountID(p.User.ID)
	}
	if (!prefixBucketCreateOpcode(m.Opcode) && m.Opcode != client.BucketClone && m.Opcode != client.BucketDelete) || p.ClusterPeer {
		return account{}, ErrBucketForbidden
	}
	current, err := s.findAccountID(p.User.ID)
	if err != nil || current.Role != "USER" || current.Disabled {
		return account{}, ErrBucketForbidden
	}
	if p.connection != nil {
		if p.connection.bucket != nil || p.connection.invalid.Load() || p.connection.accountID != current.ID || p.connection.accountRevision != frontendAccountRevision(current) {
			return account{}, ErrBucketForbidden
		}
	} else if !sameAccountCredential(current, p.User) {
		return account{}, ErrBucketForbidden
	}
	// Only private prefix clones may be retired by their creator.
	// No delete-users or confidential-delete options are permitted.
	if m.Opcode == client.BucketDelete {
		if len(m.Body) != 16 {
			return account{}, ErrBucketForbidden
		}
		d := client.Decoder{B: m.Body}
		b, e := s.Bucket(volume.ID(d.ID()))
		if e != nil {
			return account{}, ErrBucketForbidden
		}
		desc := b.Describe()
		if desc.PrefixOwnerID == current.ID && strings.HasPrefix(desc.Name, current.Name+"-") && len(desc.Grants) == 1 && desc.Grants[0].UserID == current.ID && desc.Grants[0].Permissions == BucketAllPermissions {
			for _, r := range desc.Receipts {
				if r.Opcode == client.BucketClone && r.Actor == current.ID && r.Status == 200 && r.ID == desc.ID {
					return current, nil
				}
			}
		}
		return account{}, ErrBucketForbidden
	}
	if m.Opcode == client.BucketClone {
		if p.connection == nil && frontendAccountRevision(current) != frontendAccountRevision(p.User) {
			return account{}, ErrBucketForbidden
		}
		return s.authorizePrefixClone(m, current)
	}
	d := client.Decoder{B: m.Body}
	var name string
	var limits BucketLimits
	if m.Opcode == client.BucketCreateInGroup {
		if d.U16() != 1 {
			return account{}, client.ErrProtocol
		}
		d.ID()
		name = d.Text()
		group := d.ID()
		limits = decodePGLimits(&d)
		if group.String() != defaultPlacementGroup.String() {
			return account{}, fail(403, "prefix creation uses the standard placement group")
		}
	} else {
		_, n, _, policy := decodeBucketPolicy(&d)
		name = n
		limits = policy.Limits
		canonical, err := s.policyForGroup(policy, defaultPlacementGroup.String(), true)
		if err != nil {
			return account{}, err
		}
		if storagePolicy(policy) != storagePolicy(canonical) {
			return account{}, fail(403, "prefix creation cannot define storage policies")
		}
	}
	if limits.Guaranteed != 0 {
		return account{}, fail(403, "prefix creation cannot reserve guaranteed storage")
	}
	if d.Err != nil {
		return account{}, client.ErrProtocol
	}
	if current.PrefixQuota == 0 || !strings.HasPrefix(name, current.Name+"-") {
		return account{}, fail(403, "bucket creation requires your username prefix and a nonzero user quota")
	}
	if !s.metadataPreview {
		if err := s.requireUserQuotaActivation(s.ctx); err != nil {
			return account{}, err
		}
	}
	return current, nil
}
