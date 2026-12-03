// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"errors"

	"github.com/launix-de/stqr-storage/client"
)

// userSelf exposes only the authenticated user's own identity and home. A
// preexisting bucket with the same name is accepted only when its immutable
// prefix owner is this account, so username reuse cannot adopt old files.
func (s *Server) userSelf(m client.Message, p principal) ([]byte, error) {
	if m.Kind != client.Request || len(m.Body) != 0 {
		return nil, fail(400, "USER_SELF_GET requires an empty request")
	}
	if p.User.Role != "USER" || p.User.Disabled {
		return nil, fail(403, "user login required")
	}
	current, stamp, err := s.findAccountWithReferenceStamp(p.User.Name)
	if err != nil || p.referenceAuth == nil || stamp != p.referenceAuth || !sameReferenceAuth(current, p.User) || current.Role != "USER" {
		return nil, fail(403, "user login revoked")
	}
	if current.PrefixQuota == 0 {
		return nil, fail(403, "user quota is disabled")
	}
	e := client.Encoder{}
	id, err := parseID(current.ID)
	if err != nil {
		return nil, err
	}
	e.ID(client.ID(id))
	e.Text(current.Name)
	e.U64(uint64(current.PrefixQuota))
	b, err := s.BucketByName(current.Name + "-home")
	if errors.Is(err, ErrBucketNotFound) {
		e.Bool(false)
		return e.B, nil
	}
	if err != nil {
		return nil, err
	}
	d := b.storageDescription()
	if d.PrefixOwnerID != current.ID || d.State != BucketActive {
		return nil, fail(403, "home bucket belongs to another identity or is unavailable")
	}
	bid, err := parseID(d.ID)
	if err != nil {
		return nil, err
	}
	e.Bool(true)
	e.ID(client.ID(bid))
	return e.B, nil
}
