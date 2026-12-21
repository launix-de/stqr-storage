// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"strings"

	"github.com/launix-de/stqr-storage/client"
)

// authorizePrefixClone runs under admission, including again in the clone's
// publication draft. Read access is sufficient on the source: the new COW edge
// preserves its bytes and never grants access to the child. Destination ownership,
// current prefix and WRITE permission must all agree. It is not a general grant
// to clear, overwrite, administer or copy into somebody else's namespace.
func (s *Server) authorizePrefixClone(m client.Message, user account) (account, error) {
	source, destination, name, err := decodeClone(m)
	if err != nil {
		return account{}, err
	}
	if user.PrefixQuota == 0 {
		return account{}, ErrBucketForbidden
	}
	uid, err := bucketID(user.ID)
	if err != nil {
		return account{}, ErrBucketForbidden
	}
	src, err := s.Bucket(source)
	if err != nil {
		return account{}, err
	}
	info, err := src.Info(uid, false)
	if err != nil || info.Permissions&BucketRead == 0 {
		return account{}, ErrBucketForbidden
	}
	if name != "" {
		if !strings.HasPrefix(name, user.Name+"-") {
			return account{}, ErrBucketForbidden
		}
		if !s.metadataPreview {
			if err := s.requireUserQuotaActivation(s.ctx); err != nil {
				return account{}, err
			}
		}
		return user, nil
	}
	dst, err := s.Bucket(destination)
	if err != nil {
		return account{}, err
	}
	info, err = dst.Info(uid, false)
	desc := dst.Describe()
	if err != nil || info.Permissions&BucketWrite == 0 || desc.PrefixOwnerID != user.ID || !strings.HasPrefix(desc.Name, user.Name+"-") {
		return account{}, ErrBucketForbidden
	}
	return user, nil
}
