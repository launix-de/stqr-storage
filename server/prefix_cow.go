// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"strings"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// authorizePrefixClone runs under admission, including again in the clone's
// publication draft. Read access is sufficient on the source: the new COW edge
// preserves its bytes and never grants access to the child. Destination ownership,
// current prefix and WRITE permission must all agree. It is not a general grant
// to clear, overwrite, administer or copy into somebody else's namespace.
func (s *Server) authorizePrefixClone(m client.Message, user account) (account, error) {
	d := client.Decoder{B: m.Body}
	source, destination := volume.ID(d.ID()), volume.ID(d.ID())
	if d.Done() != nil || source == destination || source == systemBucket || destination == systemBucket {
		return account{}, fail(400, "invalid clone namespaces")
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
