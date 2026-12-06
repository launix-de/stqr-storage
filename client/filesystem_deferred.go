// SPDX-License-Identifier: GPL-3.0-only
package client

import "context"

type filesystemDeferredKey struct{}

// Native filesystems wait for visibility/CAS results, not physical persistence.
// The wrapper is owned by the filesystem; the original Client retains its
// legacy native API. S3 asks for its own explicit publication fence.
// Custom stores keep their own acknowledgement contract.
type filesystemNativeStore struct{ *Client }

func filesystemDeferredStore(store FilesystemStore) FilesystemStore {
	switch s := store.(type) {
	case *Client:
		return &filesystemNativeStore{s}
	case *SubscriptionStore:
		s.mu.Lock()
		s.deferred = true
		s.accepted = true
		s.mu.Unlock()
	}
	return store
}
func filesystemDeferredContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, filesystemDeferredKey{}, true)
}
func (s *filesystemNativeStore) CAS(ctx context.Context, id ObjectID, off uint64, expected, replacement []byte, opt CASOptions) (ObjectInfo, error) {
	opt.Accepted = true
	return s.Client.CAS(filesystemDeferredContext(ctx), id, off, expected, replacement, opt)
}
func (s *filesystemNativeStore) Put(ctx context.Context, id ObjectID, data []byte, opt PutOptions) (ObjectInfo, error) {
	opt.Accepted = true
	return s.Client.Put(filesystemDeferredContext(ctx), id, data, opt)
}
func (s *filesystemNativeStore) PutRange(ctx context.Context, id ObjectID, off uint64, data []byte, opt PutOptions) (ObjectInfo, error) {
	opt.Accepted = true
	return s.Client.PutRange(filesystemDeferredContext(ctx), id, off, data, opt)
}
func (s *filesystemNativeStore) Delete(ctx context.Context, id ObjectID, opt DeleteOptions) error {
	opt.Accepted = true
	return s.Client.Delete(filesystemDeferredContext(ctx), id, opt)
}
func (s *SubscriptionStore) filesystemContext(ctx context.Context) context.Context {
	s.mu.Lock()
	deferred := s.deferred
	s.mu.Unlock()
	if deferred {
		return filesystemDeferredContext(ctx)
	}
	return ctx
}
func (s *SubscriptionStore) acceptedWrites() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.accepted
}
