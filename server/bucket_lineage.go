// SPDX-License-Identifier: GPL-3.0-only
package server

// Existing catalog fields remain readable on disk. Quota ownership is assigned
// by the server and cannot be replaced by an older coordinator or a client.
// The former reference-lineage marker is preserved but never newly issued.
func validateBucketLineageEdit(before, after BucketDescription) error {
	if before.PrefixOwnerID != "" && after.PrefixOwnerID != before.PrefixOwnerID {
		return ErrBucketInvalid
	}
	if !before.ReferenceLineageComplete && after.ReferenceLineageComplete {
		return ErrBucketInvalid
	}
	return nil
}
