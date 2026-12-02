// SPDX-License-Identifier: GPL-3.0-only
package volume

// Tags describe RAM publication identity, never persisted object versions.
// A cache entry from another immutable page image cannot satisfy this lookup.
func (v *Volume) metadataIdentity(off uint64) metadataTag {
	if !v.immutableMetadata {
		return metadataTag{}
	}
	page := off / PageSize * PageSize
	for _, root := range v.pinnedLayers {
		if node := pageLookupNode(root, page); node != nil && node.page != nil {
			return metadataTag{physical: off, identity: node.owner.uid, overlay: true}
		}
	}
	return metadataTag{physical: off, identity: v.canonicalMetadataGeneration}
}
