// SPDX-License-Identifier: GPL-3.0-only
package volume

// Completed mutation outcomes live outside the object namespace in format 6.
// The root is allocated only for a write that actually needs a retry outcome.
func (v *Volume) receiptPointer(id ID) (uint64, error) {
	if v.sb.ReceiptRoot != 0 {
		off, err := v.lookupReceipt(id)
		if err != nil || off != 0 || !v.sb.UpgradePending {
			return off, err
		}
	}
	return v.lookup(requestKey(id)) // Legacy volumes before their upgrade finishes.
}

func (t *transaction) linkReceipt(id ID, off uint64, key Key) error {
	if t.sb.Format < 6 {
		return t.set(&t.sb.ObjectRoot, requestKey(id), off)
	}
	if t.sb.ReceiptRoot == 0 {
		root, err := t.metaPage()
		if err != nil {
			return err
		}
		t.putNode(root, treeNode{kind: treeReceipts})
		t.sb.ReceiptRoot = root
	}
	if t.changed == nil {
		t.changed = make(map[indexKey]bool)
	}
	t.changed[requestKey(id)] = true
	if err := t.linkOutcome(1, key, id, off); err != nil {
		return err
	}
	return t.set(&t.sb.ReceiptRoot, receiptKey(id), off)
}

// RequestRecord returns the exact retry evidence for one operation.
func (h *Handle) RequestRecord(id ID) (RequestRecord, error) {
	return withReadResolver(h, func(v *Volume) (RequestRecord, error) {
		d, ok, err := v.loadDedupe(id)
		if err == nil && !ok {
			err = ErrNotFound
		}
		return RequestRecord{ID: id, Key: d.Key, Fingerprint: d.Fingerprint, Result: d.Result}, err
	})
}

// Keep shared branches and small single-page trees in the node cache.
// A random request ID only needs one pointer from the selected leaf.
func (v *Volume) lookupReceipt(id ID) (uint64, error) {
	root, err := v.node(v.sb.ReceiptRoot)
	if err != nil {
		return 0, err
	}
	if root.kind != treeReceipts {
		return 0, ErrCorrupt
	}
	return lookupFromNode(v.node, root, receiptKey(id), v.rawTreePage)
}
