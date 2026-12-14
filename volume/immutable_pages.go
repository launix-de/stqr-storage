// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"sync/atomic"
)

// Persistent page roots copy only the search path. Explicit references tie
// budget credits to actual store/fence/read-pin ownership, independently of GC.
var retainedPageSequence atomic.Uint64

type retainedPage struct {
	uid    uint64
	refs   atomic.Int64
	credit *memorybudget.Credit
}

func (p *retainedPage) retain() {
	if p != nil {
		p.refs.Add(1)
	}
}
func (p *retainedPage) release() {
	if p != nil && p.refs.Add(-1) == 0 && p.credit != nil {
		p.credit.Release()
	}
}

type immutablePages struct {
	off         uint64
	page        []byte
	flag        byte
	priority    uint64
	left, right *immutablePages
	refs        atomic.Int64
	owner       *retainedPage
	credit      *memorybudget.Credit
}

func pageRetain(p *immutablePages) *immutablePages {
	if p != nil {
		p.refs.Add(1)
	}
	return p
}
func pageRelease(p *immutablePages) {
	if p == nil || p.refs.Add(-1) != 0 {
		return
	}
	pageRelease(p.left)
	pageRelease(p.right)
	p.owner.release()
	if p.credit != nil {
		p.credit.Release()
	}
}
func pagePriority(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}
func pageLookupNode(root *immutablePages, off uint64) *immutablePages {
	for root != nil {
		if off == root.off {
			return root
		}
		if off < root.off {
			root = root.left
		} else {
			root = root.right
		}
	}
	return nil
}
func pageLookup(root *immutablePages, off uint64) ([]byte, byte) {
	p := pageLookupNode(root, off)
	if p == nil {
		return nil, 0
	}
	return p.page, p.flag
}
func pageNode(off uint64, page []byte, flag byte, owner *retainedPage, left, right *immutablePages, pool *memorybudget.Pool) (*immutablePages, error) {
	var credit *memorybudget.Credit
	if pool != nil {
		var ok bool
		credit, ok = reserveRetained(pool, 256)
		if !ok {
			return nil, ErrWritebackPressure
		}
	}
	p := &immutablePages{off: off, page: page, flag: flag, owner: owner, priority: pagePriority(off), left: pageRetain(left), right: pageRetain(right), credit: credit}
	p.refs.Store(1)
	owner.retain()
	return p, nil
}
func pageRotate(p *immutablePages, left bool, pool *memorybudget.Pool) (*immutablePages, error) {
	var child, side, top *immutablePages
	var err error
	if left {
		child = p.left
		side, err = pageNode(p.off, p.page, p.flag, p.owner, child.right, p.right, pool)
		if err == nil {
			top, err = pageNode(child.off, child.page, child.flag, child.owner, child.left, side, pool)
		}
	} else {
		child = p.right
		side, err = pageNode(p.off, p.page, p.flag, p.owner, p.left, child.left, pool)
		if err == nil {
			top, err = pageNode(child.off, child.page, child.flag, child.owner, side, child.right, pool)
		}
	}
	pageRelease(side)
	pageRelease(p)
	return top, err
}
func pageSetOwned(root *immutablePages, off uint64, page []byte, flag byte, owner *retainedPage, pool *memorybudget.Pool) (*immutablePages, error) {
	if root == nil {
		return pageNode(off, page, flag, owner, nil, nil, pool)
	}
	if off == root.off {
		return pageNode(off, page, flag, owner, root.left, root.right, pool)
	}
	var child, next *immutablePages
	var err error
	if off < root.off {
		child, err = pageSetOwned(root.left, off, page, flag, owner, pool)
		if err != nil {
			return nil, err
		}
		next, err = pageNode(root.off, root.page, root.flag, root.owner, child, root.right, pool)
	} else {
		child, err = pageSetOwned(root.right, off, page, flag, owner, pool)
		if err != nil {
			return nil, err
		}
		next, err = pageNode(root.off, root.page, root.flag, root.owner, root.left, child, pool)
	}
	pageRelease(child)
	if err != nil {
		return nil, err
	}
	if off < root.off && next.left.priority < next.priority {
		return pageRotate(next, true, pool)
	}
	if off > root.off && next.right.priority < next.priority {
		return pageRotate(next, false, pool)
	}
	return next, nil
}

// setDirectPage updates an exclusively held working root. A published
// subtree has a separate retained reference: copy its path before changing
// any links. On success the new root is private, so rotations can transfer
// ownership of links without changing reference counts. On failure no link
// has changed. Only used for direct markers, which own no payload or credit
// beyond the tree node itself.
func setDirectPage(link **immutablePages, off uint64, pool *memorybudget.Pool) error {
	p := *link
	if p == nil || p.refs.Load() != 1 || p.off == off {
		next, err := pageSetOwned(p, off, nil, dirtyDirect, nil, pool)
		if err != nil {
			return err
		}
		*link = next
		pageRelease(p)
		return nil
	}
	side := &p.left
	if off > p.off {
		side = &p.right
	}
	if err := setDirectPage(side, off, pool); err != nil {
		return err
	}
	child := *side
	if child.priority < p.priority {
		if off < p.off {
			p.left, child.right = child.right, p
		} else {
			p.right, child.left = child.left, p
		}
		*link = child
	}
	return nil
}

func pageSetBudget(root *immutablePages, off uint64, page []byte, flag byte, shared *retainedPage, pool *memorybudget.Pool) (*immutablePages, error) {
	owner := shared
	created := false
	if page != nil && owner == nil {
		prior := pageLookupNode(root, off)
		if prior != nil && len(prior.page) == len(page) && len(page) > 0 && &prior.page[0] == &page[0] {
			owner = prior.owner
		} else {
			owner = &retainedPage{uid: retainedPageSequence.Add(1)}
			created = true
			if pool != nil {
				credit, ok := reserveRetained(pool, uint64(len(page)))
				if !ok {
					return nil, ErrWritebackPressure
				}
				owner.credit = credit
			}
		}
	}
	next, err := pageSetOwned(root, off, page, flag, owner, pool)
	if created && owner.refs.Load() == 0 && owner.credit != nil {
		owner.credit.Release()
	}
	return next, err
}
func pageSet(root *immutablePages, off uint64, page []byte, flag byte) *immutablePages {
	next, _ := pageSetBudget(root, off, page, flag, nil, nil)
	return next
}
func pageMerge(a, b *immutablePages, pool *memorybudget.Pool) (*immutablePages, error) {
	if a == nil {
		return pageRetain(b), nil
	}
	if b == nil {
		return pageRetain(a), nil
	}
	if a.priority < b.priority {
		side, err := pageMerge(a.right, b, pool)
		if err != nil {
			return nil, err
		}
		next, err := pageNode(a.off, a.page, a.flag, a.owner, a.left, side, pool)
		pageRelease(side)
		return next, err
	}
	side, err := pageMerge(a, b.left, pool)
	if err != nil {
		return nil, err
	}
	next, err := pageNode(b.off, b.page, b.flag, b.owner, side, b.right, pool)
	pageRelease(side)
	return next, err
}
func pageDeleteBudget(root *immutablePages, off uint64, pool *memorybudget.Pool) (*immutablePages, error) {
	if root == nil {
		return nil, nil
	}
	if off == root.off {
		return pageMerge(root.left, root.right, pool)
	}
	var side, next *immutablePages
	var err error
	if off < root.off {
		side, err = pageDeleteBudget(root.left, off, pool)
		if err != nil {
			return nil, err
		}
		next, err = pageNode(root.off, root.page, root.flag, root.owner, side, root.right, pool)
	} else {
		side, err = pageDeleteBudget(root.right, off, pool)
		if err != nil {
			return nil, err
		}
		next, err = pageNode(root.off, root.page, root.flag, root.owner, root.left, side, pool)
	}
	pageRelease(side)
	return next, err
}

func pageWalkRange(root *immutablePages, start, end uint64, fn func(uint64, []byte)) {
	if root == nil {
		return
	}
	if root.off >= start {
		pageWalkRange(root.left, start, end, fn)
	}
	if root.off >= start && root.off < end {
		fn(root.off, root.page)
	}
	if root.off < end {
		pageWalkRange(root.right, start, end, fn)
	}
}
