// SPDX-License-Identifier: GPL-3.0-only
package server

import "github.com/launix-de/stqr-storage/internal/stripelock"

// The node identity protects the local candidate cohort, not object data. It
// joins the SAME request mask in read mode during local authority selection and
// publication. Attach/detach use write mode only at their local inventory cut.
// Payload reservations and read pins own their lifetimes across released masks.
func (s *Server) inventoryStripe() stripelock.Index {
	s.mu.RLock()
	id, _ := parseID(s.cfg.Node.ID)
	s.mu.RUnlock()
	return stripelock.Identity(id[:])
}

func (s *Server) lockInventoryPublication() *stripelock.Guard {
	var mask stripelock.Set
	mask.Add(s.inventoryStripe(), true)
	return stripelock.Acquire(mask)
}
