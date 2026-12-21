// SPDX-License-Identifier: GPL-3.0-only
package server

func (ws *wsSession) writeSubscriptionResync(write func([]byte) bool) bool {
	return ws.writeSubscriptionResyncBefore(write, nil)
}

// Each round selects notices after its carried replies were removed from the
// response queue. Their publications therefore precede that notice selection.
// Replies discovered while draining this round's finite queue cut wait for the
// next selection; a new notice may have arrived just after the current take.
// At most one queue cut and the previous cut are retained, without recursion.
func (ws *wsSession) writeSubscriptionResyncBefore(write func([]byte) bool, carried [][]byte) bool {
	for {
		next, ok := ws.writeSubscriptionResyncStep(write, carried)
		if !ok {
			return false
		}
		if len(next) == 0 {
			return true
		}
		carried = next
	}
}
