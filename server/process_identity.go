// SPDX-License-Identifier: GPL-3.0-only
package server

import "github.com/launix-de/stqr-storage/client"

// Negotiated, additive HELLO metadata. Statistics/process identity always changes
// on restart; writeEpoch may survive only an authenticated complete native cut.
// Neither field nor the resume flag is a durability ACK. The ordinary HELLO
// result body is unchanged for existing clients; unknown TLVs remain ignorable.
const capabilityRestartReconciliation uint64 = 1 << 23
const processIdentityHeader uint64 = 50
const capabilitySocketDrain uint64 = 1 << 29
const socketDrainHeader uint64 = 51

// The old socket stays indexed through requestLoop's worker join. A closed
// transport alone cannot prove that a previously submitted CAS has stopped.
func (s *Server) socketActive(id client.ID) bool {
	s.wsMu.Lock()
	defer s.wsMu.Unlock()
	_, ok := s.socketIDs[id]
	return ok
}

func (s *Server) processIdentityResponse(status int, result []byte, socket, drained client.ID) []byte {
	identity := client.Encoder{}
	identity.ID(s.boot)
	identity.ID(s.writeMarkEpoch())
	identity.Bool(s.writeEpochRestored)
	headers := client.Encoder{}
	if socket != (client.ID{}) {
		headers.V(2)
	} else {
		headers.V(1)
	}
	headers.V(processIdentityHeader)
	headers.Blob(identity.B)
	if socket != (client.ID{}) {
		proof := client.Encoder{}
		proof.ID(socket)
		proof.ID(drained)
		headers.V(socketDrainHeader)
		headers.Blob(proof.B)
	}
	response := client.Encoder{}
	response.V(uint64(status))
	response.Blob(headers.B)
	response.B = append(response.B, result...)
	return response.B
}
