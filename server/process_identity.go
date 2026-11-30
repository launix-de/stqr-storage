// SPDX-License-Identifier: GPL-3.0-only
package server

import "github.com/launix-de/stqr-storage/client"

// Negotiated, additive HELLO metadata. Statistics/process identity always changes
// on restart; writeEpoch may survive only an authenticated complete native cut.
// Neither field nor the resume flag is a durability ACK. The ordinary HELLO
// result body is unchanged for existing clients; unknown TLVs remain ignorable.
const capabilityRestartReconciliation uint64 = 1 << 23
const processIdentityHeader uint64 = 50

func (s *Server) processIdentityResponse(status int, result []byte) []byte {
	identity := client.Encoder{}
	identity.ID(s.boot)
	identity.ID(s.writeMarkEpoch())
	identity.Bool(s.writeEpochRestored)
	headers := client.Encoder{}
	headers.V(1)
	headers.V(processIdentityHeader)
	headers.Blob(identity.B)
	response := client.Encoder{}
	response.V(uint64(status))
	response.Blob(headers.B)
	response.B = append(response.B, result...)
	return response.B
}
