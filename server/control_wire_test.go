// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"testing"

	"github.com/launix-de/stqr-storage/client"
)

func TestControlWireStrictRoundTrips(t *testing.T) {
	p := controlJoinProposal()
	claim, err := marshalControlClaim(p.Claim)
	if err != nil {
		t.Fatal(err)
	}
	proposal, err := marshalControlProposal(p)
	if err != nil {
		t.Fatal(err)
	}
	decision, err := p.decision()
	if err != nil {
		t.Fatal(err)
	}
	cert, err := client.NewCertificate([]client.Proof{{Node: client.ID{1}, RecordSequence: 3, Digest: [32]byte{1}}, {Node: client.ID{2}, RecordSequence: 4, Digest: [32]byte{2}}})
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := marshalControlCertificate(decision, cert)
	if err != nil {
		t.Fatal(err)
	}
	apply, err := marshalControlApply(decision)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		body   []byte
		decode func([]byte) error
	}{
		{"claim", claim, func(b []byte) error {
			got, err := decodeControlClaim(b)
			if err == nil && !equalControlClaim(got, p.Claim) {
				t.Fatal("claim changed")
			}
			return err
		}},
		{"proposal", proposal, func(b []byte) error {
			got, err := decodeControlProposal(b)
			if err == nil && !equalControlProposal(got, p) {
				t.Fatal("proposal changed")
			}
			if err == nil {
				after, _ := got.decision()
				if after != decision {
					t.Fatal("wire changed decision digest")
				}
			}
			return err
		}},
		{"certificate", certificate, func(b []byte) error {
			got, c, err := decodeControlCertificate(b)
			if err == nil && (got != decision || !c.Covers(p.Claim.Required)) {
				t.Fatal("certificate changed")
			}
			return err
		}},
		{"apply", apply, func(b []byte) error {
			got, err := decodeControlApply(b)
			if err == nil && got != decision {
				t.Fatal("decision changed")
			}
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.decode(tc.body); err != nil {
				t.Fatal(err)
			}
			for i := range tc.body {
				if tc.decode(tc.body[:i]) == nil {
					t.Fatalf("truncation %d accepted", i)
				}
			}
			if tc.decode(append(append([]byte{}, tc.body...), 0)) == nil {
				t.Fatal("trailing byte accepted")
			}
			bad := append([]byte{}, tc.body...)
			bad[0]++
			if tc.decode(bad) == nil {
				t.Fatal("unknown schema accepted")
			}
		})
	}
	p.Claim.Required[0], p.Claim.Required[1] = p.Claim.Required[1], p.Claim.Required[0]
	if _, err := marshalControlClaim(p.Claim); err == nil {
		t.Fatal("noncanonical required set accepted")
	}
}

func FuzzControlWireDecoders(f *testing.F) {
	p := controlJoinProposal()
	claim, _ := marshalControlClaim(p.Claim)
	proposal, _ := marshalControlProposal(p)
	f.Add(claim)
	f.Add(proposal)
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, b []byte) {
		_, _ = decodeControlClaim(b)
		_, _ = decodeControlProposal(b)
		_, _, _ = decodeControlCertificate(b)
		_, _ = decodeControlApply(b)
	})
}

func TestControlRejectsRetiredClaims(t *testing.T) {
	p := controlJoinProposal()
	base, err := marshalControlClaim(p.Claim)
	if err != nil {
		t.Fatal(err)
	}
	// Reproduce the retired v2 wire layout from the v1 prefix.
	legacy := func(ids []client.ID) []byte {
		e := client.Encoder{}
		e.U16(2)
		e.B = append(e.B, base[2:]...)
		e.V(uint64(len(ids)))
		for _, id := range ids {
			e.ID(id)
		}
		return e.B
	}
	for _, ids := range [][]client.ID{nil, {{9}}, {{9}, {9}}, {{10}, {9}}} {
		if _, err := decodeControlClaim(legacy(ids)); err == nil {
			t.Fatal("accepted retired schema", ids)
		}
	}
}

func TestJournalDiscardsRetiredBucketLists(t *testing.T) {
	want := controlJoinProposal().Claim
	canonical, err := json.Marshal(want)
	if err != nil || bytes.Contains(canonical, []byte("FrozenBuckets")) {
		t.Fatal("obsolete field written", err)
	}
	for _, value := range []string{"null", "[]", "[[9]]", `["00112233445566778899aabbccddeeff"]`} {
		raw := append([]byte(`{"FrozenBuckets":`+value+","), canonical[1:]...)
		var got controlClaim
		if err := decodeControlRecord(raw, &got); err != nil || !equalControlClaim(got, want) {
			t.Fatal(value, err)
		}
		out, err := json.Marshal(got)
		if err != nil || !bytes.Equal(out, canonical) {
			t.Fatal("retired field survived replay", value, err)
		}
	}
	for _, raw := range []string{`{"Unknown":[]}`, `{"FrozenBuckets":true}`} {
		if decodeControlRecord([]byte(raw), &controlClaim{}) == nil {
			t.Fatal("invalid journal accepted", raw)
		}
	}

}

func TestJournalRetiredListPreservesDecision(t *testing.T) {
	canonical, err := json.Marshal(controlJoinProposal())
	if err != nil {
		t.Fatal(err)
	}
	old := bytes.Replace(canonical, []byte(`"Claim":{`), []byte(`"Claim":{"FrozenBuckets":[[9,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]],`), 1)
	var p controlProposal
	if err := decodeControlRecord(old, &p); err != nil {
		t.Fatal(err)
	}
	d, err := p.decision()
	if err != nil || hex.EncodeToString(d.Digest[:]) != "ddb61f9e78a05b44881cf030e200164c707e3949d658ed8a1481c9cfc17ce480" {
		t.Fatal("historical decision changed", err)
	}
	if out, err := json.Marshal(p); err != nil || !bytes.Equal(out, canonical) {
		t.Fatal("retired field re-emitted", err)
	}
}
