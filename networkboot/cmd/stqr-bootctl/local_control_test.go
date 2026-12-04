package main

import "testing"

func TestBootAdministrationRequiresLoopback(t *testing.T) {
	for _, endpoint := range []string{"http://127.0.0.1:7419", "http://[::1]:7419"} {
		if err := requireLocalControlEndpoint(endpoint); err != nil {
			t.Fatalf("%s: %v", endpoint, err)
		}
	}
	for _, endpoint := range []string{"http://192.0.2.1:7419", "http://[2001:db8::1]:7419", "http://localhost:7419", "http://user:secret@127.0.0.1:7419", "ws://127.0.0.1:7419", "http://127.0.0.1:7419/?next=remote"} {
		if err := requireLocalControlEndpoint(endpoint); err == nil {
			t.Fatalf("accepted boot administration endpoint %s", endpoint)
		}
	}
}
