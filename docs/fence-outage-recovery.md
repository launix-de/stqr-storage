# Explicit fences during temporary owner outages

An ordinary accepted mutation confirms visibility; an explicit fence confirms
its persistence. Losing the owner connection does not authorize either a new
mutation identity or success for an unproved prefix.

Explicit fence code must distinguish temporary failure of the fence itself from
a deferred failure of an earlier unacknowledged mutation. Retrying a fence may
recover the former. It must preserve and report the latter. In particular,
retrying a 503 fence until a later empty fence succeeds cannot erase a failed
write from the original cut.

The client retains the original admitted cut and boot-qualified commit marks
while waiting. Existing per-owner receipt coalescing may require proving a
larger prefix; retries never weaken that proof or retire later local work.
The operation observes the caller's cancellation or existing SDK deadline.
Transport recovery may authenticate a replacement connection and ask the owner
to certify an acknowledged old prefix; an empty fence on a new socket cannot
stand in for that proof. Revoked authorization, lost/unprovable epochs, unknown
mutation outcomes and malformed replies remain errors.

C asynchronous callers continue driving the normal poll/owner-reconnect loop.
The SDK retains the original fence callback and proof targets across socket
replacement, so a consumer needs no fence-specific retry. A synchronous C Sync
keeps its configured budget across reconnect and repeated-503 backoff; closing
the client cancels queued
asynchronous fences. Existing handling of a completely silent asynchronous
request is not broadened by this change.

This applies to the existing Go, C and JavaScript SDKs. There is no Rust SDK in
this repository. These changes add no wire operation or on-disk format and no
implicit persistence fence to an ordinary write.

## Incident and scope

During the December 1 investigation, the guest reported a vda write error,
followed by an aborted ext4 journal. The superblock recorded eight EIO errors;
its configured error behavior was Continue. A working SSH session therefore
does not show that the system filesystem remains healthy. Transfer services
were paused; no filesystem repair or guest reboot is part of this source change.

An isolated real-SDK/NBD wire regression reproduces guest EIO when a fence is
rejected once with 503. The production NBD backend error was not captured, so
this regression does not establish that the same status caused the live error.
Heavy backend reads with low useful bucket throughput were also observed; this
fence fix does not claim to resolve that separate metadata/I/O amplification.
