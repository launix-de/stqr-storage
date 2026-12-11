# Encrypting an existing bucket

This document records the migration contract for an existing raw bucket.

## Required outcome

- The original bucket name and externally visible bucket ID refer to the new
  encrypted bucket after conversion.
- The old raw bucket is isolated under `original-name-encrypting` while its
  objects are copied. Existing sessions cannot read or write it after the
  migration starts.
- The existing raw source remains plaintext until confidential deletion
  completes. Only the client handles the new bucket AES key and plaintext-to-
  ciphertext transformation; the destination holds encrypted objects and
  packed grants.
- Every original object ID and payload is transformed by the encrypted client.
  A server-side COW clone cannot perform this transformation.
- A crash at any step leaves a resumable state. A plaintext source remains
  available until the client has verified all copied objects and their durability.
- Confidential deletion must overwrite the retired plaintext on every volume
  and replica before reporting completion. Removing catalog entries or freeing
  extents alone is insufficient.

## Ordering

1. Establish an administrative migration record and fence all old sessions and
   writes. Capture the old bucket's ID, name, policy, format, and grants.
   Reserve the temporary name and ID.
2. Rename the old bucket, create a temporary raw bucket, and copy the old
   bucket into it through ordinary bucket operations. Delete the old bucket
   and release its ID after server cleanup finishes. This step only moves the
   plaintext source so that the original ID becomes available.
3. Create an encrypted destination under the original ID and name. The
   dashboard derives one chosen granted user's private key locally, generates
   a fresh AES key, and packs it for every retained grant using public keys.
4. Page through the raw source using a client connection, encrypt each object
   with the encrypted client, write and durably confirm it in the destination,
   and record progress. Re-read and verify completed objects before advancing
   the cursor. A retry must be able to distinguish a completed write from an
   unknown outcome.
5. After a complete verified pass, confidentially delete the temporary bucket
   on all members. Report completion only when every required overwrite and
   persistence barrier succeeds.

The server does not inspect or transform object contents for encryption. Its
ordinary bucket copy and deletion machinery determines how shared physical
data is retained and released. The encrypted client sees the destination as a
normal bucket and writes encrypted object IDs and payloads there.

If the migration is interrupted, the dashboard resumes from the persistent
record. It must not infer completion from an absent or inaccessible object.
