# Encrypted buckets

An encrypted user bucket stores ciphertext only. The client library translates
object IDs and encrypts object values before sending ordinary object operations.
The server stores an `encrypted` flag and a `packed_key` with each grant; it
cannot unwrap the bucket key. Raw buckets retain their existing wire format.

## Keys and grants

Each encrypted bucket has an independent random 32-byte AES key. The dashboard
generates it in browser JavaScript when the first grant is added. A grant's
`packed_key` is the lowercase hexadecimal encoding of the version-1 frame
produced by `SealForCredential` for the target user's `stqr-pk1` public
credential. Adding another decrypting grant requires the password of an existing granted
user in the browser so that the dashboard can unwrap the bucket key and seal it
to the new user's public credential. The browser discards the password after
the operation and caches the unwrapped key until logout or session expiry.
Removing a grant revokes server access; it
does not erase copies of data that the user previously downloaded. The last
grant cannot be removed while the bucket exists.

An explicit empty packed key grants a ciphertext-only view for raw clients.
In the dashboard, select **Nur Chiffretext (Backup)** before assigning permissions.
To upgrade an existing raw grant, choose **Entschlüsselung freigeben**. The
browser uses an existing decrypting grant to wrap the same bucket key for the
recipient, preserving their permissions. If no such grant remains, restore an
original key envelope first.
Omitting the field when editing permissions preserves the existing envelope.
Password rotation skips empty envelopes. Keep recovery grants independently
of the backup account. See [pull backups](../tools/stqr-backup/README.md).

Changing a user's password changes their public credential. The dashboard asks
for the old and new passwords, opens the user's existing packed keys in browser
JavaScript, repacks them for the new credential, and then changes the account
credential. An interrupted attempt can be resumed with both passwords.
Clones and COW copies retain the key and packed grants. S3 access to encrypted
buckets is refused.

## Object format version 1

An object ID is encrypted with an eight-round Feistel permutation over two
16-byte halves. The round key is HMAC-SHA256(bucket key, `STQR id v1`); each
round uses the first 16 bytes of HMAC-SHA256(round key,
`STQR id round v1` || round byte || right half). All wire operations, including
subscriptions and listing cursors, use the encrypted ID. The client exposes the
original ID. List order follows encrypted IDs, so returned clear IDs are not
necessarily sorted by clear ID.

Values are AES-256-GCM blocks of at most 4,096 plaintext bytes. Each frame is
`nonce:12 || ciphertext || tag:16`. A full frame is 4,124
bytes; only the final frame can be short. An empty object has one 28-byte
frame. The associated data is `STQR object v1\0 || clear_object_id:32 ||
block_index:u64le`. The client authenticates a complete frame before returning
any of its plaintext. Invalid frames fail closed.

Ranged reads translate clear offsets to frame offsets. A put that replaces
complete frames encrypts and writes them directly. Partial-frame writes and
appends read and decrypt the affected frames, then use conditional object
writes against the old ciphertext and retry on a CAS conflict. A multi-block
write may complete a prefix before an error. CAS operations keep their atomic
compare-and-swap behavior by comparing and replacing all affected ciphertext
frames in one generic CAS.

Truncating a large object across an encryption-block boundary may require
several ordinary operations. The client cuts at a complete ciphertext-frame
boundary with an existing length and byte comparison, then appends the
re-encrypted final frame. Each published intermediate object remains readable;
a conflict restarts from the current object state.

## Bootstrap

Create the first administrator's public credential on a client machine with
`stqr-keygen` and pass it to the new server as `--bootstrap-public-key`. Keep the
password on the client. A new server does not generate or retain a user's
password or private key.
