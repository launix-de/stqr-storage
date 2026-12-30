/* SPDX-License-Identifier: GPL-3.0-only */
#ifndef STQR_PORT_H
#define STQR_PORT_H
#include "stqr.h"
#ifdef __KERNEL__
#include <linux/string.h>
#include <linux/errno.h>
#include <linux/kernel.h>
#else
#include <string.h>
#include <errno.h>
#include <stdio.h>
#endif
/* The core has no OS socket, allocator, crypto or threading dependencies.
 * Userspace and kernel supply these operations. I/O returns exact bytes or errno.
 */
/* Reserved internal result: sq_send rejected the complete frame before any
 * byte could reach the transport. Only a port that proves this may return it.
 * Ordinary errno (including EINTR) can follow partial delivery and is ambiguous.
 * Never return this from recv, or after a transport worker has been dispatched. */
#define SQ_SEND_NOT_SUBMITTED (-4096)
struct stqr_socket;
void *sq_alloc(size_t n);
void sq_free(void *p);
void sq_secret_free(void *p, size_t n);
int sq_random(void *p, size_t n);
int sq_hash(unsigned bits, const void *p, size_t n, stqr_u8 *out);
int sq_hmac_sha256(const void *key, size_t key_len, const void *data,
                   size_t data_len, stqr_u8 out[32]);
int sq_open_bucket_key(const char *password, const char *credential,
                       const char *packed_hex, stqr_u8 out[32]);
/* Owned by one client. Each operation has independent nonce and digest state. */
struct sq_bucket_crypto {
#ifdef __KERNEL__
    struct crypto_shash *id;
    struct crypto_aead *data;
#else
    struct evp_md_ctx_st *id;
    struct evp_cipher_ctx_st *cipher[2];
#endif
};
int sq_bucket_crypto_init(struct sq_bucket_crypto *, const stqr_u8 data[32],
                          const stqr_u8 id[32]);
void sq_bucket_crypto_free(struct sq_bucket_crypto *);
int sq_id_digest(const struct sq_bucket_crypto *, const void *, size_t, stqr_u8 out[32]);
int sq_aes256gcm(const struct sq_bucket_crypto *crypto, const stqr_u8 nonce[12],
                 const void *aad, size_t aad_len, const void *input,
                 size_t length, stqr_u8 *output, stqr_u8 tag[16],
                 int decrypt);
/* Derive the signing key locally; neither the password nor seed crosses the wire. */
int sq_auth_sign(const char *password, const stqr_u8 salt[16],
                 const void *message, size_t message_len, stqr_u8 signature[64]);
int sq_connect(struct stqr_socket **out, const char *host, unsigned port, unsigned ms);
int sq_udp_enabled(void);
int sq_udp_start(struct stqr_socket *, unsigned, const stqr_u8 key[32]);
int sq_udp_next(struct stqr_socket *, stqr_u8 **, size_t *);
int sq_send(struct stqr_socket *, const void *, size_t);
int sq_recv(struct stqr_socket *, void *, size_t);
/* Nonblocking receive: positive actual bytes, -EAGAIN idle, EOF/error negative.
 * Never wait for the requested length; n must be nonzero. */
int sq_recv_some(struct stqr_socket *, void *, size_t);
/* Earliest pending reply, partial-frame inactivity or retry wakeup. Zero
 * cancels. Event-loop ports may check time on poll; kernel wakes existing ready
 * work. Cancellation must finish before socket memory is freed. */
void sq_receive_deadline(struct stqr_socket *, unsigned ms);
/* Wait for readable bytes or disconnect: 0 timeout, 1 ready, negative errno. */
int sq_wait(struct stqr_socket *, unsigned ms);
/* Monotonic retry budget and interruptible backoff; neither touches framing. */
stqr_u64 sq_now_ms(void);
int sq_pause(unsigned ms);
void sq_disconnect(struct stqr_socket *);
void sq_set_readable(struct stqr_socket *, void (*)(void *), void *);
#endif
