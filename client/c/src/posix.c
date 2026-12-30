/* SPDX-License-Identifier: GPL-3.0-only */
#define _POSIX_C_SOURCE 200809L
#include "port.h"
#include <stdlib.h>
#include <unistd.h>
#include <netdb.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <poll.h>
#include <time.h>
#include <fcntl.h>
#include <limits.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/rand.h>
#include <openssl/crypto.h>
struct stqr_socket { int fd; struct sq_udp *udp; };
#include "udp.h"

int sq_udp_enabled(void) {
    const char *e=getenv("STQR_UDP_GET");
    return e && !strcmp(e,"1");
}
static int udp_mac(struct sq_udp *u,const void *a,size_t n,const void *b,size_t len,stqr_u8 *digest) {
    size_t size=32;
    return EVP_MD_CTX_copy_ex(u->mac,u->initial)==1 &&
        (!len || EVP_DigestSignUpdate(u->mac,"\1",1)==1) && EVP_DigestSignUpdate(u->mac,a,n)==1 && (!len || EVP_DigestSignUpdate(u->mac,b,len)==1) &&
        EVP_DigestSignFinal(u->mac,digest,&size)==1 && size==32 ? 0 : -EIO;
}
static int udp_read(struct sq_udp *u,void *h,size_t n,void *p,size_t len,int peek) {
    struct iovec vec[]={{h,n},{p,len}};
    struct msghdr m={.msg_iov=vec,.msg_iovlen=len?2:1};
    ssize_t got=recvmsg(u->fd,&m,MSG_DONTWAIT|MSG_TRUNC|(peek?MSG_PEEK:0));
    return got<0?-errno:(int)got;
}
static int udp_write(struct sq_udp *u,void *p,size_t n) {
    return send(u->fd,p,n,MSG_DONTWAIT)==(ssize_t)n ? 0 : -EIO;
}
static void udp_close(struct sq_udp *u) {
    if (!u) return;
    if (u->fd>=0) close(u->fd);
    EVP_MD_CTX_free(u->mac);
    EVP_MD_CTX_free(u->initial);
    udp_free(u);
}
int sq_udp_start(struct stqr_socket *s,unsigned port,const stqr_u8 key[32]) {
    struct sockaddr_in addr;
    socklen_t len=sizeof(addr);
    struct sq_udp *u;
    int size=4<<20;
    if (s->udp || getpeername(s->fd,(struct sockaddr *)&addr,&len) || addr.sin_family!=AF_INET) return -EINVAL;
    u=sq_alloc(sizeof(*u));
    if (!u) return -ENOMEM;
    addr.sin_port=htons(port);
    u->fd=socket(AF_INET,SOCK_DGRAM|SOCK_CLOEXEC,0);
    u->mac=EVP_MD_CTX_new();
    u->initial=EVP_MD_CTX_new();
    EVP_PKEY *pkey=EVP_PKEY_new_raw_private_key(EVP_PKEY_HMAC,NULL,key,32);
    int initialized=u->initial && pkey && EVP_DigestSignInit(u->initial,NULL,EVP_sha256(),NULL,pkey)==1;
    EVP_PKEY_free(pkey);
    if (!u->mac || !initialized || u->fd<0 || connect(u->fd,(struct sockaddr *)&addr,len)) goto fail;
    setsockopt(u->fd,SOL_SOCKET,SO_RCVBUF,&size,sizeof(size));
    unsigned mtu=0;
#ifdef IP_MTU
    len=sizeof(mtu);
    if (getsockopt(u->fd,IPPROTO_IP,IP_MTU,&mtu,&len)) mtu=0;
#endif
    if (udp_hello(u,mtu)) goto fail;
    s->udp=u;
    return 0;
fail:
    udp_close(u);
    return -EIO;
}

void *sq_alloc(size_t n) { return calloc(1, n ? n : 1); }
void sq_free(void *p) { free(p); }
void sq_secret_free(void *p, size_t n) { if (p) { OPENSSL_cleanse(p, n); free(p); } }
int sq_random(void *p, size_t n) { return n <= 0x7fffffff && RAND_bytes(p, (int)n) == 1 ? 0 : -EIO; }
int sq_hash(unsigned bits, const void *p, size_t n, stqr_u8 *out) {
    unsigned len = 0;
    return EVP_Digest(p, n, out, &len, bits == 160 ? EVP_sha1() : EVP_sha256(), NULL) == 1 ? 0 : -EIO;
}
int sq_hmac_sha256(const void *key, size_t key_len, const void *data,
                   size_t data_len, stqr_u8 out[32]) {
    unsigned length = 0;
    if (key_len > INT_MAX || data_len > INT_MAX) return -E2BIG;
    return HMAC(EVP_sha256(), key, (int)key_len, data, data_len, out,
                &length) && length == 32 ? 0 : -EIO;
}
static int sq_unhex_exact(const char *text, size_t chars, unsigned char *out) {
    for (size_t i = 0; i < chars; i += 2) {
        int hi = text[i] >= '0' && text[i] <= '9' ? text[i]-'0' :
                 text[i] >= 'a' && text[i] <= 'f' ? text[i]-'a'+10 : -1;
        int lo = text[i+1] >= '0' && text[i+1] <= '9' ? text[i+1]-'0' :
                 text[i+1] >= 'a' && text[i+1] <= 'f' ? text[i+1]-'a'+10 : -1;
        if (hi < 0 || lo < 0) return -EINVAL;
        out[i/2] = (unsigned char)((hi << 4) | lo);
    }
    return 0;
}
int sq_open_bucket_key(const char *password, const char *credential,
                       const char *packed_hex, stqr_u8 out[32]) {
    static const char prefix[] = "stqr-pk1:";
    static const char kdf_domain[] = "STQR public credential v1";
    static const char seal_domain[] = "STQR sealed credential v1";
    unsigned char salt[16], recipient[32], frame[93], material[64],
                  derived_public[32], secret[32], prk[32], aes_key[32];
    unsigned char kdf_salt[sizeof(kdf_domain)+16];
    unsigned char info[sizeof(seal_domain)+64+1];
    EVP_PKEY *private_key = NULL, *peer_key = NULL;
    EVP_PKEY_CTX *derive = NULL;
    EVP_CIPHER_CTX *cipher = NULL;
    size_t n = 32;
    unsigned hmac_len = 0;
    int amount = 0, final_amount = 0, err = -EBADMSG;
    if (!password || !credential || !packed_hex || !out ||
        strncmp(credential, prefix, sizeof(prefix)-1) ||
        strlen(credential) != sizeof(prefix)-1+32+1+64+1+64 ||
        credential[sizeof(prefix)-1+32] != ':' ||
        credential[sizeof(prefix)-1+32+1+64] != ':' ||
        strlen(packed_hex) != sizeof(frame)*2 || !*password)
        return -EINVAL;
    if (sq_unhex_exact(credential+sizeof(prefix)-1, 32, salt) ||
        sq_unhex_exact(credential+sizeof(prefix)-1+32+1+64+1, 64, recipient) ||
        sq_unhex_exact(packed_hex, sizeof(frame)*2, frame) || frame[0] != 1)
        return -EINVAL;
    memcpy(kdf_salt, kdf_domain, sizeof(kdf_domain));
    memcpy(kdf_salt+sizeof(kdf_domain), salt, sizeof(salt));
    if (PKCS5_PBKDF2_HMAC(password, (int)strlen(password), kdf_salt,
                          sizeof(kdf_salt), 200000, EVP_sha256(),
                          sizeof(material), material) != 1) goto out;
    private_key = EVP_PKEY_new_raw_private_key(EVP_PKEY_X25519, NULL, material+32, 32);
    peer_key = EVP_PKEY_new_raw_public_key(EVP_PKEY_X25519, NULL, frame+1, 32);
    if (!private_key || !peer_key || EVP_PKEY_get_raw_public_key(private_key, derived_public, &n) != 1 ||
        n != 32 || CRYPTO_memcmp(derived_public, recipient, 32)) goto out;
    derive = EVP_PKEY_CTX_new(private_key, NULL);
    if (!derive || EVP_PKEY_derive_init(derive) != 1 ||
        EVP_PKEY_derive_set_peer(derive, peer_key) != 1 ||
        EVP_PKEY_derive(derive, secret, &n) != 1 || n != 32) goto out;
    /* HKDF-SHA256 with empty salt: extract, then one 32-byte expand block. */
    unsigned char zero_salt[32] = {0};
    if (!HMAC(EVP_sha256(), zero_salt, 32, secret, 32, prk, &hmac_len) || hmac_len != 32) goto out;
    memcpy(info, seal_domain, sizeof(seal_domain));
    memcpy(info+sizeof(seal_domain), frame+1, 32);
    memcpy(info+sizeof(seal_domain)+32, recipient, 32);
    info[sizeof(info)-1] = 1;
    if (!HMAC(EVP_sha256(), prk, 32, info, sizeof(info), aes_key, &hmac_len) || hmac_len != 32) goto out;
    cipher = EVP_CIPHER_CTX_new();
    if (!cipher || EVP_DecryptInit_ex(cipher, EVP_aes_256_gcm(), NULL, NULL, NULL) != 1 ||
        EVP_CIPHER_CTX_ctrl(cipher, EVP_CTRL_GCM_SET_IVLEN, 12, NULL) != 1 ||
        EVP_DecryptInit_ex(cipher, NULL, NULL, aes_key, frame+33) != 1 ||
        EVP_DecryptUpdate(cipher, NULL, &amount, frame, 33) != 1 ||
        EVP_DecryptUpdate(cipher, out, &amount, frame+45, 32) != 1 || amount != 32 ||
        EVP_CIPHER_CTX_ctrl(cipher, EVP_CTRL_GCM_SET_TAG, 16, frame+77) != 1 ||
        EVP_DecryptFinal_ex(cipher, out+amount, &final_amount) != 1 || final_amount != 0) {
        OPENSSL_cleanse(out, 32);
        goto out;
    }
    err = 0;
out:
    OPENSSL_cleanse(material, sizeof(material));
    OPENSSL_cleanse(secret, sizeof(secret));
    OPENSSL_cleanse(prk, sizeof(prk));
    OPENSSL_cleanse(aes_key, sizeof(aes_key));
    EVP_CIPHER_CTX_free(cipher);
    EVP_PKEY_CTX_free(derive);
    EVP_PKEY_free(peer_key);
    EVP_PKEY_free(private_key);
    return err;
}
int sq_bucket_crypto_init(struct sq_bucket_crypto *ctx, const stqr_u8 data[32],
                          const stqr_u8 id[32]) {
    EVP_PKEY *mac = EVP_PKEY_new_mac_key(EVP_PKEY_HMAC, NULL, id, 32);
    memset(ctx, 0, sizeof(*ctx));
    ctx->id = EVP_MD_CTX_new();
    if (!mac || !ctx->id ||
        EVP_DigestSignInit(ctx->id, NULL, EVP_sha256(), NULL, mac) != 1)
        goto fail;
    for (int enc = 0; enc < 2; enc++) {
        EVP_CIPHER_CTX *cipher = ctx->cipher[enc] = EVP_CIPHER_CTX_new();
        if (!cipher ||
            EVP_CipherInit_ex(cipher, EVP_aes_256_gcm(), NULL, NULL, NULL, enc) != 1 ||
            EVP_CIPHER_CTX_ctrl(cipher, EVP_CTRL_GCM_SET_IVLEN, 12, NULL) != 1 ||
            EVP_CipherInit_ex(cipher, NULL, NULL, data, NULL, enc) != 1)
            goto fail;
    }
    EVP_PKEY_free(mac);
    return 0;
fail:
    EVP_PKEY_free(mac);
    sq_bucket_crypto_free(ctx);
    return -EIO;
}
void sq_bucket_crypto_free(struct sq_bucket_crypto *ctx) {
    EVP_MD_CTX_free(ctx->id);
    EVP_CIPHER_CTX_free(ctx->cipher[0]);
    EVP_CIPHER_CTX_free(ctx->cipher[1]);
    OPENSSL_cleanse(ctx, sizeof(*ctx));
}
int sq_id_digest(const struct sq_bucket_crypto *ctx, const void *data, size_t n,
                 stqr_u8 out[32]) {
    EVP_MD_CTX *op = EVP_MD_CTX_new();
    size_t size = 32;
    if (!op) return -ENOMEM;
    int ok = EVP_MD_CTX_copy_ex(op, ctx->id) == 1 &&
             EVP_DigestSign(op, out, &size, data, n) == 1 && size == 32;
    EVP_MD_CTX_free(op);
    return ok ? 0 : -EIO;
}

int sq_aes256gcm(const struct sq_bucket_crypto *crypto, const stqr_u8 nonce[12],
                 const void *aad, size_t aad_len, const void *input,
                 size_t length, stqr_u8 *output, stqr_u8 tag[16], int decrypt) {
    EVP_CIPHER_CTX *ctx = NULL;
    int amount, final_amount, err = -EIO;
    if (!crypto || !nonce || !aad || (length && (!input || !output)) ||
        !tag || aad_len > INT_MAX || length > INT_MAX) return -EINVAL;
    ctx = EVP_CIPHER_CTX_new();
    if (!ctx) return -ENOMEM;
    if (EVP_CIPHER_CTX_copy(ctx, crypto->cipher[!decrypt]) != 1 ||
        EVP_CipherInit_ex(ctx, NULL, NULL, NULL, nonce, !decrypt) != 1 ||
        EVP_CipherUpdate(ctx, NULL, &amount, aad, (int)aad_len) != 1 ||
        (length && EVP_CipherUpdate(ctx, output, &amount, input, (int)length) != 1))
        goto out;
    if (!length) amount = 0;
    if (amount != (int)length) goto out;
    if (decrypt && EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_SET_TAG, 16, tag) != 1)
        goto out;
    if (EVP_CipherFinal_ex(ctx, output ? output+amount : NULL, &final_amount) != 1 ||
        final_amount != 0) {
        err = decrypt ? -EBADMSG : -EIO;
        goto out;
    }
    if (!decrypt && EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_GET_TAG, 16, tag) != 1)
        goto out;
    err = 0;
out:
    if (err && decrypt && output) OPENSSL_cleanse(output, length);
    EVP_CIPHER_CTX_free(ctx);
    return err;
}
int sq_auth_sign(const char *password, const stqr_u8 salt[16],
                 const void *message, size_t message_len, stqr_u8 signature[64]) {
    static const char domain[] = "STQR public credential v1";
    unsigned char kdf_salt[sizeof(domain) + 16], material[64];
    EVP_PKEY *key = NULL;
    EVP_MD_CTX *ctx = NULL;
    size_t signature_len = 64;
    int err = -EIO;
    memcpy(kdf_salt, domain, sizeof(domain));
    memcpy(kdf_salt + sizeof(domain), salt, 16);
    if (PKCS5_PBKDF2_HMAC(password, (int)strlen(password), kdf_salt,
                          sizeof(kdf_salt), 200000, EVP_sha256(),
                          sizeof(material), material) != 1) goto out;
    key = EVP_PKEY_new_raw_private_key(EVP_PKEY_ED25519, NULL, material, 32);
    ctx = EVP_MD_CTX_new();
    if (!key || !ctx || EVP_DigestSignInit(ctx, NULL, NULL, NULL, key) != 1 ||
        EVP_DigestSign(ctx, signature, &signature_len, message, message_len) != 1 ||
        signature_len != 64) goto out;
    err = 0;
out:
    OPENSSL_cleanse(material, sizeof(material));
    EVP_MD_CTX_free(ctx);
    EVP_PKEY_free(key);
    return err;
}
int sq_connect(struct stqr_socket **out, const char *host, unsigned port, unsigned ms) {
    struct addrinfo hints = {0}, *list, *a;
    struct timeval tv;
    char service[8];
    int fd = -1, err = -ECONNREFUSED;
    *out = NULL;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_family = AF_UNSPEC;
    snprintf(service, sizeof(service), "%u", port);
    if (getaddrinfo(host, service, &hints, &list)) return -EHOSTUNREACH;
    for (a = list; a; a = a->ai_next) {
        struct pollfd pollfd;
        int soerr = 0;
        socklen_t slen = sizeof(soerr);
        fd = socket(a->ai_family, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (fd < 0) { err = -errno; continue; }
        const int queue_bytes = 4 << 20;
        (void)setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &queue_bytes, sizeof(queue_bytes));
        (void)setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &queue_bytes, sizeof(queue_bytes));
        if (fcntl(fd, F_SETFL, O_NONBLOCK) < 0) { err = -errno; close(fd); fd = -1; continue; }
        if (connect(fd, a->ai_addr, a->ai_addrlen) < 0 && errno != EINPROGRESS) { err = -errno; close(fd); fd = -1; continue; }
        pollfd.fd = fd; pollfd.events = POLLOUT; pollfd.revents = 0;
        if (poll(&pollfd, 1, (int)ms) <= 0 || getsockopt(fd, SOL_SOCKET, SO_ERROR, &soerr, &slen) || soerr) {
            err = soerr ? -soerr : -ETIMEDOUT; close(fd); fd = -1; continue;
        }
        if (fcntl(fd, F_SETFL, 0) < 0) { err = -errno; close(fd); fd = -1; continue; }
        /* A notification ACK followed by a small RPC must not wait for
         * delayed TCP ACKs. WebSocket frames are already sent contiguously. */
        { int on=1; if (setsockopt(fd,IPPROTO_TCP,TCP_NODELAY,&on,sizeof(on))) {
            err=-errno;close(fd);fd=-1;continue;
        } }
        tv.tv_sec = ms / 1000; tv.tv_usec = (ms % 1000) * 1000;
        if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv)) || setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv))) {
            err = -errno; close(fd); fd = -1; continue;
        }
        break;
    }
    freeaddrinfo(list);
    if (fd < 0) return err;
    *out = sq_alloc(sizeof(**out));
    if (!*out) { close(fd); return -ENOMEM; }
    (*out)->fd = fd;
    return 0;
}
int sq_send(struct stqr_socket *s, const void *p, size_t n) {
    const char *b = p;
    while (n) {
        ssize_t k = send(s->fd, b, n, MSG_NOSIGNAL);
        if (k < 0 && errno == EINTR) continue;
        if (k <= 0) return k ? -errno : -EPIPE;
        b += k; n -= (size_t)k;
    }
    return 0;
}
int sq_recv(struct stqr_socket *s, void *p, size_t n) {
    char *b = p;
    while (n) {
        ssize_t k = recv(s->fd, b, n, 0);
        if (k < 0 && errno == EINTR) continue;
        if (k <= 0) return k ? -errno : -ECONNRESET;
        b += k; n -= (size_t)k;
    }
    return 0;
}
int sq_recv_some(struct stqr_socket *s, void *p, size_t n) {
    ssize_t k;
    if(!n || n>0x7fffffff)return -EINVAL;
    do{k=recv(s->fd,p,n,MSG_DONTWAIT);}while(k<0&&errno==EINTR);
    return k>0?(int)k:k?-errno:-ECONNRESET;
}
/* Userspace's caller-owned event loop checks inactivity when it polls. */
void sq_receive_deadline(struct stqr_socket *s,unsigned ms){(void)s;(void)ms;}

void sq_disconnect(struct stqr_socket *s) { if (s) { udp_close(s->udp);close(s->fd); free(s); } }

int sq_wait(struct stqr_socket *s, unsigned ms) {
    struct pollfd p[] = {{.fd = s->fd, .events = POLLIN},{.fd=s->udp?s->udp->fd:-1,.events=POLLIN}};
    int n;
    if (ms > 3600000) return -EINVAL;
    do { n = poll(p, s->udp?2:1, (int)ms); } while (n < 0 && errno == EINTR);
    return n < 0 ? -errno : n ? 1 : 0;
}

stqr_u64 sq_now_ms(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return (stqr_u64)t.tv_sec*1000+t.tv_nsec/1000000; }
int sq_pause(unsigned ms) { struct timespec t = {ms/1000, (long)(ms%1000)*1000000}; return nanosleep(&t, NULL) ? -errno : 0; }

/* Userspace owns its event loop; stqr_poll performs the readiness wait. */
void sq_set_readable(struct stqr_socket *s, void (*ready)(void *), void *arg) { (void)s; (void)ready; (void)arg; }
