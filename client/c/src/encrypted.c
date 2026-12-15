/* SPDX-License-Identifier: GPL-3.0-only */
/* Shared between the POSIX client and the kernel module via core.c. */

static int sq_id_key(const stqr_u8 bucket_key[32], stqr_u8 id_key[32])
{
    static const char domain[] = "STQR id v1";
    return sq_hmac_sha256(bucket_key, 32, domain, sizeof(domain)-1, id_key);
}

/* A balanced permutation of the entire 256-bit object-ID space. The caller
 * encrypts before sending IDs and decrypts after receiving listed IDs. */
static int sq_crypt_id(const struct sq_bucket_crypto *crypto, const stqr_u8 input[32],
                       stqr_u8 output[32], int reverse)
{
    static const char domain[] = "STQR id round v1";
    stqr_u8 halves[32], message[sizeof(domain)-1+1+16], digest[32];
    int err = 0;
    memcpy(halves, input, 32);
    memcpy(message, domain, sizeof(domain)-1);
    for (unsigned step = 0; step < 8; step++) {
        unsigned round = reverse ? 7-step : step;
        stqr_u8 *left = halves, *right = halves+16;
        message[sizeof(domain)-1] = (stqr_u8)round;
        memcpy(message+sizeof(domain), reverse ? left : right, 16);
        err = sq_id_digest(crypto, message, sizeof(message), digest);
        if (err) break;
        if (reverse) {
            stqr_u8 old_left[16];
            memcpy(old_left, left, 16);
            for (unsigned j = 0; j < 16; j++) left[j] = right[j] ^ digest[j];
            memcpy(right, old_left, 16);
        } else {
            stqr_u8 old_right[16];
            memcpy(old_right, right, 16);
            for (unsigned j = 0; j < 16; j++) right[j] = left[j] ^ digest[j];
            memcpy(left, old_right, 16);
        }
    }
    if (!err) memcpy(output, halves, 32);
    memset(halves, 0, sizeof(halves));
    memset(message, 0, sizeof(message));
    memset(digest, 0, sizeof(digest));
    return err;
}

#define SQ_PLAIN_BLOCK 4096U
#define SQ_FRAME_OVERHEAD 28U
#define SQ_CIPHER_BLOCK (SQ_PLAIN_BLOCK + SQ_FRAME_OVERHEAD)

static int sq_frame_crypt(const struct sq_bucket_crypto *crypto, const stqr_u8 id[32],
                          stqr_u64 index, const stqr_u8 *input, size_t length,
                          stqr_u8 *output, int decrypt)
{
    static const char domain[] = "STQR object v1";
    stqr_u8 aad[sizeof(domain)+32+8];
    size_t i;
    if ((!decrypt && length > SQ_PLAIN_BLOCK) ||
        (decrypt && (length < SQ_FRAME_OVERHEAD ||
                     length > SQ_CIPHER_BLOCK)))
        return -EBADMSG;
    memcpy(aad, domain, sizeof(domain));
    memcpy(aad+sizeof(domain), id, 32);
    for (i = 0; i < 8; i++)
        aad[sizeof(domain)+32+i] = (stqr_u8)(index >> (8*i));
    if (decrypt)
        return sq_aes256gcm(crypto, input, aad, sizeof(aad),
                            input+12, length-SQ_FRAME_OVERHEAD, output,
                            (stqr_u8 *)(input+length-16), 1);
    if (sq_random(output, 12)) return -EIO;
    return sq_aes256gcm(crypto, output, aad, sizeof(aad), input, length,
                        output+12, output+12+length, 0);
}

static int sq_plain_length(stqr_u64 cipher_length, stqr_u64 *plain_length)
{
    stqr_u64 full = cipher_length/SQ_CIPHER_BLOCK;
    stqr_u64 remainder = cipher_length%SQ_CIPHER_BLOCK;
    if (!cipher_length || (remainder && remainder < SQ_FRAME_OVERHEAD) ||
        full > (~(stqr_u64)0 - SQ_PLAIN_BLOCK)/SQ_PLAIN_BLOCK)
        return -EBADMSG;
    *plain_length = full*SQ_PLAIN_BLOCK +
                    (remainder ? remainder-SQ_FRAME_OVERHEAD : 0);
    return 0;
}

static int sq_cipher_length(stqr_u64 plain_length, stqr_u64 *cipher_length)
{
    stqr_u64 blocks=plain_length ? (plain_length-1)/SQ_PLAIN_BLOCK+1 : 1;
    if(blocks>(~(stqr_u64)0-plain_length)/SQ_FRAME_OVERHEAD)return -E2BIG;
    *cipher_length=plain_length+blocks*SQ_FRAME_OVERHEAD;
    return 0;
}

static int sq_encrypt_value(const struct sq_bucket_crypto *crypto, const stqr_u8 id[32],
                            const void *input, size_t length,
                            stqr_u8 **output, size_t *output_length)
{
    size_t blocks, total, at = 0;
    const stqr_u8 *plain = input;
    stqr_u8 *wire;
    if (length && !input) return -EINVAL;
    blocks = length ? (length-1)/SQ_PLAIN_BLOCK+1 : 1;
    if (blocks > (SIZE_MAX-length)/SQ_FRAME_OVERHEAD) return -E2BIG;
    total = length + blocks*SQ_FRAME_OVERHEAD;
    if (total > STQR_BUFFER_LIMIT) return -E2BIG;
    wire = sq_alloc(total);
    if (!wire) return -ENOMEM;
    for (size_t index = 0; index < blocks; index++) {
        size_t n = length-index*SQ_PLAIN_BLOCK;
        if (n > SQ_PLAIN_BLOCK) n = SQ_PLAIN_BLOCK;
        int err = sq_frame_crypt(crypto,id,index,n ? plain+index*SQ_PLAIN_BLOCK : NULL,
                                  n,wire+at,0);
        if (err) { sq_secret_free(wire,total); return err; }
        at += n+SQ_FRAME_OVERHEAD;
    }
    *output=wire;*output_length=total;return 0;
}

static int sq_decrypt_frames(const struct sq_bucket_crypto *crypto, const stqr_u8 id[32],
                            stqr_u64 index, const void *input, size_t length,
                            stqr_u8 **output, size_t *output_length)
{
    const stqr_u8 *wire = input;
    stqr_u64 plain_length;
    stqr_u8 *plain;
    size_t at=0, written=0;
    int err=sq_plain_length(length,&plain_length);
    if (err || plain_length>STQR_BUFFER_LIMIT) return err ? err : -E2BIG;
    plain=sq_alloc((size_t)plain_length);
    if (!plain) return -ENOMEM;
    while (at<length) {
        size_t n=length-at;
        if (n>SQ_CIPHER_BLOCK) n=SQ_CIPHER_BLOCK;
        err=sq_frame_crypt(crypto,id,index,wire+at,n,plain+written,1);
        if (err) { sq_secret_free(plain,(size_t)plain_length); return err; }
        at+=n;written+=n-SQ_FRAME_OVERHEAD;index++;
    }
    *output=plain;*output_length=written;return 0;
}

static int sq_decrypt_value(const struct sq_bucket_crypto *crypto, const stqr_u8 id[32],
                            const void *input, size_t length,
                            stqr_u8 **output, size_t *output_length)
{
    return sq_decrypt_frames(crypto,id,0,input,length,output,output_length);
}

/* One range reply supplies both the object length and all intersecting frames.
 * Keep the absolute index for the authenticated data of each frame. */
struct sq_read_window {
    stqr_u64 start, size;
};

static struct sq_read_window sq_plan_range(stqr_u64 off, stqr_u64 len)
{
    const stqr_u64 max = ~(stqr_u64)0;
    stqr_u64 first = off / SQ_PLAIN_BLOCK, blocks;
    struct sq_read_window w = {0, SQ_CIPHER_BLOCK};
    /* No representable ciphertext can cover an overflowing frame offset.
     * Read frame zero to authenticate an empty result and obtain the length. */
    if (!len || first > max / SQ_CIPHER_BLOCK) return w;
    w.start = first * SQ_CIPHER_BLOCK;
    blocks = (off + len - 1) / SQ_PLAIN_BLOCK - first + 1;
    w.size = blocks > STQR_BUFFER_LIMIT / SQ_CIPHER_BLOCK ?
             STQR_BUFFER_LIMIT : blocks * SQ_CIPHER_BLOCK;
    if (w.size > max - w.start) w.size = max - w.start;
    return w;
}

static int sq_open_window(const struct sq_bucket_crypto *crypto, const stqr_u8 id[32],
                          struct sq_read_window w, stqr_u64 off, stqr_u64 len,
                          const void *wire, size_t n, stqr_info *info,
                          void **out, size_t *actual)
{
    stqr_u64 total, wanted, remaining;
    size_t skip = off % SQ_PLAIN_BLOCK, decoded;
    stqr_u8 *plain;
    int err = sq_plain_length(info->length, &total);
    if (err || (info->length > SQ_FRAME_OVERHEAD &&
                info->length % SQ_CIPHER_BLOCK == SQ_FRAME_OVERHEAD))
        return -EBADMSG;
    if (w.start > info->length) return -EPROTO;
    remaining = info->length - w.start;
    if (n != (remaining < w.size ? remaining : w.size)) return -EPROTO;
    wanted = off < total ? total - off : 0;
    if (wanted > len) wanted = len;
    /* A past-EOF probe may race a grow. Never return bytes from frame zero
     * for a request that belongs to a different frame. */
    if (wanted && w.start / SQ_CIPHER_BLOCK != off / SQ_PLAIN_BLOCK)
        return -EAGAIN;
    if (wanted > STQR_BUFFER_LIMIT - skip ||
        (remaining > w.size && n % SQ_CIPHER_BLOCK)) return -E2BIG;
    if (!n) {
        if (wanted) return -EPROTO;
        info->length = total;
        return 0;
    }
    err = sq_decrypt_frames(crypto,id,w.start / SQ_CIPHER_BLOCK,wire,n,&plain,&decoded);
    if (err) return err;
    if (wanted && (skip > decoded || wanted > decoded - skip)) {
        sq_secret_free(plain,decoded);
        return -EPROTO;
    }
    if (wanted == decoded && wanted) {
        *out = plain;
    } else {
        if (wanted) {
            *out = sq_alloc((size_t)wanted);
            if (*out) memcpy(*out,plain + skip,(size_t)wanted);
        }
        sq_secret_free(plain,decoded);
        if (wanted && !*out) return -ENOMEM;
    }
    info->length = total;
    *actual = (size_t)wanted;
    return 0;
}
