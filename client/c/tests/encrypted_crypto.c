/* SPDX-License-Identifier: GPL-3.0-only */
#include "port.h"
#include <assert.h>
#include <string.h>
#include <stdio.h>
#include "../src/encrypted.c"

static void decode(const char *hex, stqr_u8 *out, size_t n)
{
    for (size_t i = 0; i < n; i++) {
        unsigned value;
        assert(sscanf(hex + 2*i, "%2x", &value) == 1);
        out[i] = (stqr_u8)value;
    }
}

int main(void)
{
    const char *public_credential =
        "stqr-pk1:0102030405060708090a0b0c0d0e0f10:"
        "88d3be61151e3eef755907555494c32ad34d4f617202a99a83eee327ac9adaec:"
        "e1aabac7a9bc24d23781989f729278793ad572d776b095b6c014d9878b58d453";
    const char *packed =
        "0190da42dde0fd182d6b9517398b9ec4da59c1e6a238e193dadcc9e7eb2d399035"
        "e179dce1a34cbab59dd79e87444c610a8c93d2afaac3f0b8798da548dec5c1df0f"
        "213930b9f94483064a9c00228de53eec03e13f94ad5ef867267fce";
    stqr_u8 key[32], expected_key[32], id_key[32], clear[32], encrypted[32],
            expected_id[32], decrypted[32];
    decode("0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20",
           expected_key, 32);
    assert(sq_open_bucket_key("test-password", public_credential, packed, key) == 0);
    assert(!memcmp(key, expected_key, 32));
    assert(sq_open_bucket_key("wrong-password", public_credential, packed, key) != 0);
    struct sq_bucket_crypto crypto;
    assert(sq_id_key(expected_key, id_key) == 0);
    assert(sq_bucket_crypto_init(&crypto, expected_key, id_key) == 0);
    decode("00070e151c232a31383f464d545b626970777e858c939aa1a8afb6bdc4cbd2d9",
           clear, 32);
    decode("0f18e40a1735b2ec8b57a705b6ea91ad141ec8876bc89b6f603a9e01f93b8371",
           expected_id, 32);
    assert(sq_crypt_id(&crypto, clear, encrypted, 0) == 0);
    assert(!memcmp(encrypted, expected_id, 32));
    assert(sq_crypt_id(&crypto, encrypted, decrypted, 1) == 0);
    assert(!memcmp(decrypted, clear, 32));
    { stqr_u64 encoded=0;
      assert(!sq_cipher_length(0,&encoded)&&encoded==28);
      assert(!sq_cipher_length(4096,&encoded)&&encoded==4124);
      assert(!sq_cipher_length(4097,&encoded)&&encoded==4153); }
    stqr_u8 nonce[12] = {0}, tag[16], ciphertext[32], plaintext[32];
    const char aad[] = "STQR object v1\0";
    assert(sq_aes256gcm(&crypto, nonce, aad, sizeof(aad)-1,
                         clear, 32, ciphertext, tag, 0) == 0);
    assert(sq_aes256gcm(&crypto, nonce, aad, sizeof(aad)-1,
                         ciphertext, 32, plaintext, tag, 1) == 0);
    assert(!memcmp(plaintext, clear, 32));
    tag[0] ^= 1;
    assert(sq_aes256gcm(&crypto, nonce, aad, sizeof(aad)-1,
                         ciphertext, 32, plaintext, tag, 1) == -EBADMSG);
    stqr_u8 *wire=NULL,*opened=NULL;
    size_t wire_length=0,opened_length=0;
    assert(sq_encrypt_value(&crypto,clear,clear,32,&wire,&wire_length)==0);
    assert(wire_length==32+SQ_FRAME_OVERHEAD);
    assert(sq_decrypt_value(&crypto,clear,wire,wire_length,
                            &opened,&opened_length)==0);
    assert(opened_length==32 && !memcmp(opened,clear,32));
    sq_secret_free(opened,opened_length);opened=NULL;
    wire[wire_length-1]^=1;
    assert(sq_decrypt_value(&crypto,clear,wire,wire_length,
                            &opened,&opened_length)==-EBADMSG);
    sq_secret_free(wire,wire_length);
    assert(sq_encrypt_value(&crypto,clear,NULL,0,&wire,&wire_length)==0);
    assert(wire_length==SQ_FRAME_OVERHEAD);
    assert(sq_decrypt_value(&crypto,clear,wire,wire_length,
                            &opened,&opened_length)==0);
    assert(opened_length==0);
    sq_secret_free(opened,opened_length);
    sq_secret_free(wire,wire_length);
    stqr_u8 *large=sq_alloc(SQ_PLAIN_BLOCK+17);
    assert(large);
    for(size_t i=0;i<SQ_PLAIN_BLOCK+17;i++)large[i]=(stqr_u8)(i*13);
    assert(sq_encrypt_value(&crypto,clear,large,SQ_PLAIN_BLOCK+17,
                            &wire,&wire_length)==0);
    assert(wire_length==SQ_CIPHER_BLOCK+SQ_FRAME_OVERHEAD+17);
    assert(sq_decrypt_value(&crypto,clear,wire,wire_length,
                            &opened,&opened_length)==0);
    assert(opened_length==SQ_PLAIN_BLOCK+17 && !memcmp(opened,large,opened_length));
    {
        struct sq_read_window w = sq_plan_range(SQ_PLAIN_BLOCK+3, 42);
        stqr_info info = {.length=wire_length};
        size_t n = 0, tail = wire_length-SQ_CIPHER_BLOCK;
        void *part = NULL;
        assert(w.start == SQ_CIPHER_BLOCK && w.size == SQ_CIPHER_BLOCK);
        assert(sq_plan_range(4095,2).size == 2*SQ_CIPHER_BLOCK);
        assert(sq_plan_range(255*4096,4096).size == SQ_CIPHER_BLOCK);
        assert(sq_open_window(&crypto,clear,w,4099,42,wire+w.start,tail-1,
                              &info,&part,&n) == -EPROTO);
        wire[wire_length-1]^=1;
        assert(sq_open_window(&crypto,clear,w,4099,42,wire+w.start,tail,
                              &info,&part,&n) == -EBADMSG);
        assert(!part && !n);
        wire[wire_length-1]^=1;
        info.length=wire_length;
        assert(!sq_open_window(&crypto,clear,w,4099,42,wire+w.start,tail,
                               &info,&part,&n));
        assert(info.length==SQ_PLAIN_BLOCK+17 && n==14 && !memcmp(part,large+4099,n));
        sq_secret_free(part,n);
    }
    sq_secret_free(large,SQ_PLAIN_BLOCK+17);
    sq_secret_free(opened,opened_length);
    sq_secret_free(wire,wire_length);
    {
        /* Fixed nonce isolates the exact wire shape: 4096 bytes of plaintext
         * become nonce12 | ciphertext4096 | tag16, with no version byte. */
        stqr_u8 frame[SQ_CIPHER_BLOCK]={0},block[SQ_PLAIN_BLOCK]={0};
        stqr_u8 aad[sizeof("STQR object v1")+32+8]={0};
        memcpy(aad,"STQR object v1",sizeof("STQR object v1"));
        memcpy(aad+sizeof("STQR object v1"),clear,32);
        assert(SQ_PLAIN_BLOCK==4096 && SQ_CIPHER_BLOCK==4124);
        assert(sq_aes256gcm(&crypto,frame,aad,sizeof(aad),block,
                            sizeof(block),frame+12,frame+12+sizeof(block),0)==0);
        memset(block,0xa5,sizeof(block));
        assert(sq_frame_crypt(&crypto,clear,0,frame,sizeof(frame),block,1)==0);
        for(size_t i=0;i<sizeof(block);i++)assert(block[i]==0);
        assert(sq_frame_crypt(&crypto,clear,1,frame,sizeof(frame),block,1)==-EBADMSG);
    }
    {
        stqr_u8 vector_id[32],frame[31],plain[3],aad[sizeof("STQR object v1")+32+8]={0};
        for(size_t i=0;i<32;i++)vector_id[i]=(stqr_u8)i;
        decode("000102030405060708090a0b105262e11aa3c587a633f29b07c52b289a81c2",
               frame,sizeof(frame));
        assert(sq_frame_crypt(&crypto,vector_id,0,frame,sizeof(frame),plain,1)==0);
        assert(!memcmp(plain,"abc",3));
        memcpy(aad,"STQR object v1",sizeof("STQR object v1"));
        memcpy(aad+sizeof("STQR object v1"),vector_id,32);
        stqr_u8 generated[31];memcpy(generated,frame,12);
        assert(sq_aes256gcm(&crypto,generated,aad,sizeof(aad),"abc",3,
                            generated+12,generated+15,0)==0);
        assert(!memcmp(generated,frame,sizeof(frame)));
    }
    sq_bucket_crypto_free(&crypto);
    return 0;
}
