/* SPDX-License-Identifier: GPL-3.0-only */
#include "../ed25519/ed25519.h"
#include <openssl/evp.h>
#include <assert.h>
#include <stdio.h>
#include <string.h>

int main(void) {
    static const char domain[] = "STQR public credential v1";
    static const char nonce[] = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    static const char expected_public[] = "93ce7689471b47de075acc18ea9e6660f766770bb23701ed3cf0600a7600358d";
    static const char expected_signature[] = "bf83b49a7b37cf62d1bb5155c7a00dbfb40a8825940d4b70e47af448a7610b281b8f60cd5d414764f9b94b5738e842fab19d63dead9a01dd3ca407c397478901";
    unsigned char salt[sizeof(domain)+16], material[64], public_key[32], private_key[64], signature[64];
    char message[sizeof("challenge=STQR auth v1")+sizeof("alice")+sizeof(nonce)];
    char encoded_public[65], encoded_signature[129];
    for (unsigned i=0;i<16;i++) salt[sizeof(domain)+i]=(unsigned char)i;
    memcpy(salt,domain,sizeof(domain));
    assert(PKCS5_PBKDF2_HMAC("secret-password",15,salt,sizeof(salt),200000,EVP_sha256(),64,material)==1);
    ed25519_create_keypair(public_key,private_key,material);
    memcpy(message,"challenge=STQR auth v1",sizeof("challenge=STQR auth v1"));
    memcpy(message+sizeof("challenge=STQR auth v1"),"alice",sizeof("alice"));
    memcpy(message+sizeof("challenge=STQR auth v1")+sizeof("alice"),nonce,64);
    ed25519_sign(signature,(const unsigned char *)message,sizeof("challenge=STQR auth v1")+sizeof("alice")+64,public_key,private_key);
    for (unsigned i=0;i<32;i++) sprintf(encoded_public+2*i,"%02x",public_key[i]);
    for (unsigned i=0;i<64;i++) sprintf(encoded_signature+2*i,"%02x",signature[i]);
    assert(!strcmp(encoded_public,expected_public));
    assert(!strcmp(encoded_signature,expected_signature));
    puts("kernel Ed25519 vector matches Go and browser");
    return 0;
}
