/* SPDX-License-Identifier: GPL-3.0-only */
/* Exercise the same sparse receive window compiled into kstqr. */
#include "../src/posix.c"
#include <assert.h>

static void fragment(struct sq_udp *u, int fd, unsigned i, int corrupt, char expected)
{
    stqr_u8 packet[48+1200]={0}, digest[32], *out=NULL;
    unsigned off=(i%2)*1200, len=off ? 1 : 1200;
    size_t size=0;
    stqr_u8 id='A'+i/2;
    udp_encode(packet+16,100+i);
    packet[24]=id;
    packet[42]=off>>8;
    packet[43]=(stqr_u8)off;
    packet[46]=1201>>8;
    packet[47]=(stqr_u8)1201;
    if (off) packet[48]=id+1;
    else {
        packet[48]=1;
        packet[49]=2;
        packet[51]=1;
        packet[52]=id;
    }
    assert(!udp_mac(u,packet+16,32,packet+48,len,digest));
    memcpy(packet,digest,16);
    if (corrupt) packet[0]^=1;
    if (send(fd,packet,48+len,0)!=(ssize_t)(48+len)) {perror("send");abort();}
    assert(udp_packet(u,&out,&size)==(expected ? 1 : 2));
    if (expected) {
        assert(size==1201 && out[4]==expected && out[1200]==expected+1);
        sq_free(out);
    } else assert(!out);
}

int main(void)
{
    int fd[2];
    stqr_u8 key[32]={0};
    struct sq_udp *u=sq_alloc(sizeof(*u));
    assert(u && !socketpair(AF_UNIX,SOCK_DGRAM,0,fd));
    u->fd=fd[0];
    u->payload=1200;
    u->next=u->high=100;
    u->mac=EVP_MD_CTX_new();
    u->initial=EVP_MD_CTX_new();
    EVP_PKEY *pkey=EVP_PKEY_new_raw_private_key(EVP_PKEY_HMAC,NULL,key,32);
    assert(pkey && EVP_DigestSignInit(u->initial,NULL,EVP_sha256(),NULL,pkey)==1);
    EVP_PKEY_free(pkey);
    fragment(u,fd[1],0,0,0);
    fragment(u,fd[1],3,0,0);
    fragment(u,fd[1],5,0,0);
    fragment(u,fd[1],2,1,0);
    fragment(u,fd[1],2,0,'B');
    fragment(u,fd[1],3,0,0);
    assert(u->next==101 && u->high==106);
    fragment(u,fd[1],4,0,'C');
    fragment(u,fd[1],1,0,'A');
    assert(u->next==106);
    udp_close(u);
    close(fd[1]);
}
