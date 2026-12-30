/* SPDX-License-Identifier: GPL-3.0-only */
/* Included by both socket ports. The existing per-owner receive worker owns
 * this state. Socket lifetime includes any partially assembled messages. */
struct sq_udp_message {
    stqr_id id;
    stqr_u8 *data;
    unsigned total, left;
    stqr_u64 received[16];
};
struct sq_udp {
    stqr_u64 next, high, report, round, seen[16];
    unsigned since, payload;
    struct sq_udp_message partial[32];

#ifdef __KERNEL__
    struct socket *sock;
    wait_queue_head_t *wait;
    struct shash_desc *mac;
    void (*previous)(struct sock *);
    void (*ready)(void *);
    void *arg;
#else
    int fd;
    EVP_MD_CTX *mac, *initial;
#endif
};

static int udp_write(struct sq_udp *,void *,size_t);
static int udp_read(struct sq_udp *,void *,size_t,void *,size_t,int);
static int udp_mac(struct sq_udp *,const void *,size_t,const void *,size_t,stqr_u8 *);
static stqr_u64 udp_number(const stqr_u8 *p, unsigned n)
{
    if (n==4) {
        stqr_u32 v;
        memcpy(&v,p,sizeof(v));
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
        v=__builtin_bswap32(v);
#endif
        return v;
    }
    stqr_u64 v;
    memcpy(&v,p,sizeof(v));
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
    v=__builtin_bswap64(v);
#endif
    return v;
}
static void udp_encode(stqr_u8 *p, stqr_u64 v)
{
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
    v=__builtin_bswap64(v);
#endif
    memcpy(p,&v,sizeof(v));
}
static int udp_send(struct sq_udp *u, stqr_u8 *p, size_t n)
{
    stqr_u8 digest[32];
    if (udp_mac(u,p+16,n-16,NULL,0,digest)) return -EIO;
    memcpy(p,digest,16);
    return udp_write(u,p,n);
}
static int udp_report(struct sq_udp *u)
{
    stqr_u8 report[176];
    unsigned i;
    udp_encode(report+16,++u->report);
    udp_encode(report+24,u->next);
    udp_encode(report+32,u->high);
    for (i=0;i<16;i++) udp_encode(report+40+i*8,u->seen[i]);
    udp_encode(report+168,u->round);
    u->since=0;
    return udp_send(u,report,sizeof(report));
}

static int udp_hello(struct sq_udp *u,unsigned mtu)
{
    stqr_u8 hello[19]={0};
    /* IPv4 + UDP + authenticated fragment header. */
    u->payload=mtu>1276 ? mtu-76 : 1200;
    if (u->payload>49152) u->payload=49152;
    hello[17]=(stqr_u8)(u->payload>>8);
    hello[18]=(stqr_u8)u->payload;
    return udp_send(u,hello,sizeof(hello));
}
static void udp_free(struct sq_udp *u)
{
    unsigned i;
    for (i=0;i<32;i++) sq_free(u->partial[i].data);
    sq_secret_free(u,sizeof(*u));
}

/* Peek only the fixed routing prefix. recvmsg scatters the payload directly
 * into its final offset. No unverified packet can overwrite a committed slot. */
static int udp_packet(struct sq_udp *u, stqr_u8 **out, size_t *size)
{
    stqr_u8 h[48], digest[32], *dst=NULL;
    stqr_u64 seq=0, mask=0;
    unsigned off=0,total=0,i,index=0,bad=0,fresh=0;
    struct sq_udp_message *m=NULL;
    int n=udp_read(u,h,sizeof(h),NULL,0,1);
    if (n==-EAGAIN || n==-EWOULDBLOCK) return 0;
    if (n<0) return n;
    if (n>48 && (unsigned)n<=48+u->payload) {
        seq=udp_number(h+16,8);
        off=(unsigned)udp_number(h+40,4);
        total=(unsigned)udp_number(h+44,4);
        mask=1ULL<<(seq%64);
        if (seq<u->next || (seq-u->next<1024 && (u->seen[seq%1024/64]&mask))) {
            goto discard;
        }
        if (seq-u->next>=1024 || total<20 || total>(1U<<20)+4096 ||
            off>=total || off%u->payload || (unsigned)(n-48)!=(total-off<u->payload?total-off:u->payload))
            goto discard;
        for (i=0;i<32;i++) {
            struct sq_udp_message *slot=&u->partial[i];
            if (slot->data && !memcmp(slot->id.bytes,h+24,16)) { m=slot;break; }
            if (!slot->data && !m) m=slot;
        }
        if (!m) return -ENOBUFS;
        if (!m->data) {
            fresh=1;
            m->data=sq_alloc(total);
            if (!m->data) return -ENOMEM;
            m->total=total;
            m->left=1+(total-1)/u->payload;
            memcpy(m->id.bytes,h+24,16);
        }
        index=off/u->payload;
        if (m->total!=total || (m->received[index/64]&(1ULL<<(index%64)))) goto discard;
        dst=m->data+off;
    } else if (n!=32 && n!=33) {
discard:
        udp_read(u,h,sizeof(h),NULL,0,0);
        return 2;
    }
    if (udp_read(u,h,dst?48:n,dst,dst?n-48:0,0)!=n) return -EIO;
    if (udp_mac(u,h+16,dst?32:n-16,dst,dst?n-48:0,digest)) return -EIO;
    for (i=0;i<16;i++) bad|=digest[i]^h[i];
    if (bad) {
        if (fresh) {sq_free(m->data);memset(m,0,sizeof(*m));}
        return 2;
    }
    if (n==33) {
        if (h[16]!=1) return 2;
        h[16]=2;
        return udp_send(u,h,n) ? -EIO : 2;
    }
    if (n==32) {
        stqr_u64 high=udp_number(h+16,8),round=udp_number(h+24,8);
        if (round<=u->round) return 2;
        u->round=round;
        if (high>u->high && high-u->next<=1024) u->high=high;
        return udp_report(u) ? -EIO : 2;
    }
    u->seen[seq%1024/64]|=mask;
    if (seq>=u->high) u->high=seq+1;
    while (u->seen[u->next%1024/64]&(1ULL<<(u->next%64))) {
        u->seen[u->next%1024/64]&=~(1ULL<<(u->next%64));
        u->next++;
    }
    m->received[index/64]|=1ULL<<(index%64);
    if ((++u->since>=8 || m->left==1) && udp_report(u)) return -EIO;
    if (--m->left) return 2;
    if (m->data[0]!=1 || m->data[1]!=2 || m->data[2]>1 || m->data[3]!=1 ||
        memcmp(m->id.bytes,m->data+4,16)) return -EPROTO;
    *out=m->data;
    *size=m->total;
    memset(m,0,sizeof(*m));
    return 1;
}

int sq_udp_next(struct stqr_socket *s, stqr_u8 **out, size_t *size)
{
    unsigned i;
    for (i=0;i<32;i++) {
        int result=udp_packet(s->udp,out,size);
        if (result!=2) return !result && i ? 2 : result;
    }
    return 2;
}
